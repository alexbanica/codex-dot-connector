import tempfile
import unittest
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from connector.adapters.repositories_v3 import RepositoryRegistration
from connector.adapters.protocol_v3 import serialize_command
from connector.adapters.queue_v3 import V3Queue
from connector.adapters.store import Store
from connector.adapters.store_v3 import V3Store
from connector.application.orchestration_v3 import (
    DecisionRejected, ProjectLifecycle, admit_assignment, execute_effect,
)
from connector.config import AssignmentGrantV3, RoleProfileV3, V3Config
from connector.domain.v3 import Candidate, Command


class EffectRecoveryTests(unittest.TestCase):
    def test_lost_create_ack_holds_intent_across_restart(self):
        starting_commit = "a" * 40
        assignment_id = str(uuid4())
        command = Command(
            "assign", assignment_id, role="explorer", repository_id="fixture",
            revision=starting_commit,
        )
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "connector.sqlite3"
            Store.initialize(path)
            store = Store(path)
            self.addCleanup(store.close)
            ledger = V3Store(store, 7)
            registration = RepositoryRegistration(
                "fixture", "https://github.com/example-org/example-repo", "123",
                frozenset({starting_commit}),
            )
            grant = AssignmentGrantV3(
                assignment_id, sha256(b"").hexdigest(), "fixture", starting_commit,
                frozenset({"explorer"}), frozenset({"read"}), 1, 4, 9,
            )
            config = V3Config(
                enabled=True, operator_user_ids=frozenset({4}), operator_app_ids=frozenset({9}),
                repositories=(registration,), grants=(grant,),
            )
            with self.assertRaises(DecisionRejected):
                admit_assignment(ledger, Candidate(5, command=command, author_id=4, app_id=10),
                                 config, queued_count=lambda: 0)
            self.assertFalse(ledger.seen(5))
            candidate = Candidate(5, command=command, author_id=4, app_id=9)
            with self.assertRaisesRegex(DecisionRejected, "assignment_queue_full"):
                admit_assignment(ledger, candidate, config, queued_count=lambda: config.max_queue_size)
            self.assertTrue(admit_assignment(ledger, candidate, config, queued_count=lambda: 0))

            intent = f"session_create:{assignment_id}"
            attempts = []

            def lost_ack():
                self.assertEqual(ledger.assignment_record(assignment_id)["effect_intent"], intent)
                attempts.append("called")
                raise TimeoutError

            self.assertEqual(
                execute_effect(ledger, assignment_id, intent, lost_ack,
                               authorize=lambda: True, observe=lambda _: None),
                "uncertain",
            )
            store.close()
            reopened = Store(path)
            self.addCleanup(reopened.close)
            ledger = V3Store(reopened, 7)
            self.assertEqual(ledger.assignment_record(assignment_id)["state"], "uncertain")
            with self.assertRaises(DecisionRejected):
                execute_effect(ledger, assignment_id, intent, lost_ack,
                               authorize=lambda: True, observe=lambda _: None)
            self.assertEqual(attempts, ["called"])


class LegacyStartupMigrationTests(unittest.TestCase):
    def test_v3_additive_migration_preserves_legacy_job_and_outbox_on_reopen(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "connector.sqlite3"
            Store.initialize(path)
            store = Store(path)
            job_id = "legacy-job"
            self.assertTrue(store.insert_job(job_id, 7, 40, "running"))
            store.enqueue("legacy-event", job_id, 40, '{"legacy":true}')
            store.close()

            normal_startup = Store(path)
            ledger = V3Store(normal_startup, 7)
            self.assertEqual(normal_startup.get_job(job_id).state, "running")
            self.assertEqual([event.event_id for event in normal_startup.pending_events()], ["legacy-event"])
            self.assertEqual(normal_startup.connection.execute("PRAGMA user_version").fetchone()[0], 1)
            normal_startup.close()

            reopened = Store(path)
            V3Store(reopened, 7)
            self.assertEqual(reopened.get_issue_job(7, 40).identity.job_id, job_id)
            self.assertEqual([event.body for event in reopened.pending_events()], ['{"legacy":true}'])
            reopened.close()


class ProjectQueueLifecycleTests(unittest.TestCase):
    def setUp(self):
        import threading
        from types import SimpleNamespace

        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        database = Path(self.temp.name) / "controller.sqlite3"
        Store.initialize(database)
        self.store = Store(database)
        self.addCleanup(self.store.close)
        self.ledger = V3Store(self.store, 7)
        self.assignment_id = str(uuid4())
        self.session_id = None
        self.correlation_id = None
        self.issue_bodies = {}
        self.comments_by_issue = {}
        self.turn_number = 0
        self.auto_enqueue = False
        self.worker_calls = []
        self.assignment_commit = "a" * 40
        self.role_digest = "c" * 64
        self.config = V3Config(
            enabled=True,
            operator_user_ids=frozenset({4}),
            operator_app_ids=frozenset({9}),
            repositories=(RepositoryRegistration(
                "fixture", "https://github.com/example-org/example-repo", "123",
                frozenset({self.assignment_commit}),
            ),),
            grants=(AssignmentGrantV3(
                self.assignment_id, sha256(b"Inspect the pinned snapshot.").hexdigest(), "fixture",
                self.assignment_commit, frozenset({"code-reviewer"}), frozenset({"read"}),
                1, 4, 9,
            ),),
            workflow_bundle_sha256="b" * 64,
            role_profiles=(RoleProfileV3("code-reviewer", self.role_digest),),
            broker_socket_path=Path("/run/codex-dot/repository-broker.sock"),
            worker_socket_path=Path("/run/codex-dot/worker-v3.sock"),
            max_live_sessions=2,
            max_queue_size=8,
            max_assignments=8,
        )
        self.client = _FixtureGitHub(self)
        self.queue_config = SimpleNamespace(
            v3=self.config, heartbeat_issue=99, repository_id=7, owner="owner",
            repository="queue", reporter_user_id=99, shares_reporter_identity=False,
        )
        self.queue = V3Queue(self.client, self.queue_config)
        self.broker = _FixtureBroker(self.temp.name, self.assignment_commit)
        self.worker = _FixtureWorker(self)
        self.stop_event = threading.Event()
        self.lifecycle = ProjectLifecycle(
            self.ledger, self.queue, self.broker, self.worker, lambda: self.config, self.stop_event,
        )

    def add_command(self, command, issue_number):
        body = serialize_command(command)
        self.issue_bodies[issue_number] = body
        return issue_number

    def test_controller_restart_recovers_exact_lost_turn_receipt_without_dispatching_again(self):
        from contextlib import closing
        self.add_command(Command(
            "assign", self.assignment_id, role="code-reviewer",
            repository_id="fixture", revision=self.assignment_commit,
            instruction="Inspect the pinned snapshot.",
        ), 1)
        original_request = self.worker.request
        receipt = None

        def lose_ack(assignment_id, workspace_id, operation, payload):
            nonlocal receipt
            if operation == "turn_start":
                receipt = original_request(assignment_id, workspace_id, operation, payload)
                raise OSError("fixture lost acknowledgment")
            if operation == "turn_reconcile":
                self.assertEqual(payload["dispatch_id"], receipt["dispatch_id"])
                self.assertEqual(payload["thread_id"], receipt["thread_id"])
                return receipt
            return original_request(assignment_id, workspace_id, operation, payload)

        self.worker.request = lose_ack
        self.lifecycle.poll(legacy_busy=False)
        self.assertTrue(self.ledger.global_busy())
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["state"], "uncertain")
        with closing(Store(self.store.path)) as reopened:
            ledger = V3Store(reopened, 7)
            lifecycle = ProjectLifecycle(ledger, self.queue, self.broker, self.worker,
                                         lambda: self.config, self.stop_event)
            lifecycle.poll(legacy_busy=False)
            lifecycle.poll(legacy_busy=False)
            self.assertEqual(ledger.assignment_record(self.assignment_id)["state"], "waiting")
            self.assertFalse(ledger.global_busy())
        self.assertEqual(sum(call[0] == "turn_start" for call in self.worker_calls), 1)

    def test_queue_assignment_wait_response_and_followup_reuse_session(self):
        assignment = Command(
            "assign", self.assignment_id, role="code-reviewer",
            repository_id="fixture", revision=self.assignment_commit,
            instruction="Inspect the pinned snapshot.",
        )
        self.add_command(assignment, 1)
        self.lifecycle.poll(legacy_busy=False)
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["state"], "running")
        self.assertEqual([call[0] for call in self.worker_calls], ["thread_start", "turn_start"])

        self.lifecycle.poll(legacy_busy=False)
        sessions = self.ledger.assignment_sessions(self.assignment_id, limit=1)
        self.assertEqual(sessions[0]["state"], "waiting")
        self.assertIsNotNone(sessions[0]["correlation_id"])
        self.session_id = sessions[0]["session_id"]
        self.correlation_id = sessions[0]["correlation_id"]

        response = Command(
            "respond", str(uuid4()), assignment_id=self.assignment_id,
            session_id=self.session_id, correlation_id=self.correlation_id,
            instruction="Read the documented evidence line.",
        )
        self.add_command(response, 2)
        self.lifecycle.poll(legacy_busy=False)
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["state"], "running")

        followup = Command(
            "followup", str(uuid4()), assignment_id=self.assignment_id,
            session_id=self.session_id, instruction="Check one related file.",
        )
        self.add_command(followup, 3)
        self.lifecycle.poll(legacy_busy=False)
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["state"], "running")
        self.lifecycle.poll(legacy_busy=False)

        turns = [call for call in self.worker_calls if call[0] == "turn_start"]
        self.assertEqual(len(turns), 3, (self.worker_calls, self.issue_bodies, self.ledger.db.execute("select state from v3_assignments").fetchall()))
        self.assertEqual({call[1]["thread_id"] for call in turns}, {"thread_1"})
        self.assertEqual([call[1]["instruction"] for call in turns], [
            "Inspect the pinned snapshot.", "Read the documented evidence line.", "Check one related file.",
        ])
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["state"], "completed")
        self.assertEqual(self.ledger.session_record(self.session_id)["thread_id"], "thread_1")
        self.assertTrue(any("waiting" in body for body in self.client.all_comments()))
        self.assertTrue(any("correlation_id" in body for body in self.client.all_comments()))
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["result"],
                         '{"kind": "result", "status": "complete", "summary": "Read-only fixture result", "evidence": []}')

    def test_readiness_failure_does_not_claim_or_dispatch_assignment(self):
        command = Command(
            "assign", self.assignment_id, role="code-reviewer",
            repository_id="fixture", revision=self.assignment_commit,
            instruction="Inspect the pinned snapshot.",
        )
        self.add_command(command, 1)
        self.worker.is_ready = False
        self.lifecycle.poll(legacy_busy=False)
        self.assertFalse(self.ledger.seen(1))
        self.assertEqual(self.worker_calls, [])
        self.assertIsNone(self.ledger.assignment_record(self.assignment_id))

    def test_controller_entrypoints_drive_queue_through_same_session_followup(self):
        import threading
        from unittest.mock import patch

        from connector import controller
        from connector.config import ControllerConfig
        from connector.adapters.store_v3 import V3Store as RealV3Store

        assignment = Command(
            "assign", self.assignment_id, role="code-reviewer",
            repository_id="fixture", revision=self.assignment_commit,
            instruction="Inspect the pinned snapshot.",
        )
        self.add_command(assignment, 1)
        self.auto_enqueue = True
        app_config = ControllerConfig(
            owner="owner", repository="queue", repository_id=7, heartbeat_issue=99,
            reporter_user_id=99, allowed_user_ids=frozenset({4}), allowed_app_ids=frozenset({9}),
            state_dir=self.store.path.parent, socket_path=Path(self.temp.name) / "legacy.sock",
            poll_seconds=1, v3=self.config,
        )

        class FixtureStopEvent(threading.Event):
            def __init__(self):
                super().__init__()
                self.poll_count = 0

            def wait(self, timeout=None):
                self.poll_count += 1
                if self.poll_count >= 8:
                    self.set()
                return self.is_set()

        stop = FixtureStopEvent()
        monotonic_value = [0.0]

        def advance_monotonic():
            monotonic_value[0] += 2.0
            return monotonic_value[0]

        def bind_live_ledger(*args, **kwargs):
            self.ledger = RealV3Store(*args, **kwargs)
            return self.ledger

        with (
            patch("connector.controller.RepositoryFetchClient", return_value=self.broker),
            patch("connector.worker_v3.ProjectWorkerClient", return_value=self.worker),
            patch("connector.controller.GitHubClient", return_value=self.client),
            patch("connector.controller.SocketWorker", return_value=_FixtureLegacyWorker()),
            patch("connector.controller.time.monotonic", side_effect=advance_monotonic),
            patch("connector.adapters.store_v3.V3Store", side_effect=bind_live_ledger),
        ):
            controller.initialize(app_config)
            controller.run(app_config, "fixture-token", stop)

        self.assertEqual(stop.poll_count, 8)
        turns = [call for call in self.worker_calls if call[0] == "turn_start"]
        self.assertEqual(len(turns), 3, (self.worker_calls, self.issue_bodies, ))
        self.assertEqual({call[1]["thread_id"] for call in turns}, {"thread_1"})
        reopened = Store(app_config.state_dir / "connector.sqlite3")
        try:
            ledger = V3Store(reopened, 7)
            self.assertEqual(ledger.assignment_record(self.assignment_id)["state"], "completed")
            self.assertEqual(ledger.session_record(self.session_id)["thread_id"], "thread_1")
        finally:
            reopened.close()


class _FixtureBroker:
    def __init__(self, path, commit):
        self.path = Path(path)
        self.commit = commit
        self.ready = True

    def readiness(self):
        return self.ready

    def prepare(self, assignment_id, repository_id, revision):
        from connector.adapters.repositories_v3 import WorkspaceSnapshot

        if revision != self.commit or repository_id != "fixture":
            raise ValueError("fixture pin mismatch")
        workspace_id = sha256(f"{assignment_id}:{revision}".encode()).hexdigest()
        snapshot = self.path / workspace_id
        snapshot.mkdir(exist_ok=True)
        return WorkspaceSnapshot(workspace_id, snapshot, revision, repository_id, "read", assignment_id)


class _FixtureWorker:
    def __init__(self, fixture):
        self.fixture = fixture
        self.is_ready = True
        self.thread_starts = 0

    def readiness(self, config):
        return {"ready": self.is_ready}

    def request(self, assignment_id, workspace_id, operation, payload):
        self.fixture.worker_calls.append((operation, dict(payload)))
        identity = {"role_digest": self.fixture.role_digest}
        if operation == "thread_start":
            self.thread_starts += 1
            return {**identity, "thread_id": "thread_1"}
        if operation == "turn_start":
            self.fixture.turn_number += 1
            return {
                **identity, "thread_id": payload["thread_id"],
                "turn_id": f"turn_{self.fixture.turn_number}",
                "dispatch_id": payload["dispatch_id"],
            }
        if operation == "turn_inspect":
            if self.fixture.turn_number == 1:
                outcome = {"kind": "waiting", "question": "Which evidence should I inspect?"}
            else:
                outcome = {
                    "kind": "result", "status": "complete",
                    "summary": "Read-only fixture result", "evidence": [],
                }
            return {**identity, "thread_id": payload["thread_id"],
                    "turn_id": payload["turn_id"], "state": "completed", "outcome": outcome}
        raise AssertionError(f"unexpected worker operation {operation}")


class _FixtureGitHub:
    def __init__(self, fixture):
        self.fixture = fixture
        self.base = "https://api.github.com/repos/owner/queue"

    def repository_visibility(self):
        return 7, True

    def open_issues(self, prefix):
        if prefix == "codex-dot-connector-v1:":
            return []
        issues = []
        for number, body in sorted(self.fixture.issue_bodies.items()):
            issues.append({
                "number": number, "repository_url": self.base, "state": "open",
                "node_id": f"node-{number}", "title": f"{prefix} command {number}",
                "body": body, "user": {"id": 4},
                "performed_via_github_app": {"id": 9},
            })
        return issues

    def issue_original_content(self, number, node_id):
        return {
            "title": f"codex-dot-v3: command {number}",
            "body": self.fixture.issue_bodies[number], "lastEditedAt": None,
            "timelineItems": {"totalCount": 0},
        }

    def comments(self, number):
        return list(self.fixture.comments_by_issue.get(number, []))

    def authenticated_user_id(self):
        return 99

    def create_comment(self, number, body):
        comment = {"body": body, "user": {"id": 99}}
        self.fixture.comments_by_issue.setdefault(number, []).append(comment)
        if self.fixture.auto_enqueue:
            import json

            event = json.loads(body)
            if event.get("state") == "waiting" and 2 not in self.fixture.issue_bodies:
                self.fixture.session_id = event["session_id"]
                self.fixture.correlation_id = event["correlation_id"]
                self.fixture.add_command(Command(
                    "respond", str(uuid4()), assignment_id=self.fixture.assignment_id,
                    session_id=self.fixture.session_id, correlation_id=self.fixture.correlation_id,
                    instruction="Read the documented evidence line.",
                ), 2)
            elif event.get("state") == "completed" and 3 not in self.fixture.issue_bodies:
                self.fixture.add_command(Command(
                    "followup", str(uuid4()), assignment_id=self.fixture.assignment_id,
                    session_id=event["session_id"], instruction="Check one related file.",
                ), 3)
        return comment

    def update_comment(self, comment_id, body):
        return {"id": comment_id, "body": body, "user": {"id": 99}}

    def all_comments(self):
        return [comment["body"] for comments in self.fixture.comments_by_issue.values()
                for comment in comments]


class _FixtureLegacyWorker:
    def ready(self):
        return False
