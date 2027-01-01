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
        self.lifecycle.poll()
        self.assertTrue(self.ledger.global_busy())
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["state"], "uncertain")
        with closing(Store(self.store.path)) as reopened:
            ledger = V3Store(reopened, 7)
            lifecycle = ProjectLifecycle(ledger, self.queue, self.broker, self.worker,
                                         lambda: self.config, self.stop_event)
            lifecycle.poll()
            lifecycle.poll()
            self.assertEqual(ledger.assignment_record(self.assignment_id)["state"], "waiting")
            self.assertFalse(ledger.global_busy())
        self.assertEqual(sum(call[0] == "turn_start" for call in self.worker_calls), 1)

    def test_unresolved_assignment_fences_distinct_assignment_across_reopen(self):
        from dataclasses import replace
        from unittest.mock import Mock, patch

        second = "ffffffff-ffff-4fff-bfff-ffffffffffff"
        self.config = replace(self.config, grants=(
            self.config.grants[0], replace(self.config.grants[0], assignment_id=second),
        ))
        for issue, identifier in enumerate((self.assignment_id, second), 1):
            self.add_command(Command(
                "assign", identifier, role="code-reviewer", repository_id="fixture",
                revision=self.assignment_commit, instruction="Inspect the pinned snapshot.",
            ), issue)
        original = self.worker.request

        def lost_turn_ack(assignment_id, workspace_id, operation, payload):
            if operation in {"turn_start", "turn_reconcile"}:
                self.worker_calls.append((operation, dict(payload)))
                raise OSError("fixture keeps the first turn uncertain")
            return original(assignment_id, workspace_id, operation, payload)

        self.worker.request = lost_turn_ack
        fetch = Mock(wraps=self.broker.prepare)
        with patch.object(self.broker, "prepare", fetch):
            self.lifecycle.poll()
            reopened = Store(self.store.path)
            try:
                ledger = V3Store(reopened, 7)
                lifecycle = ProjectLifecycle(ledger, self.queue, self.broker, self.worker,
                                             lambda: self.config, self.stop_event)
                lifecycle.poll()
                first = ledger.assignment_record(self.assignment_id)
                self.assertEqual(first["state"], "uncertain")
                self.assertEqual(ledger.assignment_record(second)["state"], "queued")
                self.assertIsNone(ledger.assignment_record(second)["effect_intent"])
                fetch.assert_called_once_with(self.assignment_id, "fixture", self.assignment_commit)
                self.assertEqual(sum(name == "turn_start" for name, _ in self.worker_calls), 1)
            finally:
                reopened.close()

    def test_queue_assignment_wait_response_and_followup_reuse_session(self):
        assignment = Command(
            "assign", self.assignment_id, role="code-reviewer",
            repository_id="fixture", revision=self.assignment_commit,
            instruction="Inspect the pinned snapshot.",
        )
        self.add_command(assignment, 1)
        self.lifecycle.poll()
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["state"], "running")
        self.assertEqual([call[0] for call in self.worker_calls], ["thread_start", "turn_start"])

        self.lifecycle.poll()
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
        self.lifecycle.poll()
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["state"], "running")

        followup = Command(
            "followup", str(uuid4()), assignment_id=self.assignment_id,
            session_id=self.session_id, instruction="Check one related file.",
        )
        self.add_command(followup, 3)
        self.lifecycle.poll()
        self.assertEqual(self.ledger.assignment_record(self.assignment_id)["state"], "running")
        self.lifecycle.poll()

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
        self.lifecycle.poll()
        self.assertFalse(self.ledger.seen(1))
        self.assertEqual(self.worker_calls, [])
        self.assertIsNone(self.ledger.assignment_record(self.assignment_id))



    def test_native_lifecycle_reads_a_pinned_git_snapshot_after_correlated_reply(self):
        import json
        import os
        import socket
        import subprocess
        import sys
        from concurrent.futures import ThreadPoolExecutor
        from dataclasses import replace
        from unittest.mock import patch

        from connector.adapters.app_server_v3 import ControllerAppServer, load_beta5_explorer_policy
        from connector.adapters.fetch_v3 import LocalRepositoryFetcher
        from connector.adapters.ipc_v3 import (
            ControllerWorkerConnection, V3IPCError, WorkerEndpoint, serve_worker_connection,
        )
        from connector.adapters.repositories_v3 import RepositoryBroker, RepositoryGrant
        from connector.adapters.store_v3 import WorkerOperationStore
        from connector.config import ControllerConfig
        from connector.controller import run_project_services
        from connector.worker_v3 import ControllerProjectRuntime, TypedToolWorker

        root = Path(self.temp.name)
        source = root / "git-source"
        source.mkdir()

        git_environment = {
            **os.environ,
            "GIT_AUTHOR_DATE": "2027-01-01T10:00:00Z",
            "GIT_COMMITTER_DATE": "2027-01-01T10:00:00Z",
        }

        def git(*args):
            return subprocess.check_output(["git", "-C", str(source), *args],
                                           text=True, env=git_environment).strip()

        git("init", "--quiet")
        (source / "README.md").write_text("verified from the pinned commit\n")
        git("add", "README.md")
        git("-c", "user.email=fixture@example.org", "-c", "user.name=Fixture", "commit", "-qm", "fixture")
        revision = git("rev-parse", "HEAD")
        workspace, workflow, broker_root = (root / name for name in ("inference", "workflow", "broker"))
        workspace.mkdir()
        (workflow / "agents").mkdir(parents=True)
        explorer = workflow / "agents" / "explorer.toml"
        explorer.write_text(
            'name="explorer"\nmodel="fixture"\ndeveloper_instructions="""\n'
            'Read assigned evidence.\nSuppress routine child commentary.\n"""\n'
        )
        policy = load_beta5_explorer_policy(explorer)
        registration = RepositoryRegistration("fixture", source.as_uri(), "123", frozenset({revision}))
        grant = replace(self.config.grants[0], starting_commit=revision, permitted_roles=frozenset({"explorer"}))
        profile = replace(
            self.config, repositories=(registration,), grants=(grant,),
            role_profiles=(RoleProfileV3("explorer", policy.definition_digest),),
            queue_cutover="2027-01-01T10:00:00Z",
        )
        config = ControllerConfig(
            owner="owner", repository="queue", repository_id=7, heartbeat_issue=99,
            reporter_user_id=99, allowed_user_ids=frozenset({4}), allowed_app_ids=frozenset({9}),
            state_dir=root, poll_seconds=1, v3=profile,
        )
        self.auto_enqueue = True
        self.add_command(Command("assign", self.assignment_id, role="explorer", repository_id="fixture",
                                 revision=revision, instruction="Inspect the pinned snapshot."), 1)
        self.add_command(Command("assignments", str(uuid4())), 20)
        self.issue_creation = {20: profile.queue_cutover}
        broker = RepositoryBroker({"fixture": registration}, broker_root, lambda *_: True)
        fetcher = LocalRepositoryFetcher(broker, {
            self.assignment_id: RepositoryGrant(self.assignment_id, "fixture", revision, frozenset({"read"}), 1),
        })
        (broker_root / "snapshots").mkdir(parents=True)

        def work(peer):
            worker = TypedToolWorker(root / "worker-snapshots")
            try:
                with WorkerOperationStore(root / "worker-state") as journal, peer.makefile("rb") as reader:
                    with self.assertRaises(V3IPCError):
                        serve_worker_connection(
                            peer, reader, worker_id="worker", incarnation_id="fixture-incarnation",
                            journal=journal, controller_uid=os.geteuid(), invoke=worker.invoke,
                            accept_snapshot=worker.accept_snapshot,
                            readiness={"ready": True, "memory_limit_bytes": 6 * 1024**3,
                                       "process_limit": 64, "cpu_quota_millis": 2000},
                        )
            finally:
                worker.close()

        class StopAfterPolls:
            remaining = 8

            def is_set(self):
                return self.remaining <= 0

            def wait(self, _timeout):
                self.remaining -= 1
                return self.is_set()

        script = Path(__file__).parent / "fixtures" / "v3" / "controller_app_server.py"
        environment = {"PYTHONPATH": str(Path(__file__).resolve().parents[1])}
        process = subprocess.Popen([sys.executable, str(script), "--listen", "stdio://"],
                                   cwd=workspace, env=environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        app = ControllerAppServer(workspace, process)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                left, right = socket.socketpair()
                with left, right, left.makefile("rb") as reader:
                    left.settimeout(4)
                    right.settimeout(4)
                    worker_task = pool.submit(work, right)
                    endpoint = WorkerEndpoint(root / "unused.sock", self.ledger,
                                              {os.geteuid() + 1: "worker"}, request_timeout=4)
                    endpoint._connection = left
                    endpoint._reader = reader
                    endpoint._channel = ControllerWorkerConnection(left, reader, {os.geteuid(): "worker"}, self.ledger)
                    runtime = ControllerProjectRuntime(
                        app=app, transport=endpoint, ledger=self.ledger, fetcher=fetcher,
                        workflow_home=workflow, snapshot_root=broker_root / "snapshots",
                        evidence_root=root / "evidence", profile_digest="b" * 64,
                        allowed_roles={"explorer": policy.definition_digest},
                        grants={self.assignment_id: ("fixture", revision)}, authorize=lambda *_: True,
                        runtime_limit_seconds=3600, output_limit_bytes=32768,
                    )
                    try:
                        with (
                            patch("connector.controller.GitHubClient", return_value=self.client),
                            patch.object(broker, "verify_ready", return_value=True),
                        ):
                            run_project_services(config, "fixture-token", StopAfterPolls(), store=self.store,
                                                 fetcher=fetcher, runtime=runtime, current_config=lambda: config)
                    finally:
                        if left.fileno() >= 0:
                            left.shutdown(socket.SHUT_WR)
                    worker_task.result(timeout=5)
        finally:
            app.shutdown()
        row = self.ledger.assignment_record(self.assignment_id)
        self.assertEqual(row["state"], "completed")
        self.assertEqual(row["starting_commit"], revision)
        self.assertEqual(json.loads(row["result"])["evidence"], [{"path": "README.md", "start_line": 1, "end_line": 1}])
        self.assertEqual(self.ledger.session_record(self.session_id)["thread_id"], "fixture-native-thread")
        self.assertIsNotNone(self.correlation_id)
        self.assertIsNone(self.ledger.command_candidate(20))
        self.assertEqual(self.ledger.db.execute(
            "SELECT reason FROM v3_commands WHERE issue_number=20",
        ).fetchone()["reason"], "pre_cutover")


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

    def prepare_execution(self, assignment_id, workspace_id, role):
        pass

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
                "created_at": getattr(self.fixture, "issue_creation", {}).get(number, "2027-01-01T10:00:01Z"),
                "performed_via_github_app": {"id": 9},
            })
        return issues

    def issue_original_content(self, number, node_id):
        return {
            "title": f"codex-dot-v3: command {number}",
            "body": self.fixture.issue_bodies[number], "lastEditedAt": None,
            "timelineItems": {"totalCount": 0}, "id": node_id,
            "createdAt": getattr(self.fixture, "issue_creation", {}).get(number, "2027-01-01T10:00:01Z"),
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
