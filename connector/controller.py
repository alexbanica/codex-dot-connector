"""GitHub queue polling, durable job transitions, and result publication."""

from __future__ import annotations

import json
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from . import ipc, protocol
from .github import GitHubClient, GitHubError
from .store import ControllerLock, Store, StoreError

_DB_NAME = "connector.sqlite3"
_HEARTBEAT_MARKER = "codex-dot-connector-heartbeat-v1"
_PRODUCER = "codex-dot-connector-v1"


def initialize(config) -> None:
    with ControllerLock(config.state_dir / "controller.lock"):
        path = config.state_dir / _DB_NAME
        Store.initialize(path)
        store = Store(path)
        try:
            store.bind_configuration(config)
        finally:
            store.close()


def run(config, token: str, stop_event: threading.Event) -> None:
    with ControllerLock(config.state_dir / "controller.lock"):
        store = Store(config.state_dir / _DB_NAME)
        client = GitHubClient(config.owner, config.repository, token, config.request_timeout)
        client.stop_event = stop_event
        try:
            store.bind_configuration(config)
            while not stop_event.is_set():
                # Recovery of an already-dispatched turn uses only local evidence.
                _reconcile_jobs(client, store, config, stop_event, ready=False)
                try:
                    _require_private(client, config)
                    if client.authenticated_user_id() != config.reporter_user_id:
                        raise StoreError("GitHub credential does not belong to configured reporter")
                    ready = _worker_ready(config)
                    busy = bool(store.jobs_needing_reconciliation())
                    _heartbeat(client, config, ready, busy)
                    _reconcile_jobs(client, store, config, stop_event, ready)
                    if not stop_event.is_set():
                        _poll(client, store, config, stop_event, ready=_worker_ready(config))
                    if not stop_event.is_set():
                        _deliver_outbox(client, store, config)
                except (GitHubError, StoreError, OSError):
                    # Durable state remains available after temporary transport failures.
                    pass
                stop_event.wait(config.poll_seconds)
        finally:
            store.close()


def _worker_ready(config) -> bool:
    try:
        result = ipc.call(str(config.socket_path), "ready", {}, timeout=config.request_timeout)
        return result.get("ready") is True
    except ipc.IPCError:
        return False


def _require_private(client: GitHubClient, config) -> int:
    repo_id, private = client.repository_visibility()
    if private is not True or repo_id != config.repository_id:
        raise StoreError("repository privacy or identity could not be verified")
    return repo_id


def _poll(client: GitHubClient, store: Store, config,
          stop_event: threading.Event | None = None, ready: bool = True) -> None:
    if stop_event is not None and stop_event.is_set():
        return
    repo_id = _require_private(client, config)
    for issue in client.open_issues(protocol.REQUEST_TITLE_PREFIX):
        if stop_event is not None and stop_event.is_set():
            return
        number = issue.get("number")
        if (type(number) is not int or number <= 0 or number == config.heartbeat_issue
                or store.get_issue_job(repo_id, number) is not None):
            continue
        issue_id = _synthetic_id(repo_id, number)
        try:
            request = protocol.validate_issue(issue, config.allowed_user_ids, config.allowed_app_ids)
        except protocol.ProtocolError as error:
            _record_rejection(store, repo_id, number, issue_id, protocol.rejection_job_id(issue.get("body")), error.code)
            continue
        if store.get_job(request.job_id) is not None:
            _record_rejection(store, repo_id, number, issue_id, request.job_id, "duplicate_job_id")
            continue
        if not ready or store.jobs_needing_reconciliation():
            continue
        with store.transaction():
            inserted = store.insert_job(request.job_id, repo_id, number, "accepted")
            if inserted:
                _queue_event(store, request.job_id, number, "accepted", request.job_id, None, None, ())
        if inserted:
            break


def _record_rejection(store: Store, repo_id: int, issue_number: int, synthetic_id: str,
                      job_id: str | None, reason: str) -> None:
    with store.transaction():
        if not store.insert_job(synthetic_id, repo_id, issue_number, "rejected", reason):
            return
        _queue_event(store, synthetic_id, issue_number, "rejected", job_id, None, "request_rejected", (), reason)


def _reconcile_jobs(client: GitHubClient, store: Store, config,
                    stop_event: threading.Event | None = None, ready: bool = True) -> None:
    for job in store.jobs_needing_reconciliation():
        if not job["dispatch_intent"] and (not ready or (stop_event is not None and stop_event.is_set())):
            continue
        try:
            _run_or_reconcile_job(client, store, config, job, stop_event)
        except ipc.IPCError:
            # A pre-dispatch failure leaves the claim eligible for a later poll.
            continue


def _run_or_reconcile_job(client: GitHubClient, store: Store, config, job: dict[str, Any],
                          stop_event: threading.Event | None = None) -> None:
    job_id = job["job_id"]
    if job["dispatch_intent"]:
        _reconcile_ambiguous(client, store, config, job, stop_event)
        return
    if stop_event is not None and stop_event.is_set():
        return
    # An empty thread can disappear when app-server exits. Durable proof that
    # dispatch has never begun permits replacing that unused thread.
    response = ipc.call(str(config.socket_path), "create_thread", {}, timeout=config.request_timeout)
    thread_id = _required_string(response, "thread_id")
    with store.transaction():
        store.set_thread(job_id, thread_id)
    if stop_event is not None and stop_event.is_set():
        return
    with store.transaction():
        store.set_state(job_id, "running")
        store.begin_dispatch(job_id)
        _queue_event(store, job_id, job["issue_number"], "running", job_id, thread_id, None, ())
    if stop_event is not None and stop_event.is_set():
        return
    try:
        response = ipc.call(str(config.socket_path), "dispatch", {"thread_id": thread_id},
                            timeout=config.request_timeout)
        turn_id = _required_string(response, "turn_id")
        with store.transaction():
            store.set_turn(job_id, turn_id)
    except (ipc.IPCError, OSError, ValueError):
        # A dispatch acknowledgement may have been lost. The stored intent is
        # the durable proof that redispatch is forbidden.
        pass
    current = store.get_job(job_id)
    _reconcile_ambiguous(client, store, config, current, stop_event)


def _reconcile_ambiguous(client: GitHubClient, store: Store, config, job: dict[str, Any],
                         stop_event: threading.Event | None = None) -> None:
    if not job["thread_id"]:
        _finish(store, job, "indeterminate", "evidence_unavailable", None, ())
        return
    deadline = time.monotonic() + config.reconcile_seconds
    shutdown_deadline = None
    observed_running = False
    while True:
        now = time.monotonic()
        if stop_event is not None and stop_event.is_set() and shutdown_deadline is None:
            shutdown_deadline = now + config.shutdown_seconds
        if shutdown_deadline is not None and now >= shutdown_deadline:
            return
        remaining = min(deadline, shutdown_deadline if shutdown_deadline is not None else deadline) - now
        try:
            result = ipc.call(
                str(config.socket_path), "inspect",
                {"thread_id": job["thread_id"], "turn_id": job["turn_id"]},
                timeout=min(config.request_timeout, max(0.1, remaining)),
            )
        except ipc.IPCError:
            result = {"state": "ambiguous"}
        state = result.get("state")
        turn_id = result.get("turn_id")
        if turn_id is not None:
            if not isinstance(turn_id, str) or not protocol.valid_execution_id(turn_id):
                state = "ambiguous"
            elif job["turn_id"] is not None and turn_id != job["turn_id"]:
                state = "ambiguous"
            elif job["turn_id"] is None:
                with store.transaction():
                    store.set_turn(job["job_id"], turn_id)
                job["turn_id"] = turn_id
        completed = result.get("completed") is True
        evidence = ("app_server_completed",) if completed else ()
        if job["turn_id"]:
            evidence += ("turn_id_recorded",)
        if state == "succeeded" and completed and result.get("marker_verified") is True and turn_id:
            _finish(store, job, "succeeded", None, protocol.PROBE_MARKER, evidence + ("marker_verified",))
            return
        if state == "failed" and turn_id:
            reason = result.get("reason")
            if not isinstance(reason, str) or reason not in protocol.EXECUTION_REASON_CODES:
                reason = "turn_failed"
            _finish(store, job, "failed", reason, "execution_failed", evidence)
            return
        observed_running |= state == "running"
        if time.monotonic() >= deadline or (state in {"absent", "ambiguous"} and not observed_running):
            if stop_event is not None and stop_event.is_set():
                return
            _finish(store, job, "indeterminate", "evidence_unavailable", "execution_indeterminate",
                    ("turn_id_recorded",) if job["turn_id"] else ())
            return
        delay = min(1, max(0, deadline - time.monotonic()))
        if stop_event is None or stop_event.is_set():
            time.sleep(delay)
        else:
            stop_event.wait(delay)


def _finish(store: Store, job: dict[str, Any], state: str, reason: str | None,
            result_code: str | None, evidence: tuple[str, ...]) -> None:
    current = store.get_job(job["job_id"])
    if current is None or current["state"] in {"succeeded", "failed", "rejected", "indeterminate"}:
        return
    with store.transaction():
        store.set_state(job["job_id"], state, reason=reason, result_code=result_code,
                        evidence_code=",".join(evidence) if evidence else None)
        _queue_event(store, job["job_id"], job["issue_number"], state, job["job_id"],
                     job["thread_id"], result_code, evidence, reason, job["turn_id"])


def _queue_event(store: Store, key: str, issue_number: int, state: str, job_id: str | None,
                 thread_id: str | None, result_code: str | None, evidence: tuple[str, ...],
                 reason_code: str | None = None, turn_id: str | None = None) -> None:
    event_id = str(uuid.uuid4())
    event = protocol.build_status_event(
        producer=_PRODUCER,
        timestamp=_timestamp(),
        event_id=event_id,
        job_id=job_id,
        state=state,
        thread_id=thread_id,
        result_code=result_code,
        evidence_codes=evidence,
        reason_code=reason_code,
        turn_id=turn_id,
    )
    store.enqueue(event_id, key, issue_number, protocol.serialize_status(event))


def _deliver_outbox(client: GitHubClient, store: Store, config) -> None:
    inaccessible = set()
    for event in store.pending_events():
        issue_number = event["issue_number"]
        if issue_number in inaccessible:
            continue
        expected = json.loads(event["body"])
        _require_private(client, config)
        try:
            comments = client.comments(issue_number)
            if any(_owned_envelope(comment, config.reporter_user_id) == expected
                   for comment in comments):
                store.mark_delivered(event["event_id"])
                continue
            _require_private(client, config)
            created = client.create_comment(issue_number, event["body"])
            if _owned_envelope(created, config.reporter_user_id) == expected:
                store.mark_delivered(event["event_id"])
            else:
                inaccessible.add(issue_number)
        except GitHubError as error:
            if error.status not in {404, 410, 422}:
                raise
            inaccessible.add(issue_number)


def _heartbeat(client: GitHubClient, config, ready: bool, busy: bool) -> None:
    body = json.dumps({
        "protocol": _HEARTBEAT_MARKER, "timestamp": _timestamp(), "ready": ready, "busy": busy,
    }, separators=(",", ":"), sort_keys=True)
    _require_private(client, config)
    comments = client.comments(config.heartbeat_issue)
    for comment in comments:
        envelope = _owned_envelope(comment, config.reporter_user_id)
        if envelope is not None and envelope.get("protocol") == _HEARTBEAT_MARKER:
            comment_id = comment.get("id")
            if type(comment_id) is int and comment_id > 0:
                _require_private(client, config)
                client.update_comment(comment_id, body)
                return
    _require_private(client, config)
    created = client.create_comment(config.heartbeat_issue, body)
    if _owned_envelope(created, config.reporter_user_id) != json.loads(body):
        raise StoreError("heartbeat was not authored by configured reporter")


def _owned_envelope(comment: dict[str, Any], reporter_id: int) -> dict[str, Any] | None:
    if _author_id(comment) != reporter_id:
        return None
    body = comment.get("body")
    if not isinstance(body, str) or len(body) > 4096:
        return None
    try:
        value = json.loads(body)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def _author_id(item: dict[str, Any]) -> int | None:
    author = item.get("user")
    identifier = author.get("id") if isinstance(author, dict) else None
    return identifier if type(identifier) is int else None


def _required_string(value: dict[str, Any], key: str) -> str:
    result = value.get(key)
    if not isinstance(result, str) or not protocol.valid_execution_id(result):
        raise ValueError(f"worker response omitted {key}")
    return result


def _synthetic_id(repository_id: int, issue_number: int) -> str:
    return "rejected-" + str(uuid.uuid5(uuid.NAMESPACE_URL, f"{repository_id}/{issue_number}"))


def _timestamp() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
