"""Private persistent V3 project worker with assignment-bound snapshot access."""

from __future__ import annotations

import hashlib
import json
import os
import socket
import stat
import subprocess
import tempfile
import threading
from pathlib import Path

from .adapters.app_server import AppServerError
from .adapters.app_server_v3 import (
    V3RoleSession,
    V3_OUTCOME_SCHEMA,
    load_beta5_explorer_policy,
)
from .adapters.repositories_v3 import (
    MAX_SNAPSHOT_BYTES, RepositoryError, WorkspaceSnapshot, install_transferred_snapshot, snapshot_content_digest,
)
from .adapters.runner_v3 import ConfinedSnapshotReader, restrict_worker_network
from .adapters.limits_v3 import (
    MIB, cgroup_ceilings, verify_storage_budget,
)

_MAX_REQUEST = 24 * 1024
_MAX_RESPONSE = 32 * 1024
_ALLOWED_OPERATIONS = {"thread_start", "thread_reconcile", "turn_start", "turn_reconcile", "turn_inspect", "turn_interrupt"}
_TOOL_EVIDENCE_FILE = "successful-tool-calls.json"
_MAX_TOOL_EVIDENCE_RECORDS = 4096
_MAX_TOOL_EVIDENCE_BYTES = 1024 * 1024


class ToolEvidenceJournal:
    """Private bounded receipts for successfully completed read-only tool calls."""

    _FIELDS = ("assignment_id", "workspace_id", "role", "thread_id", "turn_id", "call_id", "tool")

    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.path = self.root / _TOOL_EVIDENCE_FILE
        self._lock = threading.RLock()
        self._verify_directory()
        if self.path.exists() or self.path.is_symlink():
            self._read()

    def _verify_directory(self):
        info = self.root.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) & 0o077):
            raise AppServerError("V3 tool evidence directory is not private and worker-owned")

    def _read(self):
        self._verify_directory()
        try:
            info = self.path.lstat()
        except FileNotFoundError:
            return []
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o600 or info.st_size > _MAX_TOOL_EVIDENCE_BYTES):
            raise AppServerError("V3 tool evidence journal is unsafe")
        fd = os.open(self.path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        try:
            raw = os.read(fd, _MAX_TOOL_EVIDENCE_BYTES + 1)
        finally:
            os.close(fd)
        if len(raw) > _MAX_TOOL_EVIDENCE_BYTES:
            raise AppServerError("V3 tool evidence journal exceeds limit")
        try:
            entries = json.loads(raw)
        except (ValueError, RecursionError):
            raise AppServerError("V3 tool evidence journal is invalid") from None
        if not isinstance(entries, list) or len(entries) > _MAX_TOOL_EVIDENCE_RECORDS:
            raise AppServerError("V3 tool evidence journal is invalid")
        for entry in entries:
            if (not isinstance(entry, dict) or set(entry) != set(self._FIELDS)
                    or any(not isinstance(entry[field], str) or not entry[field] or len(entry[field]) > 128
                           for field in self._FIELDS)
                    or entry["tool"] not in {"list_files", "read_file", "search_text"}):
                raise AppServerError("V3 tool evidence journal is invalid")
        return entries

    def contains(self, assignment_id, workspace_id, role, thread_id, turn_id, call_id, tool):
        wanted = dict(zip(self._FIELDS, (assignment_id, workspace_id, role, thread_id, turn_id, call_id, tool)))
        with self._lock:
            return wanted in self._read()

    def record(self, assignment_id, workspace_id, role, thread_id, turn_id, call_id, tool):
        entry = dict(zip(self._FIELDS, (assignment_id, workspace_id, role, thread_id, turn_id, call_id, tool)))
        if (any(not isinstance(entry[field], str) or not entry[field] or len(entry[field]) > 128
                for field in self._FIELDS)
                or entry["tool"] not in {"list_files", "read_file", "search_text"}):
            raise AppServerError("invalid V3 tool evidence binding")
        with self._lock:
            entries = self._read()
            if entry in entries:
                return
            if len(entries) >= _MAX_TOOL_EVIDENCE_RECORDS:
                raise AppServerError("V3 tool evidence capacity exhausted")
            entries.append(entry)
            raw = json.dumps(entries, separators=(",", ":")).encode("utf-8")
            if len(raw) > _MAX_TOOL_EVIDENCE_BYTES:
                raise AppServerError("V3 tool evidence journal exceeds limit")
            self._verify_directory()
            fd, temporary_name = tempfile.mkstemp(prefix=f".{_TOOL_EVIDENCE_FILE}.", suffix=".tmp", dir=self.root)
            temporary = Path(temporary_name)
            os.fchmod(fd, 0o600)
            try:
                with os.fdopen(fd, "wb", closefd=True) as stream:
                    stream.write(raw)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, self.path)
                directory_fd = os.open(self.root, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            except BaseException:
                try:
                    temporary.unlink()
                except FileNotFoundError:
                    pass
                raise


class ProjectWorker:
    """Serve one pinned role and immutable snapshot per request binding."""

    def __init__(self, *, workflow_home, snapshot_root, allowed_roles, grants, authorize,
                 output_limit_bytes, evidence_root, **_):
        self.workflow_home = workflow_home.resolve(strict=True)
        self.snapshot_root = snapshot_root.resolve(strict=True)
        self.allowed_roles = dict(allowed_roles)
        self.grants = dict(grants)
        self.authorize = authorize
        self.output_limit_bytes = output_limit_bytes
        self.tool_evidence = ToolEvidenceJournal(evidence_root)
        self._lock = threading.RLock()
        self._sessions = {}

    def _load_role(self, role):
        if role != "explorer":
            raise AppServerError("beta5 requires the Explorer role")
        return load_beta5_explorer_policy(self.workflow_home / "agents" / "explorer.toml")

    @staticmethod
    def _verify_confined_reader():
        with tempfile.TemporaryDirectory(prefix="v3-reader-preflight-") as directory:
            probe = Path(directory) / "snapshot"
            probe.mkdir(mode=0o550)
            snapshot = WorkspaceSnapshot("0" * 64, probe, "0" * 40, "fixture", "read", "fixture",
                                         snapshot_content_digest(probe))
            reader = ConfinedSnapshotReader(snapshot)
            try:
                if reader.list_files().get("entries") != []:
                    raise AppServerError("confined tool reader preflight failed")
            finally:
                reader.close()

    def request(self, data: dict) -> dict:
        if data == {"version": 3, "operation": "readiness"}:
            return self.readiness()
        if not isinstance(data, dict) or set(data) != {
            "version", "assignment_id", "workspace_id", "operation", "payload",
        }:
            raise ValueError("invalid project-worker request")
        if (type(data["version"]) is not int or data["version"] != 3
                or not isinstance(data["assignment_id"], str)
                or not isinstance(data["workspace_id"], str)
                or data["operation"] not in _ALLOWED_OPERATIONS
                or not isinstance(data["payload"], dict)):
            raise ValueError("invalid project-worker request")
        if not self._operation_ready(data["operation"]):
            raise AppServerError("project operation prerequisites are unavailable")
        assignment = data["assignment_id"]
        workspace_id = data["workspace_id"]
        workspace = self._workspace(assignment, workspace_id)
        operation = data["operation"]
        payload = data["payload"]
        if operation in {"thread_start", "turn_start"} and not self._authorized(assignment, payload.get("role")):
            raise AppServerError("project grant is unavailable")
        key = (assignment, workspace_id, payload.get("role"))
        with self._lock:
            if operation == "thread_start":
                if set(payload) != {"role"} or key in self._sessions:
                    raise ValueError("invalid thread start")
                role = payload["role"]
                if self.allowed_roles.get(role) is None:
                    raise ValueError("role is not enabled")
                policy = self._load_role(role)
                if policy.definition_digest != self.allowed_roles[role]:
                    raise AppServerError("worker role digest mismatch")
                app = self._open_app(workspace)
                session = V3RoleSession(
                    app, workspace, policy, isolation_verified=True,
                    tool_evidence=self.tool_evidence,
                    evidence_binding=(assignment, workspace_id, policy.definition_digest),
                )
                dispatcher, reader = self._open_dispatcher(session, assignment, role, workspace, workspace_id)
                try:
                    thread_id = session.create(30)
                    app.register_v3_dispatcher(thread_id, dispatcher)
                except BaseException:
                    if reader is not None:
                        reader.close()
                    self._release_app(app)
                    raise
                self._sessions[key] = (session, dispatcher, thread_id, policy.definition_digest)
                if reader is not None:
                    raise AppServerError("controller must use remote tool forwarding")
                return {"thread_id": thread_id, "role_digest": policy.definition_digest}
            if operation == "thread_reconcile":
                if set(payload) != {"role"}:
                    raise ValueError("invalid thread reconcile")
                entry = self._sessions.get(key)
                if entry is None:
                    raise AppServerError("thread receipt is unavailable")
                session, _, thread_id, digest = entry
                if session.thread_id != thread_id or digest != self.allowed_roles.get(payload["role"]):
                    raise AppServerError("thread receipt does not match request")
                return {"thread_id": thread_id, "role_digest": digest,
                        "assignment_id": assignment, "workspace_id": workspace_id}
            if operation == "turn_start":
                allowed = {"role", "thread_id", "instruction", "dispatch_id", "previous_turn_id"}
                if not {"role", "thread_id", "instruction", "dispatch_id"} <= set(payload) or set(payload) - allowed:
                    raise ValueError("invalid turn start")
                session, _, thread_id, digest = self._bound_or_resume(
                    key, assignment, workspace_id, workspace, payload["thread_id"], payload["role"],
                    payload.get("previous_turn_id"),
                )
                turn_id = session.start_turn(payload["instruction"], V3_OUTCOME_SCHEMA, 30,
                                             dispatch_id=payload["dispatch_id"])
                session.last_dispatch_id = payload["dispatch_id"]
                return {"thread_id": thread_id, "turn_id": turn_id, "dispatch_id": payload["dispatch_id"],
                        "role_digest": digest}
            if operation == "turn_reconcile":
                if set(payload) != {"role", "thread_id", "dispatch_id"}:
                    raise ValueError("invalid turn reconcile")
                thread_id = payload["thread_id"]
                entry = self._sessions.get(key)
                if entry is not None and entry[2] == thread_id and (
                        getattr(entry[0], "last_dispatch_id", None) == payload["dispatch_id"]):
                    turn_id = entry[0].turn_id
                else:
                    turn_id = self._find_dispatch(workspace, thread_id, payload["dispatch_id"])
                if turn_id is None:
                    raise AppServerError("turn receipt is unavailable")
                return {"thread_id": thread_id, "turn_id": turn_id,
                        "dispatch_id": payload["dispatch_id"], "role_digest": self.allowed_roles[payload["role"]]}
            if operation == "turn_inspect":
                if set(payload) != {"role", "thread_id", "turn_id"}:
                    raise ValueError("invalid turn inspect")
                session, _, thread_id, digest = self._bound_or_resume(
                    key, assignment, workspace_id, workspace, payload["thread_id"], payload["role"],
                    payload["turn_id"],
                )
                if payload["turn_id"] != session.turn_id:
                    raise ValueError("turn binding mismatch")
                state = session.inspect_turn(30)
                result = {"thread_id": thread_id, "turn_id": session.turn_id,
                          "role_digest": digest, "state": state}
                if state == "completed":
                    try:
                        result["outcome"] = session.read_result(30)
                        if len(json.dumps(result["outcome"], ensure_ascii=False).encode()) > self.output_limit_bytes:
                            raise AppServerError("V3 result exceeds configured output budget")
                    except (AppServerError, ValueError, TypeError):
                        result["state"] = "failed"
                return result
            if operation == "turn_interrupt":
                if set(payload) != {"role", "thread_id", "turn_id"}:
                    raise ValueError("invalid interrupt")
                session, _, thread_id, digest = self._bound_or_resume(
                    key, assignment, workspace_id, workspace, payload["thread_id"], payload["role"],
                    payload["turn_id"],
                )
                result = session.interrupt(payload["turn_id"], 30)
                return {"thread_id": thread_id, "turn_id": payload["turn_id"],
                        "role_digest": digest, "interrupted": result}
        raise ValueError("unsupported operation")

    def _authorized(self, assignment, role):
        return self.authorize is None or self.authorize(assignment, role)

    def _find_dispatch(self, workspace, thread_id, dispatch_id):
        app = self._open_app(workspace)
        try:
            app._ensure_started(10)
            response = app.request("thread/read", {"threadId": thread_id, "includeTurns": True}, 10)
            thread = response.get("thread")
            if not isinstance(thread, dict) or thread.get("id") != thread_id:
                return None
            matches = [
                turn.get("id") for turn in thread.get("turns", ())
                if isinstance(turn, dict) and any(
                    isinstance(item, dict) and item.get("type") == "userMessage"
                    and item.get("clientId") == dispatch_id for item in turn.get("items", ())
                )
            ]
            return matches[0] if len(matches) == 1 and isinstance(matches[0], str) else None
        finally:
            self._release_app(app)

    def _bound(self, key, thread_id):
        entry = self._sessions.get(key)
        if entry is None or entry[2] != thread_id:
            raise ValueError("unknown thread binding")
        return entry[0], entry[1], entry[2], entry[3]

    def _bound_or_resume(self, key, assignment_id, workspace_id, workspace, thread_id,
                         role, turn_id=None):
        entry = self._sessions.get(key)
        if entry is not None:
            if entry[2] != thread_id:
                raise ValueError("thread binding mismatch")
            return entry[0], entry[1], entry[2], entry[3]
        if self.allowed_roles.get(role) is None:
            raise ValueError("role is not enabled")
        if turn_id is None:
            raise AppServerError("unknown turn after worker restart")
        policy = self._load_role(role)
        if policy.definition_digest != self.allowed_roles[role]:
            raise AppServerError("worker role digest mismatch")
        app = self._open_app(workspace)
        app._ensure_started(30)
        session = V3RoleSession(
            app, workspace, policy, isolation_verified=True,
            tool_evidence=self.tool_evidence,
            evidence_binding=(assignment_id, workspace_id, policy.definition_digest),
        )
        dispatcher, reader = self._open_dispatcher(session, assignment_id, role, workspace, workspace_id)
        try:
            persisted_digest = self.endpoint.ledger.session_role_digest(assignment_id, thread_id)
            session.resume(thread_id, turn_id, persisted_digest, 30,
                           output_schema=V3_OUTCOME_SCHEMA)
        except BaseException:
            if reader is not None:
                reader.close()
            self._release_app(app)
            raise
        app.register_v3_dispatcher(thread_id, dispatcher)
        self._sessions[key] = (session, dispatcher, thread_id, policy.definition_digest)
        if reader is not None:
            raise AppServerError("controller must use remote tool forwarding")
        return session, dispatcher, thread_id, policy.definition_digest

    def _expected_workspace(self, assignment_id):
        grant = self.grants.get(assignment_id)
        if grant is None:
            raise ValueError("assignment grant is unavailable")
        repository_id, revision = grant
        expected = hashlib.sha256(
            f"{assignment_id}\0{repository_id}\0{revision}".encode("utf-8"),
        ).hexdigest()
        return repository_id, revision, expected

class TypedToolWorker:
    """Worker-side execution for the credential-free, read-only service."""

    def __init__(self, snapshot_root):
        self.snapshot_root = snapshot_root
        self.snapshot = None
        self.reader = None

    def close(self):
        if self.reader is not None:
            self.reader.close()
            self.reader = None
        self.snapshot = None

    def accept_snapshot(self, assignment_id, metadata, stream):
        if metadata["role"] != "explorer":
            raise ValueError("worker only supports read-only Explorer assignments")
        expected = hashlib.sha256(
            f"{assignment_id}\0{metadata['repository_id']}\0{metadata['revision']}".encode("utf-8"),
        ).hexdigest()
        if expected != metadata["workspace_id"]:
            raise ValueError("worker snapshot binding mismatch")
        verify_storage_budget(self.snapshot_root.parent, 4096 * MIB, reserve=MAX_SNAPSHOT_BYTES + 2 * MIB)
        snapshot = install_transferred_snapshot(
            stream, self.snapshot_root, assignment_id=assignment_id,
            repository_id=metadata["repository_id"], revision=metadata["revision"],
            content_sha256=metadata["content_sha256"],
        )
        if self.snapshot == snapshot and self.reader is not None:
            return
        self.close()
        self.reader = ConfinedSnapshotReader(snapshot)
        self.snapshot = snapshot

    def invoke(self, assignment_id, request):
        fields = {"workspace_id", "thread_id", "turn_id", "call_id", "tool", "arguments"}
        if (set(request) != fields or self.snapshot is None or self.reader is None
                or self.snapshot.assignment_id != assignment_id
                or self.snapshot.workspace_id != request["workspace_id"]):
            raise ValueError("worker tool assignment binding mismatch")
        from .adapters.ipc_v3 import _valid_worker_id

        if any(not _valid_worker_id(request[key]) for key in ("thread_id", "turn_id", "call_id")):
            raise ValueError("invalid native tool identifiers")
        handlers = {
            "list_files": self.reader.list_files,
            "read_file": self.reader.read_file,
            "search_text": self.reader.search_text,
        }
        tool = request["tool"]
        if not isinstance(tool, str) or tool not in handlers or not isinstance(request["arguments"], dict):
            raise ValueError("unsupported worker tool request")
        result = handlers[tool](**request["arguments"])
        if result.get("snapshot_id") != self.snapshot.workspace_id:
            raise ValueError("tool result snapshot binding mismatch")
        return {
            "assignment_id": assignment_id, "workspace_id": self.snapshot.workspace_id,
            "thread_id": request["thread_id"], "turn_id": request["turn_id"], "call_id": request["call_id"],
            "tool": tool, "result": result,
        }


def run_tool_worker(*, socket_path, worker_id, controller_uid, state_dir, stop):
    """Reconnect local IPC without replacing the private worker journal."""
    from uuid import uuid4

    from .adapters.ipc_v3 import V3IPCError, serve_worker_connection
    from .adapters.store import StoreError
    from .adapters.store_v3 import WorkerOperationStore

    if controller_uid <= 0 or os.geteuid() in (0, controller_uid):
        raise RuntimeError("worker and controller identities must be distinct and unprivileged")
    if _worker_isolation() is not True:
        raise RuntimeError("worker network and privilege isolation is unverified")
    restrict_worker_network()
    ProjectWorker._verify_confined_reader()
    limits = cgroup_ceilings()
    if limits["memory_limit_bytes"] > 6 * 1024 * MIB:
        raise RuntimeError("worker cgroup memory exceeds the beta5 limit")
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    metadata = state_dir.lstat()
    if (not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.geteuid()
            or metadata.st_mode & 0o077):
        raise RuntimeError("worker state directory is not private")
    worker = TypedToolWorker(state_dir / "snapshots")
    incarnation_id = uuid4().hex
    try:
        with WorkerOperationStore(state_dir) as journal:
            while not stop.is_set():
                try:
                    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
                        connection.settimeout(30)
                        connection.connect(str(socket_path))
                        with connection.makefile("rb") as reader:
                            serve_worker_connection(
                                connection, reader, worker_id=worker_id, incarnation_id=incarnation_id,
                                journal=journal, readiness={"ready": True, **limits},
                                invoke=worker.invoke, controller_uid=controller_uid,
                                accept_snapshot=worker.accept_snapshot,
                            )
                except (OSError, V3IPCError, RepositoryError, StoreError, ValueError):
                    stop.wait(1)
    finally:
        worker.close()


def _worker_isolation():
    """Verify the runtime supplied a credential-free, network-isolated worker."""
    status = Path("/proc/self/status").read_text(encoding="ascii").splitlines()
    fields = dict(line.split(":", 1) for line in status)
    interfaces = {path.name for path in Path("/sys/class/net").iterdir()}
    forbidden = {"GITHUB_TOKEN", "GITHUB_TOKEN_FILE", "OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_HOME"}
    return (
        fields.get("CapEff", "").strip() == "0000000000000000"
        and fields.get("CapBnd", "").strip() == "0000000000000000"
        and fields.get("NoNewPrivs", "").strip() == "1"
        and interfaces == {"lo"}
        and not forbidden.intersection(os.environ)
    )


class ControllerProjectRuntime(ProjectWorker):
    """Controller-owned provider sessions and worker-only assignment tools."""

    def __init__(self, *, app, endpoint, fetcher, **settings):
        super().__init__(**settings)
        self.app = app
        self.endpoint = endpoint
        self.fetcher = fetcher
        self._transferred = set()

    @staticmethod
    def _worker_ready(evidence):
        return (
            evidence.get("ready") is True
            and type(evidence.get("memory_limit_bytes")) is int
            and 0 < evidence["memory_limit_bytes"] <= 6 * 1024 * MIB
            and all(type(evidence.get(key)) is int and evidence[key] > 0
                    for key in ("process_limit", "cpu_quota_millis"))
        )

    def readiness_components(self):
        try:
            channel = self.endpoint.connected_worker()
            worker_ready = channel is not None and self._worker_ready(channel.readiness)
        except (OSError, RuntimeError, ValueError):
            worker_ready = False
        try:
            inference_ready = self.app.ready(10)
        except (OSError, RuntimeError, ValueError):
            inference_ready = False
        return worker_ready, inference_ready

    def readiness(self, _config=None):
        worker, inference = self.readiness_components()
        return {"ready": worker and inference}

    def _operation_ready(self, operation):
        if operation in {"thread_reconcile", "turn_reconcile", "turn_inspect", "turn_interrupt"}:
            return self.app.ready(10)
        return self.readiness()["ready"] is True

    def prepare_execution(self, assignment_id, workspace_id, role):
        if role != "explorer" or not self._authorized(assignment_id, role):
            raise AppServerError("project grant is unavailable")
        self._prepare_worker_snapshot(assignment_id, workspace_id, role)

    def request(self, assignment_id, workspace_id, operation, payload):
        role = payload.get("role")
        if operation in {"thread_start", "turn_start"}:
            self.prepare_execution(assignment_id, workspace_id, role)
        elif (operation == "turn_inspect" and self._authorized(assignment_id, role)
              and self.endpoint.connected_worker() is not None):
            self.prepare_execution(assignment_id, workspace_id, role)
        reply = super().request({
            "version": 3, "assignment_id": assignment_id, "workspace_id": workspace_id,
            "operation": operation, "payload": payload,
        })
        if operation == "turn_inspect" and reply.get("state") == "completed":
            outcome = reply.get("outcome")
            if outcome is not None and outcome.get("kind") == "result":
                if not self._verify_result_evidence(assignment_id, workspace_id, reply):
                    return {key: ("failed" if key == "state" else value)
                            for key, value in reply.items() if key != "outcome"}
        return reply

    def _verify_result_evidence(self, assignment_id, workspace_id, reply):
        evidence = reply["outcome"].get("evidence", [])
        receipts = list(self.endpoint.ledger.worker_tool_receipts(
            assignment_id, workspace_id, reply["thread_id"], reply["turn_id"],
        ))
        return bool(evidence) and all(self._citation_supported(item, receipts) for item in evidence)

    @staticmethod
    def _citation_supported(item, receipts):
        path = item["path"]
        start, end = item.get("start_line"), item.get("end_line", item.get("start_line"))
        pages = {}
        for receipt in receipts:
            result = receipt.get("result")
            if not isinstance(result, dict):
                continue
            if receipt.get("tool") == "read_file" and result.get("path") == path:
                if start is None:
                    return True
                offset, content = result.get("offset"), result.get("content")
                if type(offset) is int and offset >= 0 and isinstance(content, str) and content:
                    previous, previous_truncated = pages.get(offset, ("", True))
                    truncated = bool(result.get("truncated"))
                    if (len(content.encode("utf-8")), not truncated) > (
                            len(previous.encode("utf-8")), not previous_truncated):
                        pages[offset] = (content, truncated)
            if receipt.get("tool") == "search_text" and (start is None or start == end):
                if any(match.get("path") == path and (start is None or match.get("line") == start)
                       for match in result.get("matches", ()) if isinstance(match, dict)):
                    return True
        offset, parts, truncated = 0, [], True
        while offset in pages:
            content, truncated = pages[offset]
            parts.append(content)
            offset += len(content.encode("utf-8"))
            if not truncated:
                break
        if start is not None and parts:
            text = "".join(parts)
            if truncated and not text.endswith(("\n", "\r")):
                return end < len(text.splitlines())
            return end <= len(text.splitlines())
        return False

    def _prepare_worker_snapshot(self, assignment_id, workspace_id, role):
        repository_id, revision, expected = self._expected_workspace(assignment_id)
        if expected != workspace_id:
            raise AppServerError("invalid controller snapshot binding")
        channel = self.endpoint.connected_worker()
        if channel is None:
            raise AppServerError("assigned worker is unavailable")
        key = (channel.worker_id, channel.incarnation_id, assignment_id, workspace_id)
        if key in self._transferred:
            return
        path = self.snapshot_root / workspace_id
        marker = path.with_name(workspace_id + ".commit")
        if not path.exists() and not path.is_symlink() and not marker.exists() and not marker.is_symlink():
            recovered = self.fetcher.prepare(assignment_id, repository_id, revision)
            if (recovered.workspace_id != workspace_id or recovered.path != path
                    or recovered.commit != revision or recovered.assignment_id != assignment_id):
                raise AppServerError("reconstructed snapshot has a different identity")
        if (marker.is_symlink() or not marker.is_file() or marker.read_text(encoding="ascii") != revision
                or not self._authorized(assignment_id, role)):
            raise AppServerError("controller snapshot commit or authority is unverified")
        snapshot = WorkspaceSnapshot(workspace_id, path, revision, repository_id, "read", assignment_id,
                                     snapshot_content_digest(path))
        self.endpoint.transfer_snapshot(snapshot, role=role, worker_ready=self._worker_ready)
        self._transferred = {key}

    def _workspace(self, assignment_id, workspace_id):
        assignment = self.endpoint.ledger.assignment_record(assignment_id)
        if assignment is None or assignment["workspace_id"] != workspace_id:
            raise AppServerError("assignment workspace identity mismatch")
        repository_id, revision = assignment["repository_id"], assignment["starting_commit"]
        expected = hashlib.sha256(f"{assignment_id}\0{repository_id}\0{revision}".encode()).hexdigest()
        if expected != workspace_id:
            raise AppServerError("durable assignment workspace identity mismatch")
        return self.app.workspace

    def _open_app(self, workspace):
        if workspace != self.app.workspace:
            raise AppServerError("controller inference directory mismatch")
        return self.app

    def _open_dispatcher(self, session, assignment, role, workspace, workspace_id):
        from .adapters.app_server_v3 import V3WorkerToolDispatcher

        def forward(assignment_id, operation_id, payload):
            return self.endpoint.forward_tool(
                assignment_id, operation_id, payload, worker_ready=self._worker_ready,
            )

        dispatcher = V3WorkerToolDispatcher(session, forward, authorize=lambda: self._authorized(assignment, role))
        return dispatcher, None

    def _release_app(self, app):
        # The controller supervisor owns this shared process.
        pass
