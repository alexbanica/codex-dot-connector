"""Private persistent V3 project worker with assignment-bound snapshot access."""

from __future__ import annotations

import hashlib
import json
import os
import signal
import socket
import socketserver
import stat
import subprocess
import tempfile
import threading
from pathlib import Path

from .adapters.app_server import AppServerError
from .adapters.app_server_v3 import (
    V3AppServer,
    V3DynamicToolDispatcher,
    V3RoleSession,
    V3_OUTCOME_SCHEMA,
    load_beta5_explorer_policy,
    load_role_policy,
)
from .adapters.repositories_v3 import WorkspaceSnapshot, install_transferred_snapshot, snapshot_content_digest
from .adapters.runner_v3 import ConfinedSnapshotReader, SnapshotReader, restrict_worker_network
from .adapters.limits_v3 import (
    INFERENCE_CPU_MILLIS, INFERENCE_MEMORY_MIB, INFERENCE_PROCESSES, MIB, cgroup_ceilings,
)
from .adapters.workflow_v3 import verify_inventory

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

    def __init__(
        self,
        *,
        workflow_home: Path,
        snapshot_root: Path,
        codex_executable: str = "codex",
        profile_digest: str,
        runtime_version: str = "codex-cli 0.180.0",
        codex_home: Path | None = None,
        allowed_roles: dict[str, str] | None = None,
        grants: dict[str, tuple[str, str]] | None = None,
        authorize=None,
        runtime_limit_seconds: int = 3600,
        output_limit_bytes: int = 1048576,
        workflow_revision: str | None = None,
        evidence_root: Path | None = None,
        require_transferred_snapshots: bool = False,
    ):
        self.workflow_home = workflow_home.resolve(strict=True)
        self.snapshot_root = snapshot_root.resolve(strict=True)
        self.require_transferred_snapshots = require_transferred_snapshots
        self.tool_evidence = ToolEvidenceJournal(evidence_root or Path(os.environ.get(
            "CODEX_DOT_V3_EVIDENCE_ROOT", "/var/lib/connector-v3-evidence",
        )))
        self.codex_executable = codex_executable
        self.codex_home = (codex_home or Path(os.environ.get("CODEX_HOME", "/var/lib/codex"))).resolve()
        self.profile_digest = profile_digest
        self.runtime_version = runtime_version
        self.allowed_roles = dict(allowed_roles or {})
        self.grants = dict(grants or {})
        self.authorize = authorize
        self.runtime_limit_seconds = runtime_limit_seconds
        self.output_limit_bytes = output_limit_bytes
        self.workflow_revision = workflow_revision
        self.inference_socket_path = Path(os.environ.get(
            "CODEX_DOT_V3_INFERENCE_SOCKET", "/run/codex-dot-inference/app-server.sock",
        ))
        self._lock = threading.RLock()
        self._sessions = {}
        self._readers = {}
        self._verified_runtime = None
        self._timers = {}

    def _load_role(self, role):
        role_file = self.workflow_home / "agents" / f"{role}.toml"
        if self.require_transferred_snapshots:
            if role != "explorer":
                raise AppServerError("beta5 requires the Explorer role")
            return load_beta5_explorer_policy(role_file)
        return load_role_policy(role_file, role)

    def _tool_reader(self, assignment_id, workspace, workspace_id):
        if not self.require_transferred_snapshots:
            return SnapshotReader(workspace, workspace_id)
        repository_id, revision, _ = self._expected_workspace(assignment_id)
        marker = workspace.with_name(workspace.name + ".content")
        snapshot = WorkspaceSnapshot(workspace_id, workspace, revision, repository_id, "read", assignment_id,
                                     marker.read_text(encoding="ascii"))
        return ConfinedSnapshotReader(snapshot)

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

    def readiness(self) -> dict:
        isolation = self._read_isolation_profile()
        if isolation is None:
            return {"ready": False, "reason": "isolation_profile_unverified"}
        try:
            actual = subprocess.run(
                [self.codex_executable, "--version"], check=True, capture_output=True,
                text=True, timeout=5, env=self._environment(),
            ).stdout.strip()
            digest = verify_inventory(self.workflow_home / "skills", self.workflow_home / "agents")
            source_marker = self.workflow_home / "workflow-revision"
            if (self.workflow_revision is not None
                    and (source_marker.is_symlink() or source_marker.read_text(encoding="ascii").strip()
                         != self.workflow_revision)):
                return {"ready": False, "reason": "workflow_revision_unverified"}
            role_digests = {
                role: self._load_role(role).definition_digest
                for role in sorted(self.allowed_roles)
            }
            socket_info = self.inference_socket_path.stat()
            runtime = (socket_info.st_dev, socket_info.st_ino, socket_info.st_ctime_ns, digest)
            if runtime != self._verified_runtime:
                if self.require_transferred_snapshots:
                    self._verify_confined_reader()
                with tempfile.TemporaryDirectory(prefix="v3-inference-check-") as directory:
                    probe = V3AppServer(
                        Path(directory), self.codex_executable,
                        proxy_socket_path=self.inference_socket_path,
                    )
                    try:
                        probe._ensure_started(10)
                        if not role_digests:
                            raise AppServerError("no pinned V3 role is enabled")
                        role = sorted(role_digests)[0]
                        policy = self._load_role(role)
                        session = V3RoleSession(probe, Path(directory), policy, isolation_verified=True)
                        session._verify_runtime_controls(10)
                    finally:
                        probe.shutdown()
                self._verified_runtime = runtime
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            return {"ready": False, "reason": "runtime_or_workflow_unavailable"}
        if actual != self.runtime_version or digest != self.profile_digest:
            return {"ready": False, "reason": "runtime_or_workflow_pin_mismatch"}
        return {
            "ready": True,
            "runtime_version": actual,
            "workflow_digest": digest,
            "workflow_revision": self.workflow_revision,
            "runtime_limit_seconds": self.runtime_limit_seconds,
            "output_limit_bytes": self.output_limit_bytes,
            "isolation_profile": "v3-read-only-v1",
            "capabilities": ["typed_file_list", "typed_file_read", "typed_text_search"],
            "roles": role_digests,
            "isolation_evidence": isolation,
        }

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
        if self.readiness()["ready"] is not True:
            raise AppServerError("project worker is not ready")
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
                app = V3AppServer(workspace, self.codex_executable, proxy_socket_path=self.inference_socket_path)
                session = V3RoleSession(
                    app, workspace, policy, isolation_verified=True,
                    tool_evidence=self.tool_evidence,
                    evidence_binding=(assignment, workspace_id, policy.definition_digest),
                )
                reader = self._tool_reader(assignment, workspace, workspace_id)
                dispatcher = V3DynamicToolDispatcher(
                    session, reader, authorize=lambda: self._authorized(assignment, role),
                )
                try:
                    thread_id = session.create(30)
                    app.register_v3_dispatcher(thread_id, dispatcher)
                except BaseException:
                    reader.close()
                    app.shutdown()
                    raise
                self._sessions[key] = (session, dispatcher, thread_id, policy.definition_digest)
                self._readers[key] = reader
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
                if key in self._timers:
                    self._timers.pop(key).cancel()
                timer = threading.Timer(self.runtime_limit_seconds, session.server.shutdown)
                timer.daemon = True
                self._timers[key] = timer
                timer.start()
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
                if state in {"completed", "failed", "interrupted"} and key in self._timers:
                    self._timers.pop(key).cancel()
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
                session, _, thread_id, digest = self._bound(key, payload["thread_id"])
                result = session.interrupt(payload["turn_id"], 30)
                return {"thread_id": thread_id, "turn_id": payload["turn_id"],
                        "role_digest": digest, "interrupted": result}
        raise ValueError("unsupported operation")

    def _authorized(self, assignment, role):
        return self.authorize is None or self.authorize(assignment, role)

    def _find_dispatch(self, workspace, thread_id, dispatch_id):
        app = V3AppServer(workspace, self.codex_executable, proxy_socket_path=self.inference_socket_path)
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
            app.shutdown()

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
        app = V3AppServer(
            workspace, self.codex_executable,
            proxy_socket_path=self.inference_socket_path,
        )
        app._ensure_started(30)
        session = V3RoleSession(
            app, workspace, policy, isolation_verified=True,
            tool_evidence=self.tool_evidence,
            evidence_binding=(assignment_id, workspace_id, policy.definition_digest),
        )
        reader = self._tool_reader(assignment_id, workspace, workspace_id)
        try:
            session.resume(thread_id, turn_id, policy.definition_digest, 30,
                           output_schema=V3_OUTCOME_SCHEMA)
        except BaseException:
            reader.close()
            app.shutdown()
            raise
        dispatcher = V3DynamicToolDispatcher(
            session, reader, authorize=lambda: self._authorized(assignment_id, role),
        )
        app.register_v3_dispatcher(thread_id, dispatcher)
        self._sessions[key] = (session, dispatcher, thread_id, policy.definition_digest)
        self._readers[key] = reader
        return session, dispatcher, thread_id, policy.definition_digest

    def accept_snapshot(self, assignment_id, metadata, stream):
        repository_id, revision, expected = self._expected_workspace(assignment_id)
        role = metadata["role"]
        if (metadata["workspace_id"] != expected or metadata["repository_id"] != repository_id
                or metadata["revision"] != revision or not isinstance(role, str)
                or role not in self.allowed_roles or not self._authorized(assignment_id, role)):
            raise ValueError("snapshot transfer authority or identity mismatch")
        return install_transferred_snapshot(stream, self.snapshot_root, assignment_id=assignment_id,
                                            repository_id=repository_id, revision=revision,
                                            content_sha256=metadata["content_sha256"])

    def _expected_workspace(self, assignment_id):
        grant = self.grants.get(assignment_id)
        if grant is None:
            raise ValueError("assignment grant is unavailable")
        repository_id, revision = grant
        expected = hashlib.sha256(
            f"{assignment_id}\0{repository_id}\0{revision}".encode("utf-8"),
        ).hexdigest()
        return repository_id, revision, expected

    def _workspace(self, assignment_id: str, workspace_id: str) -> Path:
        _, revision, expected = self._expected_workspace(assignment_id)
        if workspace_id != expected:
            raise ValueError("snapshot binding mismatch")
        path = self.snapshot_root / expected
        if path.is_symlink() or not path.is_dir():
            raise ValueError("snapshot is unavailable")
        marker = path.with_name(path.name + ".commit")
        if marker.is_symlink() or not marker.is_file() or marker.read_text(encoding="ascii") != revision:
            raise ValueError("snapshot commit marker unavailable")
        if (path / ".git").exists() or any(item.is_symlink() for item in path.rglob("*")):
            raise ValueError("snapshot contains unsafe entries")
        if any(item.stat().st_mode & 0o222 for item in (path, *path.rglob("*"))):
            raise ValueError("snapshot is writable")
        if self.require_transferred_snapshots:
            content_marker = path.with_name(path.name + ".content")
            if (content_marker.is_symlink() or not content_marker.is_file()
                    or content_marker.read_text(encoding="ascii") != snapshot_content_digest(path)):
                raise ValueError("snapshot content marker mismatch")
        return path.resolve(strict=True)

    def _read_isolation_profile(self) -> dict | None:
        try:
            status = Path("/proc/self/status").read_text()
            cap_eff = next(line.split()[1] for line in status.splitlines() if line.startswith("CapEff:"))
            no_new_privs = next(line.split()[1] for line in status.splitlines() if line.startswith("NoNewPrivs:"))
            routes = Path("/proc/net/route").read_text().splitlines()[1:]
            external_routes = [line for line in routes if line.split()[0] != "lo"]
            interfaces = {path.name for path in Path("/sys/class/net").iterdir()}
            socket_stat = self.inference_socket_path.lstat()
            mounts = Path("/proc/self/mountinfo").read_text()
            resources = cgroup_ceilings()
        except (OSError, StopIteration, IndexError, ValueError):
            return None
        if (cap_eff != "0000000000000000" or no_new_privs != "1"
                or external_routes or interfaces != {"lo"} or not stat.S_ISSOCK(socket_stat.st_mode)):
            return None
        read_only_roots = {}
        for target in ("/", str(self.workflow_home), str(self.snapshot_root),
                       str(self.inference_socket_path.parent)):
            line = next((entry for entry in mounts.splitlines()
                         if len(entry.split()) > 5 and entry.split()[4] == target), None)
            if line is None or "ro" not in line.split()[5].split(","):
                return None
            read_only_roots[target] = "ro"
        forbidden_credentials = {"GITHUB_TOKEN", "OPENAI_API_KEY", "CODEX_API_KEY",
                                 "FORGEJO_REGISTRY_TOKEN", "GITHUB_TOKEN_FILE"}
        if forbidden_credentials.intersection(os.environ):
            return None
        return {
            "no_new_privileges": True,
            "effective_capabilities": cap_eff,
            "network_routes": "loopback_only",
            "read_only_mounts": read_only_roots,
            "inference_socket": str(self.inference_socket_path),
            "app_server_turn_policy": "read-only sandbox verified on thread and every turn",
            **resources,
        }

    def _environment(self):
        return {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "HOME": os.environ.get("HOME", "/tmp"),
        }


def _peer_uid(connection: socket.socket) -> int:
    if not hasattr(socket, "SO_PEERCRED"):
        raise OSError("Unix peer credentials are unavailable")
    raw = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
    if len(raw) != 12:
        raise OSError("Unix peer credentials are invalid")
    return int.from_bytes(raw[4:8], os.sys.byteorder, signed=True)


class _Server(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True
    request_queue_size = 8
    block_on_close = False


def serve(socket_path: Path, worker: ProjectWorker, stop: threading.Event,
          controller_uid: int = 12001) -> None:
    socket_path.parent.mkdir(parents=True, mode=0o2770, exist_ok=True)
    if socket_path.exists() or socket_path.is_symlink():
        raise RuntimeError("V3 worker socket already exists")
    owner = worker

    class Handler(socketserver.StreamRequestHandler):
        timeout = 5

        def handle(self):
            if _peer_uid(self.connection) != controller_uid:
                self._reply({"ok": False, "error": "unauthorized_peer"})
                return
            raw = self.rfile.readline(_MAX_REQUEST + 1)
            if len(raw) > _MAX_REQUEST or not raw.endswith(b"\n"):
                self._reply({"ok": False, "error": "invalid_request"})
                return
            try:
                request = json.loads(raw)
                result = owner.request(request)
            except (ValueError, KeyError, TypeError, AppServerError, OSError):
                self._reply({"ok": False, "error": "operation_failed"})
                return
            self._reply({"ok": True, "result": result})

        def _reply(self, response):
            encoded = json.dumps(response, separators=(",", ":"), ensure_ascii=True).encode("ascii")
            if len(encoded) > _MAX_RESPONSE:
                encoded = b'{"ok":false,"error":"response_too_large"}'
            self.wfile.write(encoded + b"\n")

    server = _Server(str(socket_path), Handler)
    os.chmod(socket_path, 0o660)
    server.timeout = 0.5
    try:
        while not stop.is_set():
            server.handle_request()
    finally:
        server.server_close()
        socket_path.unlink(missing_ok=True)
        for timer in worker._timers.values():
            timer.cancel()
        for reader in worker._readers.values():
            reader.close()
        for session, _, _, _ in worker._sessions.values():
            session.server.shutdown()


def main() -> None:
    workflow = Path(os.environ["CODEX_DOT_V3_WORKFLOW_ROOT"])
    snapshots = Path(os.environ["CODEX_DOT_V3_SNAPSHOT_ROOT"])
    path = Path(os.environ["CODEX_DOT_V3_WORKER_SOCKET"])
    digest = os.environ["CODEX_DOT_V3_WORKFLOW_DIGEST"]
    from .config import load_controller_config
    config_path = Path(os.environ.get("CONNECTOR_CONFIG", "/etc/connector/config.toml"))
    config = load_controller_config(config_path)
    if not config.v3.enabled:
        raise RuntimeError("V3 worker configuration is disabled")
    roles = {profile.role: profile.definition_sha256 for profile in config.v3.role_profiles}
    grants = {grant.assignment_id: (grant.repository_id, grant.starting_commit)
              for grant in config.v3.grants}
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    if digest != config.v3.workflow_bundle_sha256:
        raise RuntimeError("workflow digest environment differs from validated config")
    def authorize(assignment, role):
        try:
            current = load_controller_config(config_path).v3
            return (current.enabled and assignment in config.v3.grant_map
                    and current.grant_map.get(assignment) == config.v3.grant_map[assignment]
                    and role in config.v3.grant_map[assignment].permitted_roles
                    and role in roles and current.role_profile_map.get(role) == config.v3.role_profile_map[role])
        except (OSError, ValueError):
            return False

    serve(path, ProjectWorker(workflow_home=workflow, snapshot_root=snapshots,
                              profile_digest=digest, allowed_roles=roles, grants=grants,
                              authorize=authorize, runtime_limit_seconds=config.v3.runtime_limit_seconds,
                              output_limit_bytes=config.v3.output_limit_bytes,
                              workflow_revision=config.v3.workflow_revision), stop)


if __name__ == "__main__":
    main()


class ProjectWorkerClient:
    """Bounded controller client for the private V3 worker socket."""

    def __init__(self, socket_path: Path, timeout: float = 10, *, expected_peer_uid: int = 12004):
        self.socket_path = Path(socket_path)
        self.timeout = timeout
        self.expected_peer_uid = expected_peer_uid

    def readiness(self, config) -> dict:
        response = self._exchange({"version": 3, "operation": "readiness"})
        result = response.get("result")
        if not isinstance(result, dict) or result.get("ready") is not True:
            return {"ready": False}
        required = {
            "ready": True,
            "runtime_version": "codex-cli 0.180.0",
            "workflow_digest": config.workflow_bundle_sha256,
            "workflow_revision": config.workflow_revision,
            "runtime_limit_seconds": config.runtime_limit_seconds,
            "output_limit_bytes": config.output_limit_bytes,
            "isolation_profile": "v3-read-only-v1",
            "capabilities": ["typed_file_list", "typed_file_read", "typed_text_search"],
        }
        if any(result.get(key) != value for key, value in required.items()):
            return {"ready": False}
        roles = result.get("roles")
        expected_roles = {role.role: role.definition_sha256 for role in config.role_profiles}
        evidence = result.get("isolation_evidence")
        if roles != expected_roles or not isinstance(evidence, dict):
            return {"ready": False}
        ceilings = {
            "memory_limit_bytes": min(config.memory_limit_mb - INFERENCE_MEMORY_MIB, 512) * MIB,
            "process_limit": config.process_limit - INFERENCE_PROCESSES,
            "cpu_quota_millis": config.cpu_quota_millis - INFERENCE_CPU_MILLIS,
        }
        if any(type(evidence.get(name)) is not int or not 1 <= evidence[name] <= limit
               for name, limit in ceilings.items()):
            return {"ready": False}
        return result

    def request(self, assignment_id: str, workspace_id: str, operation: str, payload: dict) -> dict:
        request = {
            "version": 3,
            "assignment_id": assignment_id,
            "workspace_id": workspace_id,
            "operation": operation,
            "payload": payload,
        }
        response = self._exchange(request)
        result = response.get("result")
        if not isinstance(result, dict):
            raise AppServerError("V3 worker returned an invalid response")
        return result

    def _exchange(self, request: dict) -> dict:
        import socket
        import re
        body = json.dumps(request, separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n"
        if len(body) > _MAX_REQUEST:
            raise AppServerError("V3 worker request exceeds limit")
        if request.get("operation") != "readiness":
            if (not re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
                                 request.get("assignment_id", ""))
                    or not re.fullmatch(r"[0-9a-f]{64}", request.get("workspace_id", ""))):
                raise AppServerError("invalid V3 worker request binding")
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(self.timeout)
        try:
            connection.connect(str(self.socket_path))
            if not hasattr(socket, "SO_PEERCRED"):
                raise AppServerError("worker peer authentication is unavailable")
            import struct
            credentials = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
            _, peer_uid, _ = struct.unpack("3i", credentials)
            if peer_uid != self.expected_peer_uid:
                raise AppServerError("worker peer identity mismatch")
            connection.sendall(body)
            with connection.makefile("rb") as stream:
                raw = stream.readline(_MAX_RESPONSE + 1)
        except OSError as error:
            raise AppServerError("V3 worker is unavailable") from error
        finally:
            connection.close()
        if len(raw) > _MAX_RESPONSE or not raw.endswith(b"\n"):
            raise AppServerError("invalid V3 worker response")
        try:
            response = json.loads(raw)
        except (ValueError, RecursionError):
            raise AppServerError("invalid V3 worker response") from None
        if not isinstance(response, dict) or response.get("ok") is not True:
            raise AppServerError("V3 worker rejected request")
        return response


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
                except (OSError, V3IPCError):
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
