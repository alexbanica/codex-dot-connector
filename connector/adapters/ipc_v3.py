"""Strict assignment-bound V3 IPC envelope."""

import errno
import hashlib
import json
import os
import select
import re
import socket
import stat
import struct
import tempfile
import threading
import time
from uuid import uuid4

from .repositories_v3 import MAX_SNAPSHOT_BYTES, write_snapshot_archive
from ..application.worker_transport import WorkerRegistration, valid_worker_id


class V3IPCError(ValueError):
    """The local worker request is malformed or outside the V3 interface."""


# This is a private transport revision independent of the public issue protocol.
WORKER_PROTOCOL_VERSION = 1
MAX_WORKER_FRAME_BYTES = 256 * 1024
_WORKER_FRAME_KINDS = {
    "register", "ready", "request", "response", "status", "snapshot",
}
_WORKER_HEX_DIGEST = re.compile(r"[0-9a-f]{64}")


def _unique_members(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise V3IPCError("duplicate frame member")
        result[key] = value
    return result


def _invalid_constant(value):
    raise V3IPCError(f"invalid JSON constant: {value}")


def _worker_ready(evidence):
    return (
        evidence.get("ready") is True
        and type(evidence.get("memory_limit_bytes")) is int
        and 0 < evidence["memory_limit_bytes"] <= 6 * 1024 * 1024 * 1024
        and all(type(evidence.get(key)) is int and evidence[key] > 0
                for key in ("process_limit", "cpu_quota_millis"))
    )


def _validate_worker_frame(frame):
    if not isinstance(frame, dict):
        raise V3IPCError("invalid worker envelope")
    kind = frame.get("kind")
    if not isinstance(kind, str) or kind not in _WORKER_FRAME_KINDS:
        raise V3IPCError("unknown worker frame kind")
    headers = {"version", "kind", "worker_id", "incarnation_id", "payload"}
    if kind in {"register", "ready"}:
        expected = headers
    else:
        expected = headers | {"assignment_id", "generation", "operation_id"}
    if (set(frame) != expected
            or type(frame["version"]) is not int
            or frame["version"] != WORKER_PROTOCOL_VERSION
            or not valid_worker_id(frame["worker_id"])
            or not valid_worker_id(frame["incarnation_id"])
            or not isinstance(frame["payload"], dict)):
        raise V3IPCError("invalid worker envelope")
    if kind == "register":
        payload = frame["payload"]
        store_id = payload.get("store_id")
        if (set(payload) != {"store_id"} or not isinstance(store_id, str)
                or _WORKER_HEX_DIGEST.fullmatch(store_id) is None):
            raise V3IPCError("invalid worker storage binding")
    if "assignment_id" in expected:
        generation = frame["generation"]
        if (not valid_worker_id(frame["assignment_id"])
                or not valid_worker_id(frame["operation_id"])
                or type(generation) is not int or not 1 <= generation < 2**63):
            raise V3IPCError("invalid worker operation binding")


def encode_worker_frame(frame):
    """Encode a bounded line for the private controller/worker connection."""
    _validate_worker_frame(frame)
    try:
        raw = json.dumps(frame, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")
    except (ValueError, TypeError, RecursionError):
        raise V3IPCError("invalid frame payload") from None
    if len(raw) >= MAX_WORKER_FRAME_BYTES:
        raise V3IPCError("worker frame exceeds limit")
    return raw + b"\n"


def read_worker_frame(stream, *, worker_id, incarnation_id=None):
    """Read one frame bound to the identity verified by the connection owner."""
    raw = stream.readline(MAX_WORKER_FRAME_BYTES + 1)
    if not raw.endswith(b"\n") or len(raw) > MAX_WORKER_FRAME_BYTES:
        raise V3IPCError("missing or oversized worker frame")
    try:
        frame = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_members,
                           parse_constant=_invalid_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise V3IPCError("invalid worker frame encoding") from None
    _validate_worker_frame(frame)
    if frame["worker_id"] != worker_id:
        raise V3IPCError("worker identity mismatch")
    if incarnation_id is None:
        if frame["kind"] != "register":
            raise V3IPCError("worker must register before sending frames")
    elif frame["kind"] == "register" or frame["incarnation_id"] != incarnation_id:
        raise V3IPCError("worker incarnation mismatch")
    return frame


def _peer_uid(connection):
    if connection.family != socket.AF_UNIX or not hasattr(socket, "SO_PEERCRED"):
        raise V3IPCError("local peer authentication is unavailable")
    try:
        size = struct.calcsize("3i")
        credentials = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, size)
        _pid, uid, _gid = struct.unpack("3i", credentials)
    except (OSError, struct.error):
        raise V3IPCError("local peer credentials are unavailable") from None
    if uid < 0:
        raise V3IPCError("invalid local peer credentials")
    return uid


def verified_worker_id(connection, worker_uids):
    """Map the kernel-authenticated peer UID to its configured worker identity."""
    worker_id = worker_uids.get(_peer_uid(connection))
    if not valid_worker_id(worker_id):
        raise V3IPCError("worker peer is not registered")
    return worker_id


def worker_operation_digest(request):
    """Fingerprint exactly the operation payload, independent of JSON member order."""
    try:
        canonical = json.dumps(request, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                               allow_nan=False).encode("ascii")
    except (ValueError, TypeError, RecursionError):
        raise V3IPCError("invalid operation payload") from None
    if len(canonical) >= MAX_WORKER_FRAME_BYTES:
        raise V3IPCError("worker operation exceeds limit")
    return hashlib.sha256(canonical).hexdigest()


def worker_operation_response(frame, journal, invoke):
    """Handle a request or status query under the worker's exclusive journal lock."""
    _validate_worker_frame(frame)
    kind = frame["kind"]
    if kind not in {"request", "status"}:
        raise V3IPCError("unexpected worker operation frame")
    request = frame["payload"]
    identity = (frame["operation_id"], frame["assignment_id"], frame["generation"],
                worker_operation_digest(request))
    if kind == "status":
        disposition, evidence = journal.status(*identity)
    else:
        disposition, evidence = journal.reserve(*identity)
        if disposition == "reserved":
            try:
                result = invoke(frame["assignment_id"], request)
            except ValueError:
                # The tool refusal is definitive. Retrying the same operation must
                # return the refusal without losing the worker or the journal.
                result = {"error": "tool_refused"}
            if not isinstance(result, dict):
                raise V3IPCError("invalid worker operation result")
            response = _worker_response(frame, "completed", result)
            encode_worker_frame(response)
            journal.finish(*identity, json.dumps(result, ensure_ascii=True, allow_nan=False))
            return response
    return _worker_response(frame, disposition, None if evidence is None else json.loads(evidence))


def _worker_response(frame, disposition, result):
    return {**frame, "kind": "response", "payload": {"disposition": disposition, "result": result}}


class ControllerWorkerConnection:
    """One authenticated connection; all dispatch is serialized by its controller owner."""

    def __init__(self, connection, reader, worker_uids, ledger):
        self.connection = connection
        self.reader = reader
        self.ledger = ledger
        self.worker_id = verified_worker_id(connection, worker_uids)
        registration = read_worker_frame(reader, worker_id=self.worker_id)
        self.incarnation_id = registration["incarnation_id"]
        self.registration = WorkerRegistration(self.worker_id, registration["payload"]["store_id"],
                                               self.incarnation_id)
        self.readiness = self._read("ready")["payload"]
        if not _worker_ready(self.readiness):
            raise V3IPCError("worker readiness is unverified")
        self.ledger.register_worker(self.worker_id, self.registration.store_id, self.incarnation_id)

    def _read(self, expected_kind):
        frame = read_worker_frame(self.reader, worker_id=self.worker_id, incarnation_id=self.incarnation_id)
        if frame["kind"] != expected_kind:
            raise V3IPCError("unexpected worker response")
        return frame

    def _binding(self, assignment_id, *, ledger=None):
        owner = self.ledger if ledger is None else ledger
        return owner.bind_worker(assignment_id, self.worker_id, self.incarnation_id)

    def transfer_snapshot(self, snapshot, *, role):
        generation = self._binding(snapshot.assignment_id)
        with tempfile.TemporaryFile() as archive:
            write_snapshot_archive(snapshot, archive)
            frame = {
                "version": WORKER_PROTOCOL_VERSION, "kind": "snapshot", "worker_id": self.worker_id,
                "incarnation_id": self.incarnation_id, "assignment_id": snapshot.assignment_id,
                "generation": generation, "operation_id": uuid4().hex,
                "payload": {
                    "archive_bytes": archive.tell(), "workspace_id": snapshot.workspace_id,
                    "repository_id": snapshot.repository_id, "revision": snapshot.commit,
                    "content_sha256": snapshot.content_sha256, "role": role,
                },
            }
            archive.seek(0)
            self.connection.sendall(encode_worker_frame(frame))
            while chunk := archive.read(65536):
                self.connection.sendall(chunk)
        reply = self._operation_reply(frame)["payload"]
        if reply != {"disposition": "completed", "result": {"workspace_id": snapshot.workspace_id}}:
            raise V3IPCError("worker snapshot installation is unverified")

    def _operation_reply(self, frame):
        reply = self._read("response")
        if any(reply[key] != frame[key] for key in ("assignment_id", "generation", "operation_id")):
            raise V3IPCError("worker operation response binding mismatch")
        return reply

    def request(self, assignment_id, operation_id, payload, *, ledger=None, tool_turn=None):
        """Reserve an owned operation and query evidence on repeated delivery."""
        owner = self.ledger if ledger is None else ledger
        generation = self._binding(assignment_id, ledger=owner)
        binding = (assignment_id, self.worker_id, self.incarnation_id, generation, operation_id)
        new, receipt = owner.reserve_worker_operation(*binding, worker_operation_digest(payload), tool_turn=tool_turn)
        if receipt is not None:
            result = json.loads(receipt)
            if tool_turn is not None:
                self._validate_tool_receipt(assignment_id, payload, result)
            return result
        frame = {
            "version": WORKER_PROTOCOL_VERSION, "kind": "request" if new else "status",
            "assignment_id": assignment_id, "worker_id": self.worker_id,
            "incarnation_id": self.incarnation_id, "generation": generation,
            "operation_id": operation_id, "payload": payload,
        }
        self.connection.sendall(encode_worker_frame(frame))
        evidence = self._operation_reply(frame)["payload"]
        if (set(evidence) != {"disposition", "result"} or evidence["disposition"] != "completed"
                or not isinstance(evidence["result"], dict)):
            raise V3IPCError("worker operation outcome is unverified")
        result = evidence["result"]
        if tool_turn is not None:
            self._validate_tool_receipt(assignment_id, payload, result)
        owner.record_worker_response(*binding, json.dumps(result, ensure_ascii=True, allow_nan=False))
        return result


    @staticmethod
    def _validate_tool_receipt(assignment_id, request, receipt):
        if receipt == {"error": "tool_refused"}:
            return
        expected = {"assignment_id": assignment_id, **{
            key: request[key] for key in ("workspace_id", "thread_id", "turn_id", "call_id", "tool")
        }}
        if (not isinstance(receipt, dict) or set(receipt) != expected.keys() | {"result"}
                or any(receipt[key] != value for key, value in expected.items())
                or not isinstance(receipt["result"], dict)
                or receipt["result"].get("snapshot_id") != request["workspace_id"]):
            raise V3IPCError("worker result does not match the tool operation")


class WorkerEndpoint:
    """Controller-owned endpoint serving one worker connection at a time."""

    @classmethod
    def from_settings(cls, settings, ledger, *, request_timeout):
        return cls(settings.socket_path, ledger, {settings.peer_uid: settings.worker_id},
                   request_timeout=request_timeout)

    def __init__(self, path, ledger, worker_uids, *, request_timeout):
        self.path = path
        self.ledger = ledger
        self.worker_uids = dict(worker_uids)
        self.request_timeout = request_timeout
        self._listener = None
        self._connection = None
        self._reader = None
        self._channel = None
        self._exchange_lock = threading.RLock()
        if (len(self.worker_uids) != 1
                or any(type(uid) is not int or uid <= 0 or uid == os.geteuid() for uid in self.worker_uids)
                or not all(valid_worker_id(value) for value in self.worker_uids.values())):
            raise V3IPCError("worker credentials must map to a distinct service identity")

    def __enter__(self):
        info = self.path.parent.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o022):
            raise V3IPCError("private worker endpoint directory is unsafe")
        try:
            previous = self.path.lstat()
        except FileNotFoundError:
            pass
        else:
            if not stat.S_ISSOCK(previous.st_mode) or previous.st_uid != os.geteuid():
                raise V3IPCError("existing worker endpoint is not an owned socket")
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                probe.settimeout(self.request_timeout)
                if probe.connect_ex(str(self.path)) != errno.ECONNREFUSED:
                    raise V3IPCError("existing worker endpoint may still be active")
            current = self.path.lstat()
            if (previous.st_dev, previous.st_ino) != (current.st_dev, current.st_ino):
                raise V3IPCError("worker endpoint changed during recovery")
            self.path.unlink()
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            listener.bind(str(self.path))
        except BaseException:
            listener.close()
            raise
        try:
            self.path.chmod(0o660)
            listener.listen(1)
            listener.setblocking(False)
        except BaseException:
            listener.close()
            self.path.unlink()
            raise
        self._listener = listener
        return self

    def close_channel(self):
        with self._exchange_lock:
            self._close_channel()

    def _close_channel(self):
        if self._reader is not None:
            self._reader.close()
        if self._connection is not None:
            self._connection.close()
        self._reader = self._connection = self._channel = None

    def __exit__(self, *_exc):
        try:
            self.close_channel()
        finally:
            self._listener.close()
            self._listener = None
            self.path.unlink(missing_ok=True)

    def ready_worker(self):
        with self._exchange_lock:
            channel = self._connected_worker()
            return None if channel is None else channel.registration

    def _connected_worker(self):
        if self._channel is not None:
            # There are no unsolicited frames after readiness. A readable idle socket
            # has either closed or violated the ordered exchange contract.
            if not select.select([self._connection], [], [], 0)[0]:
                return self._channel
            self.close_channel()
        try:
            connection, _address = self._listener.accept()
        except BlockingIOError:
            return None
        connection.settimeout(self.request_timeout)
        self._connection = connection
        try:
            self._reader = connection.makefile("rb")
            self._channel = ControllerWorkerConnection(connection, self._reader, self.worker_uids, self.ledger)
        except BaseException:
            self.close_channel()
            raise
        return self._channel

    def _registered_channel(self, registration):
        # Never accept a replacement here: forwarding may run on a different
        # thread from the SQLite connection that owns registration.
        channel = self._channel
        if channel is None or registration != channel.registration:
            raise V3IPCError("assigned worker registration is stale or unavailable")
        if select.select([self._connection], [], [], 0)[0]:
            self._close_channel()
            raise V3IPCError("assigned worker is unavailable")
        return channel

    def transfer_snapshot(self, registration, snapshot, *, role):
        with self._exchange_lock:
            channel = self._registered_channel(registration)
            try:
                channel.transfer_snapshot(snapshot, role=role)
            except (OSError, V3IPCError):
                self._close_channel()
                raise

    def forward_tool(self, registration, assignment_id, operation_id, payload):
        """Use a separate ledger connection for an app-server reader thread."""
        from .store import Store, StoreError
        from .store_v3 import V3Store

        with self._exchange_lock:
            channel = self._registered_channel(registration)
            store = Store(self.ledger.store.path)
            try:
                worker_ledger = V3Store(store, self.ledger.repository_id)
                binding = (assignment_id, payload["workspace_id"], payload["thread_id"], payload["turn_id"])
                deadline = time.monotonic() + min(self.request_timeout, 2)
                while not worker_ledger.active_worker_tool_turn(*binding):
                    if time.monotonic() >= deadline:
                        raise V3IPCError("native tool call does not belong to an active durable turn")
                    time.sleep(0.01)
                return channel.request(
                    assignment_id, operation_id, payload, ledger=worker_ledger,
                    tool_turn=binding[1:],
                )
            except (OSError, V3IPCError):
                self._close_channel()
                raise
            except StoreError as error:
                raise V3IPCError("worker ledger refused the tool operation") from error
            finally:
                store.close()


class _SnapshotReader:
    def __init__(self, stream, size):
        if type(size) is not int or not 1 <= size <= MAX_SNAPSHOT_BYTES:
            raise V3IPCError("snapshot payload length is outside transport bounds")
        self.stream = stream
        self.remaining = size

    def read(self, size=-1):
        wanted = self.remaining if size < 0 else min(self.remaining, size)
        data = self.stream.read(wanted)
        if len(data) != wanted:
            raise V3IPCError("snapshot payload was truncated")
        self.remaining -= wanted
        return data


def serve_worker_connection(connection, reader, *, worker_id, incarnation_id, journal, readiness, invoke,
                            controller_uid, accept_snapshot=None):
    """Run the worker side of a verified controller connection until it closes."""
    if type(controller_uid) is not int or _peer_uid(connection) != controller_uid:
        raise V3IPCError("controller peer identity mismatch")
    header = {"version": WORKER_PROTOCOL_VERSION, "worker_id": worker_id, "incarnation_id": incarnation_id}
    registration = {**header, "kind": "register", "payload": {"store_id": journal.store_id}}
    connection.sendall(encode_worker_frame(registration))
    connection.sendall(encode_worker_frame({**header, "kind": "ready", "payload": readiness}))
    while True:
        frame = read_worker_frame(reader, worker_id=worker_id, incarnation_id=incarnation_id)
        if frame["kind"] == "snapshot":
            payload = frame["payload"]
            fields = {"archive_bytes", "workspace_id", "repository_id", "revision", "content_sha256", "role"}
            if accept_snapshot is None or set(payload) != fields:
                raise V3IPCError("snapshot transfer is unavailable")
            archive = _SnapshotReader(reader, payload["archive_bytes"])
            journal.verify_snapshot_owner(frame["assignment_id"], frame["generation"])
            accept_snapshot(frame["assignment_id"], payload, archive)
            while archive.remaining:
                archive.read(65536)
            response = _worker_response(frame, "completed", {"workspace_id": payload["workspace_id"]})
        else:
            response = worker_operation_response(frame, journal, invoke)
        connection.sendall(encode_worker_frame(response))


def run_worker_connection_loop(*, settings, incarnation_id, journal, readiness, invoke, accept_snapshot, stop):
    """Reconnect the authenticated Unix channel while retaining the worker journal."""
    from .repositories_v3 import RepositoryError
    from .store import StoreError

    while not stop.is_set():
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
                connection.settimeout(30)
                connection.connect(str(settings.socket_path))
                with connection.makefile("rb") as reader:
                    serve_worker_connection(
                        connection, reader, worker_id=settings.worker_id, incarnation_id=incarnation_id,
                        journal=journal, readiness=readiness, invoke=invoke,
                        controller_uid=settings.peer_uid, accept_snapshot=accept_snapshot,
                    )
        except (OSError, V3IPCError, RepositoryError, StoreError, ValueError):
            stop.wait(1)
