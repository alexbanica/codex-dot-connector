from pathlib import Path
import json,unittest
from connector.adapters.ipc_v3 import *

class SnapshotReaderTests(unittest.TestCase):
 def setUp(self):
  import tempfile
  self.temporary=tempfile.TemporaryDirectory()
  self.root=Path(self.temporary.name)/'snapshot'
  self.root.mkdir()
  (self.root/'a.txt').write_text('needle first\nsecond\n')
  (self.root/'b.txt').write_text('needle third\n')
  (self.root/'sub').mkdir()
  (self.root/'sub'/'c.txt').write_text('needle nested\n')
  from connector.adapters.runner_v3 import SnapshotReader
  self.reader=SnapshotReader(self.root,'commit_123',cursor_key=b'k'*32)

 def tearDown(self):
  self.reader.close()
  self.temporary.cleanup()

 def test_list_cursor_is_bound_and_reads_are_bounded(self):
  first=self.reader.list_files(limit=1)
  self.assertEqual(first['entries'][0]['name'],'a.txt')
  self.assertIsNotNone(first['next_cursor'])
  second=self.reader.list_files(limit=1,cursor=first['next_cursor'])
  self.assertEqual(second['entries'][0]['name'],'b.txt')
  from connector.adapters.runner_v3 import SnapshotReadError
  with self.assertRaises(SnapshotReadError):
   self.reader.list_files(path='../')
  self.assertEqual(self.reader.read_file('a.txt',limit=6)['content'],'needle')
  from connector.adapters.runner_v3 import SnapshotReadError
  with self.assertRaises(SnapshotReadError):
   self.reader.list_files(limit=129)

 def test_read_file_paginates_without_splitting_utf8_at_byte_limit(self):
  payload='x'*4095+'é'+'tail'
  (self.root/'unicode.txt').write_text(payload,encoding='utf-8')
  first=self.reader.read_file('unicode.txt')
  self.assertEqual(first['content'],'x'*4095)
  self.assertEqual(len(first['content'].encode('utf-8')),4095)
  self.assertTrue(first['truncated'])
  self.assertEqual(first['next_offset'],4095)
  second=self.reader.read_file('unicode.txt',offset=first['next_offset'])
  self.assertEqual(second['content'],'é'+'tail')
  self.assertFalse(second['truncated'])
  self.assertEqual(second['next_offset'],len(payload.encode('utf-8')))

 def test_read_file_rejects_malformed_and_incomplete_utf8(self):
  from connector.adapters.runner_v3 import SnapshotReadError
  (self.root/'malformed.txt').write_bytes(b'ok\xff')
  (self.root/'incomplete.txt').write_bytes(b'ok\xc3')
  (self.root/'split-malformed.txt').write_bytes(b'ok\xc3\xff')
  with self.assertRaises(SnapshotReadError):
   self.reader.read_file('malformed.txt')
  with self.assertRaises(SnapshotReadError):
   self.reader.read_file('incomplete.txt')
  with self.assertRaises(SnapshotReadError):
   self.reader.read_file('split-malformed.txt',limit=3)

 def test_read_file_does_not_validate_bytes_beyond_page(self):
  (self.root/'later-malformed.txt').write_bytes(b'ok\xff')
  page=self.reader.read_file('later-malformed.txt',limit=2)
  self.assertEqual(page['content'],'ok')
  self.assertTrue(page['truncated'])
  self.assertEqual(page['next_offset'],2)

 def test_read_file_requires_room_for_one_complete_character(self):
  from connector.adapters.runner_v3 import SnapshotReadError
  (self.root/'wide.txt').write_text('é',encoding='utf-8')
  with self.assertRaises(SnapshotReadError):
   self.reader.read_file('wide.txt',limit=1)

 def test_search_is_recursive_bounded_and_rejects_symlinks(self):
  result=self.reader.search_text('needle')
  self.assertEqual(len(result['matches']),3)
  self.assertIn('sub/c.txt',{item['path'] for item in result['matches']})
  (self.root/'escape').symlink_to('/etc/passwd')
  from connector.adapters.runner_v3 import SnapshotReadError
  with self.assertRaises(SnapshotReadError):
   self.reader.list_files()
  from connector.adapters.runner_v3 import SnapshotReadError
  with self.assertRaises(SnapshotReadError):
   self.reader.search_text('needle')

 def test_snapshot_identity_cannot_be_changed_by_cursor(self):
  cursor=self.reader.list_files(limit=1)['next_cursor']
  other=type(self.reader)(self.root,'commit_other',cursor_key=b'x'*32)
  try:
   from connector.adapters.runner_v3 import SnapshotReadError
   with self.assertRaises(SnapshotReadError):
    other.list_files(limit=1,cursor=cursor)
  finally:
   other.close()


class WorkerFrameTests(unittest.TestCase):
    def setUp(self):
        self.frame = {
            "version": WORKER_PROTOCOL_VERSION,
            "kind": "request",
            "worker_id": "worker-a",
            "incarnation_id": "incarnation-1",
            "assignment_id": "assignment-1",
            "generation": 1,
            "operation_id": "operation-1",
            "payload": {"operation": "turn_inspect"},
        }

    def read(self, raw, worker_id="worker-a", incarnation_id="incarnation-1"):
        from io import BytesIO

        return read_worker_frame(BytesIO(raw), worker_id=worker_id, incarnation_id=incarnation_id)

    def test_round_trip_and_connection_fencing(self):
        raw = encode_worker_frame(self.frame)
        self.assertEqual(self.read(raw), self.frame)
        for kwargs in ({"worker_id": "worker-b"}, {"incarnation_id": "incarnation-2"},
                       {"incarnation_id": None}):
            with self.subTest(kwargs=kwargs), self.assertRaises(V3IPCError):
                self.read(raw, **kwargs)

    def test_rejects_duplicate_members_and_truncated_frames(self):
        raw = encode_worker_frame(self.frame)
        duplicate = raw.replace(b'"generation":1', b'"generation":2,"generation":1')
        for invalid in (duplicate, raw[:-1], b" " * MAX_WORKER_FRAME_BYTES + raw):
            with self.subTest(length=len(invalid)), self.assertRaises(V3IPCError):
                self.read(invalid)

    def test_rejects_boolean_generation(self):
        self.frame["generation"] = True
        with self.assertRaises(V3IPCError):
            encode_worker_frame(self.frame)

    def test_unix_peer_authentication_and_durable_worker_operations(self):
        import hashlib
        import os
        import socket
        import tempfile
        from concurrent.futures import ThreadPoolExecutor

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            from uuid import uuid4

            from connector.adapters.repositories_v3 import WorkspaceSnapshot, snapshot_content_digest
            from connector.adapters.store import Store
            from connector.adapters.store_v3 import V3Store, WorkerOperationStore
            from connector.domain.v3 import Candidate, Command
            from connector.worker_v3 import TypedToolWorker

            ledger_path = root / "controller.sqlite"
            Store.initialize(ledger_path)
            store = Store(ledger_path)
            self.addCleanup(store.close)
            ledger = V3Store(store, 7)

            for issue, worker_id in enumerate(("worker-a", "worker-b"), start=1):
                assignment_id = str(uuid4())
                ledger.claim(Candidate(issue, command=Command("assignments", str(uuid4()))),
                             grant_id="grant", grant_revision="1")
                ledger.assignment(assignment_id=assignment_id, issue_number=issue, grant_id="grant",
                                  grant_revision="1", repository_id="fixture", starting_commit="a" * 40,
                                  role="explorer")
                calls = []
                source = root / f"{worker_id}-source"
                source.mkdir()
                document = source / "document.txt"
                document.write_bytes(b"fixture content\n" * 10000)
                document.chmod(0o440)
                source.chmod(0o550)
                revision = "a" * 40
                workspace_id = hashlib.sha256(f"{assignment_id}\0fixture\0{revision}".encode()).hexdigest()
                snapshot = WorkspaceSnapshot(workspace_id, source, revision, "fixture", "read", assignment_id,
                                             snapshot_content_digest(source))

                def start_worker(peer):
                    tool_worker = TypedToolWorker(root / f"{worker_id}-snapshots")
                    try:
                        with WorkerOperationStore(root / worker_id) as journal:
                            with peer.makefile("rb") as stream:
                                with self.assertRaises(V3IPCError):
                                    def invoke(identifier, payload):
                                        calls.append((identifier, payload))
                                        return tool_worker.invoke(identifier, payload)

                                    serve_worker_connection(peer, stream, worker_id=worker_id,
                                                            incarnation_id="incarnation-1", journal=journal,
                                                            readiness={"ready": True, "process_limit": 64,
                                                                       "cpu_quota_millis": 2000,
                                                                       "memory_limit_bytes": 6 * 1024**3},
                                                            invoke=invoke,
                                                            controller_uid=os.geteuid(),
                                                            accept_snapshot=tool_worker.accept_snapshot)
                    finally:
                        tool_worker.close()

                with ThreadPoolExecutor(max_workers=1) as pool:
                    left, right = socket.socketpair()
                    with left, right:
                        left.settimeout(3)
                        right.settimeout(3)
                        with self.assertRaises(V3IPCError):
                            verified_worker_id(left, {os.geteuid() + 1: "unexpected"})
                        worker = pool.submit(start_worker, right)
                        with left.makefile("rb") as stream:
                            connection = ControllerWorkerConnection(left, stream, {os.geteuid(): worker_id}, ledger)
                            self.assertEqual(connection.worker_id, worker_id)
                            operation = str(uuid4())
                            payload = {
                                "workspace_id": workspace_id, "thread_id": "thread1", "turn_id": "turn1",
                                "call_id": "call1", "tool": "read_file",
                                "arguments": {"path": "document.txt", "limit": 16},
                            }

                            connection.transfer_snapshot(snapshot, role="explorer")
                            for _ in range(2):
                                response = connection.request(assignment_id, operation, payload)
                                self.assertEqual(response["assignment_id"], assignment_id)
                                self.assertEqual(response["call_id"], "call1")
                                self.assertEqual(response["result"]["content"], "fixture content\n")
                        left.shutdown(socket.SHUT_WR)
                        worker.result(timeout=3)

                self.assertEqual(calls, [(assignment_id, payload)])

    def test_worker_disconnect_leaves_effect_uncertain_without_replay(self):
        import tempfile
        from unittest.mock import Mock

        from connector.adapters.store_v3 import WorkerOperationStore

        with tempfile.TemporaryDirectory() as directory:
            durable_state = Path(directory)
            handler = Mock(side_effect=OSError("interrupted while observing the result"))
            with WorkerOperationStore(durable_state) as journal:
                with self.assertRaises(OSError):
                    worker_operation_response(self.frame, journal, handler)
            with WorkerOperationStore(durable_state) as journal:
                status = worker_operation_response({**self.frame, "kind": "status"}, journal, handler)
                self.assertEqual(status["payload"], {"disposition": "uncertain", "result": None})
                self.assertEqual(worker_operation_response(self.frame, journal, handler), status)
            handler.assert_called_once_with("assignment-1", self.frame["payload"])

    def test_tool_refusal_is_replayed_without_stopping_the_worker(self):
        import tempfile
        from unittest.mock import Mock

        from connector.adapters.store_v3 import WorkerOperationStore

        with tempfile.TemporaryDirectory() as directory:
            handler = Mock(side_effect=ValueError("snapshot file unavailable"))
            with WorkerOperationStore(Path(directory)) as journal:
                first = worker_operation_response(self.frame, journal, handler)
                self.assertEqual(first["payload"]["result"], {"error": "tool_refused"})
                self.assertEqual(worker_operation_response(self.frame, journal, handler), first)
                other = {**self.frame, "operation_id": "operation-2"}
                handler.side_effect = None
                handler.return_value = {"value": "fixture"}
                self.assertEqual(worker_operation_response(other, journal, handler)["payload"]["result"],
                                 {"value": "fixture"})
            self.assertEqual(handler.call_count, 2)

    def test_completed_operation_replays_receipt_without_invoking_handler(self):
        import tempfile
        from unittest.mock import Mock

        from connector.adapters.store_v3 import WorkerOperationStore

        with tempfile.TemporaryDirectory() as directory:
            durable_state = Path(directory)
            handler = Mock(return_value={"turn_id": "turn-1"})
            with WorkerOperationStore(durable_state) as journal:
                receipt = worker_operation_response(self.frame, journal, handler)
            with WorkerOperationStore(durable_state) as journal:
                self.assertEqual(worker_operation_response(self.frame, journal, handler), receipt)
            handler.assert_called_once()
            self.assertEqual(receipt["payload"], {"disposition": "completed", "result": {"turn_id": "turn-1"}})


class ConfinedReaderTests(unittest.TestCase):
    def test_confined_reader_serves_only_the_sealed_snapshot(self):
        import tempfile

        from connector.adapters.repositories_v3 import WorkspaceSnapshot, snapshot_content_digest
        from connector.adapters.runner_v3 import ConfinedSnapshotReader, SnapshotReadError

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "snapshot"
            root.mkdir()
            path = root / "notes.txt"
            path.write_text("aéz\nneedle\n", encoding="utf-8")
            path.chmod(0o440)
            root.chmod(0o550)
            self.addCleanup(lambda: root.chmod(0o750) if root.exists() else None)
            snapshot = WorkspaceSnapshot("a" * 64, root, "b" * 40, "repo", "read", "assignment",
                                         snapshot_content_digest(root))
            try:
                reader = ConfinedSnapshotReader(snapshot)
                try:
                    self.assertEqual(reader.list_files()["entries"][0]["name"], "notes.txt")
                    first = reader.read_file(path="notes.txt", limit=2)
                    self.assertEqual(first["content"], "a")
                    self.assertEqual(first["next_offset"], 1)
                    self.assertEqual(reader.read_file(path="notes.txt", offset=1, limit=2)["content"], "é")
                    self.assertEqual(reader.search_text(query="needle")["matches"][0]["line"], 2)
                    with self.assertRaises(SnapshotReadError):
                        reader.read_file(path="../not-in-snapshot")
                finally:
                    reader.close()
            finally:
                root.chmod(0o750)


class WorkerEndpointTests(unittest.TestCase):
    def test_registration_rejects_wrong_peer_and_claimed_identity(self):
        import io
        from unittest.mock import Mock, patch

        ledger = Mock()
        frame = {"version": WORKER_PROTOCOL_VERSION, "kind": "register", "worker_id": "other",
                 "incarnation_id": "instance", "payload": {"store_id": "a" * 64}}
        with patch("connector.adapters.ipc_v3._peer_uid", return_value=101):
            with self.assertRaises(V3IPCError):
                ControllerWorkerConnection(Mock(), io.BytesIO(), {102: "worker"}, ledger)
            with self.assertRaises(V3IPCError):
                ControllerWorkerConnection(Mock(), io.BytesIO(encode_worker_frame(frame)), {101: "worker"}, ledger)
            wrong_first = {**frame, "kind": "ready", "worker_id": "worker"}
            with self.assertRaisesRegex(V3IPCError, "must register"):
                ControllerWorkerConnection(Mock(), io.BytesIO(encode_worker_frame(wrong_first) * 2),
                                           {101: "worker"}, ledger)
            register = {**frame, "worker_id": "worker"}
            unready = {**register, "kind": "ready", "payload": {"ready": False}}
            with self.assertRaisesRegex(V3IPCError, "readiness"):
                ControllerWorkerConnection(Mock(), io.BytesIO(encode_worker_frame(register) + encode_worker_frame(unready)),
                                           {101: "worker"}, ledger)
        ledger.register_worker.assert_not_called()

    def test_worker_rejects_wrong_controller_before_registration(self):
        from unittest.mock import Mock, patch

        peer = Mock()
        with patch("connector.adapters.ipc_v3._peer_uid", return_value=101), self.assertRaises(V3IPCError):
            serve_worker_connection(peer, Mock(), worker_id="worker", incarnation_id="first",
                                    journal=Mock(), readiness={}, invoke=Mock(), controller_uid=102)
        peer.sendall.assert_not_called()

    def test_modified_snapshot_bytes_never_reach_the_reader(self):
        import io
        import tempfile
        from connector.adapters.ipc_v3 import _SnapshotReader
        from connector.adapters.repositories_v3 import (
            RepositoryError, WorkspaceSnapshot, snapshot_content_digest, write_snapshot_archive,
        )
        from connector.worker_v3 import TypedToolWorker

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "source"
            path.mkdir()
            (path / "file").write_bytes(b"original")
            (path / "file").chmod(0o440)
            path.chmod(0o550)
            try:
                revision = "a" * 40
                workspace = hashlib.sha256(f"assignment\0repo\0{revision}".encode()).hexdigest()
                digest = snapshot_content_digest(path)
                snapshot = WorkspaceSnapshot(workspace, path, revision, "repo", "read", "assignment", digest)
                archive = io.BytesIO()
                write_snapshot_archive(snapshot, archive)
                altered = archive.getvalue().replace(b"original", b"modified")
                self.assertNotEqual(altered, archive.getvalue())
                worker = TypedToolWorker(root / "snapshots")
                with self.assertRaises(RepositoryError):
                    worker.accept_snapshot("assignment", {
                        "repository_id": "repo", "revision": revision, "role": "explorer",
                        "workspace_id": workspace, "content_sha256": digest,
                    }, _SnapshotReader(io.BytesIO(altered), len(altered)))
                self.assertIsNone(worker.reader)
                self.assertFalse((worker.snapshot_root / workspace).exists())
            finally:
                path.chmod(0o750)

    def test_snapshot_stream_rejects_oversize_and_truncation(self):
        import io
        from connector.adapters.ipc_v3 import _SnapshotReader
        from connector.adapters.repositories_v3 import MAX_SNAPSHOT_BYTES

        with self.assertRaises(V3IPCError):
            _SnapshotReader(io.BytesIO(), MAX_SNAPSHOT_BYTES + 1)
        reader = _SnapshotReader(io.BytesIO(b"short"), 6)
        with self.assertRaises(V3IPCError):
            reader.read(6)

    def test_recovers_owned_stale_socket_but_leaves_conflicting_file(self):
        import os
        import socket
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "worker.sock"
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stale:
                stale.bind(str(path))
            with WorkerEndpoint(path, None, {os.geteuid() + 1: "worker"}, request_timeout=1) as endpoint:
                self.assertIsNone(endpoint.ready_worker())
            self.assertFalse(path.exists())
            path.write_text("unrelated")
            with self.assertRaises(V3IPCError), WorkerEndpoint(
                    path, None, {os.geteuid() + 1: "worker"}, request_timeout=1):
                self.fail("endpoint replaced an unrelated file")
            self.assertEqual(path.read_text(), "unrelated")

    def test_registration_mismatch_and_absent_peer_are_rejected(self):
        import os
        import tempfile
        from unittest.mock import Mock
        from connector.application.worker_transport import WorkerRegistration

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "worker.sock"
            registration = WorkerRegistration("worker", "a" * 64, "incarnation")
            endpoint = WorkerEndpoint(path, None, {os.geteuid() + 1: "worker"}, request_timeout=1)
            endpoint._listener = Mock()
            endpoint._listener.accept.side_effect = BlockingIOError
            self.assertIsNone(endpoint.ready_worker())
            with self.assertRaises(V3IPCError):
                endpoint.transfer_snapshot(registration, Mock(), role="explorer")
            with self.assertRaises(V3IPCError):
                endpoint.forward_tool(registration, "assignment", "operation", {})

    def test_stale_registration_does_not_dispatch_or_accept(self):
        import os
        import socket
        import tempfile
        from unittest.mock import Mock
        from connector.application.worker_transport import WorkerRegistration

        left, right = socket.socketpair()
        with tempfile.TemporaryDirectory() as directory, left, right:
            registration = WorkerRegistration("worker", "a" * 64, "old")
            current = WorkerRegistration("worker", "a" * 64, "new")
            endpoint = WorkerEndpoint(Path(directory) / "worker.sock", None,
                                      {os.geteuid() + 1: "worker"}, request_timeout=1)
            endpoint._connection = left
            endpoint._channel = Mock(registration=current)
            with self.assertRaises(V3IPCError):
                endpoint.transfer_snapshot(registration, Mock(), role="explorer")
            with self.assertRaises(V3IPCError):
                endpoint.forward_tool(registration, "assignment", "operation", {})
            endpoint._channel.transfer_snapshot.assert_not_called()
            endpoint._channel.request.assert_not_called()

    def test_worker_network_filter_keeps_unix_ipc(self):
        import subprocess
        import sys

        script = """
import socket
from connector.adapters.runner_v3 import restrict_worker_network
restrict_worker_network()
left, right = socket.socketpair()
with left, right:
    left.sendall(b"ok")
    assert right.recv(2) == b"ok"
"""
        subprocess.run([sys.executable, "-c", script], check=True, timeout=5)


class PersistentStorageBudgetTests(unittest.TestCase):
    def test_budget_counts_existing_state_and_reserves_write_headroom(self):
        import tempfile

        from connector.adapters.limits_v3 import verify_storage_budget

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "journal").write_bytes(b"x" * 8192)
            verify_storage_budget(root, 32768, reserve=4096)
            with self.assertRaises(OSError):
                verify_storage_budget(root, 8192, reserve=4096)
