"""Bounded, descriptor-relative reads from one immutable V3 snapshot."""

from __future__ import annotations

import base64
import codecs
import hashlib
import hmac
import json
import os
import re
import stat
import secrets
from pathlib import Path


class SnapshotReadError(ValueError):
    """The requested read is invalid, unsafe, or exceeds its resource bound."""


class SnapshotReader:
    """Read text and directory entries without following links out of a snapshot."""

    MAX_PATH_BYTES = 4096
    MAX_LIST_ITEMS = 128
    MAX_READ_BYTES = 4096
    MAX_FILE_BYTES = 64 * 1024 * 1024
    MAX_SEARCH_RESULTS = 128
    MAX_SEARCH_BYTES = 4 * 1024 * 1024

    def __init__(self, root: Path, snapshot_id: str, *, cursor_key: bytes | None = None):
        if not isinstance(snapshot_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", snapshot_id):
            raise SnapshotReadError("invalid snapshot identity")
        if root.is_symlink() or not root.is_dir():
            raise SnapshotReadError("invalid snapshot root")
        self.root = root.resolve(strict=True)
        self.snapshot_id = snapshot_id
        self._cursor_key = cursor_key if cursor_key is not None else secrets.token_bytes(32)
        if not isinstance(self._cursor_key, bytes) or len(self._cursor_key) < 32:
            raise SnapshotReadError("invalid cursor key")
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
        self._root_fd = os.open(self.root, flags)
        info = os.fstat(self._root_fd)
        if not stat.S_ISDIR(info.st_mode):
            os.close(self._root_fd)
            raise SnapshotReadError("invalid snapshot root")

    def close(self) -> None:
        if self._root_fd >= 0:
            os.close(self._root_fd)
            self._root_fd = -1

    def __enter__(self) -> SnapshotReader:
        return self

    def __exit__(self, *_exc) -> None:
        self.close()

    def list_files(self, path: str = "", *, limit: int = 64, cursor: str | None = None) -> dict:
        if type(limit) is not int or not 1 <= limit <= self.MAX_LIST_ITEMS:
            raise SnapshotReadError("invalid listing limit")
        parts = self._parts(path, allow_empty=True)
        with self._open_directory(parts) as directory_fd:
            names = sorted(os.listdir(directory_fd))
            after = self._decode_cursor(cursor, path) if cursor is not None else ""
            names = [name for name in names if name > after]
            selected = names[:limit]
            entries = []
            for name in selected:
                info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
                if stat.S_ISREG(info.st_mode):
                    kind = "file"
                elif stat.S_ISDIR(info.st_mode):
                    kind = "directory"
                else:
                    raise SnapshotReadError("snapshot contains an unsafe entry")
                entries.append({"name": name, "type": kind, "size": info.st_size if kind == "file" else None})
            next_cursor = self._encode_cursor(path, selected[-1]) if len(names) > limit else None
            return {"snapshot_id": self.snapshot_id, "path": path, "entries": entries, "next_cursor": next_cursor}

    def read_file(self, path: str, *, offset: int = 0, limit: int = MAX_READ_BYTES) -> dict:
        """Return a UTF-8 page and byte offset for the next page.

        ``next_offset`` always points after the returned complete characters;
        callers should use it when ``truncated`` is true.
        """
        parts = self._parts(path)
        if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= self.MAX_READ_BYTES:
            raise SnapshotReadError("invalid read range")
        with self._open_file(parts) as file_fd:
            info = os.fstat(file_fd)
            if info.st_size > self.MAX_FILE_BYTES:
                raise SnapshotReadError("snapshot file exceeds read policy")
            os.lseek(file_fd, offset, os.SEEK_SET)
            # Read at most three lookahead bytes so a character that straddles
            # the byte limit can be validated without returning a partial code
            # point. Decode only the requested prefix and, if it ends inside a
            # character, the bytes needed to validate that character. Invalid
            # bytes later in the file do not poison an otherwise valid page.
            data = os.read(file_fd, limit + 3)
        return self._text_page(path, offset, limit, data, info.st_size)

    def _text_page(self, path, offset, limit, data, size):
        at_eof = offset + len(data) >= size
        prefix = data[:limit]
        try:
            decoder = codecs.getincrementaldecoder("utf-8")("strict")
            text = decoder.decode(prefix, final=at_eof and len(data) <= limit)
            if decoder.getstate()[0]:
                for index in range(limit, len(data)):
                    if decoder.decode(data[index:index + 1], final=False):
                        break
                else:
                    decoder.decode(b"", final=True)
        except UnicodeDecodeError:
            raise SnapshotReadError("snapshot file is not UTF-8 text") from None
        content = text
        consumed = len(content.encode("utf-8"))
        if consumed == 0 and offset < size:
            raise SnapshotReadError("read limit is too small for the next UTF-8 character")
        next_offset = offset + consumed
        truncated = next_offset < size
        return {
            "snapshot_id": self.snapshot_id, "path": path, "offset": offset,
            "content": content, "truncated": truncated, "next_offset": next_offset,
        }

    def search_text(self, query: str, path: str = "", *, max_results: int = 32,
                    max_bytes: int = 1024 * 1024) -> dict:
        if (not isinstance(query, str) or not query or len(query.encode("utf-8")) > 512
                or type(max_results) is not int or not 1 <= max_results <= self.MAX_SEARCH_RESULTS
                or type(max_bytes) is not int or not 1 <= max_bytes <= self.MAX_SEARCH_BYTES):
            raise SnapshotReadError("invalid search limits")
        parts = self._parts(path, allow_empty=True)
        matches: list[dict] = []
        spent = 0
        visited = 0
        truncated = False
        with self._open_directory(parts) as directory_fd:
            root = os.dup(directory_fd)
        stack: list[tuple[int, tuple[str, ...]]] = [(root, parts)]
        current_fd = None
        try:
            while stack and len(matches) < max_results:
                current_fd, relative = stack.pop()
                directory_fd = current_fd
                names = sorted(os.listdir(directory_fd), reverse=True)
                for name in names:
                    visited += 1
                    if visited > 4096:
                        truncated = True
                        break
                    info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
                    child = relative + (name,)
                    if stat.S_ISDIR(info.st_mode):
                        stack.append((self._open_directory(child).fd, child))
                        continue
                    if not stat.S_ISREG(info.st_mode):
                        raise SnapshotReadError("snapshot contains an unsafe entry")
                    if info.st_size > max_bytes - spent:
                        truncated = True
                        break
                    with self._open_file(child) as file_fd:
                        raw = os.read(file_fd, min(info.st_size, max_bytes - spent) + 1)
                    spent += len(raw)
                    try:
                        text = raw.decode("utf-8")
                    except UnicodeDecodeError:
                        continue
                    for line_number, line in enumerate(text.splitlines(), start=1):
                        if query.casefold() in line.casefold():
                            matches.append({
                                "path": "/".join(child), "line": line_number,
                                "text": line[:2048],
                            })
                            if len(matches) >= max_results:
                                truncated = True
                                break
                    if truncated:
                        break
                os.close(directory_fd)
                current_fd = None
                if truncated:
                    break
            return {"snapshot_id": self.snapshot_id, "query": query,
                    "matches": matches, "truncated": truncated}
        finally:
            if current_fd is not None:
                os.close(current_fd)
            for directory_fd, _relative in stack:
                os.close(directory_fd)

    @staticmethod
    def _parts(path: str, *, allow_empty: bool = False) -> tuple[str, ...]:
        if not isinstance(path, str) or len(path.encode("utf-8")) > SnapshotReader.MAX_PATH_BYTES:
            raise SnapshotReadError("invalid snapshot path")
        if path == "" and allow_empty:
            return ()
        if not path or path.startswith("/") or "\\" in path or any(ord(char) < 32 for char in path):
            raise SnapshotReadError("invalid snapshot path")
        parts = tuple(path.split("/"))
        if any(part in ("", ".", "..") or "\x00" in part for part in parts):
            raise SnapshotReadError("invalid snapshot path")
        return parts

    def _open_directory(self, parts: tuple[str, ...]):
        class Directory:
            def __init__(self, fd):
                self.fd = fd

            def __enter__(self):
                return self.fd

            def __exit__(self, *_exc):
                os.close(self.fd)

        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
        fd = os.dup(self._root_fd)
        try:
            for part in parts:
                next_fd = os.open(part, flags, dir_fd=fd)
                os.close(fd)
                fd = next_fd
        except OSError:
            os.close(fd)
            raise SnapshotReadError("snapshot directory unavailable") from None
        return Directory(fd)

    def _open_file(self, parts: tuple[str, ...]):
        class File:
            def __init__(self, fd):
                self.fd = fd

            def __enter__(self):
                return self.fd

            def __exit__(self, *_exc):
                os.close(self.fd)

        if not parts:
            raise SnapshotReadError("file path required")
        with self._open_directory(parts[:-1]) as directory_fd:
            try:
                fd = os.open(parts[-1], os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=directory_fd)
            except OSError:
                raise SnapshotReadError("snapshot file unavailable") from None
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            os.close(fd)
            raise SnapshotReadError("snapshot file is not regular")
        return File(fd)

    def _encode_cursor(self, path: str, after: str) -> str:
        payload = json.dumps([self.snapshot_id, path, after], separators=(",", ":")).encode()
        signature = hmac.new(self._cursor_key, payload, hashlib.sha256).digest()[:16]
        return base64.urlsafe_b64encode(payload + signature).decode().rstrip("=")

    def _decode_cursor(self, cursor: str, path: str) -> str:
        if not isinstance(cursor, str) or len(cursor) > 1024:
            raise SnapshotReadError("invalid listing cursor")
        try:
            raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
            payload, signature = raw[:-16], raw[-16:]
            expected = hmac.new(self._cursor_key, payload, hashlib.sha256).digest()[:16]
            decoded = json.loads(payload)
        except (ValueError, TypeError, json.JSONDecodeError):
            raise SnapshotReadError("invalid listing cursor") from None
        if (not isinstance(decoded, list) or len(decoded) != 3
                or not hmac.compare_digest(signature, expected)
                or decoded[:2] != [self.snapshot_id, path]
                or not isinstance(decoded[2], str)):
            raise SnapshotReadError("listing cursor binding mismatch")
        return decoded[2]


def _install_seccomp(rules, *, non_dumpable=False):
    import ctypes

    class Instruction(ctypes.Structure):
        _fields_ = [("code", ctypes.c_ushort), ("jt", ctypes.c_ubyte),
                    ("jf", ctypes.c_ubyte), ("value", ctypes.c_uint)]

    class Filter(ctypes.Structure):
        _fields_ = [("length", ctypes.c_ushort), ("instructions", ctypes.POINTER(Instruction))]

    program = (Instruction * len(rules))(*(Instruction(*rule) for rule in rules))
    seccomp = Filter(len(program), program)
    libc = ctypes.CDLL(None, use_errno=True)
    if ((non_dumpable and libc.prctl(4, 0, 0, 0, 0) != 0)
            or libc.prctl(38, 1, 0, 0, 0) != 0
            or libc.prctl(22, 2, ctypes.byref(seccomp), 0, 0) != 0):
        raise SnapshotReadError("kernel refused the isolation policy")


def _seccomp_architecture():
    import platform

    machine = platform.machine()
    if machine not in {"x86_64", "aarch64"}:
        raise SnapshotReadError("syscall architecture is unsupported")
    return machine, 0xC000003E if machine == "x86_64" else 0xC00000B7


def _confine_reader():
    """Allow only the syscalls needed for memory and inherited byte streams."""
    machine, architecture = _seccomp_architecture()
    if machine == "x86_64":
        allowed = (0, 1, 3, 8, 9, 10, 11, 12, 15, 25, 28, 60, 202, 228, 231)
    else:
        allowed = (57, 62, 63, 64, 93, 94, 98, 113, 139, 214, 215, 216, 222, 226, 233)
    load_word, compare_equal, ret = 0x20, 0x15, 0x06
    allow, kill, deny = 0x7FFF0000, 0x80000000, 0x00050001
    rules = [
        (load_word, 0, 0, 4), (compare_equal, 1, 0, architecture),
        (ret, 0, 0, kill), (load_word, 0, 0, 0),
    ]
    for syscall in allowed:
        rules.extend(((compare_equal, 0, 1, syscall), (ret, 0, 0, allow)))
    rules.append((ret, 0, 0, deny))
    _install_seccomp(rules, non_dumpable=True)


def restrict_worker_network():
    """Permit only local Unix sockets in the credential-free worker process tree."""
    import errno
    import socket

    machine, architecture = _seccomp_architecture()
    make_socket, make_pair = (41, 53) if machine == "x86_64" else (198, 199)
    load_word, compare_equal, ret, test_bits = 0x20, 0x15, 0x06, 0x45
    allow, kill, deny = 0x7FFF0000, 0x80000000, 0x00050001
    rules = [
        (load_word, 0, 0, 4), (compare_equal, 1, 0, architecture),
        (ret, 0, 0, kill), (load_word, 0, 0, 0),
    ]
    if machine == "x86_64":
        # x32 uses the same audit architecture with a distinct syscall number range.
        rules.extend(((test_bits, 0, 1, 0x40000000), (ret, 0, 0, deny)))
    # io_uring can issue socket operations without using the socket syscall.
    for syscall in (425, 426, 427, 438):
        rules.extend(((compare_equal, 0, 1, syscall), (ret, 0, 0, deny)))
    rules.extend((
        (compare_equal, 1, 0, make_socket), (compare_equal, 0, 3, make_pair),
        (load_word, 0, 0, 16), (compare_equal, 1, 0, socket.AF_UNIX),
        (ret, 0, 0, deny), (ret, 0, 0, allow),
    ))
    _install_seccomp(rules)
    for family in (socket.AF_INET, socket.AF_INET6):
        try:
            with socket.socket(family, socket.SOCK_STREAM):
                pass
        except OSError as error:
            if error.errno == errno.EPERM:
                continue
        raise SnapshotReadError("worker network denial canary failed")


class _MemorySnapshot(SnapshotReader):
    """The confined process sees a sealed archive and no directory descriptors."""

    def __init__(self, stream, snapshot_id, cursor_key):
        import tarfile

        from .repositories_v3 import MAX_SNAPSHOT_BYTES, MAX_SNAPSHOT_FILES, _snapshot_relative_path

        self.snapshot_id = snapshot_id
        self._cursor_key = cursor_key
        self.files = {}
        self.directories = {(): {}}
        remaining = MAX_SNAPSHOT_BYTES
        with tarfile.open(fileobj=stream, mode="r|") as archive:
            for index, member in enumerate(archive):
                if index >= MAX_SNAPSHOT_FILES:
                    raise SnapshotReadError("snapshot entries exceed reader bound")
                parts = self._parts(_snapshot_relative_path(member.name).as_posix())
                for depth, name in enumerate(parts):
                    parent = self.directories.setdefault(parts[:depth], {})
                    kind = "directory" if depth < len(parts) - 1 or member.isdir() else "file"
                    if name in parent and parent[name]["type"] != kind:
                        raise SnapshotReadError("snapshot entry types conflict")
                    parent[name] = {"name": name, "type": kind, "size": member.size if kind == "file" else None}
                if member.isdir():
                    self.directories.setdefault(parts, {})
                    continue
                if not member.isfile() or not 0 <= member.size <= remaining or parts in self.files:
                    raise SnapshotReadError("snapshot archive contains an invalid entry")
                with archive.extractfile(member) as content:
                    self.files[parts] = content.read()
                remaining -= member.size

    def list_files(self, path="", *, limit=64, cursor=None):
        if type(limit) is not int or not 1 <= limit <= self.MAX_LIST_ITEMS:
            raise SnapshotReadError("invalid listing limit")
        entries = self.directories.get(self._parts(path, allow_empty=True))
        if entries is None:
            raise SnapshotReadError("snapshot directory unavailable")
        after = self._decode_cursor(cursor, path) if cursor is not None else ""
        names = [name for name in sorted(entries) if name > after]
        selected = names[:limit]
        return {
            "snapshot_id": self.snapshot_id, "path": path, "entries": [entries[name] for name in selected],
            "next_cursor": self._encode_cursor(path, selected[-1]) if len(names) > limit else None,
        }

    def read_file(self, path, *, offset=0, limit=SnapshotReader.MAX_READ_BYTES):
        if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= self.MAX_READ_BYTES:
            raise SnapshotReadError("invalid read range")
        data = self.files.get(self._parts(path))
        if data is None or len(data) > self.MAX_FILE_BYTES:
            raise SnapshotReadError("snapshot file unavailable")
        return self._text_page(path, offset, limit, data[offset:offset + limit + 3], len(data))

    def search_text(self, query, path="", *, max_results=32, max_bytes=1024 * 1024):
        if (not isinstance(query, str) or not query or len(query.encode("utf-8")) > 512
                or type(max_results) is not int or not 1 <= max_results <= self.MAX_SEARCH_RESULTS
                or type(max_bytes) is not int or not 1 <= max_bytes <= self.MAX_SEARCH_BYTES):
            raise SnapshotReadError("invalid search limits")
        parts = self._parts(path, allow_empty=True)
        if parts not in self.directories:
            raise SnapshotReadError("snapshot directory unavailable")
        matches, pending, visited = [], [parts], 0
        query_folded = query.casefold()
        while pending:
            parent = pending.pop()
            for name in sorted(self.directories[parent], reverse=True):
                visited += 1
                child = parent + (name,)
                data = self.files.get(child)
                if visited > 4096 or (data is not None and len(data) > max_bytes):
                    return {"snapshot_id": self.snapshot_id, "query": query, "matches": matches, "truncated": True}
                if data is None:
                    pending.append(child)
                    continue
                max_bytes -= len(data)
                try:
                    text = data.decode("utf-8")
                except UnicodeDecodeError:
                    continue
                for line_number, line in enumerate(text.splitlines(), start=1):
                    if query_folded in line.casefold():
                        matches.append({"path": "/".join(child), "line": line_number, "text": line[:2048]})
                        if len(matches) >= max_results:
                            return {"snapshot_id": self.snapshot_id, "query": query,
                                    "matches": matches, "truncated": True}
        return {"snapshot_id": self.snapshot_id, "query": query, "matches": matches, "truncated": False}


def _reader_main(archive_fd, snapshot_id):
    import errno
    import fcntl
    import socket
    import sys

    from . import repositories_v3  # Load trusted archive helpers before filesystem denial.

    required_seals = fcntl.F_SEAL_SEAL | fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_GROW | fcntl.F_SEAL_WRITE
    if fcntl.fcntl(archive_fd, fcntl.F_GET_SEALS) & required_seals != required_seals:
        raise SnapshotReadError("reader snapshot descriptor is not sealed")
    parent_pid = os.getppid()
    cursor_key = secrets.token_bytes(32)
    with os.fdopen(archive_fd, "rb") as stream:
        os.close(2)
        _confine_reader()
        for probe in (
            lambda: os.open("/proc/self/status", os.O_RDONLY),
            lambda: socket.socket(socket.AF_INET, socket.SOCK_STREAM),
            lambda: os.kill(parent_pid, 0),
        ):
            try:
                probe()
            except OSError as error:
                if error.errno == errno.EPERM:
                    continue
            raise SnapshotReadError("reader isolation canary was not denied")
        snapshot = _MemorySnapshot(stream, snapshot_id, cursor_key)
    methods = {
        "list_files": snapshot.list_files, "read_file": snapshot.read_file, "search_text": snapshot.search_text,
    }
    sys.stdout.buffer.write(b'{"ready":true}\n')
    sys.stdout.buffer.flush()
    while raw := sys.stdin.buffer.readline(8193):
        if len(raw) > 8192 or not raw.endswith(b"\n"):
            return
        try:
            request = json.loads(raw)
            result = methods[request["method"]](**request["arguments"])
            reply = {"result": result}
        except (ValueError, KeyError, TypeError, RecursionError):
            reply = {"error": "snapshot operation refused"}
        wire = json.dumps(reply, ensure_ascii=True, separators=(",", ":")).encode("ascii") + b"\n"
        if len(wire) > 2 * 1024 * 1024:
            wire = b'{"error":"snapshot response exceeds limit"}\n'
        sys.stdout.buffer.write(wire)
        sys.stdout.buffer.flush()


class ConfinedSnapshotReader:
    """Supervisor-side typed connection to the sealed, syscall-confined reader."""

    def __init__(self, snapshot):
        import fcntl
        import subprocess
        import sys
        import tempfile
        import threading

        from .repositories_v3 import write_snapshot_archive

        self.snapshot_id = snapshot.workspace_id
        self._lock = threading.Lock()
        self._pending = bytearray()
        self._process = None
        self._cwd = tempfile.TemporaryDirectory(prefix="v3-reader-")
        descriptor = os.memfd_create("v3-snapshot", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
        try:
            with os.fdopen(descriptor, "w+b") as output:
                write_snapshot_archive(snapshot, output)
                output.flush()
                output.seek(0)
                required = fcntl.F_SEAL_SEAL | fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_GROW | fcntl.F_SEAL_WRITE
                fcntl.fcntl(output.fileno(), fcntl.F_ADD_SEALS, required)
                trusted_root = str(Path(__file__).resolve().parents[2])
                start = (
                    "import sys; sys.path.insert(0, sys.argv[1]); "
                    "from connector.adapters.runner_v3 import _reader_main; "
                    "_reader_main(int(sys.argv[2]), sys.argv[3])"
                )
                self._process = subprocess.Popen(
                    [sys.executable, "-ISB", "-c", start, trusted_root, str(output.fileno()), self.snapshot_id],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                    cwd=self._cwd.name, bufsize=0, close_fds=True, pass_fds=(output.fileno(),), env={},
                )
            if self._read_reply(timeout=10) != {"ready": True}:
                raise SnapshotReadError("reader confinement is unverified")
        except BaseException:
            self.close()
            raise

    def close(self):
        import subprocess

        if self._process is not None:
            self._process.stdin.close()
            self._process.stdout.close()
            try:
                self._process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait(timeout=1)
            self._process = None
        self._cwd.cleanup()

    def _read_reply(self, *, timeout):
        import select
        import time

        deadline = time.monotonic() + timeout
        descriptor = self._process.stdout.fileno()
        while len(self._pending) <= 2 * 1024 * 1024:
            end = self._pending.find(b"\n")
            if end >= 0:
                try:
                    reply = json.loads(self._pending[:end])
                except (ValueError, RecursionError):
                    raise SnapshotReadError("invalid confined reader response") from None
                del self._pending[:end + 1]
                return reply
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([descriptor], [], [], remaining)[0]:
                raise SnapshotReadError("confined reader response timed out")
            chunk = os.read(descriptor, 65536)
            if not chunk:
                raise SnapshotReadError("confined reader stopped")
            self._pending.extend(chunk)
        raise SnapshotReadError("confined reader response exceeds limit")

    def _call(self, method, parameters):
        request = json.dumps({"method": method, "arguments": parameters}, ensure_ascii=True).encode("ascii") + b"\n"
        if len(request) > 8192:
            raise SnapshotReadError("confined reader request exceeds limit")
        with self._lock:
            try:
                if self._process is None:
                    raise SnapshotReadError("confined reader is closed")
                self._process.stdin.write(request)
                response = self._read_reply(timeout=5)
            except (OSError, SnapshotReadError):
                self.close()
                raise
        if not isinstance(response, dict) or not isinstance(response.get("result"), dict):
            raise SnapshotReadError("confined reader refused the request")
        return response["result"]

    def list_files(self, **parameters):
        return self._call("list_files", parameters)

    def read_file(self, **parameters):
        return self._call("read_file", parameters)

    def search_text(self, **parameters):
        return self._call("search_text", parameters)
