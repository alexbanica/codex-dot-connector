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
            at_eof = offset + len(data) >= info.st_size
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
            if consumed == 0 and offset < info.st_size:
                raise SnapshotReadError("read limit is too small for the next UTF-8 character")
            next_offset = offset + consumed
            truncated = next_offset < info.st_size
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
