"""Trusted repository registry and isolated workspace preparation."""

from __future__ import annotations

import hashlib
import stat
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
from threading import Timer
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


_COMMIT = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})\Z")
MAX_SNAPSHOT_FILES = 10000
MAX_SNAPSHOT_BYTES = 128 * 1024 * 1024
_RUNTIME_DIRECTORIES = {".git", ".codex", ".agents"}
_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")


@dataclass(frozen=True, slots=True)
class RepositoryRegistration:
    repository_id: str
    canonical_remote: str
    provider_id: str
    allowed_revisions: frozenset[str]
    access_ceiling: str = "read"
    credential_file: Path | None = None

    def __post_init__(self) -> None:
        parts = urlsplit(self.canonical_remote)
        if (not _IDENTIFIER.fullmatch(self.repository_id) or not self.provider_id
                or parts.scheme not in {"https", "file"} or (parts.scheme != "file" and not parts.hostname)
                or parts.query or parts.fragment or parts.password
                or self.access_ceiling not in {"read", "write"}
                or not self.allowed_revisions
                or any(not _COMMIT.fullmatch(revision) for revision in self.allowed_revisions)):
            raise ValueError("invalid_repository_registration")


@dataclass(frozen=True, slots=True)
class RepositoryGrant:
    assignment_id: str
    repository_id: str
    starting_commit: str
    actions: frozenset[str]
    revision: int
    base_ref: str | None = None

    def __post_init__(self) -> None:
        if (not _IDENTIFIER.fullmatch(self.assignment_id)
                or not _IDENTIFIER.fullmatch(self.repository_id)
                or not _COMMIT.fullmatch(self.starting_commit)
                or not self.actions <= {"read", "write", "pull_request"}
                or type(self.revision) is not int or self.revision < 1):
            raise ValueError("invalid_repository_grant")


@dataclass(frozen=True, slots=True)
class WorkspaceSnapshot:
    workspace_id: str
    path: Path
    commit: str
    repository_id: str
    mode: str
    assignment_id: str
    content_sha256: str | None = None


class RepositoryError(RuntimeError):
    """A configured repository cannot be safely prepared."""


def _snapshot_relative_path(value):
    path = Path(value)
    if (path.is_absolute() or not path.parts or ".." in path.parts
            or len(value.encode("utf-8")) > 4096
            or any(part.casefold() in _RUNTIME_DIRECTORIES for part in path.parts)):
        raise RepositoryError("snapshot contains an unsafe path")
    return path


def snapshot_content_digest(root: Path) -> str:
    """Hash the names and bytes of a bounded immutable repository snapshot."""
    digest = hashlib.sha256()
    remaining = MAX_SNAPSHOT_BYTES
    count = 0

    root_metadata = root.lstat()
    if not stat.S_ISDIR(root_metadata.st_mode) or root_metadata.st_mode & 0o222:
        raise RepositoryError("snapshot root is unsafe")

    def members(directory):
        nonlocal count
        paths = []
        with os.scandir(directory) as entries:
            for entry in entries:
                count += 1
                if count > MAX_SNAPSHOT_FILES:
                    raise RepositoryError("snapshot has too many entries")
                paths.append(Path(entry.path))
        return sorted(paths, reverse=True)

    pending = members(root)
    while pending:
        path = pending.pop()
        name = _snapshot_relative_path(path.relative_to(root).as_posix()).as_posix().encode("utf-8")
        metadata = path.lstat()
        if metadata.st_mode & 0o222:
            raise RepositoryError("snapshot is writable")
        if stat.S_ISDIR(metadata.st_mode):
            digest.update(b"D" + len(name).to_bytes(4, "big") + name)
            pending.extend(members(path))
            continue
        if (not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1
                or not 0 <= metadata.st_size <= remaining):
            raise RepositoryError("snapshot contains an unsafe or oversized entry")
        remaining -= metadata.st_size
        digest.update(b"F" + len(name).to_bytes(4, "big") + name + metadata.st_size.to_bytes(8, "big"))
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb") as stream:
            opened = os.fstat(stream.fileno())
            if (opened.st_mode, opened.st_dev, opened.st_ino, opened.st_size, opened.st_nlink) != (
                    metadata.st_mode, metadata.st_dev, metadata.st_ino, metadata.st_size, metadata.st_nlink):
                raise RepositoryError("snapshot file changed while opening")
            size = metadata.st_size
            while size:
                chunk = stream.read(min(size, 65536))
                if not chunk:
                    raise RepositoryError("snapshot file changed while reading")
                digest.update(chunk)
                size -= len(chunk)
            if stream.read(1):
                raise RepositoryError("snapshot file changed while reading")

    return digest.hexdigest()


class _BoundedArchive:
    def __init__(self, stream):
        self.stream = stream
        self.remaining = MAX_SNAPSHOT_BYTES

    def read(self, size=-1):
        maximum = self.remaining + 1
        data = self.stream.read(maximum if size < 0 else min(size, maximum))
        self.remaining -= len(data)
        if self.remaining < 0:
            raise RepositoryError("snapshot archive exceeds transfer limit")
        return data


    def write(self, data):
        if len(data) > self.remaining:
            raise RepositoryError("snapshot archive exceeds transfer limit")
        self.remaining -= len(data)
        return self.stream.write(data)


def write_snapshot_archive(snapshot, output):
    """Serialize a verified snapshot for the private worker connection."""
    if snapshot.content_sha256 is None or snapshot_content_digest(snapshot.path) != snapshot.content_sha256:
        raise RepositoryError("snapshot content identity mismatch")
    with tarfile.open(fileobj=_BoundedArchive(output), mode="w|") as archive:
        for path in sorted(snapshot.path.iterdir()):
            archive.add(path, arcname=path.name)


def _extract_snapshot(source, staging):
    total = 0
    with tarfile.open(fileobj=_BoundedArchive(source), mode="r|") as bundle:
        for index, item in enumerate(bundle, start=1):
            if index > MAX_SNAPSHOT_FILES:
                raise RepositoryError("snapshot has too many entries")
            relative = _snapshot_relative_path(item.name)
            target = staging / relative
            if item.isdir():
                target.mkdir(parents=True, exist_ok=True)
                continue
            if not item.isfile() or not 0 <= item.size <= MAX_SNAPSHOT_BYTES - total:
                raise RepositoryError("snapshot contains an unsafe or oversized entry")
            total += item.size
            target.parent.mkdir(parents=True, exist_ok=True)
            data = bundle.extractfile(item)
            if data is None:
                raise RepositoryError("snapshot entry unavailable")
            with data, target.open("xb") as output:
                shutil.copyfileobj(data, output, length=65536)
            target.chmod(0o440)


def _seal_snapshot(staging):
    directories = (entry for entry in staging.rglob("*") if entry.is_dir())
    for directory in sorted(directories, key=lambda entry: len(entry.parts), reverse=True):
        directory.chmod(0o550)
    staging.chmod(0o550)


def _remove_staging_snapshot(staging):
    if not staging.exists():
        return
    staging.chmod(0o700)
    for entry in staging.rglob("*"):
        if entry.is_dir() and not entry.is_symlink():
            entry.chmod(0o700)
    shutil.rmtree(staging)


def install_transferred_snapshot(source, root, *, assignment_id, repository_id, revision, content_sha256):
    """Install verified snapshot data atomically under its immutable assignment binding."""
    if (not _IDENTIFIER.fullmatch(assignment_id) or not _IDENTIFIER.fullmatch(repository_id)
            or not _COMMIT.fullmatch(revision) or not re.fullmatch(r"[0-9a-f]{64}", content_sha256)):
        raise RepositoryError("invalid transferred snapshot identity")
    key = hashlib.sha256(f"{assignment_id}\0{repository_id}\0{revision}".encode()).hexdigest()
    root.mkdir(parents=True, mode=0o700, exist_ok=True)
    target = root / key
    staging = Path(tempfile.mkdtemp(prefix=f".{key}.", dir=root))
    try:
        _extract_snapshot(source, staging)
        _seal_snapshot(staging)
        if snapshot_content_digest(staging) != content_sha256:
            raise RepositoryError("transferred snapshot content identity mismatch")
        installed = target.exists() or target.is_symlink()
        if installed and snapshot_content_digest(target) != content_sha256:
            raise RepositoryError("installed snapshot content identity mismatch")
        _install_snapshot_marker(target.with_name(target.name + ".commit"), revision)
        _install_snapshot_marker(target.with_name(target.name + ".content"), content_sha256)
        if not installed:
            staging.rename(target)
        return WorkspaceSnapshot(key, target, revision, repository_id, "read", assignment_id, content_sha256)
    except (OSError, tarfile.TarError, UnicodeError) as error:
        raise RepositoryError("transferred snapshot could not be installed") from error
    finally:
        _remove_staging_snapshot(staging)


def _install_snapshot_marker(marker, value):
    if marker.exists() or marker.is_symlink():
        if marker.is_symlink() or not marker.is_file() or marker.read_text(encoding="ascii") != value:
            raise RepositoryError("installed snapshot identity mismatch")
        return
    with tempfile.NamedTemporaryFile(mode="w", encoding="ascii", dir=marker.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(value)
            output.flush()
            temporary.chmod(0o440)
            os.link(temporary, marker)
        finally:
            temporary.unlink()


class RepositoryBroker:
    def __init__(self, registrations: dict[str, RepositoryRegistration], root: Path,
                 provider_verifier):
        self.registrations = dict(registrations)
        self.root = Path(root).resolve()
        if not callable(provider_verifier):
            raise TypeError("provider_verifier must be a trusted callback")
        self.provider_verifier = provider_verifier

    def verify_ready(self) -> bool:
        """Check configured HTTPS credential mounts before V3 admission."""
        for registration in self.registrations.values():
            if not registration.canonical_remote.startswith("https://"):
                return False
            credential_file = registration.credential_file
            if (credential_file is None or credential_file.is_symlink() or not credential_file.is_file()
                    or credential_file.stat().st_mode & 0o077):
                return False
            try:
                credential = credential_file.read_text(encoding="ascii").strip()
            except (OSError, UnicodeError):
                return False
            if not credential.startswith("Authorization: ") or "\n" in credential or len(credential) > 4096:
                return False
        return bool(self.registrations)

    def _git_env(self, credential_file: Path | None = None) -> dict[str, str]:
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(self.root / "empty-home"),
               "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
               "GIT_TERMINAL_PROMPT": "0", "GIT_LFS_SKIP_SMUDGE": "1"}
        if credential_file is not None:
            try:
                credential = credential_file.read_text(encoding="ascii").strip()
            except (OSError, UnicodeError):
                raise RepositoryError("repository credential unavailable") from None
            if not credential.startswith("Authorization: ") or "\n" in credential or len(credential) > 4096:
                raise RepositoryError("repository credential invalid")
            env.update({"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "http.extraHeader",
                        "GIT_CONFIG_VALUE_0": credential})
        return env

    def _git(self, *args: str, cwd: Path | None = None, credential_file: Path | None = None) -> str:
        result = subprocess.run(["git", "-c", "core.hooksPath=/dev/null", "-c", "protocol.file.allow=always", "-c", "http.followRedirects=false", *args],
                                cwd=cwd, env=self._git_env(credential_file), stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=60)
        if result.returncode:
            raise RepositoryError("repository operation failed")
        return result.stdout.strip()

    def _verify_tree_modes(self, mirror: Path, revision: str) -> None:
        # Object modes have a fixed width, so checking the limit needs no path buffering.
        limit = 10000 * len(b"100644\n")
        with subprocess.Popen(
            ["git", "--git-dir", str(mirror), "ls-tree", "-r", "--format=%(objectmode)", revision],
            env=self._git_env(), stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        ) as process:
            timer = Timer(60, process.kill)
            timer.start()
            try:
                modes = process.stdout.read(limit + 1)
                if len(modes) > limit:
                    process.kill()
                    raise RepositoryError("snapshot has too many entries")
                if process.wait() != 0:
                    raise RepositoryError("snapshot tree verification failed")
            finally:
                timer.cancel()
                timer.join()
        if any(mode not in {b"100644", b"100755"} for mode in modes.splitlines()):
            raise RepositoryError("repository snapshot contains an unsupported file type")

    def _export_snapshot(self, mirror: Path, revision: str, path: Path) -> None:
        staging = Path(tempfile.mkdtemp(prefix=f".{path.name}.", dir=path.parent))
        process = subprocess.Popen(
            ["git", "--git-dir", str(mirror), "archive", "--format=tar", revision],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)

        try:
            _extract_snapshot(process.stdout, staging)
            if process.wait(timeout=60) != 0:
                raise RepositoryError("snapshot export failed")
            _seal_snapshot(staging)
            marker = path.with_name(path.name + ".commit")
            marker_tmp = marker.with_name(marker.name + f".{os.getpid()}.tmp")
            marker_tmp.write_text(revision, encoding="ascii")
            marker_tmp.chmod(0o440)
            os.replace(marker_tmp, marker)
            os.rename(staging, path)
        except (tarfile.TarError, OSError, subprocess.SubprocessError):
            raise RepositoryError("snapshot export invalid") from None
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            process.stdout.close()
            _remove_staging_snapshot(staging)

    def prepare(self, assignment_id: str, repository_id: str, revision: str,
                mode: str, grant: RepositoryGrant) -> WorkspaceSnapshot:
        if mode == "write":
            raise RepositoryError("writable workspaces are disabled for beta2")
        if mode != "read":
            raise RepositoryError("unsupported workspace mode")
        registration = self.registrations.get(repository_id)
        if (registration is None or grant.assignment_id != assignment_id
                or grant.repository_id != repository_id or revision not in registration.allowed_revisions
                or revision != grant.starting_commit
                or "read" not in grant.actions or grant.actions - {"read"}
                ):
            raise RepositoryError("repository grant or revision rejected")
        try:
            identity_valid = self.provider_verifier(registration.canonical_remote, registration.provider_id)
        except Exception:
            identity_valid = False
        if identity_valid is not True:
            raise RepositoryError("provider identity could not be verified")
        if registration.canonical_remote.startswith("https://"):
            credential_file = registration.credential_file
            if (credential_file is None or credential_file.is_symlink() or not credential_file.is_file()
                    or credential_file.stat().st_mode & 0o077):
                raise RepositoryError("repository credential mount is unavailable")
        self.root.mkdir(parents=True, exist_ok=True)
        key = hashlib.sha256(f"{assignment_id}\0{repository_id}\0{revision}".encode()).hexdigest()
        mirror = self.root / "mirrors" / f"{repository_id}.git"
        mirror.parent.mkdir(parents=True, exist_ok=True)
        if not mirror.exists():
            self._git("init", "--bare", str(mirror))
            self._git("--git-dir", str(mirror), "remote", "add", "origin", registration.canonical_remote)
        configured = self._git("--git-dir", str(mirror), "remote", "get-url", "origin")
        if configured != registration.canonical_remote:
            raise RepositoryError("configured repository identity mismatch")
        self._git("--git-dir", str(mirror), "-c", "fetch.recurseSubmodules=false", "fetch", "--no-tags", "--no-recurse-submodules", "origin", revision, credential_file=registration.credential_file)
        actual = self._git("--git-dir", str(mirror), "rev-parse", "--verify", f"{revision}^{{commit}}")
        if actual != revision:
            raise RepositoryError("repository commit pin mismatch")
        self._verify_tree_modes(mirror, revision)
        path = self.root / ("snapshots" if mode == "read" else "workspaces") / key
        if path.is_symlink():
            raise RepositoryError("workspace path is unsafe")
        if path.exists():
            if mode == "read":
                marker = path.with_name(path.name + ".commit")
                if (path / ".git").exists() or marker.is_symlink() or not marker.is_file():
                    raise RepositoryError("snapshot identity conflict")
                if marker.read_text(encoding="ascii") != revision:
                    raise RepositoryError("snapshot commit mismatch")
                if any(entry.is_symlink() for entry in path.rglob("*")):
                    raise RepositoryError("snapshot contains an unsafe path")
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            self._export_snapshot(mirror, revision, path)
        if mode == "read":
            if (path / ".git").exists():
                raise RepositoryError("read snapshot exposes Git metadata")
        return WorkspaceSnapshot(key, path, actual, repository_id, mode, assignment_id,
                                 snapshot_content_digest(path))
