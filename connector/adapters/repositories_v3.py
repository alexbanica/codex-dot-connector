"""Trusted repository registry and isolated workspace preparation."""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


_COMMIT = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})\Z")
_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")


@dataclass(frozen=True, slots=True)
class RepositoryRegistration:
    repository_id: str
    canonical_remote: str
    provider_id: str
    allowed_revisions: frozenset[str]
    access_ceiling: str = "read"

    def __post_init__(self) -> None:
        parts = urlsplit(self.canonical_remote)
        if (not _IDENTIFIER.fullmatch(self.repository_id) or not self.provider_id
                or parts.scheme not in {"https", "ssh", "file"} or (parts.scheme != "file" and not parts.hostname)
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


class RepositoryError(RuntimeError):
    """A configured repository cannot be safely prepared."""


class RepositoryBroker:
    def __init__(self, registrations: dict[str, RepositoryRegistration], root: Path,
                 provider_verifier):
        self.registrations = dict(registrations)
        self.root = Path(root).resolve()
        if not callable(provider_verifier):
            raise TypeError("provider_verifier must be a trusted callback")
        self.provider_verifier = provider_verifier

    def _git(self, *args: str, cwd: Path | None = None) -> str:
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(self.root / "empty-home"),
               "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
               "GIT_TERMINAL_PROMPT": "0", "GIT_LFS_SKIP_SMUDGE": "1"}
        result = subprocess.run(["git", "-c", "core.hooksPath=/dev/null", "-c", "protocol.file.allow=always", *args],
                                cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=60)
        if result.returncode:
            raise RepositoryError("repository operation failed")
        return result.stdout.strip()

    def _export_snapshot(self, mirror: Path, revision: str, path: Path) -> None:
        staging = Path(tempfile.mkdtemp(prefix=f".{path.name}.", dir=path.parent))
        process = subprocess.Popen(
            ["git", "--git-dir", str(mirror), "archive", "--format=tar", revision],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)

        class LimitedArchive:
            total = 0

            def read(self, size=-1):
                remaining = 128 * 1024 * 1024 - self.total
                if remaining < 0:
                    raise RepositoryError("snapshot exceeds size limit")
                chunk = process.stdout.read(min(size, remaining + 1) if size >= 0 else remaining + 1)
                self.total += len(chunk)
                if self.total > 128 * 1024 * 1024:
                    raise RepositoryError("snapshot exceeds size limit")
                return chunk

        try:
            with tarfile.open(fileobj=LimitedArchive(), mode="r|") as bundle:
                for item_number, item in enumerate(bundle, start=1):
                    if item_number > 10000:
                        raise RepositoryError("snapshot has too many entries")
                    relative = Path(item.name)
                    if relative.is_absolute() or ".." in relative.parts or item.issym() or item.islnk() or not (item.isdir() or item.isfile()):
                        raise RepositoryError("snapshot contains an unsafe path")
                    target = staging / relative
                    if item.isdir():
                        target.mkdir(parents=True, exist_ok=True)
                        continue
                    target.parent.mkdir(parents=True, exist_ok=True)
                    source = bundle.extractfile(item)
                    if source is None:
                        raise RepositoryError("snapshot entry unavailable")
                    with source, target.open("xb") as output:
                        shutil.copyfileobj(source, output, length=65536)
                    target.chmod(0o500 if item.mode & 0o111 else 0o400)
            if process.wait(timeout=60) != 0:
                raise RepositoryError("snapshot export failed")
            for directory in sorted((candidate for candidate in staging.rglob("*") if candidate.is_dir()),
                                    key=lambda candidate: len(candidate.parts), reverse=True):
                directory.chmod(0o500)
            marker = path.with_name(path.name + ".commit")
            marker_tmp = marker.with_name(marker.name + f".{os.getpid()}.tmp")
            marker_tmp.write_text(revision, encoding="ascii")
            marker_tmp.chmod(0o400)
            os.replace(marker_tmp, marker)
            staging.chmod(0o500)
            os.rename(staging, path)
        except (tarfile.TarError, OSError, subprocess.SubprocessError):
            raise RepositoryError("snapshot export invalid") from None
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            if staging.exists():
                for item in staging.rglob("*"):
                    if item.is_dir() and not item.is_symlink():
                        item.chmod(0o700)
                    elif not item.is_symlink():
                        item.chmod(0o600)
                staging.chmod(0o700)
                shutil.rmtree(staging, ignore_errors=True)

    def prepare(self, assignment_id: str, repository_id: str, revision: str,
                mode: str, grant: RepositoryGrant) -> WorkspaceSnapshot:
        if mode == "write":
            raise RepositoryError("writable workspaces are disabled until metadata-free review import is available")
        if mode != "read":
            raise RepositoryError("unsupported workspace mode")
        registration = self.registrations.get(repository_id)
        if (registration is None or grant.assignment_id != assignment_id
                or grant.repository_id != repository_id or revision not in registration.allowed_revisions
                or revision != grant.starting_commit
                or "read" not in grant.actions
                ):
            raise RepositoryError("repository grant or revision rejected")
        try:
            identity_valid = self.provider_verifier(registration.canonical_remote, registration.provider_id)
        except Exception:
            identity_valid = False
        if identity_valid is not True:
            raise RepositoryError("provider identity could not be verified")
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
        self._git("--git-dir", str(mirror), "-c", "fetch.recurseSubmodules=false", "fetch", "--no-tags", "--no-recurse-submodules", "origin", revision)
        actual = self._git("--git-dir", str(mirror), "rev-parse", "--verify", f"{revision}^{{commit}}")
        if actual != revision:
            raise RepositoryError("repository commit pin mismatch")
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
        return WorkspaceSnapshot(key, path, actual, repository_id, mode, assignment_id)
