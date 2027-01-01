"""Private Unix-socket API and HTTPS identity checks for the V3 fetch broker."""

from __future__ import annotations

import http.client
import json
import re
import threading
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

from .repositories_v3 import RepositoryBroker, RepositoryError, RepositoryGrant, WorkspaceSnapshot
from .limits_v3 import MIB, filesystem_ceiling



class FetchServiceError(RuntimeError):
    """The trusted broker rejected or could not complete a request."""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


class GitHubProviderVerifier:
    """Verify a canonical github.com remote against its stable API repository ID."""

    def __init__(self, credential_files: dict[str, Path], timeout: float = 5):
        self.credential_files = dict(credential_files)
        self.timeout = timeout
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())

    def __call__(self, remote: str, provider_id: str) -> bool:
        parts = urlsplit(remote)
        if (parts.scheme != "https" or parts.hostname != "github.com" or parts.port is not None
                or parts.username is not None or parts.password is not None
                or parts.query or parts.fragment or not provider_id.isdecimal()):
            return False
        path = parts.path.removesuffix(".git").strip("/")
        segments = path.split("/")
        if (len(segments) != 2 or not all(segments)
                or any(re.fullmatch(r"[A-Za-z0-9_.-]+", segment) is None for segment in segments)):
            return False
        credential_file = self.credential_files.get(remote)
        if credential_file is None:
            return False
        try:
            credential = _read_header(credential_file)
        except (OSError, UnicodeError, ValueError):
            return False
        url = f"https://api.github.com/repos/{segments[0]}/{segments[1]}"
        request = urllib.request.Request(url, headers={
            "Accept": "application/vnd.github+json",
            "Authorization": credential.removeprefix("Authorization: ").strip(),
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "codex-dot-connector-v3-fetch-broker",
        })
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                if response.status != 200 or response.geturl() != url:
                    return False
                payload = response.read(65537)
            if len(payload) > 65536:
                return False
            data = json.loads(payload)
        except (OSError, ValueError, json.JSONDecodeError, urllib.error.URLError, http.client.HTTPException):
            return False
        return (isinstance(data, dict) and type(data.get("id")) is int
                and str(data["id"]) == provider_id and isinstance(data.get("full_name"), str)
                and data["full_name"].casefold() == "/".join(segments).casefold())


class LocalRepositoryFetcher:
    """Prepare snapshots inside the credential-owning controller."""

    def __init__(self, broker: RepositoryBroker, grants: dict[str, RepositoryGrant], *,
                 disk_limit_mb: int | None = None):
        self.broker = broker
        self.grants = dict(grants)
        self.disk_limit_mb = disk_limit_mb
        self._prepare_lock = threading.Lock()

    @classmethod
    def from_config(cls, config, root: Path):
        registrations = {item.repository_id: item for item in config.repositories}
        for registration in config.repositories:
            parts = urlsplit(registration.canonical_remote)
            if (parts.scheme != "https" or parts.hostname != "github.com" or parts.port is not None
                    or parts.username is not None or not registration.provider_id.isdecimal()):
                raise FetchServiceError("repository provider is unsupported")
        grants = {item.assignment_id: RepositoryGrant(
            item.assignment_id, item.repository_id, item.starting_commit, item.actions,
            item.grant_revision, item.base_ref,
        ) for item in config.grants}
        verifier = GitHubProviderVerifier({
            item.canonical_remote: item.credential_file for item in config.repositories
            if item.credential_file is not None
        })
        return cls(RepositoryBroker(registrations, root, verifier), grants, disk_limit_mb=config.disk_limit_mb)

    def readiness(self) -> bool:
        if self.disk_limit_mb is not None:
            try:
                paths = (self.broker.root, self.broker.root / "snapshots")
                if filesystem_ceiling(paths) > self.disk_limit_mb * MIB:
                    return False
            except OSError:
                return False
        return (self.broker.verify_ready() and bool(self.grants)
                and all(grant.actions == {"read"}
                        and grant.repository_id in self.broker.registrations
                        and grant.starting_commit in self.broker.registrations[grant.repository_id].allowed_revisions
                        for grant in self.grants.values()))

    def prepare(self, assignment_id: str, repository_id: str, revision: str) -> WorkspaceSnapshot:
        grant = self.grants.get(assignment_id)
        if grant is None or grant.repository_id != repository_id or grant.starting_commit != revision:
            raise FetchServiceError("grant mismatch")
        with self._prepare_lock:
            if self.disk_limit_mb is not None and not self.readiness():
                raise FetchServiceError("repository storage limits are unavailable")
            return self.broker.prepare(assignment_id, repository_id, revision, "read", grant)


def _read_header(path: Path) -> str:
    if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
        raise ValueError("unsafe credential mount")
    value = path.read_text(encoding="ascii").strip()
    if not value.startswith("Authorization: ") or "\n" in value or len(value) > 4096:
        raise ValueError("invalid credential")
    return value
