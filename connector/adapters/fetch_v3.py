"""Private Unix-socket API and HTTPS identity checks for the V3 fetch broker."""

from __future__ import annotations

import http.client
import json
import re
import socket
import socketserver
import stat
import struct
import threading
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

from .repositories_v3 import RepositoryBroker, RepositoryError, RepositoryGrant, WorkspaceSnapshot
from .limits_v3 import INFERENCE_DISK_MIB, MIB, filesystem_ceiling

_MAX_MESSAGE = 16384
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
_COMMIT = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})\Z")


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


class RepositoryFetchService:
    """Serve the preceding private broker socket while its callers migrate."""

    def __init__(self, socket_path: Path, broker: RepositoryBroker, grants: dict[str, RepositoryGrant],
                 *, controller_uid: int | None = None, disk_limit_mb: int | None = None):
        self.socket_path = Path(socket_path)
        self.controller_uid = controller_uid
        self.fetcher = LocalRepositoryFetcher(
            broker, grants, disk_limit_mb=None if disk_limit_mb is None else disk_limit_mb - INFERENCE_DISK_MIB,
        )
        self._server = None

    @classmethod
    def from_config(cls, config, root: Path):
        fetcher = LocalRepositoryFetcher.from_config(config, root)
        return cls(config.broker_socket_path, fetcher.broker, fetcher.grants, controller_uid=12001,
                   disk_limit_mb=config.disk_limit_mb)

    def readiness(self) -> bool:
        return self.fetcher.readiness()

    def serve_forever(self):
        path = self.socket_path
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o2770)
        if path.exists() or path.is_symlink():
            raise FetchServiceError("broker socket path already exists")
        owner = self

        class Handler(socketserver.StreamRequestHandler):
            timeout = 5

            def handle(self):
                if owner.controller_uid is not None:
                    try:
                        authentication = self.request.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED,
                                                                 struct.calcsize("3i"))
                        _, peer_uid, _ = struct.unpack("3i", authentication)
                    except (AttributeError, OSError, struct.error):
                        return
                    if peer_uid != owner.controller_uid:
                        return
                raw = self.rfile.readline(_MAX_MESSAGE + 1)
                if len(raw) > _MAX_MESSAGE or not raw.endswith(b"\n"):
                    self._reply({"ok": False, "error": "invalid_request"})
                    return
                try:
                    request = json.loads(raw)
                    response = owner._dispatch(request)
                except (ValueError, KeyError, TypeError, RepositoryError, FetchServiceError):
                    response = {"ok": False, "error": "broker_request_rejected"}
                self._reply(response)

            def _reply(self, value):
                self.wfile.write(json.dumps(value, separators=(",", ":")).encode() + b"\n")

        class Server(socketserver.UnixStreamServer):
            allow_reuse_address = False

        server = Server(str(path), Handler)
        path.chmod(0o660)
        self._server = server
        try:
            server.serve_forever()
        finally:
            server.server_close()
            self._server = None
            path.unlink(missing_ok=True)

    def shutdown(self):
        if self._server is not None:
            self._server.shutdown()

    def _dispatch(self, request) -> dict:
        if not isinstance(request, dict) or type(request.get("version")) is not int or request["version"] != 3:
            raise FetchServiceError("invalid request")
        if request == {"version": 3, "operation": "readiness"}:
            return {"ok": True, "ready": self.readiness()}
        expected = {"version", "operation", "assignment_id", "repository_id", "revision"}
        if set(request) != expected or request["operation"] != "prepare":
            raise FetchServiceError("invalid request")
        assignment_id, repository_id, revision = (request[key] for key in ("assignment_id", "repository_id", "revision"))
        if (not isinstance(assignment_id, str) or not _ID.fullmatch(assignment_id)
                or not isinstance(repository_id, str) or not _ID.fullmatch(repository_id)
                or not isinstance(revision, str) or not _COMMIT.fullmatch(revision)):
            raise FetchServiceError("invalid request")
        snapshot = self.fetcher.prepare(assignment_id, repository_id, revision)
        return {"ok": True, "snapshot": _snapshot_json(snapshot)}


class RepositoryFetchClient:
    """Typed caller for the controller-to-broker Unix socket boundary."""

    def __init__(self, socket_path: Path, timeout: float = 10, *, expected_uid: int | None = None):
        self.socket_path = Path(socket_path)
        self.timeout = timeout
        self.expected_uid = expected_uid

    def readiness(self) -> bool:
        response = self._request({"version": 3, "operation": "readiness"})
        return response.get("ready") is True

    def prepare(self, assignment_id: str, repository_id: str, revision: str) -> WorkspaceSnapshot:
        response = self._request({"version": 3, "operation": "prepare", "assignment_id": assignment_id,
                                  "repository_id": repository_id, "revision": revision})
        snapshot = response.get("snapshot")
        if not isinstance(snapshot, dict) or set(snapshot) != {
                "workspace_id", "path", "commit", "repository_id", "mode", "assignment_id"}:
            raise FetchServiceError("invalid broker response")
        try:
            result = WorkspaceSnapshot(snapshot["workspace_id"], Path(snapshot["path"]), snapshot["commit"],
                                       snapshot["repository_id"], snapshot["mode"], snapshot["assignment_id"])
        except (TypeError, ValueError):
            raise FetchServiceError("invalid broker response") from None
        if (not isinstance(result.workspace_id, str) or not _ID.fullmatch(result.workspace_id)
                or not result.path.is_absolute() or result.assignment_id != assignment_id
                or result.repository_id != repository_id or result.commit != revision or result.mode != "read"):
            raise FetchServiceError("broker response binding mismatch")
        return result

    def _request(self, request: dict) -> dict:
        payload = json.dumps(request, separators=(",", ":")).encode() + b"\n"
        if len(payload) > _MAX_MESSAGE:
            raise FetchServiceError("request exceeds limit")
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(self.timeout)
        try:
            connection.connect(str(self.socket_path))
            if self.expected_uid is not None:
                credentials = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED,
                                                    struct.calcsize("3i"))
                if struct.unpack("3i", credentials)[1] != self.expected_uid:
                    raise FetchServiceError("broker service identity mismatch")
            connection.sendall(payload)
            with connection.makefile("rb") as stream:
                raw = stream.readline(_MAX_MESSAGE + 1)
            if len(raw) > _MAX_MESSAGE or not raw.endswith(b"\n"):
                raise FetchServiceError("invalid broker response")
            response = json.loads(raw)
        except (OSError, ValueError, json.JSONDecodeError) as error:
            raise FetchServiceError("broker unavailable or response invalid") from error
        finally:
            connection.close()
        if not isinstance(response, dict) or response.get("ok") is not True:
            raise FetchServiceError("broker rejected request")
        return response


def _read_header(path: Path) -> str:
    if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
        raise ValueError("unsafe credential mount")
    value = path.read_text(encoding="ascii").strip()
    if not value.startswith("Authorization: ") or "\n" in value or len(value) > 4096:
        raise ValueError("invalid credential")
    return value


def _snapshot_json(snapshot: WorkspaceSnapshot) -> dict:
    return {"workspace_id": snapshot.workspace_id, "path": str(snapshot.path), "commit": snapshot.commit,
            "repository_id": snapshot.repository_id, "mode": snapshot.mode,
            "assignment_id": snapshot.assignment_id}
