"""Controller-only configuration and runtime secret loading."""

import re
import tomllib
from dataclasses import dataclass
from pathlib import Path

from .adapters.protocol_v3 import UUID_RE
from .adapters.repositories_v3 import RepositoryRegistration
from .domain.v3 import issue_creation_time


@dataclass(frozen=True)
class ControllerConfig:
    owner: str
    repository: str
    repository_id: int
    heartbeat_issue: int
    reporter_user_id: int
    allowed_user_ids: frozenset[int]
    allowed_app_ids: frozenset[int] | None = None
    state_dir: Path = Path("/var/lib/connector")
    socket_path: Path = Path("/run/codex-dot/worker.sock")
    poll_seconds: int = 15
    request_timeout: int = 10
    reconcile_seconds: int = 60
    shutdown_seconds: int = 30
    v2_enabled: bool = False
    v3: "V3Config | None" = None

    @property
    def shares_reporter_identity(self) -> bool:
        return self.reporter_user_id in self.allowed_user_ids

    def __post_init__(self) -> None:
        if self.v3 is None:
            object.__setattr__(self, "v3", V3Config())
        if type(self.v2_enabled) is not bool:
            raise ValueError("invalid_config")
        if self.v2_enabled and (not self.allowed_user_ids or not all(map(_positive_id, self.allowed_user_ids))):
            raise ValueError("invalid_config")
        if self.v3.enabled and (
            not self.allowed_app_ids
            or not self.v3.operator_user_ids <= self.allowed_user_ids
            or not self.v3.operator_app_ids <= self.allowed_app_ids
        ):
            raise ValueError("invalid_config")
        if (self.v2_enabled or self.shares_reporter_identity) and (
            not self.allowed_app_ids or not all(map(_positive_id, self.allowed_app_ids))
        ):
            raise ValueError("invalid_config")


@dataclass(frozen=True, slots=True)
class AssignmentGrantV3:
    assignment_id: str
    instruction_sha256: str
    repository_id: str
    starting_commit: str
    permitted_roles: frozenset[str]
    actions: frozenset[str]
    grant_revision: int
    authorized_user_id: int
    authorized_app_id: int
    base_ref: str | None = None


@dataclass(frozen=True, slots=True)
class RoleProfileV3:
    role: str
    definition_sha256: str


@dataclass(frozen=True, slots=True)
class V3Config:
    enabled: bool = False
    operator_user_ids: frozenset[int] = frozenset()
    operator_app_ids: frozenset[int] = frozenset()
    repositories: tuple[RepositoryRegistration, ...] = ()
    grants: tuple[AssignmentGrantV3, ...] = ()
    workflow_bundle_dir: Path | None = None
    workflow_bundle_sha256: str | None = None
    broker_socket_path: Path | None = None
    worker_socket_path: Path | None = None
    workflow_revision: str | None = None
    queue_cutover: str | None = None
    role_profiles: tuple[RoleProfileV3, ...] = ()
    max_assignments: int = 16
    max_live_sessions: int = 8
    max_queue_size: int = 64
    cpu_quota_millis: int = 4000
    memory_limit_mb: int = 2048
    process_limit: int = 128
    runtime_limit_seconds: int = 3600
    disk_limit_mb: int = 4096
    output_limit_bytes: int = 1048576
    pi_memory_limit_mb: int = 8192

    @property
    def repository_map(self):
        return {registration.repository_id: registration for registration in self.repositories}

    @property
    def grant_map(self):
        return {grant.assignment_id: grant for grant in self.grants}

    @property
    def role_profile_map(self):
        return {profile.role: profile for profile in self.role_profiles}


def _positive_id(value):
    return type(value) is int and 0 < value < 2**63


def _ids(values):
    if not isinstance(values, list) or not values or not all(map(_positive_id, values)):
        raise ValueError("invalid_config")
    if len(set(values)) != len(values):
        raise ValueError("invalid_config")
    return frozenset(values)


def load_controller_config(path="/etc/connector/config.toml"):
    with open(path, "rb") as stream:
        raw = tomllib.load(stream)
    names = {
        "owner": r"[A-Za-z0-9][A-Za-z0-9-]{0,38}",
        "repository": r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,99}",
    }
    identifiers = {"repository_id", "heartbeat_issue", "reporter_user_id"}
    limits = {
        "poll_seconds": (1, 300),
        "request_timeout": (1, 15),
        "reconcile_seconds": (1, 600),
        "shutdown_seconds": (1, 60),
    }
    required = names.keys() | identifiers | {"allowed_user_ids"}
    if not required <= raw.keys() or raw.keys() - required - limits.keys() - {"allowed_app_ids", "v2_enabled", "v3"}:
        raise ValueError("invalid_config")
    for key, pattern in names.items():
        if not isinstance(raw[key], str) or re.fullmatch(pattern, raw[key]) is None:
            raise ValueError("invalid_config")
    if not all(_positive_id(raw[key]) for key in identifiers):
        raise ValueError("invalid_config")
    raw["allowed_user_ids"] = _ids(raw["allowed_user_ids"])
    if "allowed_app_ids" in raw:
        raw["allowed_app_ids"] = _ids(raw["allowed_app_ids"])
    for key, (minimum, maximum) in limits.items():
        if key in raw and not (type(raw[key]) is int and minimum <= raw[key] <= maximum):
            raise ValueError("invalid_config")
    v3_raw = raw.pop("v3", None)
    raw["v3"] = _parse_v3(v3_raw)
    return ControllerConfig(**raw)


def read_github_token(path="/run/secrets/github_token"):
    with open(path, "rb") as stream:
        token = stream.read(1025).rstrip(b"\r\n")
    if not token or len(token) > 1024 or any(byte < 33 or byte > 126 for byte in token):
        raise ValueError("invalid_secret")
    return token.decode("ascii")


def _parse_v3(value):
    if value is None:
        return V3Config()
    if not isinstance(value, dict):
        raise ValueError("invalid_config")
    allowed = {
        "enabled", "operator_user_ids", "operator_app_ids", "repositories", "grants",
        "workflow_bundle_dir", "workflow_bundle_sha256", "broker_socket_path",
        "worker_socket_path", "workflow_revision", "role_profiles", "queue_cutover",
        "max_assignments", "max_live_sessions", "max_queue_size", "cpu_quota_millis",
        "memory_limit_mb", "process_limit", "runtime_limit_seconds", "disk_limit_mb",
        "output_limit_bytes", "pi_memory_limit_mb",
    }
    if value.keys() - allowed:
        raise ValueError("invalid_config")
    enabled = value.get("enabled", False)
    if type(enabled) is not bool:
        raise ValueError("invalid_config")
    user_ids = _optional_ids(value.get("operator_user_ids", []))
    app_ids = _optional_ids(value.get("operator_app_ids", []))
    if enabled and (not user_ids or not app_ids):
        raise ValueError("invalid_config")
    bundle_dir = _absolute_path(value.get("workflow_bundle_dir"))
    socket_path = _absolute_path(value.get("broker_socket_path"))
    worker_socket_path = _absolute_path(value.get("worker_socket_path"))
    role_names = {
        "architect", "code-reviewer", "contract-reviewer", "default", "developer",
        "diagnostician", "documentation-writer", "explorer", "plan-readiness-reviewer",
        "qa-agent", "security-reviewer",
    }
    workflow_revision = value.get("workflow_revision")
    if workflow_revision is not None and (
        not isinstance(workflow_revision, str)
        or re.fullmatch(r"[0-9a-f]{40}", workflow_revision) is None
    ):
        raise ValueError("invalid_config")
    if enabled and workflow_revision is None:
        raise ValueError("invalid_config")
    role_rows = value.get("role_profiles", [])
    if not isinstance(role_rows, list) or len(role_rows) > len(role_names):
        raise ValueError("invalid_config")
    role_profiles = []
    configured_roles = set()
    for row in role_rows:
        if (not isinstance(row, dict) or row.keys() != {"role", "definition_sha256"}
                or not isinstance(row["role"], str) or row["role"] not in role_names
                or row["role"] in configured_roles
                or not isinstance(row["definition_sha256"], str)
                or re.fullmatch(r"[0-9a-f]{64}", row["definition_sha256"]) is None):
            raise ValueError("invalid_config")
        role_profiles.append(RoleProfileV3(row["role"], row["definition_sha256"]))
        configured_roles.add(row["role"])
    if enabled and not role_profiles:
        raise ValueError("invalid_config")
    bundle_digest = value.get("workflow_bundle_sha256")
    if bundle_digest is not None and (not isinstance(bundle_digest, str) or re.fullmatch(r"[0-9a-f]{64}", bundle_digest) is None):
        raise ValueError("invalid_config")
    if enabled and (bundle_dir is None or socket_path is None or worker_socket_path is None
                    or bundle_digest is None):
        raise ValueError("invalid_config")
    if enabled and (
        bundle_dir != Path("/var/lib/connector-v3-workflow")
        or socket_path != Path("/run/codex-dot/repository-broker.sock")
        or worker_socket_path != Path("/run/codex-dot/worker-v3.sock")
    ):
        raise ValueError("invalid_config")

    repository_rows = value.get("repositories", [])
    if not isinstance(repository_rows, list) or len(repository_rows) > 64:
        raise ValueError("invalid_config")
    repositories = []
    repository_ids = set()
    for row in repository_rows:
        if not isinstance(row, dict) or row.keys() not in ({"repository_id", "canonical_remote", "provider_id", "allowed_revisions", "access_ceiling"}, {"repository_id", "canonical_remote", "provider_id", "allowed_revisions", "access_ceiling", "credential_file"}):
            raise ValueError("invalid_config")
        revisions = row["allowed_revisions"]
        if not isinstance(revisions, list) or len(revisions) > 256 or not all(isinstance(item, str) for item in revisions):
            raise ValueError("invalid_config")
        if (not all(isinstance(row[name], str) for name in ("repository_id", "canonical_remote", "provider_id", "access_ceiling"))
                or not all(isinstance(revision, str) for revision in revisions)):
            raise ValueError("invalid_config")
        if enabled and not row["canonical_remote"].startswith("https://"):
            raise ValueError("invalid_config")
        credential_file = _absolute_path(row.get("credential_file"))
        if enabled and (
            credential_file is None
            or not credential_file.is_relative_to(Path("/run/secrets/v3-repositories"))
        ):
            raise ValueError("invalid_config")
        registration = RepositoryRegistration(row["repository_id"], row["canonical_remote"],
                                              row["provider_id"], frozenset(revisions), row["access_ceiling"],
                                              credential_file)
        if registration.repository_id in repository_ids:
            raise ValueError("invalid_config")
        repository_ids.add(registration.repository_id)
        repositories.append(registration)

    grant_rows = value.get("grants", [])
    if not isinstance(grant_rows, list) or len(grant_rows) > 256:
        raise ValueError("invalid_config")
    grants = []
    assignment_ids = set()
    roles_allowed = {"architect", "code-reviewer", "contract-reviewer", "default", "developer",
                     "diagnostician", "documentation-writer", "explorer", "plan-readiness-reviewer",
                     "qa-agent", "security-reviewer"}
    actions_allowed = {"read", "write", "pull_request"}
    for row in grant_rows:
        keys = {"assignment_id", "instruction_sha256", "repository_id", "starting_commit",
                "permitted_roles", "actions", "grant_revision", "authorized_user_id", "authorized_app_id"}
        if not isinstance(row, dict) or row.keys() not in (keys, keys | {"base_ref"}):
            raise ValueError("invalid_config")
        assignment_id = row["assignment_id"]
        if (not isinstance(assignment_id, str) or UUID_RE.fullmatch(assignment_id) is None
                or assignment_id in assignment_ids or not isinstance(row["instruction_sha256"], str)
                or re.fullmatch(r"[0-9a-f]{64}", row["instruction_sha256"]) is None):
            raise ValueError("invalid_config")
        registration = next((item for item in repositories if item.repository_id == row["repository_id"]), None)
        roles = row["permitted_roles"]
        actions = row["actions"]
        if (registration is None or enabled and registration.access_ceiling != "read"
                or row["starting_commit"] not in registration.allowed_revisions
                or not isinstance(roles, list) or not roles
                or not all(isinstance(role, str) for role in roles) or len(set(roles)) != len(roles)
                or not set(roles) <= roles_allowed or not isinstance(actions, list) or not actions
                or enabled and not set(roles) <= configured_roles
                or not all(isinstance(action, str) for action in actions)
                or len(set(actions)) != len(actions) or not set(actions) <= actions_allowed
                or "read" not in actions or "write" in actions and registration.access_ceiling != "write"
                or "pull_request" in actions and "write" not in actions
                or enabled and actions != ["read"]
                or type(row["grant_revision"]) is not int or row["grant_revision"] < 1
                or not _positive_id(row["authorized_user_id"]) or row["authorized_user_id"] not in user_ids
                or not _positive_id(row["authorized_app_id"]) or row["authorized_app_id"] not in app_ids):
            raise ValueError("invalid_config")
        base_ref = row.get("base_ref")
        if base_ref is not None and (not isinstance(base_ref, str) or re.fullmatch(r"refs/heads/[A-Za-z0-9][A-Za-z0-9._/-]{0,180}", base_ref) is None):
            raise ValueError("invalid_config")
        if "pull_request" in actions and base_ref is None:
            raise ValueError("invalid_config")
        assignment_ids.add(assignment_id)
        grants.append(AssignmentGrantV3(assignment_id, row["instruction_sha256"], row["repository_id"],
                                        row["starting_commit"], frozenset(roles), frozenset(actions),
                                        row["grant_revision"], row["authorized_user_id"],
                                        row["authorized_app_id"], base_ref))

    bounds = {
        "max_assignments": (1, 64), "max_live_sessions": (1, 32), "max_queue_size": (1, 1024),
        "cpu_quota_millis": (100, 8000), "memory_limit_mb": (128, 8192), "process_limit": (8, 1024),
        "runtime_limit_seconds": (1, 86400), "disk_limit_mb": (64, 65536),
        "output_limit_bytes": (1024, 16777216), "pi_memory_limit_mb": (512, 8192),
    }
    limits = {}
    for name, (minimum, maximum) in bounds.items():
        number = value.get(name, getattr(V3Config(), name))
        if type(number) is not int or not minimum <= number <= maximum:
            raise ValueError("invalid_config")
        limits[name] = number
    if limits["max_live_sessions"] > limits["max_assignments"] or limits["max_assignments"] > limits["max_queue_size"]:
        raise ValueError("invalid_config")
    queue_cutover = value.get("queue_cutover")
    if queue_cutover is not None:
        issue_creation_time(queue_cutover)
    return V3Config(
        enabled=enabled,
        queue_cutover=queue_cutover,
        operator_user_ids=user_ids,
        operator_app_ids=app_ids,
        repositories=tuple(repositories),
        grants=tuple(grants),
        workflow_bundle_dir=bundle_dir,
        workflow_bundle_sha256=bundle_digest,
        broker_socket_path=socket_path,
        worker_socket_path=worker_socket_path,
        workflow_revision=workflow_revision,
        role_profiles=tuple(role_profiles),
        **limits,
    )


def _optional_ids(values):
    if not isinstance(values, list) or len(values) > 128 or not all(_positive_id(value) for value in values):
        raise ValueError("invalid_config")
    if len(set(values)) != len(values):
        raise ValueError("invalid_config")
    return frozenset(values)


def _absolute_path(value):
    if value is None:
        return None
    if not isinstance(value, str) or not value.startswith("/") or "\x00" in value or ".." in Path(value).parts:
        raise ValueError("invalid_config")
    return Path(value)
