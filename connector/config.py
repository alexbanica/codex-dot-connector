"""Controller-only configuration and runtime secret loading."""

import re
import tomllib
from dataclasses import dataclass
from pathlib import Path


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

    @property
    def shares_reporter_identity(self) -> bool:
        return self.reporter_user_id in self.allowed_user_ids

    def __post_init__(self) -> None:
        if type(self.v2_enabled) is not bool:
            raise ValueError("invalid_config")
        if self.v2_enabled and (not self.allowed_user_ids or not all(map(_positive_id, self.allowed_user_ids))):
            raise ValueError("invalid_config")
        if (self.v2_enabled or self.shares_reporter_identity) and (
            not self.allowed_app_ids or not all(map(_positive_id, self.allowed_app_ids))
        ):
            raise ValueError("invalid_config")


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
    if not required <= raw.keys() or raw.keys() - required - limits.keys() - {"allowed_app_ids", "v2_enabled"}:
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
    return ControllerConfig(**raw)


def read_github_token(path="/run/secrets/github_token"):
    with open(path, "rb") as stream:
        token = stream.read(1025).rstrip(b"\r\n")
    if not token or len(token) > 1024 or any(byte < 33 or byte > 126 for byte in token):
        raise ValueError("invalid_secret")
    return token.decode("ascii")
