"""Grant-checked, non-force branch and pull-request publication."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from .repositories_v3 import RepositoryGrant, WorkspaceSnapshot

_REF = re.compile(r"refs/heads/[A-Za-z0-9][A-Za-z0-9._/-]{0,180}\Z")
_COMMIT = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})\Z")


@dataclass(frozen=True, slots=True)
class PublicationResult:
    repository_id: str
    branch_ref: str
    commit: str
    base_ref: str
    pull_request_id: str
    pull_request_url: str


class PublicationProvider(Protocol):
    def branch_commit(self, repository_id: str, branch_ref: str) -> str | None: ...
    def commit_is_based_on(self, repository_id: str, commit: str, base_ref: str) -> bool: ...
    def topic_is_allowed(self, repository_id: str, branch_ref: str) -> bool: ...
    def create_branch(self, repository_id: str, branch_ref: str, commit: str) -> None:
        """Create a new ref or fail without updating its existing value."""
    def find_pull_request(self, repository_id: str, branch_ref: str,
                          base_ref: str) -> PublicationResult | None: ...
    def create_pull_request(self, repository_id: str, branch_ref: str,
                            base_ref: str) -> PublicationResult: ...


class PublicationError(RuntimeError):
    """Publication preconditions or reconciliation failed."""


class PublicationBroker:
    def __init__(self, provider: PublicationProvider, *,
                 grant_is_current: Callable[[RepositoryGrant], bool],
                 reviewed_commit: Callable[[WorkspaceSnapshot, str], bool]):
        self.provider = provider
        self.grant_is_current = grant_is_current
        self.reviewed_commit = reviewed_commit

    def publish(self, grant: RepositoryGrant, workspace: WorkspaceSnapshot, base_ref: str,
                branch_ref: str, accepted_commit: str) -> PublicationResult:
        repository_id = grant.repository_id
        if (not {"read", "write", "pull_request"} <= grant.actions
                or workspace.assignment_id != grant.assignment_id
                or workspace.repository_id != repository_id
                or workspace.commit != grant.starting_commit
                or workspace.mode != "write" or grant.base_ref != base_ref
                or not _REF.fullmatch(base_ref) or branch_ref == base_ref
                or branch_ref != f"refs/heads/connector/{grant.assignment_id}"
                or not _COMMIT.fullmatch(accepted_commit)):
            raise PublicationError("publication grant or identity rejected")
        self._verify_authority(grant, branch_ref)
        if self.reviewed_commit(workspace, accepted_commit) is not True:
            raise PublicationError("proposed commit does not match reviewed workspace")
        if not self.provider.commit_is_based_on(repository_id, accepted_commit, base_ref):
            raise PublicationError("proposed commit does not use approved base")

        current = self.provider.branch_commit(repository_id, branch_ref)
        if current not in (None, accepted_commit):
            raise PublicationError("topic branch has conflicting commit")
        if current is None:
            self._verify_authority(grant, branch_ref)
            try:
                self.provider.create_branch(repository_id, branch_ref, accepted_commit)
            except (OSError, PublicationError):
                if self.provider.branch_commit(repository_id, branch_ref) != accepted_commit:
                    raise PublicationError("branch publication outcome uncertain") from None
        if self.provider.branch_commit(repository_id, branch_ref) != accepted_commit:
            raise PublicationError("topic branch commit could not be verified")

        pr = self.provider.find_pull_request(repository_id, branch_ref, base_ref)
        if pr is None:
            self._verify_authority(grant, branch_ref)
            try:
                pr = self.provider.create_pull_request(repository_id, branch_ref, base_ref)
            except (OSError, PublicationError):
                pr = self.provider.find_pull_request(repository_id, branch_ref, base_ref)
        if (not isinstance(pr, PublicationResult) or not pr.pull_request_id or not pr.pull_request_url
                or (pr.repository_id, pr.branch_ref, pr.commit, pr.base_ref)
                != (repository_id, branch_ref, accepted_commit, base_ref)):
            raise PublicationError("pull request identity or outcome could not be verified")
        return pr

    def _verify_authority(self, grant, branch_ref):
        if (self.grant_is_current(grant) is not True
                or self.provider.topic_is_allowed(grant.repository_id, branch_ref) is not True):
            raise PublicationError("publication grant or topic is unavailable")
