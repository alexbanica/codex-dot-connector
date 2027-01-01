"""Small, bounded GitHub Issues API client for the private control repository."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


class GitHubError(RuntimeError):
    def __init__(self, message: str, *, status: int | None = None):
        super().__init__(message)
        self.status = status


class CommentHistoryUnavailable(GitHubError):
    """This issue's history could not be inspected within the page budget."""


class GitHubClient:
    def __init__(self, owner: str, repository: str, token: str, timeout: float = 20):
        if not token:
            raise ValueError("GitHub token must not be empty")
        self.owner = owner
        self.repository = repository
        self.token = token
        self.timeout = timeout
        self.retry_at = 0.0
        self._issue_pages: dict[str, int] = {}
        self.stop_event = None
        self.base = f"https://api.github.com/repos/{owner}/{repository}"

    def _request(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        data = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        request = urllib.request.Request(
            path if path.startswith("https://") else self.base + path,
            data=data,
            method=method,
            headers={
                "Accept": "application/vnd.github+json",
                "Authorization": f"Bearer {self.token}",
                "X-GitHub-Api-Version": "2022-11-28",
                "Content-Type": "application/json",
                "User-Agent": "codex-dot-connector/1",
            },
        )
        attempts = 5 if method == "GET" else 1
        for attempt in range(attempts):
            if time.monotonic() < self.retry_at:
                raise GitHubError("GitHub rate limit wait")
            if self.stop_event is not None and self.stop_event.is_set():
                raise GitHubError("GitHub activity stopped")
            try:
                opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
                with opener.open(request, timeout=self.timeout) as response:
                    payload = response.read(2_000_001)
                    if len(payload) > 2_000_000:
                        raise GitHubError("GitHub response exceeded limit")
                    return None if not payload else json.loads(payload)
            except urllib.error.HTTPError as error:
                retry_after = error.headers.get("Retry-After")
                remaining = error.headers.get("X-RateLimit-Remaining")
                reset = error.headers.get("X-RateLimit-Reset")
                throttled = error.code == 429 or (
                    error.code == 403 and (remaining == "0" or retry_after is not None)
                )
                if throttled:
                    try:
                        delay = float(retry_after) if retry_after is not None else float(reset) - time.time()
                    except (ValueError, TypeError):
                        delay = 60
                    self.retry_at = time.monotonic() + min(3600, max(1, delay))
                    raise GitHubError("GitHub rate limited", status=error.code) from None
                if error.code in {500, 502, 503, 504} and attempt + 1 < attempts:
                    self._wait(min(8, 2**attempt))
                    continue
                raise GitHubError(f"GitHub request failed with HTTP {error.code}", status=error.code) from None
            except (OSError, ValueError) as error:
                if attempt + 1 < attempts:
                    self._wait(min(8, 2**attempt))
                    continue
                raise GitHubError(f"GitHub request failed: {type(error).__name__}") from None
        raise GitHubError("GitHub retry budget exhausted")

    def _wait(self, seconds: float) -> None:
        if self.stop_event is None:
            time.sleep(seconds)
        elif self.stop_event.wait(seconds):
            raise GitHubError("GitHub activity stopped")

    def repository_visibility(self) -> tuple[int, bool]:
        repository = self._request("GET", "")
        if not isinstance(repository, dict):
            raise GitHubError("GitHub returned invalid repository metadata")
        identifier = repository.get("id")
        private = repository.get("private")
        visibility = repository.get("visibility")
        if type(identifier) is not int or type(private) is not bool or visibility not in ("private", "public", "internal"):
            raise GitHubError("GitHub returned invalid repository metadata")
        return identifier, private and visibility == "private"

    def authenticated_user_id(self) -> int:
        user = self._request("GET", "https://api.github.com/user")
        identifier = user.get("id") if isinstance(user, dict) else None
        if type(identifier) is not int:
            raise GitHubError("GitHub returned invalid user metadata")
        return identifier

    def open_issues(self, prefix: str) -> list[dict[str, Any]]:
        issues: list[dict[str, Any]] = []
        start = self._issue_pages.get(prefix, 1)
        for page in range(start, start + 20):
            query = urllib.parse.urlencode({"state": "open", "per_page": 100, "page": page})
            result = self._request("GET", f"/issues?{query}")
            if not isinstance(result, list):
                raise GitHubError("GitHub returned an invalid issue page")
            issues.extend(
                issue for issue in result
                if isinstance(issue, dict) and isinstance(issue.get("title"), str)
                and issue["title"].startswith(prefix)
            )
            if len(result) < 100:
                self._issue_pages[prefix] = 1
                return issues
        # Continue from the next bounded window on the following poll.
        self._issue_pages[prefix] = page + 1
        return issues

    def issue_original_content(self, issue_number: int, node_id: str) -> dict[str, Any]:
        """Return GraphQL original-content evidence joined to a REST node ID."""
        query = """query($owner:String!, $name:String!, $number:Int!) {
          repository(owner:$owner, name:$name) { issue(number:$number) {
            id title body lastEditedAt createdAt
            timelineItems(first:1, itemTypes:[RENAMED_TITLE_EVENT,REOPENED_EVENT]) { totalCount }
          } }
        }"""
        result = self._request("POST", "https://api.github.com/graphql", {
            "query": query,
            "variables": {"owner": self.owner, "name": self.repository, "number": issue_number},
        })
        if not isinstance(result, dict) or result.get("errors"):
            raise GitHubError("GitHub returned unverifiable issue edit metadata")
        try:
            issue = result["data"]["repository"]["issue"]
        except (KeyError, TypeError):
            raise GitHubError("GitHub returned unverifiable issue edit metadata") from None
        if (not isinstance(issue, dict) or issue.get("id") != node_id
                or not isinstance(issue.get("title"), str)
                or not isinstance(issue.get("body"), str)
                or "lastEditedAt" not in issue or not isinstance(issue.get("timelineItems"), dict)
                or type(issue["timelineItems"].get("totalCount")) is not int):
            raise GitHubError("GitHub returned unverifiable issue edit metadata")
        return issue

    def comments(self, issue_number: int) -> list[dict[str, Any]]:
        comments: list[dict[str, Any]] = []
        for page in range(1, 21):
            query = urllib.parse.urlencode({"per_page": 100, "page": page})
            result = self._request("GET", f"/issues/{issue_number}/comments?{query}")
            if not isinstance(result, list):
                raise CommentHistoryUnavailable("GitHub returned an invalid comment page")
            comments.extend(comment for comment in result if isinstance(comment, dict))
            if len(result) < 100:
                return comments
        raise CommentHistoryUnavailable("GitHub comment pagination exceeded 20 pages")

    def create_comment(self, issue_number: int, body: str) -> dict[str, Any]:
        result = self._request("POST", f"/issues/{issue_number}/comments", {"body": body})
        if not isinstance(result, dict):
            raise GitHubError("GitHub returned an invalid comment")
        return result

    def update_comment(self, comment_id: int, body: str) -> dict[str, Any]:
        result = self._request("PATCH", f"/issues/comments/{comment_id}", {"body": body})
        if not isinstance(result, dict):
            raise GitHubError("GitHub returned an invalid comment")
        return result


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        raise GitHubError("GitHub API redirect refused", status=code)
