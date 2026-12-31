import unittest
from dataclasses import replace
from pathlib import Path

from connector.adapters.publication_v3 import PublicationBroker, PublicationError, PublicationResult
from connector.adapters.repositories_v3 import RepositoryGrant, WorkspaceSnapshot


class FixtureProvider:
    def __init__(self):
        self.refs = {}
        self.pull_requests = {}

    def branch_commit(self, repository_id, branch_ref):
        return self.refs.get((repository_id, branch_ref))

    def commit_is_based_on(self, repository_id, commit, base_ref):
        return commit.startswith("a") and base_ref == "refs/heads/main"

    def topic_is_allowed(self, repository_id, branch_ref):
        return branch_ref == "refs/heads/connector/assign1"

    def create_branch(self, repository_id, branch_ref, commit):
        if self.branch_commit(repository_id, branch_ref) is not None:
            raise PublicationError("topic already exists")
        self.refs[(repository_id, branch_ref)] = commit

    def find_pull_request(self, repository_id, branch_ref, base_ref):
        return self.pull_requests.get((repository_id, branch_ref, base_ref))

    def create_pull_request(self, repository_id, branch_ref, base_ref):
        pr = PublicationResult(
            repository_id, branch_ref, self.branch_commit(repository_id, branch_ref),
            base_ref, "17", "https://example.invalid/pr/17",
        )
        self.pull_requests[(repository_id, branch_ref, base_ref)] = pr
        return pr


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.commit = "a" * 40
        self.grant = RepositoryGrant("assign1", "fixture", self.commit,
                                     frozenset({"read", "write", "pull_request"}), 2, "refs/heads/main")
        self.workspace = WorkspaceSnapshot("workspace", Path("/fixture"), self.commit,
                                           "fixture", "write", "assign1")
        self.provider = FixtureProvider()
        self.current_grant = self.grant
        self.broker = PublicationBroker(
            self.provider, grant_is_current=lambda grant: grant == self.current_grant,
            reviewed_commit=lambda workspace, commit: workspace == self.workspace and commit == self.commit,
        )

    def publish(self):
        return self.broker.publish(self.grant, self.workspace, "refs/heads/main",
                                   "refs/heads/connector/assign1", self.commit)

    def test_publishes_and_reconciles_exact_pr(self):
        result = self.publish()
        self.assertEqual(result.pull_request_id, "17")
        self.assertEqual(self.provider.branch_commit("fixture", result.branch_ref), self.commit)
        self.assertEqual(self.publish(), result)

    def test_rejects_wrong_base_or_missing_grant(self):
        with self.assertRaises(PublicationError):
            self.broker.publish(self.grant, self.workspace, "refs/heads/release",
                                "refs/heads/connector/assign1", self.commit)
        ungranted = RepositoryGrant("assign1", "fixture", self.commit, frozenset({"read", "write"}), 2,
                                    "refs/heads/main")
        with self.assertRaises(PublicationError):
            self.broker.publish(ungranted, self.workspace, "refs/heads/main",
                                "refs/heads/connector/assign1", self.commit)

    def test_rejects_unrelated_branch_and_uncorroborated_starting_commit(self):
        with self.assertRaises(PublicationError):
            self.broker.publish(self.grant, self.workspace, "refs/heads/main",
                                "refs/heads/release", self.commit)
        with self.assertRaises(PublicationError):
            self.broker.publish(self.grant, replace(self.workspace, commit="b" * 40),
                                "refs/heads/main", "refs/heads/connector/assign1", self.commit)
        self.assertEqual(self.provider.refs, {})

    def test_checks_current_grant_and_exact_pr_head(self):
        self.current_grant = None
        with self.assertRaises(PublicationError):
            self.publish()
        self.assertEqual(self.provider.refs, {})
        self.current_grant = self.grant
        result = self.publish()
        key = (result.repository_id, result.branch_ref, result.base_ref)
        self.provider.pull_requests[key] = replace(result, commit="b" * 40)
        with self.assertRaises(PublicationError):
            self.publish()


if __name__ == "__main__":
    unittest.main()
