import hashlib
import subprocess
import tempfile
import unittest
from pathlib import Path

from connector.adapters.repositories_v3 import RepositoryBroker, RepositoryGrant, RepositoryRegistration, RepositoryError


class RepositoryBrokerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.git("init", "-b", "main")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        (self.source / "file.txt").write_text("fixture\n")
        self.git("add", "file.txt")
        self.git("commit", "-m", "fixture")
        self.commit = self.git("rev-parse", "HEAD")
        self.bare = self.root / "remote.git"
        subprocess.run(["git", "init", "--bare", str(self.bare)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(self.source), "push", str(self.bare), "HEAD:refs/heads/main"], check=True, capture_output=True)
        self.registration = RepositoryRegistration("fixture", self.bare.as_uri(), "fixture-provider", frozenset({self.commit}), "write")
        self.grant = RepositoryGrant("assign1", "fixture", self.commit, frozenset({"read", "write"}), 1)

    def tearDown(self):
        self.temp.cleanup()

    def git(self, *args):
        result = subprocess.run(["git", "-C", str(self.source), *args], check=True, capture_output=True, text=True)
        return result.stdout.strip()

    def test_prepares_pinned_readonly_snapshot(self):
        broker = RepositoryBroker({"fixture": self.registration}, self.root / "broker",
                                  lambda remote, provider: remote == self.bare.as_uri() and provider == "fixture-provider")
        workspace = broker.prepare("assign1", "fixture", self.commit, "read", self.grant)
        self.assertEqual(workspace.commit, self.commit)
        self.assertEqual(workspace.mode, "read")
        self.assertFalse(workspace.path.joinpath("file.txt").stat().st_mode & 0o222)
        self.assertFalse(workspace.path.joinpath(".git").exists())
        self.assertFalse(workspace.path.joinpath(".connector-commit").exists())
        self.assertEqual(broker.prepare("assign1", "fixture", self.commit, "read", self.grant), workspace)

    def test_denies_unpinned_revision_and_ungranted_write(self):
        broker_root = self.root / "broker"
        broker = RepositoryBroker({"fixture": self.registration}, broker_root,
                                  lambda remote, provider: True)
        with self.assertRaises(RepositoryError):
            broker.prepare("assign1", "fixture", "f" * 40, "read", self.grant)
        read_grant = RepositoryGrant("assign1", "fixture", self.commit, frozenset({"read"}), 1)
        with self.assertRaises(RepositoryError):
            broker.prepare("assign1", "fixture", self.commit, "write", self.grant)
        self.assertFalse(broker_root.exists())
        with self.assertRaises(RepositoryError):
            broker.prepare("assign1", "fixture", self.commit, "write", read_grant)

    def test_denies_missing_read_action_and_unverified_provider(self):
        broker = RepositoryBroker({"fixture": self.registration}, self.root / "broker",
                                  lambda remote, provider: False)
        grant = RepositoryGrant("assign1", "fixture", self.commit, frozenset({"write"}), 1)
        with self.assertRaises(RepositoryError):
            broker.prepare("assign1", "fixture", self.commit, "write", grant)
        with self.assertRaises(RepositoryError):
            broker.prepare("assign1", "fixture", self.commit, "read", self.grant)

    def test_rejects_archive_symlinks_without_publishing_partial_snapshot(self):
        (self.source / "escape").symlink_to("../../outside")
        self.git("add", "escape")
        self.git("commit", "-m", "unsafe link")
        unsafe_commit = self.git("rev-parse", "HEAD")
        self.git("push", self.bare.as_uri(), "HEAD:refs/heads/main")
        registration = RepositoryRegistration("fixture", self.bare.as_uri(), "fixture-provider",
                                              frozenset({unsafe_commit}), "read")
        grant = RepositoryGrant("assign1", "fixture", unsafe_commit, frozenset({"read"}), 2)
        broker_root = self.root / "broker"
        broker = RepositoryBroker({"fixture": registration}, broker_root, lambda remote, provider: True)
        with self.assertRaises(RepositoryError):
            broker.prepare("assign1", "fixture", unsafe_commit, "read", grant)
        key = hashlib.sha256(f"assign1\0fixture\0{unsafe_commit}".encode()).hexdigest()
        self.assertFalse((broker_root / "snapshots" / key).exists())


if __name__ == "__main__":
    unittest.main()
