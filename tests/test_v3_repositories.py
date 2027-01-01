import hashlib
import subprocess
import tempfile
import unittest
from unittest.mock import patch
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
        self.grant = RepositoryGrant("assign1", "fixture", self.commit, frozenset({"read"}), 1)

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

    def test_snapshot_transfer_rejects_mismatched_content_before_installing(self):
        import io

        from connector.adapters.repositories_v3 import install_transferred_snapshot, write_snapshot_archive

        broker = RepositoryBroker({"fixture": self.registration}, self.root / "broker",
                                  lambda remote, provider: True)
        snapshot = broker.prepare("assign1", "fixture", self.commit, "read", self.grant)
        archive = io.BytesIO()
        write_snapshot_archive(snapshot, archive)
        args = {"assignment_id": "assign1", "repository_id": "fixture", "revision": self.commit}
        worker_root = self.root / "worker"
        with self.assertRaises(RepositoryError):
            install_transferred_snapshot(io.BytesIO(archive.getvalue()), worker_root,
                                         content_sha256="0" * 64, **args)
        self.assertEqual(list(worker_root.iterdir()), [])
        installed = install_transferred_snapshot(io.BytesIO(archive.getvalue()), worker_root,
                                                 content_sha256=snapshot.content_sha256, **args)
        self.assertEqual(installed.workspace_id, snapshot.workspace_id)
        self.assertEqual(installed.content_sha256, snapshot.content_sha256)
        self.assertEqual((installed.path / "file.txt").read_bytes(),
                         (snapshot.path / "file.txt").read_bytes())

    def test_content_fingerprint_detects_changes_and_refuses_runtime_configuration(self):
        from connector.adapters.repositories_v3 import snapshot_content_digest

        snapshot = self.root / "snapshot"
        snapshot.mkdir()
        file = snapshot / "file.txt"
        file.write_text("before")
        file.chmod(0o440)
        snapshot.chmod(0o550)
        before = snapshot_content_digest(snapshot)
        self.assertEqual(len(before), 64)
        file.chmod(0o640)
        file.write_text("after")
        file.chmod(0o440)
        self.assertNotEqual(snapshot_content_digest(snapshot), before)

        snapshot.chmod(0o750)
        runtime = snapshot / ".codex"
        runtime.mkdir()
        runtime.chmod(0o550)
        snapshot.chmod(0o550)
        try:
            with self.assertRaises(RepositoryError):
                snapshot_content_digest(snapshot)
        finally:
            snapshot.chmod(0o750)
            runtime.chmod(0o750)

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

    def test_readiness_requires_a_private_authorization_header_mount(self):
        credential = self.root / "read-header"
        registration = RepositoryRegistration(
            "fixture", "https://git.example.invalid/team/app.git", "fixture-provider",
            frozenset({self.commit}), "read", credential,
        )
        broker = RepositoryBroker({"fixture": registration}, self.root / "broker", lambda remote, provider: True)
        self.assertFalse(broker.verify_ready())
        credential.write_text("Authorization: Bearer fixture-secret\n")
        credential.chmod(0o600)
        self.assertTrue(broker.verify_ready())
        credential.chmod(0o644)
        self.assertFalse(broker.verify_ready())

    def test_fetch_credential_is_scoped_to_git_process_environment(self):
        credential = self.root / "read-header"
        credential.write_text("Authorization: Bearer fixture-secret\n")
        credential.chmod(0o600)
        broker = RepositoryBroker({}, self.root / "broker", lambda remote, provider: True)
        with patch("connector.adapters.repositories_v3.subprocess.run") as run:
            run.return_value.returncode = 0
            run.return_value.stdout = ""
            broker._git("fetch", "origin", self.commit, credential_file=credential)
        args, kwargs = run.call_args
        self.assertNotIn("fixture-secret", " ".join(args[0]))
        self.assertEqual(kwargs["env"]["GIT_CONFIG_KEY_0"], "http.extraHeader")
        self.assertEqual(kwargs["env"]["GIT_CONFIG_VALUE_0"], "Authorization: Bearer fixture-secret")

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

class FetchServiceTests(unittest.TestCase):
    def test_unix_client_requires_configured_grant_and_returns_bound_snapshot(self):
        import io
        import json
        from unittest.mock import Mock, patch
        from connector.adapters.fetch_v3 import RepositoryFetchClient, RepositoryFetchService, FetchServiceError
        from connector.adapters.repositories_v3 import WorkspaceSnapshot

        class Broker:
            registrations = {"repo": type("Registration", (), {"allowed_revisions": frozenset({"a" * 40})})()}

            def verify_ready(self):
                return True

            def prepare(self, assignment_id, repository_id, revision, mode, grant):
                return WorkspaceSnapshot("workspace_1", Path("/srv/snapshots/workspace_1"), revision,
                                         repository_id, mode, assignment_id)

        grant = RepositoryGrant("assign_1", "repo", "a" * 40, frozenset({"read"}), 1)
        service = RepositoryFetchService(Path("/unused.sock"), Broker(), {"assign_1": grant})
        client = RepositoryFetchClient(Path("/fixture.sock"))

        class Connection:
            def settimeout(self, timeout):
                pass

            def connect(self, path):
                self.path = path

            def sendall(self, payload):
                self.response = json.dumps(service._dispatch(json.loads(payload))).encode() + b"\n"

            def makefile(self, mode):
                return io.BytesIO(self.response)

            def close(self):
                pass

        with patch("connector.adapters.fetch_v3.socket.socket", return_value=Connection()):
            self.assertTrue(client.readiness())
            snapshot = client.prepare("assign_1", "repo", "a" * 40)
            self.assertEqual(snapshot.path, Path("/srv/snapshots/workspace_1"))
            with self.assertRaises(FetchServiceError):
                client.prepare("assign_1", "other", "a" * 40)

    def test_github_verifier_rejects_redirects_and_checks_stable_identity(self):
        import json
        from unittest.mock import Mock
        from connector.adapters.fetch_v3 import GitHubProviderVerifier

        with tempfile.TemporaryDirectory() as directory:
            credential = Path(directory) / "header"
            credential.write_text("Authorization: Bearer fixture-secret\n")
            credential.chmod(0o600)
            verifier = GitHubProviderVerifier({"https://github.com/team/app.git": credential})
            response = Mock()
            response.__enter__ = Mock(return_value=response)
            response.__exit__ = Mock(return_value=False)
            response.status = 200
            response.geturl.return_value = "https://api.github.com/repos/team/app"
            response.read.return_value = json.dumps({"id": 12345, "full_name": "team/app"}).encode()
            verifier.opener.open = Mock(return_value=response)
            self.assertTrue(verifier("https://github.com/team/app.git", "12345"))
            request = verifier.opener.open.call_args.args[0]
            self.assertEqual(request.full_url, "https://api.github.com/repos/team/app")
            self.assertFalse(verifier("https://evil.example/team/app.git", "12345"))
            self.assertFalse(verifier("https://github.com/team/app.git", "12346"))
