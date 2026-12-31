"""Run the real private broker socket against a deterministic, local-only Git repository."""

import os
import signal
import subprocess
from pathlib import Path

from connector.adapters.fetch_v3 import RepositoryFetchService
from connector.adapters.repositories_v3 import RepositoryBroker, RepositoryGrant, RepositoryRegistration
from connector.config import load_controller_config


def create_fixture(root: Path) -> str:
    root.mkdir(exist_ok=True)
    env = {
        "PATH": os.environ["PATH"], "HOME": str(root.parent),
        "GIT_AUTHOR_NAME": "Connector Fixture", "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
        "GIT_COMMITTER_NAME": "Connector Fixture", "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
        "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z",
        "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
    }

    def git(*args):
        return subprocess.run(["git", *args], cwd=root, env=env, check=True, timeout=10,
                              capture_output=True, text=True).stdout.strip()

    git("init", "--object-format=sha1", "-b", "main")
    (root / "README.md").write_text("Read-only fixture snapshot.\n", encoding="utf-8")
    git("add", "README.md")
    git("commit", "-m", "fixture")
    return git("rev-parse", "HEAD")


class FixtureRepositoryBroker(RepositoryBroker):
    def verify_ready(self):
        return len(self.registrations) == 1


def main():
    profile = load_controller_config().v3
    grant = profile.grants[0]
    # A recreated fixture broker must preserve the configured remote identity.
    source = Path("/tmp/connector-v3-fixture-source")
    if source.exists():
        raise RuntimeError("fixture source path is already present")
    revision = create_fixture(source)
    if revision != grant.starting_commit:
        raise RuntimeError("fixture commit does not match configured pin")
    remote = source.as_uri()
    registration = RepositoryRegistration(grant.repository_id, remote, "fixture", frozenset({revision}))
    granted = RepositoryGrant(grant.assignment_id, grant.repository_id, revision, frozenset({"read"}),
                              grant.grant_revision)
    broker = FixtureRepositoryBroker(
        {registration.repository_id: registration}, Path("/var/lib/connector-v3-broker"),
        lambda url, identity: url == remote and identity == "fixture",
    )
    service = RepositoryFetchService(profile.broker_socket_path, broker,
                                     {grant.assignment_id: granted}, controller_uid=12001)

    def stop(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        service.serve_forever()
    except KeyboardInterrupt:
        pass

if __name__ == "__main__":
    main()
