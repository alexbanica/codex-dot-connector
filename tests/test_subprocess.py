"""App-server framing, fixed instruction and denied approval over real stdio."""

import os
import shlex
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from connector.adapters.app_server import AppServer, AppServerError


FIXTURE = Path(__file__).parent / "fixtures" / "fake_app_server.py"


class SubprocessTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.home = self.directory / "codex-home"
        self.home.mkdir()
        executable = self.directory / "fake-codex"
        executable.write_text(
            "#!/bin/sh\nexec " + shlex.quote(sys.executable) + " "
            + shlex.quote(str(FIXTURE.resolve())) + ' "$@"\n'
        )
        executable.chmod(0o700)
        self.app = AppServer(self.directory / "workspace", str(executable))
        self.addCleanup(self.app.shutdown)
        environment = patch.dict(os.environ, {"CODEX_HOME": str(self.home)})
        environment.start()
        self.addCleanup(environment.stop)

    def test_completed_turn_requires_fixed_marker(self):
        self.assertTrue(self.app.ready(2))
        thread = self.app.create_thread(2)
        turn = self.app.dispatch(thread, 2)
        self.assertFalse(self.app.ready(2))
        with self.assertRaisesRegex(AppServerError, "previous dispatch"):
            self.app.dispatch(thread, 2)
        result = self.app.inspect(thread, turn, 2)
        self.assertEqual(result["state"], "succeeded")
        self.assertTrue(result["marker_verified"])
        self.assertTrue(self.app.ready(2))

    def test_denied_string_id_approval_stays_failed_after_restart(self):
        with patch.dict(os.environ, {"TEST_APPSERVER_APPROVAL": "1"}):
            thread = self.app.create_thread(2)
            turn = self.app.dispatch(thread, 2)
        self.app.shutdown()
        result = self.app.inspect(thread, turn, 2)
        self.assertEqual(result["state"], "failed")
        self.assertEqual(result["reason"], "tool_attempt")
        self.assertTrue(result["completed"])
        self.assertFalse(result["marker_verified"])

    def test_inherited_config_refuses_to_launch(self):
        (self.home / "config.toml").write_text(
            '[mcp_servers.fixture]\ncommand = "/nonexistent-fixture"\n'
        )
        with self.assertRaisesRegex(AppServerError, "unconfigured Codex home"):
            self.app.ready(2)
        self.assertIsNone(self.app.process)
