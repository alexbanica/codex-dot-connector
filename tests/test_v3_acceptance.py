"""Verify the documented draft interface and the disabled runtime boundary."""

import re
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from connector import controller
from connector.adapters.protocol_v3 import parse_command, parse_event
from connector.application.orchestration_v3 import match_assignment_grant
from connector.config import load_controller_config
from connector.domain.v3 import Candidate


ROOT = Path(__file__).resolve().parents[1]


class DraftBoundaryTests(unittest.TestCase):
    def setUp(self):
        self.config = load_controller_config(ROOT / "config.example.toml")

    def test_examples_are_parseable_and_bound_to_the_fictional_grant(self):
        document = (ROOT / "docs/protocol-v3.md").read_text()
        command_example, event_example = re.findall(r"```json\n(.*?)\n```", document, re.DOTALL)
        command = parse_command(command_example)
        candidate = Candidate(5, command=command, author_id=1002, app_id=2002)
        grant = match_assignment_grant(candidate, replace(self.config.v3, enabled=True))
        event = parse_event(event_example)
        self.assertEqual(grant.assignment_id, event["assignment_id"])
        self.assertEqual(grant.starting_commit, event["starting_commit"])
        self.assertEqual(grant.repository_id, event["repository_id"])


class NativeRegistrationTests(unittest.TestCase):
    def test_missing_registration_stops_both_services_before_startup(self):
        import os
        from connector import worker

        with patch.dict(os.environ, {}, clear=True), patch.object(worker, "run_tool_worker") as start:
            with self.assertRaisesRegex(ValueError, "invalid_config"):
                worker.main()
            start.assert_not_called()
            with self.assertRaisesRegex(ValueError, "invalid_config"):
                controller.run_native(load_controller_config(ROOT / "config.example.toml"), "fixture",
                                      None, current_config=None)

    def test_worker_entry_point_passes_explicit_identity(self):
        import os
        from connector import worker

        profile = {
            "CONNECTOR_WORKER_ID": "fixture-2", "CONNECTOR_WORKER_TRANSPORT": "unix",
            "CONNECTOR_WORKER_SOCKET": "/run/codex-dot-native/tools.sock", "CONNECTOR_PEER_UID": "12001",
        }
        with (patch.dict(os.environ, profile, clear=True), patch.object(worker.signal, "signal"),
              patch.object(worker, "run_tool_worker") as start):
            worker.main()
        settings = start.call_args.kwargs["settings"]
        self.assertEqual((settings.worker_id, settings.peer_uid), ("fixture-2", 12001))
        self.assertEqual(start.call_args.kwargs["state_dir"], Path("/var/lib/connector-tools"))

    def test_workflow_staging_needs_no_worker_registration(self):
        import os
        from connector import __main__ as cli

        with (patch.dict(os.environ, {}, clear=True), patch("sys.argv", ["connector", "stage-v3-workflow"]),
              patch.object(cli, "load_controller_config", return_value="fixture"),
              patch.object(cli, "_stage_workflow", return_value=0) as stage):
            self.assertEqual(cli.main(), 0)
            stage.assert_called_once_with("fixture")
