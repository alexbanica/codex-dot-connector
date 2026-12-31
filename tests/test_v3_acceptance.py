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
        self.config = load_controller_config(ROOT / "config.v3.example.toml")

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

    def test_opt_in_refuses_to_open_the_legacy_state_or_connect_to_github(self):
        self.assertFalse(self.config.v3.enabled)
        config = replace(self.config, v3=replace(self.config.v3, enabled=True))
        with patch.object(controller, "ControllerLock") as lock, patch.object(controller, "GitHubClient") as github:
            with self.assertRaises(controller.ProjectExecutionUnavailable):
                controller.initialize(config)
            with self.assertRaises(controller.ProjectExecutionUnavailable):
                controller.run(config, "fictional-token", None)
        lock.assert_not_called()
        github.assert_not_called()

    def test_disabled_config_preserves_beta1_grant_shape(self):
        body = (ROOT / "config.v3.example.toml").read_text()
        body = re.sub(r'^credential_file = .*\n', "", body, flags=re.MULTILINE)
        body = body.replace('access_ceiling = "read"', 'access_ceiling = "write"')
        body = body.replace('actions = ["read"]', 'actions = ["read", "write", "pull_request"]')
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.toml"
            path.write_text(body)
            self.assertFalse(load_controller_config(path).v3.enabled)
            path.write_text(body.replace("[v3]\nenabled = false", "[v3]\nenabled = true"))
            with self.assertRaises(ValueError):
                load_controller_config(path)
