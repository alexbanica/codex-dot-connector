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
