"""Configuration and secret boundary tests."""

import tempfile
import unittest
from pathlib import Path

from connector.config import load_controller_config, read_github_token


EXAMPLE = Path(__file__).resolve().parents[1] / "config.example.toml"


class ConfigTests(unittest.TestCase):




    def test_secret_file_rejects_empty_multiline_and_oversized_content(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "token"
            path.write_bytes(b"fixture-token\n")
            self.assertEqual(read_github_token(path), "fixture-token")
            for invalid in (b"", b"fixture\nsecond", b"x" * 2048):
                with self.subTest(length=len(invalid)):
                    path.write_bytes(invalid)
                    with self.assertRaisesRegex(ValueError, "invalid_secret"):
                        read_github_token(path)


class V3ProfileConfigTests(unittest.TestCase):
    def setUp(self):
        self.example = Path(__file__).resolve().parents[1] / "config.example.toml"

    def load_text(self, text):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.toml"
            path.write_text(text)
            return load_controller_config(path)



    def test_enabled_repo_credentials_must_be_in_the_compose_mount(self):
        text = self.example.read_text().replace("[v3]\nenabled = false", "[v3]\nenabled = true")
        with self.assertRaisesRegex(ValueError, "invalid_config"):
            self.load_text(text.replace(
                "/run/secrets/v3-repositories/example_repository_read_header",
                "/run/secrets/other/example_repository_read_header",
            ))
