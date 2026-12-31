"""Configuration and secret boundary tests."""

import tempfile
import unittest
from pathlib import Path

from connector.config import load_controller_config, read_github_token


EXAMPLE = Path(__file__).resolve().parents[1] / "config.example.toml"


class ConfigTests(unittest.TestCase):
    def test_second_queue_uses_same_loader(self):
        original = load_controller_config(EXAMPLE)
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "config.toml"
            config.write_text(
                EXAMPLE.read_text().replace("fictional-control-queue", "another-queue")
                .replace("420001", "450001").replace("420003", "450003")
            )
            second = load_controller_config(config)
        self.assertNotEqual(second.repository, original.repository)
        self.assertNotEqual(second.repository_id, original.repository_id)
        self.assertNotEqual(second.allowed_user_ids, original.allowed_user_ids)
        self.assertEqual(second.socket_path, original.socket_path)

    def test_rejects_identity_overlap_and_path_override(self):
        raw = EXAMPLE.read_text()
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "config.toml"
            for value in (raw.replace("420003", "420002"), raw + 'state_dir = "/tmp"\n'):
                with self.subTest(value=value):
                    config.write_text(value)
                    with self.assertRaisesRegex(ValueError, "invalid_config"):
                        load_controller_config(config)

    def test_shared_reporter_requires_valid_app_allowlist(self):
        raw = EXAMPLE.read_text().replace("420003", "420002")
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "config.toml"
            for ids in ("[]", "[false]", "[0]", "[420004, 420004]", "[420004]"):
                with self.subTest(ids=ids):
                    config.write_text(raw.replace("# allowed_app_ids = [420004]",
                                                  f"allowed_app_ids = {ids}"))
                    if ids == "[420004]":
                        shared = load_controller_config(config)
                        self.assertTrue(shared.shares_reporter_identity)
                        self.assertEqual(shared.allowed_app_ids, {420004})
                    else:
                        with self.assertRaisesRegex(ValueError, "invalid_config"):
                            load_controller_config(config)

    def test_v2_is_opt_in_and_requires_app_allowlist(self):
        raw = EXAMPLE.read_text()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.toml"
            path.write_text(raw)
            self.assertFalse(load_controller_config(path).v2_enabled)
            path.write_text(raw.replace("v2_enabled = false", "v2_enabled = true"))
            with self.assertRaisesRegex(ValueError, "invalid_config"):
                load_controller_config(path)
            path.write_text(raw.replace("v2_enabled = false", "v2_enabled = true")
                            .replace("# allowed_app_ids = [420004]", "allowed_app_ids = [420004]"))
            self.assertTrue(load_controller_config(path).v2_enabled)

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
        self.example = Path(__file__).resolve().parents[1] / "config.v3.example.toml"

    def load_text(self, text):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.toml"
            path.write_text(text)
            return load_controller_config(path)

    def test_disabled_profile_keeps_pinned_worker_and_role_contract(self):
        config = load_controller_config(self.example)
        self.assertFalse(config.v3.enabled)
        self.assertEqual(config.v3.worker_socket_path, Path("/run/codex-dot/worker-v3.sock"))
        self.assertEqual(config.v3.workflow_revision, "c" * 40)
        self.assertEqual(config.v3.role_profile_map["explorer"].definition_sha256, "d" * 64)

    def test_enabled_requires_complete_pinned_profile_and_grant_roles(self):
        text = self.example.read_text().replace("[v3]\nenabled = false", "[v3]\nenabled = true")
        config = self.load_text(text)
        self.assertTrue(config.v3.enabled)
        self.assertEqual(config.v3.grant_map[next(iter(config.v3.grant_map))].permitted_roles,
                         frozenset({"explorer", "code-reviewer"}))
        invalid_profiles = (
            text.replace('worker_socket_path = "/run/codex-dot/worker-v3.sock"\n', ""),
            text.replace('workflow_revision = "' + "c" * 40 + '"\n', ""),
            text.replace('role = "explorer"\ndefinition_sha256 = "' + "d" * 64 + '"', ""),
            text.replace('definition_sha256 = "' + "e" * 64 + '"',
                         'definition_sha256 = "not-a-digest"'),
        )
        for invalid in invalid_profiles:
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(ValueError, "invalid_config"):
                    self.load_text(invalid)

    def test_enabled_repo_credentials_must_be_in_the_compose_mount(self):
        text = self.example.read_text().replace("[v3]\nenabled = false", "[v3]\nenabled = true")
        with self.assertRaisesRegex(ValueError, "invalid_config"):
            self.load_text(text.replace(
                "/run/secrets/v3-repositories/example_repository_read_header",
                "/run/secrets/other/example_repository_read_header",
            ))
