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


class WorkerSettingsTests(unittest.TestCase):
    def setUp(self):
        self.env = {
            "CONNECTOR_WORKER_ID": "worker-2",
            "CONNECTOR_WORKER_TRANSPORT": "unix",
            "CONNECTOR_WORKER_SOCKET": "/run/codex-dot-native/tools.sock",
            "CONNECTOR_PEER_UID": "12004",
        }

    def test_service_profiles_and_immutable_settings(self):
        from dataclasses import FrozenInstanceError
        from connector.config import load_worker_settings
        settings = load_worker_settings(self.env, service="controller")
        self.assertEqual((settings.worker_id, settings.transport, settings.socket_path, settings.peer_uid),
                         ("worker-2", "unix", Path("/run/codex-dot-native/tools.sock"), 12004))
        with self.assertRaises(FrozenInstanceError):
            settings.worker_id = "other"
        worker = load_worker_settings({**self.env, "CONNECTOR_PEER_UID": "12001"}, service="worker")
        self.assertEqual(worker.peer_uid, 12001)

    def test_rejects_missing_and_invalid_profile(self):
        from connector.config import load_worker_settings
        for key in self.env:
            with self.subTest(missing=key), self.assertRaises(ValueError):
                load_worker_settings({k: v for k, v in self.env.items() if k != key}, service="controller")
        for key, value in (("CONNECTOR_WORKER_ID", "bad.id"), ("CONNECTOR_WORKER_ID", ""),
                           ("CONNECTOR_WORKER_TRANSPORT", "tcp"),
                           ("CONNECTOR_WORKER_SOCKET", "/run/codex-dot-native/../tools.sock"),
                           ("CONNECTOR_WORKER_SOCKET", "/tmp/tools.sock"),
                           ("CONNECTOR_WORKER_SOCKET", "/run/codex-dot-native/other.sock"),
                           ("CONNECTOR_PEER_UID", "12001"), ("CONNECTOR_PEER_UID", "012004"),
                           ("CONNECTOR_PEER_UID", " 12004")):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                load_worker_settings({**self.env, key: value}, service="controller")
        with self.assertRaises(ValueError):
            load_worker_settings(self.env, service="unknown")
