import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from connector.adapters.inference_v3 import (
    InferenceBridgeError,
    _DISABLED_FEATURES,
    _runtime_command,
)


class InferenceCommandTests(unittest.TestCase):
    def test_runtime_command_is_fixed_pinned_binary_with_native_controls(self):
        command = _runtime_command()
        self.assertEqual(command[0], "/opt/codex/bin/codex")
        self.assertIn("--strict-config", command)
        self.assertIn("--forced-login-method", command)
        for setting in (
            "mcp_servers={}", "plugins={}", 'web_search="disabled"',
            "tools.experimental_request_user_input.enabled=false", "agents.enabled=false",
        ):
            self.assertIn(setting, command)
        for feature in _DISABLED_FEATURES:
            self.assertIn(feature, command)






if __name__ == "__main__":
    unittest.main()


class InferenceDestinationTests(unittest.TestCase):
    def test_only_exact_configured_provider_is_authorized(self):
        from connector.adapters.inference_v3 import InferenceBridgeError, provider_connect_target

        allowed = {"provider.example"}
        self.assertEqual(provider_connect_target(b"CONNECT provider.example:443 HTTP/1.1\r\n", allowed),
                         "provider.example")
        for rejected in (
            b"CONNECT other.example:443 HTTP/1.1\r\n",
            b"CONNECT provider.example.other:443 HTTP/1.1\r\n",
            b"CONNECT 127.0.0.1:443 HTTP/1.1\r\n",
            b"CONNECT provider.example:8443 HTTP/1.1\r\n",
            b"GET https://provider.example/ HTTP/1.1\r\n",
        ):
            with self.subTest(rejected=rejected), self.assertRaises(InferenceBridgeError):
                provider_connect_target(rejected, allowed)

    def test_inference_egress_policy_does_not_allow_ipv6_or_external_ipv4(self):
        from unittest.mock import patch
        from connector.adapters.inference_v3 import install_inference_egress_policy

        with patch("connector.adapters.inference_v3.subprocess.run") as run:
            install_inference_egress_policy(12005, 19991)
        commands = [call.args[0] for call in run.call_args_list]
        accepted = [command for command in commands if command[-1] == "ACCEPT"]
        self.assertEqual(len(accepted), 1)
        self.assertIn("127.0.0.1/32", accepted[0])
        self.assertIn("19991", accepted[0])
        self.assertEqual([command[0] for command in commands if command[-1] == "REJECT"],
                         ["/usr/sbin/iptables", "/usr/sbin/ip6tables"])
        self.assertEqual(sum("12005" in command for command in commands), 2)


class ControllerInferenceStreamTests(unittest.TestCase):
    def test_controller_attaches_direct_stdio_and_refuses_local_tool_dispatch(self):
        import subprocess
        import sys

        from connector.adapters.app_server import AppServerError
        from connector.adapters.app_server_v3 import ControllerAppServer, V3DynamicToolDispatcher

        fixture = Path(__file__).parent / "fixtures" / "v3" / "controller_app_server.py"
        with tempfile.TemporaryDirectory() as directory:
            workspace = Path(directory)
            child = subprocess.Popen(
                [sys.executable, str(fixture), "--listen", "stdio://"],
                cwd=workspace, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                env={"PYTHONPATH": str(Path(__file__).resolve().parents[1])},
            )
            inference = ControllerAppServer(workspace, child)
            try:
                self.assertTrue(inference.ready(2))
                with self.assertRaises(AppServerError):
                    inference.register_v3_dispatcher("thread1", V3DynamicToolDispatcher(None, None))
                with self.assertRaises(AppServerError):
                    inference.request("command/exec", {}, 2)
                with self.assertRaises(AppServerError):
                    inference.request("config/read", {"cwd": "/untrusted_workspace"}, 2)
            finally:
                inference.shutdown()
