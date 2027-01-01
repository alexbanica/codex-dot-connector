import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from connector.adapters.inference_v3 import (
    InferenceBridgeError,
    _ALLOWED_METHODS,
    _DISABLED_FEATURES,
    _runtime_command,
    _validate_client_frame,
    InferenceService,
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

    def test_worker_method_allowlist(self):
        with tempfile.TemporaryDirectory() as temporary:
            cwd = Path(temporary)
            os.chmod(cwd, 0o700)
            for method in _ALLOWED_METHODS:
                with self.subTest(method=method):
                    frame = json.dumps({"id": 1, "method": method, "params": {}}).encode() + b"\n"
                    _validate_client_frame(frame, cwd)
        with self.assertRaises(InferenceBridgeError):
            _validate_client_frame(b'{"id":1,"method":"shell/exec","params":{}}\n')

    def test_worker_workspace_paths_are_replaced_with_private_inference_cwd(self):
        with tempfile.TemporaryDirectory() as temporary:
            cwd = Path(temporary)
            os.chmod(cwd, 0o700)
            raw = b'{"id":1,"method":"thread/start","params":{"cwd":"/snapshot/path"}}\n'
            result = json.loads(_validate_client_frame(raw, cwd))
            self.assertEqual(result["params"]["cwd"], str(cwd))

    def test_peer_credentials_are_read_from_unix_socket_kernel(self):
        import socket
        from unittest.mock import Mock
        from connector.adapters.inference_v3 import _peer_credentials

        peer = Mock()
        peer.getsockopt.return_value = (
            os.getpid().to_bytes(4, os.sys.byteorder, signed=True)
            + os.getuid().to_bytes(4, os.sys.byteorder, signed=True)
            + os.getgid().to_bytes(4, os.sys.byteorder, signed=True)
        )
        self.assertEqual(_peer_credentials(peer), (os.getpid(), os.getuid(), os.getgid()))
        peer.getsockopt.assert_called_once_with(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)

    def test_frames_are_bounded_and_json_objects(self):
        from connector.adapters.inference_v3 import _line
        import io

        with self.assertRaises(InferenceBridgeError):
            _line(io.BytesIO(b"[]" + b" " * 20 + b"\n"))
        with self.assertRaises(InferenceBridgeError):
            _line(io.BytesIO(b"not-json\n"))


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
