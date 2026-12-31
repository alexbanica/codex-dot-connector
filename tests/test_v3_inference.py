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
