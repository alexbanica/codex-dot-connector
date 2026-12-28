import os
import runpy
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from connector.adapters.ipc import IPCError, call
from connector.adapters.store import Store
from connector.config import load_controller_config


class EntryPointTests(unittest.TestCase):
    def test_controller_module_entry_point_initializes_a_local_ledger(self):
        example = Path(__file__).resolve().parents[1] / "config.example.toml"
        with tempfile.TemporaryDirectory() as directory:
            state_dir = Path(directory)
            config = replace(load_controller_config(example), state_dir=state_dir)
            with patch.object(sys, "argv", ["connector", "initialize"]), \
                 patch("connector.config.load_controller_config", return_value=config), \
                 patch("builtins.print"):
                with self.assertRaises(SystemExit) as exit:
                    runpy.run_module("connector", run_name="__main__")
            self.assertEqual(exit.exception.code, 0)
            store = Store(state_dir / "connector.sqlite3")
            try:
                self.assertEqual(store.jobs_needing_reconciliation(), [])
            finally:
                store.close()

    def test_worker_module_entry_point_cleans_up_socket_across_restarts(self):
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM):
                pass
        except PermissionError:
            self.skipTest("local socket unavailable in this sandbox")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "worker.sock"
            environment = {**os.environ, "CODEX_DOT_SOCKET": str(path), "CODEX_DOT_WORKSPACE": directory}
            for _ in range(2):
                with subprocess.Popen(
                    [sys.executable, "-m", "connector.worker"], env=environment,
                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                ) as worker:
                    try:
                        deadline = time.monotonic() + 5
                        while True:
                            try:
                                # An unknown operation exercises framing without starting app-server.
                                call(str(path), "fixture_invalid", {}, timeout=0.1)
                            except IPCError as error:
                                if str(error) == "operation_failed":
                                    break
                            if worker.poll() is not None or time.monotonic() >= deadline:
                                self.fail("worker did not accept the local socket connection")
                            time.sleep(0.01)
                        worker.terminate()
                        _, stderr = worker.communicate(timeout=5)
                        self.assertEqual(worker.returncode, 0, stderr)
                        self.assertFalse(path.exists())
                    finally:
                        if worker.poll() is None:
                            worker.kill()

    def test_domain_import_does_not_load_adapters_or_io_modules(self):
        result = subprocess.run(
            [sys.executable, "-c", "import connector.domain.lifecycle; import sys; "
             "assert not any(name.startswith('connector.adapters') for name in sys.modules); "
             "assert not any(name in sys.modules for name in ('sqlite3', 'socket', 'urllib.request'))"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
