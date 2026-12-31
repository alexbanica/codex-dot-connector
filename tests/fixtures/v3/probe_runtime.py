"""Measure the pinned app server's tool catalog against loopback inference."""

import json
import os
import queue
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


_PROFILE = """model = "gpt-5.2"
model_provider = "fixture"
web_search = "disabled"
approval_policy = "never"
tools.experimental_request_user_input.enabled = false

[agents]
enabled = false

[features]
shell_tool = false
unified_exec = false
multi_agent_v2 = false
apps = false
goals = false
view_image = false
image_generation = false
skill_mcp_dependency_install = false
send_message_to_user_async = false
"""


def check_catalog():
    requests = queue.Queue()

    class InferenceFixture(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/v1/responses":
                self.send_error(404)
                return
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.put(body.get("tools"))
            # The probe checks the tool catalog sent to inference.
            self.send_error(400)

        def log_message(self, _format, *_args):
            pass

    with (ThreadingHTTPServer(("127.0.0.1", 0), InferenceFixture) as inference,
          tempfile.TemporaryDirectory() as home):
        config = _PROFILE + f"""
[model_providers.fixture]
name = "fixture"
base_url = "http://127.0.0.1:{inference.server_port}/v1"
wire_api = "responses"
"""
        Path(home, "config.toml").write_text(config, encoding="utf-8")
        env = {"PATH": os.environ["PATH"], "HOME": home, "CODEX_HOME": home}
        version = subprocess.run(["codex", "--version"], env=env, cwd=home, check=True,
                                 capture_output=True, text=True, timeout=5).stdout.strip()
        if version != "codex-cli 0.180.0":
            raise AssertionError(f"unexpected pinned runtime {version}")
        server_thread = threading.Thread(target=inference.serve_forever, daemon=True)
        server_thread.start()
        try:
            _run_probe(home, env, requests)
        finally:
            inference.shutdown()
            server_thread.join(5)


def _run_probe(home, env, requests):
    with subprocess.Popen(
        ["codex", "app-server", "--listen", "stdio://"],
        env=env, cwd=home, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        text=True,
    ) as server:
        messages = queue.Queue()

        def read_messages():
            for line in server.stdout:
                messages.put(json.loads(line))

        reader = threading.Thread(target=read_messages, daemon=True)
        reader.start()
        request_id = 0

        def request(method, params, *, notification=False):
            nonlocal request_id
            request_id += 1
            message = {"method": method, "params": params}
            if not notification:
                message["id"] = request_id
            server.stdin.write(json.dumps(message) + "\n")
            server.stdin.flush()
            if notification:
                return None
            for _ in range(50):
                reply = messages.get(timeout=10)
                if reply.get("id") == request_id:
                    return reply
            raise AssertionError(f"no response to {method}")

        try:
            request("initialize", {
                "clientInfo": {"name": "connector_beta2_fixture", "version": "1"},
                "capabilities": {"experimentalApi": True},
            })["result"]
            request("initialized", {}, notification=True)
            tool = {"type": "function", "name": "list_files", "description": "List fixture paths",
                    "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False}}
            binding = {
                "cwd": home, "baseInstructions": "Fixture", "developerInstructions": "Fixture",
                "environments": [], "dynamicTools": [tool], "ephemeral": False,
            }
            isolated = request("thread/start", {**binding, "isolatedDynamicTools": True})
            if "fresh ephemeral thread" not in isolated.get("error", {}).get("message", ""):
                raise AssertionError("unexpected persistent isolation-mode support")
            thread = request("thread/start", binding)["result"]["thread"]["id"]
            request("turn/start", {"threadId": thread, "input": [{"type": "text", "text": "Fixture."}]})["result"]
            catalog = requests.get(timeout=10)
            if [(entry.get("type"), entry.get("name")) for entry in catalog] != [("function", "list_files")]:
                raise AssertionError("persistent thread advertised unexpected tools")
        finally:
            server.kill()
            server.wait(timeout=5)
            reader.join(5)


if __name__ == "__main__":
    check_catalog()
