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


def _fixture_handler(requests):
    inference_calls = [0]

    class InferenceFixture(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/v1/responses":
                self.send_error(404)
                return
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.put(body)
            inference_calls[0] += 1
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            if inference_calls[0] == 1:
                events = _function_call_events()
            elif inference_calls[0] == 2:
                events = _text_events('{"kind":"result","status":"complete","summary":"Read-only fixture result","evidence":[{"path":"README.md","start_line":1,"end_line":1}]}')
            else:
                events = _text_events('{"kind":"result","status":"complete","summary":"Follow-up complete","evidence":[]}')
            for event in events:
                self.wfile.write(f"data: {json.dumps(event)}\n\n".encode())
                self.wfile.flush()
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()

        def log_message(self, _format, *_args):
            pass

    return InferenceFixture


def check_catalog():
    requests = queue.Queue()
    with (ThreadingHTTPServer(("127.0.0.1", 0), _fixture_handler(requests)) as inference,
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
        completed_turns = set()
        tool_calls = []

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
                if reply.get("method") == "item/tool/call":
                    params = reply.get("params", {})
                    tool_calls.append(params)
                    server.stdin.write(json.dumps({
                        "id": reply["id"],
                        "result": {"contentItems": [{"type": "inputText",
                                    "text": json.dumps({"path": "README.md", "contents": "fixture snapshot"})}],
                                   "success": True},
                    }) + "\n")
                    server.stdin.flush()
                    continue
                if reply.get("method") == "turn/completed":
                    turn = reply.get("params", {}).get("turn", {})
                    completed_turns.add(turn.get("id"))
                if reply.get("id") == request_id:
                    return reply
            raise AssertionError(f"no response to {method}")

        try:
            request("initialize", {
                "clientInfo": {"name": "connector_beta2_fixture", "version": "1"},
                "capabilities": {"experimentalApi": True},
            })["result"]
            request("initialized", {}, notification=True)
            tool = {"type": "function", "name": "read_file", "description": "Read a pinned fixture file",
                    "inputSchema": {"type": "object", "properties": {
                        "path": {"type": "string"}}, "required": ["path"],
                        "additionalProperties": False}}
            binding = {
                "cwd": home, "baseInstructions": "Fixture", "developerInstructions": "Fixture",
                "environments": [], "dynamicTools": [tool], "ephemeral": False,
            }
            isolated = request("thread/start", {**binding, "isolatedDynamicTools": True})
            if "fresh ephemeral thread" not in isolated.get("error", {}).get("message", ""):
                raise AssertionError("unexpected persistent isolation-mode support")
            thread = request("thread/start", binding)["result"]["thread"]["id"]
            first = request("turn/start", {"threadId": thread,
                            "input": [{"type": "text", "text": "Read README.md."}]})["result"]
            first_request = requests.get(timeout=10)
            if [(entry.get("type"), entry.get("name")) for entry in first_request.get("tools", [])] != [("function", "read_file")]:
                raise AssertionError("persistent thread advertised unexpected tools")
            first_turn_id = first.get("turn", {}).get("id")
            _await_completed(messages, server, completed_turns, first_turn_id, tool_calls)
            second_inference = requests.get(timeout=10)
            if second_inference.get("tools") != first_request.get("tools"):
                raise AssertionError("persistent thread tool catalog changed during turn completion")
            if len(tool_calls) != 1 or tool_calls[0].get("tool") != "read_file":
                raise AssertionError(f"pinned runtime did not issue the typed read_file call: {tool_calls}")
            if tool_calls[0].get("arguments") != {"path": "README.md"}:
                raise AssertionError(f"read_file arguments did not preserve the typed path: {tool_calls[0]}")
            second = request("turn/start", {"threadId": thread,
                             "input": [{"type": "text", "text": "Summarize the file."}]})["result"]
            if second.get("threadId", thread) != thread:
                raise AssertionError("follow-up did not remain on the persistent thread")
            third_inference = requests.get(timeout=10)
            if "Summarize the file." not in json.dumps(third_inference.get("input")):
                raise AssertionError("same-session follow-up input did not reach inference")
            if "read_file" not in {entry.get("name") for entry in third_inference.get("tools", [])}:
                raise AssertionError("follow-up lost persistent dynamic tool binding")
            _await_completed(messages, server, completed_turns, second.get("turn", {}).get("id"), tool_calls)
            if not requests.empty():
                raise AssertionError("unexpected extra inference request")
        finally:
            server.kill()
            server.wait(timeout=5)
            reader.join(5)


def _function_call_events():
    item = {"id": "fc_fixture_1", "type": "function_call", "call_id": "call_fixture_1",
            "name": "read_file", "arguments": '{"path":"README.md"}'}
    return [
        {"type": "response.created", "response": {"id": "resp_fixture_1", "status": "in_progress"}},
        {"type": "response.output_item.added", "output_index": 0, "item": {**item, "arguments": ""}},
        {"type": "response.function_call_arguments.delta", "item_id": item["id"],
         "output_index": 0, "delta": item["arguments"]},
        {"type": "response.function_call_arguments.done", "item_id": item["id"],
         "output_index": 0, "arguments": item["arguments"]},
        {"type": "response.output_item.done", "output_index": 0, "item": item},
        {"type": "response.completed", "response": {"id": "resp_fixture_1", "status": "completed",
         "output": [item]}},
    ]


def _text_events(text):
    item = {"id": f"msg_{text.replace(' ', '_')}", "type": "message", "role": "assistant",
            "content": [{"type": "output_text", "text": text, "annotations": []}]}
    return [
        {"type": "response.created", "response": {"id": f"resp_{text.replace(' ', '_')}", "status": "in_progress"}},
        {"type": "response.output_item.added", "output_index": 0, "item": item},
        {"type": "response.output_text.delta", "item_id": item["id"], "output_index": 0, "content_index": 0,
         "delta": text},
        {"type": "response.output_text.done", "item_id": item["id"], "output_index": 0, "content_index": 0,
         "text": text},
        {"type": "response.output_item.done", "output_index": 0, "item": item},
        {"type": "response.completed", "response": {"id": f"resp_{text.replace(' ', '_')}", "status": "completed",
         "output": [item]}},
    ]


def _await_completed(messages, server, completed_turns, turn_id, tool_calls):
    if not turn_id:
        raise AssertionError("app-server omitted turn identity")
    for _ in range(50):
        if turn_id in completed_turns:
            return
        message = messages.get(timeout=10)
        if message.get("method") == "item/tool/call":
            params = message.get("params", {})
            tool_calls.append(params)
            server.stdin.write(json.dumps({
                "id": message["id"],
                "result": {"contentItems": [{"type": "inputText", "text": json.dumps({
                    "path": "README.md", "contents": "fixture snapshot",
                })}], "success": True},
            }) + "\n")
            server.stdin.flush()
        elif message.get("method") == "turn/completed":
            turn = message.get("params", {}).get("turn", {})
            if turn.get("status") != "completed":
                raise AssertionError(f"app-server turn did not complete successfully: {turn}")
            completed_turns.add(turn.get("id"))
    raise AssertionError(f"app-server did not complete turn {turn_id}")


if __name__ == "__main__":
    import sys

    if sys.argv[1:] == ["serve-inference"]:
        with ThreadingHTTPServer(("127.0.0.1", 18765), _fixture_handler(queue.Queue())) as inference:
            inference.serve_forever()
    else:
        check_catalog()
