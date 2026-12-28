"""A stdio fixture for the app-server subprocess protocol."""

import json
import os
import sys


def send(message):
    print(json.dumps(message), flush=True)


if "--listen" not in sys.argv or sys.argv[sys.argv.index("--listen") + 1] != "stdio://":
    sys.exit(2)

initialized = False
for line in sys.stdin:
    message = json.loads(line)
    method = message.get("method")
    params = message.get("params", {})
    if method == "initialized":
        initialized = True
        continue
    if "id" not in message or method is None:
        continue
    if method == "initialize":
        result = {"userAgent": "fixture/0.180.0"}
    elif not initialized:
        sys.exit(3)
    elif method == "config/read":
        result = {"config": {"mcp_servers": {}}}
    elif method == "account/read":
        assert params == {"refreshToken": False}
        result = {"account": {"type": "chatgpt"}, "requiresOpenaiAuth": True}
    elif method in {"thread/start", "thread/resume"}:
        assert params["approvalPolicy"] == "never" and params["sandbox"] == "read-only"
        result = {"thread": {"id": "thread-fixture"}, "approvalPolicy": "never",
                  "sandbox": {"type": "readOnly", "networkAccess": False}}
    elif method == "turn/start":
        if os.environ.get("TEST_APPSERVER_APPROVAL") == "1":
            send({"id": "request-1", "method": "item/permissions/requestApproval",
                  "params": {"threadId": "thread-fixture"}})
            denial = json.loads(sys.stdin.readline())
            assert denial["id"] == "request-1" and "error" in denial
        assert params["input"] == [{"text": "Reply with exactly this marker and no other text: CODEX_DOT_PROBE_OK", "type": "text"}]
        assert params["sandboxPolicy"] == {"type": "readOnly", "networkAccess": False}
        result = {"turn": {"id": "turn-fixture"}}
    elif method == "thread/turns/list":
        result = {"data": [{"id": "turn-fixture", "status": "completed"}]}
    elif method == "thread/items/list":
        result = {"data": [{"turnId": "turn-fixture", "item": {
            "type": "agentMessage", "phase": "final_answer", "text": "CODEX_DOT_PROBE_OK",
        }}]}
    else:
        sys.exit(4)
    send({"id": message["id"], "result": result})
