"""Local stdio app-server fixture for V1 and V2 subprocess tests."""

import json
import os
import sys


def send(message):
    print(json.dumps(message), flush=True)


if "--listen" not in sys.argv or sys.argv[sys.argv.index("--listen") + 1] != "stdio://":
    sys.exit(2)

mode = os.environ.get("TEST_APPSERVER_MODE", "normal")
initialized = False
thread_id = "thread-fixture"
boundary_id = "turn-boundary"
turn_id = "turn-fixture"
turn_status = "completed"
approval_attempted = False
workspace_cwd = os.getcwd()
turns = ([{"id": boundary_id, "status": "completed"}]
         if mode.startswith("v2") or mode in {"incomplete_history", "ambiguous_successor", "tool_denial"}
         else [{"id": boundary_id, "status": "completed"},
               {"id": turn_id, "status": turn_status}])
if mode == "v2_successor":
    turns.append({"id": turn_id, "status": "completed"})
    turn_id = "turn-successor"
probe_turn = False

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
        # Mirror every integration disabled by AppServer's launch arguments.
        result = {"config": {
            "mcp_servers": {}, "web_search": "disabled", "plugins": {}, "apps": None,
            "features": {
                "browser_use": False, "computer_use": False, "goals": False,
                "unified_exec": False, "shell_tool": False, "apps": False,
                "plugins": False, "remote_plugin": False, "multi_agent": False,
                "multi_agent_v2": False, "skill_mcp_dependency_install": False,
                "image_generation": False, "view_image": False, "sleep_tool": False,
                "tool_suggest": False, "hooks": False, "code_mode_host": False,
                "code_mode": False, "memories": False,
                "skip_host_skill_discovery": True,
            },
        }}
    elif method == "account/read":
        assert params == {"refreshToken": False}
        result = {"account": {"type": "chatgpt"}, "requiresOpenaiAuth": True}
    elif method == "thread/start":
        assert params["approvalPolicy"] == "never"
        assert params["sandbox"] == "read-only"
        assert params["ephemeral"] is False
        assert params["config"] == {"mcp_servers": {}}
        if "developerInstructions" in params:
            assert isinstance(params["developerInstructions"], str) and params["developerInstructions"]
        assert isinstance(params["cwd"], str) and params["cwd"].startswith("/")
        workspace_cwd = params["cwd"]
        if mode == "bad_policy":
            policy = "on-request"
        else:
            policy = "never"
        result = {"thread": {"id": thread_id, "cwd": workspace_cwd, "ephemeral": False,
                              "instructionSources": []}, "cwd": workspace_cwd,
                  "instructionSources": [], "approvalPolicy": policy,
                  "sandbox": {"type": "readOnly", "networkAccess": False}}
    elif method == "thread/name/set":
        assert params == {"threadId": thread_id, "name": "Synthetic Dot session"}
        result = {}
    elif method == "thread/resume":
        assert params["approvalPolicy"] == "never"
        assert params["excludeTurns"] is True
        assert params["sandbox"] == "read-only"
        if "cwd" in params:
            assert params["cwd"] == workspace_cwd
            assert params["config"] == {"mcp_servers": {}}
            assert isinstance(params.get("developerInstructions"), str) and params["developerInstructions"]
        result = {"thread": {"id": thread_id, "cwd": workspace_cwd, "ephemeral": False,
                              "instructionSources": []}, "cwd": workspace_cwd,
                  "instructionSources": [], "approvalPolicy": "never",
                  "sandbox": {"type": "readOnly", "networkAccess": False}}
    elif method == "turn/start":
        if os.environ.get("TEST_APPSERVER_APPROVAL") == "1" or mode == "tool_denial":
            approval_attempted = True
            send({"id": "request-1", "method": "item/permissions/requestApproval",
                  "params": {"threadId": thread_id}})
            denial = json.loads(sys.stdin.readline())
            assert denial["id"] == "request-1" and "error" in denial
        if params["threadId"] == thread_id and "outputSchema" not in params:
            probe_turn = True
            assert params["input"] == [{"text": "Reply with exactly this marker and no other text: CODEX_DOT_PROBE_OK", "type": "text"}]
            assert params["sandboxPolicy"] == {"type": "readOnly", "networkAccess": False}
        else:
            assert params["threadId"] == thread_id
            assert params["sandboxPolicy"] == {"type": "readOnly", "networkAccess": False}
            assert params["input"] and params["input"][0]["type"] == "text"
            assert isinstance(params["input"][0]["text"], str)
            assert params["outputSchema"] == {
                "type": "object", "properties": {
                    "disposition": {"type": "string", "enum": ["result", "question", "blocker"]},
                    "text": {"type": "string"},
                }, "required": ["disposition", "text"], "additionalProperties": False,
            }
        running = mode == "v2_running" and not probe_turn
        turns.append({"id": turn_id, "status": "inProgress" if running else "completed"})
        result = {"turn": {"id": turn_id}}
    elif method == "turn/interrupt":
        assert params == {"threadId": thread_id, "turnId": turn_id}
        turn_status = "interrupted"
        turns[-1]["status"] = turn_status
        result = {}
    elif method == "thread/turns/list":
        assert params["limit"] == 2 and params["sortDirection"] == "desc"
        if mode == "incomplete_history":
            result = {"data": [{"id": boundary_id, "status": "completed"}], "nextCursor": "more"}
        elif mode == "ambiguous_successor":
            result = {"data": [{"id": turn_id, "status": "completed"},
                               {"id": "turn-other", "status": "completed"}], "nextCursor": "older"}
        else:
            rows = list(reversed(turns)) if params.get("sortDirection") == "desc" else turns
            result = {"data": rows[:params.get("limit", 100)], "nextCursor": None}
    elif method == "thread/items/list":
        assert params["limit"] == 100 and params["sortDirection"] == "asc"
        assert params["threadId"] == thread_id
        assert params["turnId"] == turn_id
        if mode == "tool_denial" or approval_attempted:
            item = {"type": "commandExecution", "command": "denied"}
        elif probe_turn:
            item = {"type": "agentMessage", "phase": "final_answer", "text": "CODEX_DOT_PROBE_OK"}
        else:
            item = {"type": "agentMessage", "phase": "final_answer",
                    "text": '{"disposition":"result","text":"fixture answer"}'}
        if mode == "v2_disclosure":
            item["text"] = '{"disposition":"result","text":"read /home/private/canary"}'
        if mode == "v2_commentary":
            item["phase"] = "commentary"
        result = {"data": [{"turnId": turn_id, "item": item}], "nextCursor": None}
    else:
        sys.exit(4)

    send({"id": message["id"], "result": result})
