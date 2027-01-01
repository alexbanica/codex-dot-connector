"""Deterministic stdio provider for the native controller integration fixture."""

import json

from connector.adapters.inference_v3 import _DISABLED_FEATURES


def emit(value):
    print(json.dumps(value), flush=True)


turns = []
thread_id = "fixture-native-thread"
import sys

for raw in sys.stdin:
    frame = json.loads(raw)
    method = frame.get("method")
    params = frame.get("params", {})
    if method == "initialized":
        continue
    if method == "initialize":
        reply = {}
    elif method == "account/read":
        reply = {"account": {"type": "chatgpt"}}
    elif method == "config/read":
        reply = {"config": {
            "features": {**dict.fromkeys(_DISABLED_FEATURES, False), "skip_host_skill_discovery": True},
            "mcp_servers": {}, "plugins": {}, "apps": None, "web_search": "disabled",
            "tools": {"experimental_request_user_input": {"enabled": False}},
        }}
    elif method == "thread/start":
        assert not turns
        reply = {
            "thread": {"id": thread_id}, "model": params["model"], "reasoningEffort": "high",
            "approvalPolicy": "never", "sandbox": {"type": "readOnly"},
        }
    elif method == "turn/start":
        assert params["threadId"] == thread_id
        turn = {"id": f"turn-{len(turns) + 1}", "status": "inProgress",
                "items": [{"type": "userMessage", "clientId": params["clientUserMessageId"]}]}
        turns.append(turn)
        reply = {"turn": {"id": turn["id"]}}
    elif method == "thread/read":
        assert params["threadId"] == thread_id
        turn = turns[-1]
        if turn["status"] == "inProgress":
            if len(turns) == 1:
                outcome = {"kind": "waiting", "question": "Which file should I verify?"}
            else:
                call_id = f"read-{len(turns)}"
                emit({"id": call_id, "method": "item/tool/call", "params": {
                    "threadId": thread_id, "turnId": turn["id"], "callId": call_id,
                    "namespace": "", "tool": "read_file", "arguments": {"path": "README.md"},
                }})
                response = json.loads(sys.stdin.readline())
                result = json.loads(response["result"]["contentItems"][0]["text"])
                assert result["content"] == "verified from the pinned commit\n"
                turn["items"].append({"type": "dynamicToolCall", "id": call_id, "tool": "read_file",
                                      "status": "completed", "success": True})
                outcome = {"kind": "result", "status": "complete", "summary": result["content"].strip(),
                           "evidence": [{"path": "README.md", "start_line": 1, "end_line": 1}]}
            turn["items"].append({"type": "agentMessage", "phase": "final_answer", "text": json.dumps(outcome)})
            turn["status"] = "completed"
        reply = {"thread": {"id": thread_id, "turns": turns}}
    else:
        raise RuntimeError(f"unexpected fixture method: {method}")
    emit({"id": frame["id"], "result": reply})
