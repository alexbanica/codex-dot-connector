"""Drive normal controller startup and a live local worker with inert queue/fetch fixtures."""

import hashlib
import threading
import tempfile
from dataclasses import replace
from pathlib import Path
from uuid import uuid4
from unittest.mock import patch

from connector import controller
from connector.adapters.protocol_v3 import parse_report, serialize_command
from connector.adapters.store import Store
from connector.adapters.store_v3 import V3Store
from connector.config import load_controller_config
from connector.domain.v3 import Command


def run():
    config = load_controller_config()
    grant = config.v3.grants[0]
    role = sorted(grant.permitted_roles)[0]
    instruction = "Read README.md."
    grant = replace(grant, instruction_sha256=hashlib.sha256(instruction.encode()).hexdigest())
    profile = replace(config.v3, grants=(grant,))
    stop = threading.Event()
    complete = []
    issues = {}
    comments = {}
    session_id = None

    def add_issue(number, command):
        issues[number] = {
            "number": number, "repository_url": Queue.base, "state": "open", "node_id": str(number),
            "title": "codex-dot-v3: local fixture", "body": serialize_command(command),
            "user": {"id": grant.authorized_user_id},
            "performed_via_github_app": {"id": grant.authorized_app_id},
        }

    class Queue:
        base = f"https://api.github.com/repos/{config.owner}/{config.repository}"

        def repository_visibility(self):
            return config.repository_id, True

        def authenticated_user_id(self):
            return config.reporter_user_id

        def open_issues(self, prefix):
            return [item for item in issues.values() if item["title"].startswith(prefix)]

        def issue_original_content(self, number, _node_id):
            issue = issues[number]
            return {"title": issue["title"], "body": issue["body"], "lastEditedAt": None,
                    "timelineItems": {"totalCount": 0}}

        def comments(self, number):
            return comments.get(number, ())

        def create_comment(self, number, body):
            nonlocal session_id
            comment = {"user": {"id": config.reporter_user_id}, "body": body}
            comments.setdefault(number, []).append(comment)
            event = parse_report(body)
            if number == 40 and event.get("state") == "completed":
                complete.append(event)
                if session_id is None:
                    session_id = event["session_id"]
                    add_issue(41, Command(
                        "followup", str(uuid4()), assignment_id=grant.assignment_id,
                        session_id=session_id, instruction="Summarize the same file.",
                    ))
                else:
                    stop.set()
            return comment

    add_issue(40, Command("assign", grant.assignment_id, repository_id=grant.repository_id,
                          revision=grant.starting_commit, role=role, instruction=instruction))
    with tempfile.TemporaryDirectory() as state:
        config = replace(config, v3=profile, state_dir=Path(state), poll_seconds=1)
        deadline = threading.Timer(45, stop.set)
        deadline.start()
        try:
            with (patch.object(controller, "GitHubClient", return_value=Queue()),
                  patch.object(controller, "ProbeLifecycle")):
                controller.initialize(config)
                controller.run(config, "inert-fixture-token", stop)
        finally:
            deadline.cancel()
        if len(complete) != 2:
            store = Store(config.state_dir / "connector.sqlite3")
            try:
                record = V3Store(store, config.repository_id).assignment_record(grant.assignment_id)
                state = record["state"] if record is not None else "unclaimed"
            finally:
                store.close()
            reported = [(number, parse_report(item["body"]).get("state")) for number, rows in comments.items()
                        for item in rows]
            raise AssertionError(f"fixture assignment ended in {state}; reported events: {reported}")
    assert len(complete) == 2, complete
    first, second = complete
    assert first["session_id"] == second["session_id"] and first["turn_id"] != second["turn_id"]
    assert first["starting_commit"] == second["starting_commit"] == grant.starting_commit
    assert first["summary"] == "Read-only fixture result" and second["summary"] == "Follow-up complete"
    print("Queue assignment and follow-up completed on one persistent V3 session")


if __name__ == "__main__":
    run()
