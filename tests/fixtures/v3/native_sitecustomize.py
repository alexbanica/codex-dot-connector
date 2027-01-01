"""Loopback queue and pinned local Git source for the disposable Compose test."""

import json
import os
import threading
import urllib.request
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from connector import controller
from connector.adapters.fetch_v3 import LocalRepositoryFetcher
from connector.adapters.github import GitHubClient
from connector.adapters.repositories_v3 import RepositoryBroker

ROOT = Path("/fixture")
BASE = "https://api.github.com/repos/owner/queue"
ASSIGNMENT = "18357e3d-c1ba-41f0-a166-2623678f147d"
CUTOFF = "2027-01-01T10:00:00Z"


class QueueEndpoint(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def reply(self, value):
        raw = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def issue(self, number):
        command = json.loads((ROOT / f"command-{number}.json").read_text())
        return {
            "number": number, "repository_url": BASE, "state": "open", "node_id": f"fixture-{number}",
            "title": f"codex-dot-v3: fixture {number}", "body": json.dumps(command),
            "user": {"id": 4}, "performed_via_github_app": {"id": 9},
            "created_at": CUTOFF if number == 20 else "2027-01-01T10:00:01Z",
        }

    def authorize(self):
        if self.headers.get("Authorization") != "Bearer synthetic-github-token":
            self.send_error(403)
            return False
        return True

    def do_GET(self):
        if not self.authorize():
            return
        path = urlsplit(self.path).path
        if path == "/repos/owner/queue":
            self.reply({"id": 7, "private": True, "visibility": "private"})
        elif path == "/user":
            self.reply({"id": 99})
        elif path == "/repos/owner/queue/issues":
            self.reply([self.issue(number) for number in (1, 2, 3, 4, 20)
                        if (ROOT / f"command-{number}.json").exists()])
        elif path.endswith("/comments"):
            number = int(path.split("/")[-2])
            self.reply(self.comments(number))
        else:
            self.send_error(404)

    def do_POST(self):
        if not self.authorize():
            return
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        path = urlsplit(self.path).path
        if path == "/graphql":
            issue = self.issue(data["variables"]["number"])
            self.reply({"data": {"repository": {"issue": {
                "id": issue["node_id"], "title": issue["title"], "body": issue["body"],
                "createdAt": issue["created_at"], "lastEditedAt": None, "timelineItems": {"totalCount": 0},
            }}}})
        elif path.endswith("/comments"):
            number = int(path.split("/")[-2])
            comments = self.comments(number)
            entry = {"id": number * 1000 + len(comments) + 1, "user": {"id": 99}, "body": data["body"]}
            self.comments_path(number).write_text(json.dumps(comments + [entry]))
            print(data["body"], flush=True)
            self.reply(entry)
        else:
            self.send_error(404)

    def do_PATCH(self):
        if not self.authorize():
            return
        identifier = int(urlsplit(self.path).path.rsplit("/", 1)[-1])
        number = identifier // 1000
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["body"]
        comments = self.comments(number)
        for comment in comments:
            if comment.get("id") == identifier:
                comment["body"] = body
                self.comments_path(number).write_text(json.dumps(comments))
                print(body, flush=True)
                self.reply(comment)
                return
        self.send_error(404)

    @staticmethod
    def comments_path(number):
        return Path("/var/lib/connector") / f"fixture-comments-{number}.json"

    def comments(self, number):
        path = self.comments_path(number)
        return json.loads(path.read_text()) if path.exists() else []


class FixtureClient(GitHubClient):
    def __init__(self, *args):
        super().__init__(*args)
        server = ThreadingHTTPServer(("127.0.0.1", 0), QueueEndpoint)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.fixture_origin = f"http://127.0.0.1:{server.server_port}"

    def _request(self, method, path, body=None):
        target = urlsplit(path if path.startswith("https://") else self.base + path)
        assert target.hostname == "api.github.com"
        url = self.fixture_origin + target.path + ("?" + target.query if target.query else "")
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(url, data=data, method=method,
                                         headers={"Authorization": f"Bearer {self.token}"})
        with urllib.request.urlopen(request, timeout=self.timeout) as reply:
            return json.load(reply)


class FixtureBroker(RepositoryBroker):
    def verify_ready(self):
        return self.root.is_dir()


def fixture_fetcher(config, root):
    fetcher = original_fetcher(config, root)
    registrations = {
        identifier: replace(registration, canonical_remote=(ROOT / "repository").as_uri())
        for identifier, registration in fetcher.broker.registrations.items()
    }
    broker = FixtureBroker(registrations, root, lambda url, provider: url == (ROOT / "repository").as_uri()
                         and provider == "123")
    return LocalRepositoryFetcher(broker, fetcher.grants, disk_limit_mb=fetcher.disk_limit_mb)


if os.environ.get("CODEX_DOT_LOCAL_COMPOSE_FIXTURE") == "1":
    original_fetcher = LocalRepositoryFetcher.from_config
    LocalRepositoryFetcher.from_config = staticmethod(fixture_fetcher)
    controller.GitHubClient = FixtureClient
