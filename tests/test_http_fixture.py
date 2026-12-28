"""Exercise the standard-library HTTP transport against a loopback fixture."""

import errno
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from connector.adapters.github import GitHubClient, GitHubError


class FixtureHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        self.server.requests.append((self.command, self.path, self.headers["Authorization"]))
        if self.path == "/repo":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"id":42,"private":true,"visibility":"private"}')
        else:
            self.send_response(429)
            self.send_header("Retry-After", "90")
            self.end_headers()

    def do_POST(self):
        self.server.requests.append((self.command, self.path, self.headers["Authorization"]))
        self.rfile.read(int(self.headers["Content-Length"]))
        # An acknowledged HTTP request can still lose its response after the write.
        self.close_connection = True


class HttpFixtureTests(unittest.TestCase):
    def setUp(self):
        try:
            server = HTTPServer(("127.0.0.1", 0), FixtureHandler)
        except OSError as error:
            if error.errno in {errno.EPERM, errno.EACCES}:
                self.skipTest("local socket unavailable in this sandbox")
            raise
        server.requests = []
        service = threading.Thread(target=server.serve_forever)
        service.start()
        self.addCleanup(server.server_close)
        self.addCleanup(service.join)
        self.addCleanup(server.shutdown)
        self.server = server
        self.client = GitHubClient("fixture", "repo", "fixture-token", timeout=1)
        self.client.base = f"http://127.0.0.1:{server.server_port}/repo"

    def test_reads_metadata_and_honors_rate_limit_for_writes(self):
        self.assertEqual(self.client.repository_visibility(), (42, True))
        with self.assertRaisesRegex(GitHubError, "rate limited"):
            self.client.comments(1)
        with self.assertRaisesRegex(GitHubError, "rate limit wait"):
            self.client.create_comment(1, "fixture")
        self.assertEqual([method for method, _, _ in self.server.requests], ["GET", "GET"])
        self.assertTrue(all(header == "Bearer fixture-token" for _, _, header in self.server.requests))

    def test_ambiguous_write_uses_one_http_request(self):
        with self.assertRaises(GitHubError):
            self.client.create_comment(1, "fixture")
        self.assertEqual([method for method, _, _ in self.server.requests], ["POST"])
