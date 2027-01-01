"""Authenticated bounded stdio bridge to the isolated pinned V3 inference service."""

from __future__ import annotations

import os
import selectors
import socket
import socketserver
import stat
import subprocess
import sys
import threading

from .app_server import DISABLED_FEATURES
_ALLOWED_METHODS = frozenset({
    "initialize", "initialized", "config/read", "account/read",
    "thread/start", "thread/read", "thread/resume", "turn/start",
    "turn/interrupt",
})
_DISABLED_FEATURES = (*DISABLED_FEATURES,
    "defer_async_user_messaging", "send_message_to_user_async",
)


class InferenceBridgeError(RuntimeError):
    """The trusted worker and isolated inference process could not communicate safely."""


def _runtime_command() -> list[str]:
    executable = os.environ.get("CODEX_DOT_V3_CODEX", "/opt/codex/bin/codex")
    if executable != "/opt/codex/bin/codex":
        raise InferenceBridgeError("V3 inference executable path is fixed")
    command = [
        executable, "app-server", "--listen", "stdio://", "--strict-config",
        "--forced-login-method", "chatgpt",
        "--enable", "skip_host_skill_discovery",
        "--config", "mcp_servers={}",
        "--config", "plugins={}",
        "--config", 'web_search="disabled"',
        "--config", "tools.experimental_request_user_input.enabled=false",
        "--config", "agents.enabled=false",
    ]
    for feature in _DISABLED_FEATURES:
        command.extend(("--disable", feature))
    return command


def provider_connect_target(request_line, permitted_hosts):
    """Authorize only exact HTTPS CONNECT targets from operator configuration."""
    import ipaddress
    import re

    match = re.fullmatch(rb"CONNECT ([a-z0-9][a-z0-9.-]{0,252}):443 HTTP/1\.[01]\r\n", request_line)
    if match is None:
        raise InferenceBridgeError("inference destination rejected")
    hostname = match[1].decode("ascii")
    try:
        ipaddress.ip_address(hostname)
    except ValueError:
        if hostname in permitted_hosts:
            return hostname
    raise InferenceBridgeError("inference destination rejected")


def dial_inference_provider(hostname, *, timeout):
    import ipaddress

    addresses = socket.getaddrinfo(hostname, 443, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP)
    if not addresses or any(not ipaddress.ip_address(address[0]).is_global
                            for _family, _kind, _protocol, _canon, address in addresses):
        raise InferenceBridgeError("inference provider resolved outside the public Internet")
    for family, kind, protocol, _canon, address in addresses:
        connection = socket.socket(family, kind, protocol)
        connection.settimeout(timeout)
        try:
            connection.connect(address)
        except OSError:
            connection.close()
        else:
            return connection
    raise InferenceBridgeError("inference provider connection failed")


class InferenceEgressGateway:
    """Loopback HTTPS tunnel with fixed, operator-approved provider destinations."""

    MAX_HEADER_BYTES = 8192
    MAX_TUNNEL_BYTES = 128 * 1024 * 1024
    MAX_TUNNELS = 4

    def __init__(self, port, permitted_hosts, *, timeout=10, dial=dial_inference_provider):
        if type(port) is not int or not 1 <= port <= 65535 or not permitted_hosts:
            raise InferenceBridgeError("invalid inference egress gateway configuration")
        self.port = port
        self.hosts = frozenset(permitted_hosts)
        for host in self.hosts:
            provider_connect_target(f"CONNECT {host}:443 HTTP/1.1\r\n".encode("ascii"), self.hosts)
        self.timeout = timeout
        self.dial = dial
        self._slots = threading.BoundedSemaphore(self.MAX_TUNNELS)

    def __enter__(self):
        gateway = self

        class Handler(socketserver.StreamRequestHandler):
            rbufsize = 0

            def handle(self):
                self.connection.settimeout(gateway.timeout)
                try:
                    limit = gateway.MAX_HEADER_BYTES
                    raw = self.rfile.readline(limit + 1)
                    hostname = provider_connect_target(raw, gateway.hosts)
                    remaining = limit - len(raw)
                    while remaining > 0:
                        header = self.rfile.readline(remaining + 1)
                        if header == b"\r\n":
                            if remaining < len(header):
                                raise InferenceBridgeError("inference request header exceeds limit")
                            break
                        if not header.endswith(b"\r\n") or b":" not in header:
                            raise InferenceBridgeError("invalid inference request header")
                        remaining -= len(header)
                    else:
                        raise InferenceBridgeError("inference request header exceeds limit")
                    upstream = gateway.dial(hostname, timeout=gateway.timeout)
                except (OSError, InferenceBridgeError):
                    self.connection.sendall(b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n")
                    return
                with upstream:
                    self.connection.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    gateway._relay(self.connection, upstream)

        class Server(socketserver.ThreadingTCPServer):
            daemon_threads = True
            request_queue_size = 4

            def process_request(self, connection, address):
                if not gateway._slots.acquire(blocking=False):
                    self.shutdown_request(connection)
                    return
                try:
                    super().process_request(connection, address)
                except BaseException:
                    gateway._slots.release()
                    raise

            def process_request_thread(self, connection, address):
                try:
                    super().process_request_thread(connection, address)
                finally:
                    gateway._slots.release()

        self._server = Server(("127.0.0.1", self.port), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_exc):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()

    def _relay(self, client, upstream):
        remaining = self.MAX_TUNNEL_BYTES
        peers = {client: upstream, upstream: client}
        with selectors.DefaultSelector() as selector:
            for peer in peers:
                selector.register(peer, selectors.EVENT_READ)
            try:
                while remaining > 0:
                    ready = selector.select(timeout=60)
                    if not ready:
                        return
                    for selection, _ in ready:
                        chunk = selection.fileobj.recv(min(65536, remaining))
                        if not chunk:
                            return
                        peers[selection.fileobj].sendall(chunk)
                        remaining -= len(chunk)
                        if remaining == 0:
                            return
            except OSError:
                return


def install_inference_egress_policy(inference_uid, gateway_port):
    """Install a fail-closed output restriction in the controller network namespace."""
    if (type(inference_uid) is not int or inference_uid <= 0
            or type(gateway_port) is not int or not 1 <= gateway_port <= 65535):
        raise InferenceBridgeError("invalid inference egress identity")
    owner = ["-m", "owner", "--uid-owner", str(inference_uid)]
    # Append only inside a dedicated chain, then put the owner jump before any
    # broader OUTPUT policy. The untrusted context is not started until both
    # address families are protected.
    chain = "CODEX_BETA5_INFERENCE"
    tools = (("/usr/sbin/iptables", "127.0.0.1/32"), ("/usr/sbin/ip6tables", "::1/128"))
    for executable, loopback in tools:
        arguments = [
            ["-N", chain],
            ["-A", chain, "-o", "lo", "-d", loopback, "-p", "tcp", "--dport", str(gateway_port), "-j", "ACCEPT"]
            if loopback == "127.0.0.1/32" else None,
            ["-A", chain, "-j", "REJECT"],
            ["-I", "OUTPUT", "1", *owner, "-j", chain],
        ]
        for argument in arguments:
            if argument is None:
                continue
            try:
                subprocess.run([executable, "-w", "2", *argument], check=True,
                               stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                               stdin=subprocess.DEVNULL, timeout=5, env={})
            except (OSError, subprocess.SubprocessError) as error:
                raise InferenceBridgeError("cannot enforce inference egress policy") from error



def _guard_provider_storage(home, command):
    """Bound provider state growth under the inference UID."""
    import resource
    from pathlib import Path

    from .limits_v3 import INFERENCE_DISK_MIB, MIB, verify_storage_budget

    limit = INFERENCE_DISK_MIB * MIB
    home = Path(home)
    verify_storage_budget(home, limit, reserve=MIB)
    resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))
    launcher = (
        "import ctypes, os, signal, sys; "
        "parent = int(sys.argv[1]); "
        "rc = ctypes.CDLL(None).prctl(1, signal.SIGKILL, 0, 0, 0); "
        "sys.exit(1) if rc or os.getppid() != parent else None; "
        "os.execv(sys.argv[2], sys.argv[2:])"
    )
    child = subprocess.Popen([sys.executable, "-IB", "-c", launcher, str(os.getpid()), *command])
    try:
        while True:
            try:
                return child.wait(timeout=0.25)
            except subprocess.TimeoutExpired:
                verify_storage_budget(home, limit)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=2)

def start_controller_inference(*, inference_uid, inference_gid, home, workspace, gateway_port):
    """Start the pinned process under its dedicated identity after egress setup."""
    if (type(inference_uid) is not int or type(inference_gid) is not int
            or min(inference_uid, inference_gid) <= 0 or inference_uid == os.geteuid()
            or type(gateway_port) is not int or not 1 <= gateway_port <= 65535):
        raise InferenceBridgeError("invalid inference startup identity")
    if not home.is_absolute() or not workspace.is_absolute():
        raise InferenceBridgeError("inference directories must be absolute")
    check = """
import os, stat, sys
from pathlib import Path
home, workspace = map(Path, sys.argv[1:])
for path in (home, workspace, home / "auth.json"):
    info = path.lstat()
    expected = stat.S_ISREG if path.name == "auth.json" else stat.S_ISDIR
    if not expected(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise SystemExit(1)
config = home / "config.toml"
if any(workspace.iterdir()) or config.is_symlink() or config.exists():
    raise SystemExit(1)
"""
    env = {
        "PATH": "/opt/codex/bin:/usr/local/bin:/usr/bin:/bin",
        "HOME": str(home), "CODEX_HOME": str(home),
        "HTTPS_PROXY": f"http://127.0.0.1:{gateway_port}",
        "HTTP_PROXY": f"http://127.0.0.1:{gateway_port}",
    }
    def launch_command(command):
        launcher = (
            "import ctypes, os, signal, sys; "
            "parent = int(sys.argv[1]); "
            "libc = ctypes.CDLL(None); "
            "rc = libc.prctl(1, signal.SIGKILL, 0, 0, 0); "
            "sys.exit(1) if rc or os.getppid() != parent else None; "
            "os.chdir(sys.argv[2]); os.execv(sys.argv[3], sys.argv[3:])"
        )
        return [sys.executable, "-IB", "-c", launcher, str(os.getpid()), str(workspace), *command]

    try:
        subprocess.run(
            [sys.executable, "-IB", "-c", check, str(home), str(workspace)],
            user=inference_uid, group=inference_gid, extra_groups=(), env={},
            stdin=subprocess.DEVNULL, capture_output=True, timeout=5, check=True,
        )
        version = subprocess.run(
            launch_command(["/opt/codex/bin/codex", "--version"]), env=env, user=inference_uid,
            group=inference_gid, extra_groups=(), stdin=subprocess.DEVNULL, capture_output=True,
            text=True, timeout=5, check=True,
        )
        if version.stdout.strip() != "codex-cli 0.180.0":
            raise InferenceBridgeError("inference executable does not match the pinned version")
        from pathlib import Path

        library = str(Path(__file__).resolve().parents[2])
        monitor = (
            "import sys; sys.path.insert(0, sys.argv[1]); "
            "from connector.adapters.inference_v3 import _guard_provider_storage; "
            "sys.exit(_guard_provider_storage(sys.argv[2], sys.argv[3:]))"
        )
        return subprocess.Popen(
            launch_command([sys.executable, "-IB", "-c", monitor, library, str(home), *_runtime_command()]),
            env=env, user=inference_uid, group=inference_gid,
            extra_groups=(), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            close_fds=True, bufsize=0,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise InferenceBridgeError("isolated inference process could not start") from error
