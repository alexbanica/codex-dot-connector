"""Authenticated bounded stdio bridge to the isolated pinned V3 inference service."""

from __future__ import annotations

import json
import os
import selectors
import signal
import socket
import socketserver
import stat
import subprocess
import tempfile
import shutil
import sys
import threading
from pathlib import Path

from .app_server import DISABLED_FEATURES
from .limits_v3 import (
    INFERENCE_CPU_MILLIS, INFERENCE_DISK_MIB, INFERENCE_MEMORY_MIB,
    INFERENCE_PROCESSES, MIB, cgroup_ceilings, filesystem_ceiling,
)

_MAX_LINE = 1024 * 1024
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


def _peer_credentials(connection: socket.socket) -> tuple[int, int, int]:
    if not hasattr(socket, "SO_PEERCRED"):
        raise InferenceBridgeError("peer credentials are unavailable")
    raw = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
    if len(raw) != 12:
        raise InferenceBridgeError("peer credentials are invalid")
    return int.from_bytes(raw[0:4], sys.byteorder, signed=True), int.from_bytes(
        raw[4:8], sys.byteorder, signed=True
    ), int.from_bytes(raw[8:12], sys.byteorder, signed=True)


def _line(stream) -> bytes:
    raw = stream.readline(_MAX_LINE + 1)
    if len(raw) > _MAX_LINE or not raw.endswith(b"\n"):
        raise InferenceBridgeError("invalid or oversized app-server frame")
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError):
        raise InferenceBridgeError("invalid app-server JSON frame") from None
    if not isinstance(value, dict):
        raise InferenceBridgeError("app-server frame must be a JSON object")
    return raw


def _validate_client_frame(raw: bytes, private_cwd: Path | None = None) -> bytes:
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError):
        raise InferenceBridgeError("invalid worker JSON frame") from None
    if not isinstance(value, dict):
        raise InferenceBridgeError("worker frame must be a JSON object")
    method = value.get("method")
    if method is not None:
        if method not in _ALLOWED_METHODS:
            raise InferenceBridgeError("worker requested an unsupported app-server method")
        params = value.get("params")
        if (private_cwd is not None and isinstance(params, dict)
                and method in {"config/read", "thread/start", "thread/resume", "turn/start"}):
            rewritten = dict(params)
            rewritten["cwd"] = str(private_cwd)
            if method == "thread/resume":
                rewritten["runtimeWorkspaceRoots"] = [str(private_cwd)]
            value = dict(value)
            value["params"] = rewritten
            raw = json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode("ascii") + b"\n"
            if len(raw) > _MAX_LINE:
                raise InferenceBridgeError("rewritten app-server frame exceeds limit")
    return raw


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


def _service_environment() -> dict[str, str]:
    home = Path(os.environ.get("CODEX_HOME", "/var/lib/codex-v3"))
    if not home.is_absolute() or home.is_symlink() or not home.is_dir():
        raise InferenceBridgeError("private V3 Codex home is unavailable")
    if home.stat().st_mode & 0o077:
        raise InferenceBridgeError("private V3 Codex home permissions are unsafe")
    auth_file = home / "auth.json"
    if auth_file.is_symlink() or not auth_file.is_file() or auth_file.stat().st_mode & 0o077:
        raise InferenceBridgeError("private V3 inference credentials are unavailable")
    return {
        "PATH": "/opt/codex/bin:/usr/local/bin:/usr/bin:/bin",
        "HOME": str(home),
        "CODEX_HOME": str(home),
        "PYTHONUNBUFFERED": "1",
    }


def _private_cwd() -> Path:
    path = Path(os.environ.get("CODEX_DOT_V3_INFERENCE_CWD", "/var/lib/connector-v3-inference/cwd"))
    if not path.is_absolute() or path.is_symlink() or not path.is_dir() or any(path.iterdir()):
        raise InferenceBridgeError("inference working directory must be empty and private")
    if path.stat().st_mode & 0o077:
        raise InferenceBridgeError("inference working directory permissions are unsafe")
    return path


class InferenceService:
    MAX_CONNECTIONS = 8

    def __init__(self, socket_path: Path, *, worker_uid: int = 12004, runtime_version: str = "codex-cli 0.180.0"):
        self.socket_path = Path(socket_path)
        self.worker_uid = worker_uid
        self.runtime_version = runtime_version
        self._stop = threading.Event()
        self._server = None
        self._children = set()
        self._child_lock = threading.Lock()
        self._slots = threading.BoundedSemaphore(self.MAX_CONNECTIONS)
        self._cwd_root = None

    def readiness(self) -> bool:
        try:
            env = _service_environment()
            if self._cwd_root is None:
                return False
            home = Path(env["CODEX_HOME"])
            if filesystem_ceiling((home, self._cwd_root)) > INFERENCE_DISK_MIB * MIB:
                return False
            limits = cgroup_ceilings()
            if (limits["memory_limit_bytes"] > INFERENCE_MEMORY_MIB * MIB
                    or limits["process_limit"] > INFERENCE_PROCESSES
                    or limits["cpu_quota_millis"] > INFERENCE_CPU_MILLIS):
                return False
            result = subprocess.run(
                ["/opt/codex/bin/codex", "--version"], env=env, cwd=self._cwd_root,
                stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=5,
            )
            with tempfile.TemporaryDirectory(prefix="preflight-", dir=self._cwd_root) as temporary:
                return (result.returncode == 0 and result.stdout.strip() == self.runtime_version
                        and self._preflight(Path(temporary), env))
        except (OSError, ValueError, InferenceBridgeError, subprocess.SubprocessError):
            return False

    def _preflight(self, cwd: Path, env: dict[str, str]) -> bool:
        try:
            process = subprocess.Popen(
                _runtime_command(), cwd=cwd, env=env, stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0,
            )
        except (OSError, InferenceBridgeError):
            return False
        selector = selectors.DefaultSelector()
        selector.register(process.stdout, selectors.EVENT_READ)
        try:
            process.stdin.write(
                b'{"id":1,"method":"initialize","params":{"clientInfo":{"name":"connector-v3-inference","version":"1"},"capabilities":{"experimentalApi":true}}}\n'
            )
            process.stdin.flush()
            initialized = self._read_response(process, selector, 1)
            if initialized is None or "error" in initialized or not isinstance(initialized.get("result"), dict):
                return False
            process.stdin.write(b'{"method":"initialized","params":{}}\n')
            process.stdin.write(
                json.dumps({"id": 2, "method": "config/read",
                            "params": {"cwd": str(cwd), "excludeOrigins": True, "includeLayers": False}},
                           separators=(",", ":")).encode() + b"\n"
            )
            process.stdin.flush()
            response = self._read_response(process, selector, 2)
            if response is None or "error" in response:
                return False
            config = response.get("result", {}).get("config")
            features = config.get("features") if isinstance(config, dict) else None
            command = _runtime_command()
            user_input_override = (
                "--config" in command
                and "tools.experimental_request_user_input.enabled=false" in command
            )
            return (
                isinstance(features, dict)
                and all(features.get(name) is False for name in _DISABLED_FEATURES)
                and config.get("mcp_servers") == {} and config.get("plugins") == {}
                and config.get("web_search") == "disabled"
                and user_input_override
            )
        except (OSError, ValueError, RecursionError, subprocess.SubprocessError):
            return False
        finally:
            selector.close()
            if process.poll() is None:
                process.kill()
            process.wait(timeout=5)
            if process.stdin is not None:
                process.stdin.close()
            if process.stdout is not None:
                process.stdout.close()

    @staticmethod
    def _read_response(process, selector, request_id):
        while selector.select(timeout=5):
            raw = process.stdout.readline(_MAX_LINE + 1)
            if len(raw) > _MAX_LINE or not raw.endswith(b"\n"):
                return None
            try:
                message = json.loads(raw)
            except (ValueError, RecursionError):
                return None
            if isinstance(message, dict) and message.get("id") == request_id:
                return message
        return None

    def serve(self) -> None:
        self._cwd_root = _private_cwd()
        self.socket_path.parent.mkdir(parents=True, mode=0o2770, exist_ok=True)
        if self.socket_path.exists() or self.socket_path.is_symlink():
            raise InferenceBridgeError("inference socket path already exists")
        service = self

        class Server(socketserver.ThreadingUnixStreamServer):
            daemon_threads = True
            block_on_close = False
            request_queue_size = 8

            def process_request(self, request, client_address):
                super().process_request(request, client_address)

        class Handler(socketserver.StreamRequestHandler):
            timeout = 5

            def handle(self):
                _pid, uid, _gid = _peer_credentials(self.connection)
                if uid != service.worker_uid:
                    return
                if not service._slots.acquire(blocking=False):
                    return
                if not service.readiness():
                    service._slots.release()
                    return
                private_cwd = Path(tempfile.mkdtemp(prefix="session-", dir=service._cwd_root))
                try:
                    child = subprocess.Popen(
                        _runtime_command(), cwd=private_cwd,
                        env=_service_environment(), stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0,
                    )
                except (OSError, InferenceBridgeError):
                    shutil.rmtree(private_cwd, ignore_errors=True)
                    service._slots.release()
                    return
                with service._child_lock:
                    service._children.add(child)
                try:
                    self.connection.settimeout(None)
                    self._bridge(child, private_cwd)
                finally:
                    if child.poll() is None:
                        child.kill()
                    child.wait(timeout=5)
                    if child.stdout is not None:
                        child.stdout.close()
                    if child.stdin is not None:
                        child.stdin.close()
                    with service._child_lock:
                        service._children.discard(child)
                    shutil.rmtree(private_cwd, ignore_errors=True)
                    service._slots.release()

            def _bridge(self, child, private_cwd):
                finished = threading.Event()

                def server_to_worker():
                    try:
                        while not finished.is_set():
                            raw = _line(child.stdout)
                            self.wfile.write(raw)
                            self.wfile.flush()
                    except (OSError, InferenceBridgeError, ValueError):
                        finished.set()

                output = threading.Thread(target=server_to_worker, daemon=True)
                output.start()
                try:
                    while not finished.is_set():
                        raw = _line(self.rfile)
                        raw = _validate_client_frame(raw, private_cwd)
                        if child.stdin is None:
                            return
                        child.stdin.write(raw)
                        child.stdin.flush()
                except (OSError, InferenceBridgeError, ValueError):
                    pass
                finally:
                    finished.set()
                    try:
                        self.connection.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    output.join(2)

        server = Server(str(self.socket_path), Handler)
        os.chmod(self.socket_path, 0o660)
        self._server = server
        server.timeout = 0.5
        try:
            while not self._stop.is_set():
                server.handle_request()
        finally:
            server.server_close()
            self.socket_path.unlink(missing_ok=True)
            self._server = None

    def stop(self) -> None:
        self._stop.set()
        with self._child_lock:
            for child in tuple(self._children):
                if child.poll() is None:
                    child.kill()


def proxy(socket_path: Path) -> int:
    path = Path(socket_path)
    try:
        mode = path.stat().st_mode
        if not stat.S_ISSOCK(mode) or mode & 0o007:
            raise InferenceBridgeError("inference socket permissions are unsafe")
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(10)
        connection.connect(str(path))
        _pid, uid, _gid = _peer_credentials(connection)
        expected_uid = int(os.environ.get("CODEX_DOT_V3_INFERENCE_UID", "12005"))
        if uid != expected_uid:
            raise InferenceBridgeError("inference service identity mismatch")
        connection.settimeout(None)
        finished = threading.Event()

        def socket_to_stdout():
            try:
                source = connection.makefile("rb")
                while not finished.is_set():
                    raw = _line(source)
                    sys.stdout.buffer.write(raw)
                    sys.stdout.buffer.flush()
            except (OSError, InferenceBridgeError, ValueError):
                finished.set()

        reader = threading.Thread(target=socket_to_stdout, daemon=True)
        reader.start()
        try:
            source = sys.stdin.buffer
            while not finished.is_set():
                raw = _line(source)
                raw = _validate_client_frame(raw)
                connection.sendall(raw)
        except (OSError, InferenceBridgeError, ValueError):
            pass
        finally:
            finished.set()
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            reader.join(2)
            connection.close()
        return 0
    except (OSError, ValueError, InferenceBridgeError):
        return 1


def main() -> None:
    if len(sys.argv) != 3 or sys.argv[1] not in {"serve", "proxy"}:
        raise SystemExit("usage: python -m connector.adapters.inference_v3 {serve|proxy} PATH")
    path = Path(sys.argv[2])
    if sys.argv[1] == "proxy":
        raise SystemExit(proxy(path))
    service = InferenceService(
        path, worker_uid=int(os.environ.get("CODEX_DOT_V3_WORKER_UID", "12004"))
    )
    signal.signal(signal.SIGTERM, lambda *_: service.stop())
    signal.signal(signal.SIGINT, lambda *_: service.stop())
    service.serve()


if __name__ == "__main__":
    main()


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
