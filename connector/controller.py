"""Compose the controller's local ledger, GitHub queue, and worker dependencies."""

from __future__ import annotations

import threading
import time

from .adapters.github import GitHubClient, GitHubError
from .adapters.ipc import SocketWorker
from .adapters.queue import GitHubQueue, QueueError, encode_status
from .adapters.queue_v2 import SessionQueue
from .application.sessions import SessionLifecycle
from .adapters.store import ControllerLock, Store
from .application.lifecycle import ProbeLifecycle
from .config import ControllerConfig

_DB_NAME = "connector.sqlite3"


class ProjectExecutionUnavailable(RuntimeError):
    """The deployment lacks the verified V3 execution boundary."""


def _require_supported_mode(config: ControllerConfig) -> None:
    if config.v3.enabled:
        raise ProjectExecutionUnavailable("V3 execution services are unavailable")


def initialize(config: ControllerConfig) -> None:
    _require_supported_mode(config)
    with ControllerLock(config.state_dir / "controller.lock"):
        path = config.state_dir / _DB_NAME
        Store.initialize(path)
        store = Store(path)
        try:
            store.bind_configuration(config)
        finally:
            store.close()


def run(config: ControllerConfig, token: str, stop_event: threading.Event) -> None:
    _require_supported_mode(config)
    with ControllerLock(config.state_dir / "controller.lock"):
        store = Store(config.state_dir / _DB_NAME)
        client = GitHubClient(config.owner, config.repository, token, config.request_timeout)
        client.stop_event = stop_event
        try:
            ledger = store.bind_configuration(config)
            worker = SocketWorker(str(config.socket_path), config.request_timeout)
            sessions = (SessionLifecycle(ledger, SessionQueue(client, config), worker, config, stop_event)
                        if config.v2_enabled else None)
            lifecycle = ProbeLifecycle(
                store, GitHubQueue(client, store.probe_configuration(config)), worker,
                encode_status, config, stop_event, sessions,
            )
            next_poll = 0.0
            while not stop_event.is_set():
                # Recovery of an already-dispatched turn uses only local evidence.
                if sessions:
                    sessions.recover(allow_effects=False)
                lifecycle.reconcile(ready=False)
                if time.monotonic() >= next_poll:
                    try:
                        lifecycle.poll_and_report()
                    except (GitHubError, QueueError, OSError):
                        # Durable state remains available after temporary transport failures.
                        pass
                    next_poll = time.monotonic() + config.poll_seconds
                delay = max(0, next_poll - time.monotonic())
                if sessions and (sessions.busy() or store.jobs_needing_reconciliation()):
                    delay = min(delay, 1)
                stop_event.wait(delay)
        finally:
            store.close()
