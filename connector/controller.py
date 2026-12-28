"""Compose the controller's local ledger, GitHub queue, and worker dependencies."""

from __future__ import annotations

import threading

from .adapters.github import GitHubClient, GitHubError
from .adapters.ipc import SocketWorker
from .adapters.queue import GitHubQueue, QueueError, encode_status
from .adapters.store import ControllerLock, Store, StoreError
from .application.lifecycle import ProbeLifecycle
from .config import ControllerConfig

_DB_NAME = "connector.sqlite3"


def initialize(config: ControllerConfig) -> None:
    with ControllerLock(config.state_dir / "controller.lock"):
        path = config.state_dir / _DB_NAME
        Store.initialize(path)
        store = Store(path)
        try:
            store.bind_configuration(config)
        finally:
            store.close()


def run(config: ControllerConfig, token: str, stop_event: threading.Event) -> None:
    with ControllerLock(config.state_dir / "controller.lock"):
        store = Store(config.state_dir / _DB_NAME)
        client = GitHubClient(config.owner, config.repository, token, config.request_timeout)
        client.stop_event = stop_event
        try:
            store.bind_configuration(config)
            lifecycle = ProbeLifecycle(
                store, GitHubQueue(client, config), SocketWorker(str(config.socket_path), config.request_timeout),
                encode_status, config, stop_event,
            )
            while not stop_event.is_set():
                # Recovery of an already-dispatched turn uses only local evidence.
                lifecycle.reconcile(ready=False)
                try:
                    lifecycle.poll_and_report()
                except (GitHubError, QueueError, StoreError, OSError):
                    # Durable state remains available after temporary transport failures.
                    pass
                stop_event.wait(config.poll_seconds)
        finally:
            store.close()
