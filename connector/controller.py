"""Compose the controller's local ledger, GitHub queue, and worker dependencies."""

from __future__ import annotations

import threading
import time

from .adapters.github import GitHubClient, GitHubError
from .adapters.fetch_v3 import RepositoryFetchClient
from .adapters.ipc import SocketWorker
from .adapters.queue import GitHubQueue, QueueError, encode_status
from .adapters.queue_v2 import SessionQueue
from .application.sessions import SessionLifecycle
from .adapters.store import ControllerLock, Store
from .adapters.store_v3 import has_project_execution_risk
from .application.lifecycle import ProbeLifecycle
from .config import ControllerConfig

_DB_NAME = "connector.sqlite3"


class ProjectExecutionUnavailable(RuntimeError):
    """The deployment lacks the verified V3 execution boundary."""


def _require_supported_mode(config: ControllerConfig):
    if not config.v3.enabled:
        return None
    try:
        from .worker_v3 import ProjectWorkerClient

        profile = config.v3
        if profile.worker_socket_path is None or profile.broker_socket_path is None:
            raise ProjectExecutionUnavailable("V3 services are not configured")
        broker = RepositoryFetchClient(profile.broker_socket_path, config.request_timeout, expected_uid=12003)
        worker = ProjectWorkerClient(profile.worker_socket_path, config.request_timeout)
        if not broker.readiness() or worker.readiness(profile).get("ready") is not True:
            raise ProjectExecutionUnavailable("V3 service verification failed")
    except (AttributeError, ImportError, OSError, RuntimeError, ValueError) as error:
        raise ProjectExecutionUnavailable("V3 execution services are unavailable") from error
    return broker, worker


def initialize(config: ControllerConfig) -> None:
    project_services = _require_supported_mode(config)
    with ControllerLock(config.state_dir / "controller.lock"):
        path = config.state_dir / _DB_NAME
        Store.initialize(path)
        store = Store(path)
        try:
            store.bind_configuration(config)
            if project_services:
                from .adapters.store_v3 import V3Store
                project_store = V3Store(store, config.repository_id)
                if config.v3.queue_cutover is not None:
                    project_store.install_cutover(config.v3.queue_cutover)
        finally:
            store.close()


def run(config: ControllerConfig, token: str, stop_event: threading.Event, *, current_config=None) -> None:
    project_services = _require_supported_mode(config)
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
            project = None
            if project_services:
                from .adapters.queue_v3 import V3Queue
                from .adapters.store_v3 import V3Store
                from .application.orchestration_v3 import ProjectLifecycle

                project_store = V3Store(store, config.repository_id)
                if config.v3.queue_cutover is not None:
                    project_store.install_cutover(config.v3.queue_cutover)
                if project_store.cutover() != config.v3.queue_cutover:
                    raise ProjectExecutionUnavailable("V3 queue cutover differs from durable state")
                project_queue = V3Queue(client, config, cutover=project_store.cutover())
                project_queue.verify_reporter()

                def current_project():
                    if current_config is None:
                        return config.v3
                    value = current_config()
                    if (value.repository_id, value.owner, value.repository, value.reporter_user_id) != (
                            config.repository_id, config.owner, config.repository, config.reporter_user_id):
                        raise ProjectExecutionUnavailable("V3 queue binding changed")
                    if value.v3.queue_cutover != project_store.cutover():
                        raise ProjectExecutionUnavailable("V3 queue cutover differs from durable state")
                    return value.v3

                project = ProjectLifecycle(
                    project_store, project_queue,
                    *project_services, current_project, stop_event,
                )
            next_poll = 0.0
            while not stop_event.is_set():
                # Recovery of an already-dispatched turn uses only local evidence.
                if sessions:
                    sessions.recover(allow_effects=False)
                lifecycle.reconcile(ready=False)
                if time.monotonic() >= next_poll:
                    try:
                        if project:
                            project.poll(legacy_busy=bool(store.jobs_needing_reconciliation())
                                         or bool(sessions and sessions.busy()))
                            lifecycle.poll_and_report(allow_execution=not project.busy())
                        elif has_project_execution_risk(store):
                            lifecycle.poll_and_report(allow_execution=False)
                        else:
                            lifecycle.poll_and_report()
                    except (GitHubError, QueueError, OSError):
                        # Durable state remains available after temporary transport failures.
                        pass
                    next_poll = time.monotonic() + config.poll_seconds
                delay = max(0, next_poll - time.monotonic())
                if project and project.busy() or sessions and (
                        sessions.busy() or store.jobs_needing_reconciliation()):
                    delay = min(delay, 1)
                stop_event.wait(delay)
        finally:
            store.close()
