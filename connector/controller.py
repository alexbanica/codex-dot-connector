"""Compose the controller's local ledger, GitHub queue, and worker dependencies."""

from __future__ import annotations

import threading
import time

from .adapters.github import GitHubClient, GitHubError
from .adapters.store import ControllerLock, Store
from .config import ControllerConfig, load_worker_settings

_DB_NAME = "connector.sqlite3"


class ProjectExecutionUnavailable(RuntimeError):
    """The deployment lacks the verified V3 execution boundary."""


def run_project_services(config, token, stop_event, *, store, fetcher, runtime, current_config):
    """Run only the V3 queue and owned provider sessions for the native profile."""
    from .adapters.limits_v3 import MIB, verify_storage_budget
    from .adapters.queue_v3 import V3Queue
    from .adapters.store_v3 import V3Store
    from .application.orchestration_v3 import ProjectLifecycle

    if not config.v3.enabled or config.v3.queue_cutover is None:
        raise ProjectExecutionUnavailable("native V3 requires a fixed queue cutoff and V3-only settings")
    ledger = V3Store(store, config.repository_id)
    ledger.install_cutover(config.v3.queue_cutover)
    client = GitHubClient(config.owner, config.repository, token, config.request_timeout)
    client.stop_event = stop_event
    queue = V3Queue(client, config, cutover=ledger.cutover())
    queue.verify_reporter()

    def current_profile():
        value = current_config()
        if (value.owner, value.repository, value.repository_id, value.reporter_user_id, value.v3.queue_cutover) != (
                config.owner, config.repository, config.repository_id, config.reporter_user_id, ledger.cutover()):
            raise ProjectExecutionUnavailable("native V3 queue binding changed")
        return value.v3

    lifecycle = ProjectLifecycle(ledger, queue, fetcher, runtime, current_profile, stop_event)
    next_heartbeat = 0.0
    while not stop_event.is_set():
        verify_storage_budget(config.state_dir, config.v3.disk_limit_mb * MIB, reserve=2 * MIB)
        if time.monotonic() >= next_heartbeat:
            try:
                current = current_profile()
                worker_ready, inference_ready = runtime.readiness_components()
                queue.heartbeat(controller=current.enabled and fetcher.readiness(),
                                worker=worker_ready, inference=inference_ready,
                                busy=lifecycle.busy(), interval=config.poll_seconds)
            except (GitHubError, OSError, RuntimeError, ValueError):
                pass
            next_heartbeat = time.monotonic() + config.poll_seconds
        if runtime.app.process is None or runtime.app.process.poll() is not None or runtime.app._fatal:
            raise ProjectExecutionUnavailable("controller inference process stopped")
        try:
            lifecycle.poll()
        except (GitHubError, OSError):
            pass
        stop_event.wait(1 if lifecycle.busy() else config.poll_seconds)




def native_assignment_authorized(state_path, startup, current, assignment, role):
    from .adapters.store_v3 import persisted_repository_scope_matches

    profile = startup.v3
    grant = profile.grant_map.get(assignment)
    if grant is None:
        return False
    registration = current.v3.repository_map.get(grant.repository_id)
    return (
        (current.owner, current.repository, current.repository_id, current.reporter_user_id)
        == (startup.owner, startup.repository, startup.repository_id, startup.reporter_user_id)
        and current.v3.enabled and current.v3.queue_cutover == profile.queue_cutover
        and current.v3.grant_map.get(assignment) == grant
        and registration == profile.repository_map.get(grant.repository_id)
        and persisted_repository_scope_matches(state_path, assignment, registration)
        and role in grant.permitted_roles
        and current.v3.role_profile_map.get(role) == profile.role_profile_map.get(role)
    )

def run_native(config, token, stop_event, *, current_config):
    """Start the credential-owning controller and its isolated provider subprocess."""
    import os
    from pathlib import Path

    from .adapters.app_server_v3 import ControllerAppServer, load_beta5_explorer_policy
    from .adapters.fetch_v3 import LocalRepositoryFetcher
    from .adapters.inference_v3 import (
        InferenceEgressGateway, install_inference_egress_policy, start_controller_inference,
    )
    from .adapters.ipc_v3 import WorkerEndpoint
    from .adapters.limits_v3 import MIB, cgroup_ceilings
    from .adapters.store_v3 import V3Store
    from .adapters.workflow_v3 import verify_inventory
    from .worker_v3 import ControllerProjectRuntime

    settings = load_worker_settings(os.environ, service="controller")
    profile = config.v3
    if (not profile.enabled or profile.queue_cutover is None
            or not profile.inference_provider_hosts or os.geteuid() != 0
            or cgroup_ceilings()["memory_limit_bytes"] > 2048 * MIB):
        raise ProjectExecutionUnavailable("native V3 controller prerequisites are unavailable")
    controller_uid, inference_uid, group = 12001, 12005, 12000
    workspace = Path("/var/lib/connector-native-inference/cwd")
    inference_home = Path("/var/lib/codex-v3")
    port = 19991
    install_inference_egress_policy(inference_uid, port)
    with InferenceEgressGateway(port, profile.inference_provider_hosts):
        process = start_controller_inference(
            inference_uid=inference_uid, inference_gid=inference_uid, home=inference_home,
            workspace=workspace, gateway_port=port,
        )
        app = ControllerAppServer(workspace, process)
        try:
            os.setgroups([])
            os.setgid(group)
            os.setuid(controller_uid)
            with ControllerLock(config.state_dir / "controller.lock"):
                state_path = config.state_dir / _DB_NAME
                if not state_path.exists():
                    Store.initialize(state_path)
                store = Store(state_path)
                try:
                    ledger = V3Store(store, config.repository_id)
                    workflow = profile.workflow_bundle_dir
                    role = load_beta5_explorer_policy(workflow / "agents" / "explorer.toml")
                    if (verify_inventory(workflow / "skills", workflow / "agents") != profile.workflow_bundle_sha256
                            or (workflow / "workflow-revision").read_text(encoding="ascii").strip() != profile.workflow_revision
                            or role.definition_digest != profile.role_profile_map["explorer"].definition_sha256):
                        raise ProjectExecutionUnavailable("native Explorer pin mismatch")
                    root = config.state_dir / "repository-data"
                    (root / "snapshots").mkdir(mode=0o700, parents=True, exist_ok=True)
                    fetcher = LocalRepositoryFetcher.from_config(profile, root)

                    def authorize(assignment, role_name):
                        return native_assignment_authorized(state_path, config, current_config(), assignment, role_name)

                    with WorkerEndpoint.from_settings(settings, ledger, request_timeout=config.request_timeout) as transport:
                        runtime = ControllerProjectRuntime(
                            app=app, transport=transport, ledger=ledger, fetcher=fetcher,
                            workflow_home=workflow, snapshot_root=root / "snapshots",
                            evidence_root=config.state_dir / "tool-evidence", profile_digest=profile.workflow_bundle_sha256,
                            workflow_revision=profile.workflow_revision, allowed_roles={"explorer": role.definition_digest},
                            grants={grant.assignment_id: (grant.repository_id, grant.starting_commit)
                                    for grant in profile.grants},
                            authorize=authorize, runtime_limit_seconds=profile.runtime_limit_seconds,
                            output_limit_bytes=profile.output_limit_bytes,
                        )
                        run_project_services(config, token, stop_event, store=store, fetcher=fetcher,
                                             runtime=runtime, current_config=current_config)
                finally:
                    store.close()
        finally:
            app.shutdown()
