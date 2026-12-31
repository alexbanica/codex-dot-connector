"""Controller entry point and private, bounded operational diagnostics."""

import argparse
import os
import signal
import sys
import threading
from pathlib import Path

from . import controller
from .config import load_controller_config, read_github_token


def main():
    parser = argparse.ArgumentParser(prog="python -m connector")
    parser.add_argument("command", choices=("initialize", "run", "broker-v3", "stage-v3-workflow"))
    args = parser.parse_args()
    try:
        config = load_controller_config()
        if args.command == "broker-v3":
            return _run_broker(config)
        if args.command == "stage-v3-workflow":
            return _stage_workflow(config)
        if args.command == "initialize":
            controller.initialize(config)
            print("connector_state_initialized")
            return 0
        controller._require_supported_mode(config)
        token = read_github_token()
    except controller.ProjectExecutionUnavailable:
        print("connector_v3_execution_unavailable", file=sys.stderr)
        return 1
    except (OSError, ValueError):
        print("connector_configuration_error", file=sys.stderr)
        return 1
    except Exception:
        print("connector_initialization_error", file=sys.stderr)
        return 1

    stop = threading.Event()

    def request_shutdown(_signal, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)
    try:
        if config.v3.enabled:
            controller.run(config, token, stop, current_config=load_controller_config)
        else:
            controller.run(config, token, stop)
    except Exception:
        print("connector_stopped_with_error", file=sys.stderr)
        return 1
    return 0


def _run_broker(config):
    from .adapters.fetch_v3 import FetchServiceError, RepositoryFetchService

    def stop_broker(_signum, _frame):
        raise KeyboardInterrupt

    if not config.v3.enabled:
        raise controller.ProjectExecutionUnavailable("V3 fetch broker requires explicit opt-in")
    root = Path(os.environ.get("CONNECTOR_V3_BROKER_ROOT", "/var/lib/connector-v3-broker"))
    if not root.is_absolute():
        raise ValueError("invalid broker root")
    signal.signal(signal.SIGTERM, stop_broker)
    broker = RepositoryFetchService.from_config(config.v3, root)
    try:
        broker.serve_forever()
    except KeyboardInterrupt:
        return 0
    except FetchServiceError:
        print("connector_v3_broker_unavailable", file=sys.stderr)
        return 1
    return 0


def _stage_workflow(config):
    from .adapters.workflow_v3 import stage_workflow

    profile = config.v3
    if not profile.enabled or not profile.workflow_revision or not profile.workflow_bundle_dir:
        raise controller.ProjectExecutionUnavailable("V3 workflow pins are unavailable")
    source = Path("/run/v3-workflow-source")
    digest = stage_workflow(source, profile.workflow_revision, profile.workflow_bundle_dir)
    if digest != profile.workflow_bundle_sha256:
        raise controller.ProjectExecutionUnavailable("V3 workflow manifest does not match the operator pin")
    marker = profile.workflow_bundle_dir / "workflow-revision"
    with marker.open("x", encoding="ascii") as output:
        output.write(profile.workflow_revision + "\n")
    marker.chmod(0o400)
    print("connector_v3_workflow_staged")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
