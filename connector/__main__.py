"""Controller entry point and private, bounded operational diagnostics."""

import argparse
import signal
import sys
import threading
from pathlib import Path

from . import controller
from .config import load_controller_config, read_native_github_token


def main():
    parser = argparse.ArgumentParser(prog="python -m connector")
    parser.add_argument("command", choices=("run", "stage-v3-workflow"))
    args = parser.parse_args()
    try:
        config = load_controller_config()
        if args.command == "stage-v3-workflow":
            return _stage_workflow(config)
        token = read_native_github_token()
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
        controller.run_native(config, token, stop, current_config=load_controller_config)
    except Exception:
        print("connector_stopped_with_error", file=sys.stderr)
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
