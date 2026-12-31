"""Controller entry point and private, bounded operational diagnostics."""

import argparse
import signal
import sys
import threading

from . import controller
from .config import load_controller_config, read_github_token


def main():
    parser = argparse.ArgumentParser(prog="python -m connector")
    parser.add_argument("command", choices=("initialize", "run"))
    args = parser.parse_args()
    try:
        config = load_controller_config()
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
        controller.run(config, token, stop)
    except Exception:
        print("connector_stopped_with_error", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
