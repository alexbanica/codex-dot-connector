"""Credential-free V3 tool worker entry point."""

import signal
import threading
from pathlib import Path

from .worker_v3 import run_tool_worker


def main():
    stop = threading.Event()

    def shutdown(_signal, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    run_tool_worker(socket_path=Path("/run/codex-dot-native/tools.sock"), worker_id="worker",
                    controller_uid=12001, state_dir=Path("/var/lib/connector-tools"), stop=stop)


if __name__ == "__main__":
    main()
