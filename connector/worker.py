"""Credential-free V3 tool worker entry point."""

import os
import signal
import threading
from pathlib import Path

from .config import load_worker_settings
from .worker_v3 import run_tool_worker


def main():
    settings = load_worker_settings(os.environ, service="worker")
    stop = threading.Event()

    def shutdown(_signal, _frame):
        stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    run_tool_worker(settings=settings, state_dir=Path("/var/lib/connector-tools"), stop=stop)


if __name__ == "__main__":
    main()
