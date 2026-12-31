"""Measure kernel-enforced ceilings for the supported Linux V3 profile."""

from pathlib import Path
import os

INFERENCE_DISK_MIB = 512
MIB = 1024**2
INFERENCE_MEMORY_MIB = 1536
INFERENCE_PROCESSES = 96
INFERENCE_CPU_MILLIS = 2000


def cgroup_ceilings() -> dict[str, int]:
    root = Path("/sys/fs/cgroup")
    quota, period = map(int, (root / "cpu.max").read_text().split())
    memory = int((root / "memory.max").read_text())
    processes = int((root / "pids.max").read_text())
    if min(quota, period, memory, processes) <= 0:
        raise ValueError("unbounded V3 cgroup")
    return {
        "memory_limit_bytes": memory,
        "process_limit": processes,
        "cpu_quota_millis": (quota * 1000 + period - 1) // period,
    }


def filesystem_ceiling(paths: tuple[Path, ...]) -> int:
    """Conservatively count the full usable size of each backing filesystem once."""
    capacities = {}
    for path in paths:
        device = path.stat().st_dev
        capacity = os.statvfs(path)
        size = capacity.f_blocks * capacity.f_frsize
        if size <= 0:
            raise OSError("filesystem storage ceiling is unavailable")
        capacities[device] = max(capacities.get(device, 0), size)
    return sum(capacities.values())
