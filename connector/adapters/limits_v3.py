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


def verify_storage_budget(root: Path, limit: int, *, reserve: int = 0) -> None:
    """Reject growth after the persistent state budget is exhausted."""
    import stat

    if not 0 <= reserve < limit:
        raise ValueError("invalid persistent storage budget")
    remaining = limit - reserve
    pending = [root]
    entries = 0
    while pending:
        path = pending.pop()
        metadata = path.lstat()
        entries += 1
        remaining -= max(metadata.st_size, metadata.st_blocks * 512)
        if remaining < 0 or entries > 50000:
            raise OSError("persistent storage budget exhausted")
        if stat.S_ISDIR(metadata.st_mode):
            with os.scandir(path) as children:
                for child in children:
                    pending.append(Path(child.path))
                    if len(pending) + entries > 50000:
                        raise OSError("persistent storage entry budget exhausted")
        elif not stat.S_ISREG(metadata.st_mode):
            raise OSError("unsupported persistent storage entry")
