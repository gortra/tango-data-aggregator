"""Run numbers and the directories an aggregator creates for them."""

from __future__ import annotations

import os

from tangods_data_aggregator.config import check_experiment_name


class RunCounter:
    """Monotonic run number. Zero means no run has been allocated yet."""

    def __init__(self, last: int = 0):
        if isinstance(last, bool) or not isinstance(last, int) or last < 0:
            raise ValueError(f"last run number must be an integer >= 0, got {last!r}")
        self.last = last

    def allocate(self) -> int:
        self.last += 1
        return self.last


def ensure_run_directory(root: str, experiment: str, run_number: int) -> str:
    """Create ``<root>/<experiment>/run_<N>``.

    The experiment directory itself must already exist. The administrator
    creates that, on the storage this aggregator can write.
    """
    check_experiment_name(experiment)
    if isinstance(run_number, bool) or not isinstance(run_number, int) or run_number < 1:
        raise ValueError(f"run number must be an integer >= 1, got {run_number!r}")
    if not root or not os.path.isdir(root):
        raise FileNotFoundError(f"root directory does not exist: {root}")
    experiment_dir = os.path.join(root, experiment)
    if not os.path.isdir(experiment_dir):
        raise FileNotFoundError(f"experiment directory does not exist: {experiment_dir}")
    run_dir = os.path.join(experiment_dir, f"run_{run_number}")
    os.makedirs(run_dir, exist_ok=True)
    return run_dir


def store_name(device_name: str) -> str:
    """Zarr directory name for one aggregator, from its full device name."""
    if not isinstance(device_name, str) or not device_name or device_name in (".", ".."):
        raise ValueError(f"invalid device name: {device_name!r}")
    safe = device_name.replace("/", "_")
    if not safe or safe in (".", "..") or safe.startswith("."):
        raise ValueError(f"invalid device name: {device_name!r}")
    return f"{safe}.zarr"


def next_deadline(previous: float, period: float, now: float) -> float:
    """Next poll instant. An overrun waits until ``now`` instead of bursting."""
    if period <= 0:
        raise ValueError("polling period must be positive")
    upcoming = previous + period
    if upcoming < now:
        return now
    return upcoming


def directory_nbytes(path: str) -> int:
    if not path or not os.path.isdir(path):
        return 0
    total = 0
    for dirpath, _, filenames in os.walk(path):
        for name in filenames:
            total += os.path.getsize(os.path.join(dirpath, name))
    return total
