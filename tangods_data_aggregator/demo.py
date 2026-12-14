"""Write small synthetic runs for training and documentation.

There is no shipped recording in this package. Call these helpers (or the
module CLI) to create a realistic configuration file and a couple of mock
runs under a directory you choose::

    python -m tangods_data_aggregator ./scratch
    # creates ./scratch/laser.json and ./scratch/laser/run_1, run_2
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import numpy as np

from tangods_data_aggregator.store import RunStore

__all__ = ("LASER_CONFIG", "write_laser_config", "write_laser_run", "write_laser_experiment")

# Default experiment window; samples use these times, then the store root
# attributes are overwritten to match (RunStore.open stamps the wall clock).
_DEFAULT_START = 1_765_000_000.0

# Aggregator configuration file for the synthetic laser runs: each row is
# [alias, device, attribute, aggregator]. Same layout as examples/laser.json.
LASER_CONFIG = {
    "attributes_run": [
        ["sample", "lab/sample/1", "name", "sys/aggregator/1"],
        ["operator", "lab/meta/1", "operator", "sys/aggregator/1"],
        ["setpoint", "lab/temp/1", "setpoint", "sys/aggregator/1"],
        ["mode", "lab/sequencer/1", "mode", "sys/aggregator/1"],
    ],
    "attributes_poll": [
        ["shutter", "lab/shutter/1", "state", "sys/aggregator/1"],
        ["temperature", "lab/temp/1", "readback", "sys/aggregator/1"],
        ["pressure", "lab/gauge/1", "pressure", "sys/aggregator/2"],
        ["power", "lab/powermeter/1", "power", "sys/aggregator/2"],
    ],
    "attributes_push": [
        ["delay", "lab/stage/1", "position", "sys/aggregator/1"],
        ["diode", "lab/diode/1", "current", "sys/aggregator/1"],
        ["spectrum", "lab/spectrometer/1", "spectrum", "sys/aggregator/2"],
        ["image", "lab/camera/1", "image", "sys/aggregator/2"],
    ],
}


def write_laser_config(root: str | os.PathLike, *, experiment: str = "laser") -> str:
    """Write ``<root>/<experiment>.json``, the aggregator config for these runs."""
    path = Path(root) / f"{experiment}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(LASER_CONFIG, indent=2) + "\n")
    return str(path)


def write_laser_experiment(
    root: str | os.PathLike,
    *,
    experiment: str = "laser",
    runs: tuple[int, ...] = (1, 2),
    duration: float = 60.0,
    start: float = _DEFAULT_START,
    seed: int = 3,
    poll_period: float = 3.0,
) -> list[str]:
    """Write several laser-style runs under ``<root>/<experiment>/``.

    Also writes ``<root>/<experiment>.json``, the aggregator configuration
    file that lists the same aliases. Each run gets its own seed and a short
    gap after the previous one, so ``list_runs`` returns more than one number
    and the catalogues differ slightly. Returns the run directories in order.
    """
    write_laser_config(root, experiment=experiment)
    paths = []
    moment = start
    for i, number in enumerate(runs):
        paths.append(
            write_laser_run(
                root,
                experiment=experiment,
                run=number,
                duration=duration,
                start=moment,
                seed=seed + 17 * i,
                poll_period=poll_period,
                sample=("quartz", "sapphire", "glass")[i % 3],
            )
        )
        moment += duration + 30.0
    return paths


def write_laser_run(
    root: str | os.PathLike,
    *,
    experiment: str = "laser",
    run: int = 1,
    duration: float = 60.0,
    start: float = _DEFAULT_START,
    seed: int = 3,
    poll_period: float = 3.0,
    sample: str = "quartz",
) -> str:
    """Write one two-aggregator laser-style run and return its directory.

    Layout::

        <root>/<experiment>/run_<run>/
            sys_aggregator_1.zarr
            sys_aggregator_2.zarr

    Catalogue (enough for ``run.info()`` to show all three kinds)::

        run attributes
            sample, operator, setpoint, mode
        polled
            shutter (enum), pressure, temperature, power
        pushed
            delay, diode, spectrum (16,), image (8×8)

    The series are sampled at unrelated rates, including some warning-quality
    power samples, so they are useful for practising the reader and for
    post-run grouping. The store format is whatever ``RunStore`` writes
    (``format_version`` included).
    """
    if run < 1:
        raise ValueError(f"run number must be >= 1, got {run}")
    if duration <= 0:
        raise ValueError(f"duration must be positive, got {duration}")

    stop = start + duration
    directory = Path(root) / experiment / f"run_{int(run)}"
    directory.mkdir(parents=True, exist_ok=False)

    rng = np.random.default_rng(seed)
    poll_times = start + np.arange(0, duration, poll_period)

    # Pushed delay stage: random positions, irregular times.
    stage_times = start + np.sort(rng.uniform(1, max(duration - 1, 1.1), 40))
    positions = rng.uniform(-1, 11, 40)

    # Pushed diode: denser scalar.
    diode_times = start + np.sort(rng.uniform(0, duration, 180))
    diode = 0.8 + 0.1 * np.sin(2 * np.pi * (diode_times - start) / 20) + rng.normal(0, 0.02, len(diode_times))

    # Pushed spectrum and small image.
    spectrum_times = start + np.arange(poll_period / 12, duration, poll_period / 6)
    spectra = rng.normal(0, 1, (len(spectrum_times), 16)) + np.arange(16)
    image_times = start + np.arange(1.0, duration, 2.0)
    images = np.stack(
        [np.arange(64, dtype=np.uint16).reshape(8, 8) + int(i) for i in range(len(image_times))]
    )

    # Polled series on the poll grid, plus a denser power meter with warnings.
    shutter = (np.arange(len(poll_times)) // 4) % 2
    pressure = 1e-3 * (1 + 0.2 * np.sin(2 * np.pi * np.arange(len(poll_times)) / 7) + rng.normal(0, 0.02, len(poll_times)))
    temperature = 22.0 + 0.3 * np.arange(len(poll_times)) / max(len(poll_times) - 1, 1) + rng.normal(0, 0.05, len(poll_times))
    power_times = start + np.sort(rng.uniform(0, duration, 300))
    powers = rng.normal(5, 1, 300).astype(np.float32)
    power_quality = np.where(rng.uniform(size=300) < 0.1, 4, 0)

    def open_store(name: str) -> RunStore:
        store = RunStore(
            str(directory / f"{name}.zarr"),
            experiment=experiment,
            run_number=int(run),
            poll_period=poll_period,
            buffer_size=10,
            chunk_bytes=256,
        )
        store.open()
        return store

    first = open_store("sys_aggregator_1")
    _check(first.write_run("sample", "lab/sample/1/name", sample, start))
    _check(first.write_run("operator", "lab/meta/1/operator", "demo", start))
    _check(first.write_run("setpoint", "lab/temp/1/setpoint", 22.5, start))
    _check(first.write_run(
        "mode", "lab/sequencer/1/mode", 1 if run == 1 else 0, start,
        labels=("idle", "scan", "calibrate"),
    ))
    _check(first.append_recorded(
        "delay", "lab/stage/1/position", "push_attribute",
        [(float(p), float(t)) for p, t in zip(positions, stage_times)],
    ))
    _check(first.append_recorded(
        "diode", "lab/diode/1/current", "push_attribute",
        [(float(v), float(t)) for v, t in zip(diode, diode_times)],
    ))
    _check(first.append_recorded(
        "shutter", "lab/shutter/1/state", "poll_attribute",
        [(int(s), float(t)) for s, t in zip(shutter, poll_times)],
        labels=("closed", "open"),
    ))
    _check(first.append_recorded(
        "temperature", "lab/temp/1/readback", "poll_attribute",
        [(float(v), float(t)) for v, t in zip(temperature, poll_times)],
    ))
    _check(first.close(stop))

    second = open_store("sys_aggregator_2")
    _check(second.append_recorded(
        "spectrum", "lab/spectrometer/1/spectrum", "push_attribute",
        [(s, float(t)) for s, t in zip(spectra, spectrum_times)],
    ))
    _check(second.append_recorded(
        "image", "lab/camera/1/image", "push_attribute",
        [(img, float(t)) for img, t in zip(images, image_times)],
    ))
    _check(second.append_recorded(
        "pressure", "lab/gauge/1/pressure", "poll_attribute",
        [(float(v), float(t)) for v, t in zip(pressure, poll_times)],
    ))
    _check(second.append_recorded(
        "power", "lab/powermeter/1/power", "poll_attribute",
        [(p, float(t), int(q)) for p, t, q in zip(powers, power_times, power_quality)],
    ))
    _check(second.close(stop))

    # RunStore.open() stamps time_start with the wall clock. Overlay the
    # synthetic window so run.info() and select_time match the samples.
    import zarr

    for path in directory.glob("*.zarr"):
        root = zarr.open_group(str(path), mode="r+")
        root.attrs["time_start"] = float(start)
        root.attrs["time_stop"] = float(stop)

    return str(directory)


def _check(errors) -> None:
    if errors is None:
        return
    if isinstance(errors, str):
        raise RuntimeError(errors)
    if errors:
        raise RuntimeError("; ".join(errors))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Write synthetic laser-style runs with RunStore "
            "(two runs by default, for list_runs)."
        ),
    )
    parser.add_argument(
        "root",
        nargs="?",
        default="scratch",
        help="directory that will contain <experiment>/run_<N> (default: scratch)",
    )
    parser.add_argument("--experiment", default="laser")
    parser.add_argument(
        "--runs",
        default="1,2",
        help="comma-separated run numbers (default: 1,2)",
    )
    parser.add_argument("--duration", type=float, default=60.0, help="seconds of data per run")
    parser.add_argument("--seed", type=int, default=3)
    args = parser.parse_args(argv)
    numbers = tuple(int(part) for part in args.runs.split(",") if part.strip())
    if not numbers:
        parser.error("at least one run number is required")
    paths = write_laser_experiment(
        args.root,
        experiment=args.experiment,
        runs=numbers,
        duration=args.duration,
        seed=args.seed,
    )
    print(Path(args.root) / f"{args.experiment}.json")
    for path in paths:
        print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
