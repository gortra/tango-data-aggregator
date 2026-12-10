"""Store write benchmark. No Tango. Not collected by pytest.

Feeds synthetic data to the store in the aggregator's append pattern, one
call per series per poll cycle, and reports how the cost grows with the run.

    current   RunStore as the aggregator uses it today (sharded, append per cycle)
    buffered  prototype: no shards, whole chunks written once, partial chunk
              flushed on a timer

Usage, from the repository root:

    python tests/benchmark/bench_store.py --seconds 300
    python tests/benchmark/bench_store.py --mode buffered --chunk-mb 16 --dir /data/bench

The simulated run is not real time. One loop iteration is one poll period.
``wchar`` from /proc/self/io is the number of bytes this process handed to
write(), so it also works on tmpfs. Written / logical is the write
amplification: 1 means every byte was written once.
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import zarr

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from tangods_data_aggregator.store import RunStore  # noqa: E402


@dataclass
class Series:
    alias: str
    kind: str
    shape: tuple[int, ...]
    dtype: str
    interval: float
    owed: float = 0.0
    phase: float = 0.0

    def samples(self, t0: float, period: float, rng: np.random.Generator) -> list:
        self.owed += period / self.interval
        n = int(self.owed)
        self.owed -= n
        out = []
        for i in range(n):
            stamp = t0 + i * self.interval
            out.append((self._frame(rng), stamp))
        return out

    def _frame(self, rng: np.random.Generator) -> np.ndarray:
        self.phase += 0.01
        if not self.shape:
            return np.asarray(np.sin(self.phase) + rng.normal(0, 0.01), dtype=self.dtype)
        base = np.sin(np.linspace(0, 6.28, int(np.prod(self.shape))) + self.phase)
        noisy = base + rng.normal(0, 0.05, base.size)
        if np.dtype(self.dtype).kind in "iu":
            noisy = (noisy + 2) * 1000
        return noisy.reshape(self.shape).astype(self.dtype)


def default_series() -> list[Series]:
    return [
        Series("scalar_poll", "poll_attribute", (), "f8", 1.0),
        Series("spectrum_push", "push_attribute", (1000,), "f8", 0.015),
        Series("image_push", "push_attribute", (50, 50), "u2", 0.070),
    ]


class BufferedStore:
    """Prototype write path: one chunk per series in memory, written when full."""

    def __init__(self, path: str, chunk_bytes: int, flush_cycles: int):
        self.root = zarr.open_group(path, mode="w", zarr_format=3)
        self.chunk_bytes = chunk_bytes
        self.flush_cycles = flush_cycles
        self.arrays: dict[str, tuple[zarr.Array, zarr.Array, int]] = {}
        self.pending: dict[str, list] = {}
        self.cycle = 0

    def append(self, alias: str, samples: list) -> None:
        if not samples:
            return
        if alias not in self.arrays:
            sample = np.asarray(samples[0][0])
            rows = max(1, self.chunk_bytes // max(1, sample.nbytes))
            group = self.root.require_group("data_recorded").create_group(alias)
            data = group.create_array("data", shape=(0, *sample.shape), chunks=(rows, *sample.shape), dtype=sample.dtype)
            times = group.create_array("timestamp", shape=(0,), chunks=(rows,), dtype="f8")
            self.arrays[alias] = (data, times, rows)
            self.pending[alias] = []
        self.pending[alias].extend(samples)
        data, _, rows = self.arrays[alias]
        stored = data.shape[0]
        room = rows - stored % rows
        if len(self.pending[alias]) >= room:
            self._write(alias, room)

    def end_cycle(self) -> None:
        self.cycle += 1
        if self.cycle % self.flush_cycles == 0:
            self.flush()

    def flush(self) -> None:
        for alias, rows in self.pending.items():
            if rows:
                self._write(alias, len(rows))

    def _write(self, alias: str, count: int) -> None:
        data, times, _ = self.arrays[alias]
        batch = self.pending[alias][:count]
        self.pending[alias] = self.pending[alias][count:]
        data.append(np.stack([value for value, _ in batch]))
        times.append(np.asarray([stamp for _, stamp in batch], dtype=np.float64))

    def close(self) -> None:
        self.flush()


def bytes_written() -> int | None:
    try:
        with open("/proc/self/io") as handle:
            for line in handle:
                if line.startswith("wchar:"):
                    return int(line.split()[1])
    except OSError:
        return None
    return None


def rss_mb() -> float:
    try:
        with open("/proc/self/status") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass
    return float("nan")


def file_count(path: str) -> int:
    return sum(len(files) for _, _, files in os.walk(path))


@dataclass
class Totals:
    logical: int = 0
    write_seconds: float = 0.0
    window: list = field(default_factory=list)


def run(mode: str, args, base: str) -> None:
    path = os.path.join(base, f"{mode}.zarr")
    shutil.rmtree(path, ignore_errors=True)
    rng = np.random.default_rng(1)
    series = default_series()
    period = args.period

    if mode == "current":
        store = RunStore(
            path,
            experiment="bench",
            run_number=1,
            poll_period=period,
            buffer_size=1000,
            chunk_bytes=args.chunk_kb * 1024,
            shard_bytes=args.shard_mb * 1024 * 1024,
        )
        store.open()
    else:
        store = BufferedStore(path, args.chunk_mb * 1024 * 1024, max(1, round(args.flush_s / period)))

    print(f"\n== {mode} ==")
    if mode == "current":
        print(f"chunk {args.chunk_kb} kB, shard {args.shard_mb} MB, period {period} s")
    else:
        print(f"chunk {args.chunk_mb} MB, flush every {args.flush_s} s, period {period} s")
    print(f"{'run s':>7} {'logical MB':>11} {'written MB':>11} {'ampl':>6} {'ms/cycle':>9} {'files':>7} {'RSS MB':>7}")

    totals = Totals()
    start_written = bytes_written()
    cycles = int(args.seconds / period)
    report_every = max(1, int(args.report_s / period))
    for cycle in range(cycles):
        t0 = cycle * period
        batches = [(s, s.samples(t0, period, rng)) for s in series]
        totals.logical += sum(value.nbytes + 8 for _, samples in batches for value, _ in samples)
        started = time.perf_counter()
        if mode == "current":
            for s, samples in batches:
                if samples:
                    store.append_recorded(s.alias, s.alias, s.kind, samples)
        else:
            for s, samples in batches:
                store.append(s.alias, samples)
            store.end_cycle()
        elapsed = time.perf_counter() - started
        totals.write_seconds += elapsed
        totals.window.append(elapsed)
        if (cycle + 1) % report_every == 0 or cycle + 1 == cycles:
            report(cycle + 1, period, totals, start_written, path)
            totals.window = []

    started = time.perf_counter()
    if mode == "current":
        store.close(time.time())
    else:
        store.close()
    totals.write_seconds += time.perf_counter() - started
    written = None if start_written is None else bytes_written() - start_written
    print(f"total write time {totals.write_seconds:.1f} s for {args.seconds:.0f} s of run", end="")
    if written is not None and totals.logical:
        print(f", amplification {written / totals.logical:.1f}")
    else:
        print()
    if not args.keep:
        shutil.rmtree(path, ignore_errors=True)


def report(cycle: int, period: float, totals: Totals, start_written, path: str) -> None:
    written = None if start_written is None else bytes_written() - start_written
    logical_mb = totals.logical / 1e6
    written_mb = float("nan") if written is None else written / 1e6
    ampl = written_mb / logical_mb if logical_mb else float("nan")
    ms = 1000 * sum(totals.window) / max(1, len(totals.window))
    print(f"{cycle * period:7.0f} {logical_mb:11.1f} {written_mb:11.1f} {ampl:6.1f} {ms:9.1f} {file_count(path):7d} {rss_mb():7.0f}")


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--mode", choices=["current", "buffered", "both"], default="both")
    parser.add_argument("--seconds", type=float, default=120, help="simulated run length (default 120)")
    parser.add_argument("--period", type=float, default=1.0, help="poll period in s (default 1)")
    parser.add_argument("--report-s", type=float, default=20, help="report interval in simulated s")
    parser.add_argument("--chunk-kb", type=int, default=1024, help="current: chunk size in kB (default 1024)")
    parser.add_argument("--shard-mb", type=int, default=1024, help="current: shard size in MB (default 1024)")
    parser.add_argument("--chunk-mb", type=int, default=16, help="buffered: chunk size in MB (default 16)")
    parser.add_argument("--flush-s", type=float, default=10, help="buffered: flush interval in s (default 10)")
    parser.add_argument("--dir", help="where the stores are written (default: a temporary directory)")
    parser.add_argument("--keep", action="store_true", help="keep the stores after the run")
    args = parser.parse_args(argv)

    base = args.dir or tempfile.mkdtemp(prefix="tda-bench-")
    os.makedirs(base, exist_ok=True)
    print(f"stores under {base}")
    modes = ["current", "buffered"] if args.mode == "both" else [args.mode]
    for mode in modes:
        run(mode, args, base)
    if not args.dir and not args.keep:
        shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    main()
