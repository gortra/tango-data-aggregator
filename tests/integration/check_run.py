"""Record one short run and check it with the reader.

Runs inside the integration network. The data volume is mounted at /data,
which is the aggregator's root and is not mounted on the configurator.
"""

import os
import sys
import time

import numpy as np
import tango

from tangods_data_aggregator import list_runs, open_run, run_path

CONFIGURATOR = "sys/configurator/1"
AGGREGATOR = "sys/aggregator/1"
EXPERIMENT = "demo"
ROOT = os.environ.get("RUN_ROOT", "/data")
CONFIG_FILE = os.environ.get("CONFIG_FILE", "/config/run.json")
PERIOD = float(os.environ.get("POLL_PERIOD", "1"))
SECONDS = float(os.environ.get("RECORD_SECONDS", "3"))


def fail(message):
    print(message, file=sys.stderr)
    raise SystemExit(1)


def require(condition, message):
    if not condition:
        fail(message)


def proxy(name):
    device = tango.DeviceProxy(name)
    device.set_timeout_millis(30000)
    return device


def main():
    configurator = proxy(CONFIGURATOR)
    aggregator = proxy(AGGREGATOR)
    require(str(configurator.State()) == "ON", f"configurator {configurator.State()} {configurator.Status()}")
    require(str(aggregator.State()) == "ON", f"aggregator {aggregator.State()} {aggregator.Status()}")

    before = int(configurator.run_number)
    configurator.name_experiment = EXPERIMENT
    configurator.config_file = CONFIG_FILE
    configurator.polling_period = PERIOD
    configurator.InitializeNewRun()
    first = int(configurator.run_number)
    require(first == before + 1, f"run number went from {before} to {first}")

    configurator.StartRecording()
    time.sleep(1.0)
    require(
        str(configurator.State()) == "RUNNING",
        f"configurator {configurator.State()} {configurator.Status()} / aggregator {aggregator.State()} {aggregator.Status()}",
    )
    time.sleep(max(0.0, SECONDS - 1.0))
    configurator.StopRecording()
    require(str(configurator.State()) == "ON", f"after stop {configurator.State()} {configurator.Status()}")
    require(str(aggregator.State()) == "ON", f"aggregator after stop {aggregator.State()} {aggregator.Status()}")

    recorded = aggregator.file_path
    store_path = os.path.join(recorded, aggregator.file_name)
    require(os.path.isdir(recorded), f"missing run directory {recorded}")
    expected = os.path.join(ROOT, EXPERIMENT, f"run_{first}")
    require(recorded == expected, f"file_path is {recorded}, expected {expected}")
    require(configurator.run_size > 0, f"run_size is {configurator.run_size}")
    require(os.path.isdir(store_path), f"missing store {store_path}")
    check_run(first)

    configurator.InitializeNewRun()
    second = int(configurator.run_number)
    require(second == first + 1, f"second run number is {second}, expected {first + 1}")
    next_dir = aggregator.file_path
    require(os.path.isdir(next_dir), f"missing {next_dir}")
    require(os.path.basename(next_dir) == f"run_{second}", next_dir)
    require(
        not os.path.exists(os.path.join(next_dir, aggregator.file_name)),
        "the new run should not have a store until recording starts",
    )
    require(os.path.isdir(store_path), "the first store disappeared")
    print(f"run {first} stored in {store_path}; run {second} directory is ready")


def check_run(run_number):
    require(run_number in list_runs(ROOT, EXPERIMENT), f"run {run_number} not in {list_runs(ROOT, EXPERIMENT)}")
    run = open_run(run_path(ROOT, EXPERIMENT, run_number))
    run.info()
    require(run.experiment == EXPERIMENT, run.experiment)
    require(int(run.run_number) == run_number, run.run_number)
    require(run.time_stop is not None, "time_stop missing")
    require(run.time_stop >= run.time_start, "time_stop is earlier than time_start")

    require(run.run_aliases == ["string_scalar"], run.run_aliases)
    require(run.polled_aliases == ["double_scalar"], run.polled_aliases)
    require(run.pushed_aliases == ["short_scalar_ro"], run.pushed_aliases)
    require(run.attribute_id("double_scalar") == "sys/tg_test/1/double_scalar", run.attribute_id("double_scalar"))
    require(isinstance(run.run_values()["string_scalar"], str), run.run_values())

    data, times, quality = run.get_numpy("double_scalar")
    require(len(data) >= 2, f"poll samples {len(data)}")
    require(len(times) == len(quality) == len(data), f"poll arrays {len(data)} {len(times)} {len(quality)}")
    require(bool(np.all(np.diff(times) > 0)), "poll timestamps do not increase")

    pushed, _, _ = run.get_numpy("short_scalar_ro")
    require(len(pushed) >= 1, f"push samples {len(pushed)}")
    print(f"samples run=1 poll={len(data)} push={len(pushed)}")


if __name__ == "__main__":
    main()
