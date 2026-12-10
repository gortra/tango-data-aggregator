"""Record one short run and check the Zarr store.

Runs inside the integration network. The data volume is mounted at /data,
which is the aggregator's root and is not mounted on the configurator.
"""

import os
import sys
import time

import tango
import zarr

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
    check_store(store_path, first)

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


def check_store(path, run_number):
    require(os.path.isdir(path), f"missing store {path}")
    root = zarr.open_group(path, mode="r")
    require(root.attrs["name_experiment"] == EXPERIMENT, root.attrs.get("name_experiment"))
    require(int(root.attrs["run_number"]) == run_number, root.attrs.get("run_number"))
    require("time_start" in root.attrs and "time_stop" in root.attrs, "time_start or time_stop missing")
    require(float(root.attrs["time_stop"]) >= float(root.attrs["time_start"]), "time_stop is earlier than time_start")

    run_group = root["data_run/string_scalar"]
    require(run_group.attrs["attribute_type"] == "run_attribute", run_group.attrs.get("attribute_type"))
    require(run_group["data"].shape[0] == 1, f"run samples {run_group['data'].shape}")

    polled = root["data_recorded/double_scalar"]
    require(polled.attrs["attribute_type"] == "poll_attribute", polled.attrs.get("attribute_type"))
    require(polled["data"].shape[0] >= 2, f"poll samples {polled['data'].shape[0]}")
    require(
        polled["quality"].shape == polled["timestamp"].shape == polled["data"].shape[:1],
        f"poll arrays {polled['data'].shape} {polled['quality'].shape} {polled['timestamp'].shape}",
    )

    pushed = root["data_recorded/short_scalar_ro"]
    require(pushed.attrs["attribute_type"] == "push_attribute", pushed.attrs.get("attribute_type"))
    require(pushed["data"].shape[0] >= 1, f"push samples {pushed['data'].shape[0]}")
    print(
        f"samples run={run_group['data'].shape[0]} poll={polled['data'].shape[0]} push={pushed['data'].shape[0]}"
    )


if __name__ == "__main__":
    main()
