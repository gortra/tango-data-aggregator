"""Record short runs with two aggregators, and check them with the reader.

One normal run, then the ways a run can go wrong: the configurator restarts,
an aggregator stops on its own, and a stop does not reach an aggregator.

Runs inside the integration network. The data volume is mounted at /data,
which is the aggregators' root and is not mounted on the configurator.
"""

import os
import sys
import time

import numpy as np
import tango

from tangods_data_aggregator import list_runs, open_run, run_path

CONFIGURATOR = "sys/configurator/1"
AGGREGATORS = ["sys/aggregator/1", "sys/aggregator/2"]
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


def state(device):
    return str(device.state())


def wait_for(condition, message, timeout=30.0):
    """Ask until it holds. A device that is restarting does not answer."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            if condition():
                return
        except tango.DevFailed:
            pass
        if time.monotonic() > deadline:
            fail(message)
        time.sleep(0.2)


def refused(command):
    try:
        command()
    except tango.DevFailed:
        return True
    return False


def main():
    configurator = proxy(CONFIGURATOR)
    aggregators = [proxy(name) for name in AGGREGATORS]
    for name, device in zip([CONFIGURATOR, *AGGREGATORS], [configurator, *aggregators]):
        require(state(device) == "ON", f"{name} {state(device)} {device.status()}")
    configurator.name_experiment = EXPERIMENT
    configurator.config_file = CONFIG_FILE
    configurator.polling_period = PERIOD

    check_normal_run(configurator, aggregators)
    check_configurator_restart(configurator, aggregators)
    check_lost_aggregator(configurator, aggregators)
    check_missed_stop(configurator, aggregators)


def new_run(configurator):
    before = int(configurator.run_number)
    configurator.InitializeNewRun()
    number = int(configurator.run_number)
    require(number == before + 1, f"run number went from {before} to {number}")
    return number


def require_all_on(configurator, aggregators):
    for device in (configurator, *aggregators):
        require(state(device) == "ON", f"after stop {device.dev_name()} {state(device)} {device.status()}")


def check_normal_run(configurator, aggregators):
    number = new_run(configurator)
    directory = run_path(ROOT, EXPERIMENT, number)
    stores = []
    for device in aggregators:
        require(device.file_path == directory, f"file_path is {device.file_path}, expected {directory}")
        stores.append(os.path.join(directory, device.file_name))
    require(os.path.isdir(directory), f"missing {directory}")
    require(not any(map(os.path.exists, stores)), "a store exists before recording starts")

    configurator.StartRecording()
    time.sleep(SECONDS)
    require(state(configurator) == "RUNNING", f"configurator {state(configurator)} {configurator.status()}")
    lines = list(configurator.aggregator_states)
    require(len(lines) == 2 and all("RUNNING" in line for line in lines), lines)
    configurator.StopRecording()
    require_all_on(configurator, aggregators)
    require(configurator.status() == "stopped", configurator.status())
    require(configurator.run_size > 0, f"run_size is {configurator.run_size}")
    require(all(map(os.path.isdir, stores)), f"missing one of {stores}")
    check_run(number)
    print(f"ok: normal run {number}")


def check_configurator_restart(configurator, aggregators):
    """Kill the configurator during a run. Docker starts it again."""
    number = new_run(configurator)
    configurator.StartRecording()
    server = proxy("dserver/" + configurator.info().server_id)
    try:
        server.Kill()
    except tango.DevFailed:
        pass  # it may be gone before it answers
    wait_for(lambda: refused(configurator.ping), "the configurator did not go down")
    wait_for(lambda: state(configurator) == "RUNNING", "the configurator did not resume the run", timeout=60)
    require(all(state(device) == "RUNNING" for device in aggregators), "an aggregator stopped with the configurator")
    require(int(configurator.run_number) == number, f"run number is {configurator.run_number}, expected {number}")
    require(configurator.name_experiment == EXPERIMENT, configurator.name_experiment)
    require(configurator.config_file == CONFIG_FILE, configurator.config_file)
    configurator.StopRecording()
    require_all_on(configurator, aggregators)
    require(open_run(run_path(ROOT, EXPERIMENT, number)).time_stop is not None, "time_stop missing")
    print(f"ok: configurator restarted during run {number}")


def check_lost_aggregator(configurator, aggregators):
    """Stop one aggregator behind the configurator's back."""
    number = new_run(configurator)
    configurator.StartRecording()
    aggregators[1].Stop()
    wait_for(lambda: state(configurator) == "ALARM", "no alarm for a stopped aggregator")
    require(AGGREGATORS[1] in configurator.status(), configurator.status())
    require(AGGREGATORS[0] not in configurator.status(), configurator.status())
    require(state(aggregators[0]) == "RUNNING", "the other aggregator stopped as well")
    configurator.StopRecording()
    require_all_on(configurator, aggregators)
    require(f"Problems during the run: {AGGREGATORS[1]}" in configurator.status(), configurator.status())
    print(f"ok: aggregator lost during run {number}")


def check_missed_stop(configurator, aggregators):
    """An aggregator still recording keeps a new run from using up a number."""
    number = int(configurator.run_number)
    aggregators[0].Start()
    require(refused(configurator.InitializeNewRun), "a new run was accepted while an aggregator records")
    require(int(configurator.run_number) == number, "the refused run used up a number")
    require(f"still recording run {number}" in configurator.status(), configurator.status())
    configurator.StopRecording()
    require_all_on(configurator, aggregators)
    new_run(configurator)
    print(f"ok: missed stop of run {number}")


def check_run(run_number):
    require(run_number in list_runs(ROOT, EXPERIMENT), f"run {run_number} not in {list_runs(ROOT, EXPERIMENT)}")
    run = open_run(run_path(ROOT, EXPERIMENT, run_number))
    run.info()
    require(run.experiment == EXPERIMENT, run.experiment)
    require(int(run.run_number) == run_number, run.run_number)
    require(run.time_stop is not None, "time_stop missing")
    require(run.time_stop >= run.time_start, "time_stop is earlier than time_start")

    require(run.run_aliases == ["string_scalar"], run.run_aliases)
    require(run.stores == ["sys_aggregator_1", "sys_aggregator_2"], run.stores)
    require(run.polled_aliases == ["double_scalar", "double_spectrum_ro"], run.polled_aliases)
    require(run.pushed_aliases == ["short_scalar_ro"], run.pushed_aliases)
    require(run.attribute_id("double_scalar") == "sys/tg_test/1/double_scalar", run.attribute_id("double_scalar"))
    require(isinstance(run.run_values()["string_scalar"], str), run.run_values())

    data, times, quality = run.get_numpy("double_scalar")
    require(len(data) >= 2, f"poll samples {len(data)}")
    require(len(times) == len(quality) == len(data), f"poll arrays {len(data)} {len(times)} {len(quality)}")
    require(bool(np.all(np.diff(times) > 0)), "poll timestamps do not increase")

    pushed, _, _ = run.get_numpy("short_scalar_ro")
    require(len(pushed) >= 1, f"push samples {len(pushed)}")
    spectra, _, _ = run.get_numpy("double_spectrum_ro")
    require(spectra.ndim == 2 and len(spectra) >= 2, f"spectrum shape {spectra.shape}")
    print(f"samples run=1 poll={len(data)} push={len(pushed)}")


if __name__ == "__main__":
    main()
