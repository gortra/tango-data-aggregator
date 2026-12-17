"""Device state handling, without a Tango database."""

import enum
import json
import os
import shutil
import time

import pytest
import tango
import tango.server as ts
import zarr
from tango.test_context import DeviceTestContext, MultiDeviceTestContext

from tangods_data_aggregator.DataAggregator import DataAggregator
from tangods_data_aggregator.RunConfigurator import RunConfigurator
from tangods_data_aggregator.reader import open_run


class Mode(enum.IntEnum):
    OFF = 0
    ON = 1


class Source(ts.Device):
    green_mode = tango.GreenMode.Asyncio

    async def init_device(self):
        await super().init_device()
        self._level = 0.0
        self._counter = 0
        self.set_change_event("counter", True, False)
        self.set_state(tango.DevState.ON)

    @ts.attribute(dtype=float)
    async def level(self):
        self._level += 1.0
        return self._level

    @ts.attribute(dtype=tango.DevShort)
    async def small(self):
        return 7

    @ts.attribute(dtype=Mode)
    async def mode(self):
        return Mode.ON

    @ts.attribute(dtype=int)
    async def counter(self):
        return self._counter

    @ts.command
    async def Bump(self):
        self._counter += 1
        self.push_change_event("counter", self._counter)


def _wait_state(proxy, state, timeout=10.0):
    deadline = time.monotonic() + timeout
    while proxy.state() != state:
        if time.monotonic() > deadline:
            raise AssertionError(f"state {proxy.state()}, expected {state}: {proxy.status()}")
        time.sleep(0.05)


# Server start-up resolves every local address. Where reverse DNS is slow
# (docker bridges on a home router) that takes tens of seconds.
_START_TIMEOUT = 120


def _write_config(path, aggregator):
    path.write_text(json.dumps({
        "attributes_run": [],
        "attributes_poll": [["level", "test/source/1", "level", aggregator]],
        "attributes_push": [],
    }))
    return str(path)


@pytest.fixture(scope="module")
def configurator():
    properties = {"allowed_experiments": ["demo"], "allowed_aggregators": ["test/aggregator/1"]}
    with DeviceTestContext(
        RunConfigurator, properties=properties, process=True, timeout=_START_TIMEOUT,
    ) as proxy:
        yield proxy


def test_failed_load_keeps_the_configurator_on(configurator, tmp_path):
    configurator.config_file = str(tmp_path / "missing.json")
    with pytest.raises(tango.DevFailed):
        configurator.LoadConfiguration()
    assert configurator.state() == tango.DevState.ON
    assert configurator.status().startswith("load failed")

    with pytest.raises(tango.DevFailed):
        configurator.InitializeNewRun()
    assert configurator.state() == tango.DevState.ON

    configurator.config_file = _write_config(tmp_path / "run.json", "test/aggregator/1")
    configurator.LoadConfiguration()
    assert configurator.state() == tango.DevState.ON
    assert configurator.status().startswith("loaded test/aggregator/1")


def test_rejected_aggregator_keeps_the_configurator_on(configurator, tmp_path):
    configurator.config_file = _write_config(tmp_path / "run.json", "test/aggregator/2")
    with pytest.raises(tango.DevFailed):
        configurator.LoadConfiguration()
    assert configurator.state() == tango.DevState.ON
    assert "rejected aggregator test/aggregator/2" in configurator.status()


def test_failed_apply_keeps_the_configurator_on(configurator, tmp_path):
    # Without a database the aggregator cannot be reached, so the apply fails.
    configurator.config_file = _write_config(tmp_path / "run.json", "test/aggregator/1")
    configurator.name_experiment = "demo"
    configurator.LoadConfiguration()
    with pytest.raises(tango.DevFailed):
        configurator.ApplyConfiguration()
    assert configurator.state() == tango.DevState.ON
    assert configurator.status().startswith("not ready for a new run: test/aggregator/1: not reachable")
    assert configurator.run_number == 0
    with pytest.raises(tango.DevFailed):
        configurator.StartRecording()
    assert configurator.state() == tango.DevState.ON


def test_bad_aggregator_property_is_fault(tmp_path):
    properties = {"root_directory": str(tmp_path), "flush_interval": -1}
    with DeviceTestContext(
        DataAggregator, properties=properties, process=True, timeout=_START_TIMEOUT,
    ) as proxy:
        assert proxy.state() == tango.DevState.FAULT
        assert "flush_interval" in proxy.status()


def test_aggregator_records_poll_push_and_run(tmp_path):
    os.mkdir(tmp_path / "demo")
    devices = [
        {"class": Source, "devices": [{"name": "test/source/1"}]},
        {"class": DataAggregator, "devices": [{
            "name": "test/aggregator/1",
            "properties": {"root_directory": str(tmp_path), "flush_interval": 0.3},
        }]},
    ]
    with MultiDeviceTestContext(devices, process=True, timeout=_START_TIMEOUT) as context:
        source_name = context.get_device_access("test/source/1")
        aggregator = context.get_device("test/aggregator/1")
        source = context.get_device("test/source/1")
        assert aggregator.state() == tango.DevState.ON
        aggregator.assignment = json.dumps({
            "experiment": "demo",
            "run_number": 1,
            "polling_period": 0.1,
            "attributes_run": [["mode", source_name, "mode"]],
            "attributes_poll": [["level", source_name, "level"], ["small", source_name, "small"]],
            "attributes_push": [["counter", source_name, "counter"]],
        })
        aggregator.Start()
        _wait_state(aggregator, tango.DevState.RUNNING)
        time.sleep(0.5)
        for _ in range(3):
            source.Bump()
            time.sleep(0.05)
        time.sleep(0.8)
        assert aggregator.file_size > 0
        aggregator.Stop()
        _wait_state(aggregator, tango.DevState.ON)
        assert "Discard" not in aggregator.status()
        assert aggregator.pending_size == 0

    store = tmp_path / "demo" / "run_1" / "test_aggregator_1.zarr"
    root = zarr.open_group(store, mode="r")
    assert "time_stop" in root.attrs
    assert root["data_run/mode/data"][:].tolist() == [1]
    assert root["data_run/mode"].attrs["enum_labels"] == ["OFF", "ON"]
    level = root["data_recorded/level/data"][:]
    assert len(level) >= 5
    assert root["data_recorded/level/timestamp"].shape == (len(level),)
    assert set(root["data_recorded/level/quality"][:].tolist()) == {0}
    assert root["data_recorded/small/data"].dtype == "int16"
    assert root["data_run/mode/data"].dtype == "int16"
    counter = root["data_recorded/counter/data"][:].tolist()
    assert counter[-3:] == [1, 2, 3]

    run = open_run(tmp_path / "demo" / "run_1")
    assert run.stores == ["test_aggregator_1"]
    assert run.polled_aliases == ["level", "small"]
    assert run.pushed_aliases == ["counter"]
    assert run.run_values() == {"mode": 1}
    assert run.get_numpy("counter")[0].tolist() == counter
    assert run.attribute_id("level") == f"{source_name}/level"


@pytest.fixture
def recording(tmp_path):
    """An aggregator recording run 1 of ``demo`` with a poll period of 30 s,
    so nothing is collected between the first round and the stop."""
    os.mkdir(tmp_path / "demo")
    devices = [
        {"class": Source, "devices": [{"name": "test/source/1"}]},
        {"class": DataAggregator, "devices": [{
            "name": "test/aggregator/1", "properties": {"root_directory": str(tmp_path)},
        }]},
    ]
    with MultiDeviceTestContext(devices, process=True, timeout=_START_TIMEOUT) as context:
        source_name = context.get_device_access("test/source/1")
        aggregator = context.get_device("test/aggregator/1")
        aggregator.assignment = json.dumps({
            "experiment": "demo",
            "run_number": 1,
            "polling_period": 30.0,
            "configurator": "test/configurator/1",
            "attributes_run": [],
            "attributes_poll": [["level", source_name, "level"]],
            "attributes_push": [["counter", source_name, "counter"]],
        })
        aggregator.Start()
        deadline = time.monotonic() + 10
        while aggregator.cycle_duration == 0 and time.monotonic() < deadline:
            time.sleep(0.05)
        assert aggregator.status() == "recording"
        yield {
            "aggregator": aggregator,
            "aggregator_name": context.get_device_access("test/aggregator/1"),
            "source": context.get_device("test/source/1"),
            "run": tmp_path / "demo" / "run_1",
        }


def test_stop_keeps_the_push_events_still_queued(recording):
    for _ in range(3):
        recording["source"].Bump()
    time.sleep(0.5)
    recording["aggregator"].Stop()
    assert recording["aggregator"].state() == tango.DevState.ON
    run = open_run(recording["run"])
    assert run.get_numpy("counter")[0].tolist()[-3:] == [1, 2, 3]
    assert run.time_stop is not None


def _restarted_configurator(recording, name="test/configurator/1", last_run_number=1):
    """A configurator starting up while ``recording`` is under way."""
    return DeviceTestContext(
        RunConfigurator,
        device_name=name,
        properties={
            "allowed_experiments": ["demo"],
            "allowed_aggregators": [recording["aggregator_name"]],
            "last_run_number": last_run_number,
        },
        memorized={"name_experiment": "demo", "config_file": "/config/next.json", "polling_period": "2.0"},
        process=True,
        timeout=_START_TIMEOUT,
    )


def test_restarted_configurator_can_stop_the_run(recording):
    with _restarted_configurator(recording) as configurator:
        assert configurator.state() == tango.DevState.RUNNING
        # The remembered settings still arrive, and are then locked as usual.
        assert configurator.name_experiment == "demo"
        assert configurator.config_file == "/config/next.json"
        assert configurator.polling_period == 2.0
        with pytest.raises(tango.DevFailed):
            configurator.polling_period = 1.0
        configurator.StopRecording()
        assert configurator.state() == tango.DevState.ON
        assert recording["aggregator"].state() == tango.DevState.ON
    assert open_run(recording["run"]).time_stop is not None


def test_restarted_configurator_leaves_the_run_of_another_alone(recording):
    with _restarted_configurator(recording, name="test/configurator/2") as configurator:
        assert configurator.state() == tango.DevState.ON
        configurator.StopRecording()
        assert recording["aggregator"].state() == tango.DevState.RUNNING


def test_configurator_stops_an_earlier_run_it_missed(recording):
    with _restarted_configurator(recording, last_run_number=4) as configurator:
        assert configurator.state() == tango.DevState.ON
        assert "still recording run 1 of demo" in configurator.status()
        configurator.StopRecording()
        assert configurator.state() == tango.DevState.ON
        assert recording["aggregator"].state() == tango.DevState.ON


class OfflineConfigurator(RunConfigurator):
    """Without a database to keep the run number in."""

    async def _save_run_number(self, number):
        pass


@pytest.fixture
def system(tmp_path):
    """A configurator with run 1 applied to two aggregators. It is a server of
    its own, as in real use: it looks for its aggregators when it starts."""
    os.mkdir(tmp_path / "demo")
    names = ["test/aggregator/1", "test/aggregator/2"]
    properties = {"root_directory": str(tmp_path), "flush_interval": 0.2}
    devices = [
        {"class": Source, "devices": [{"name": "test/source/1"}]},
        {"class": DataAggregator, "devices": [{"name": name, "properties": properties} for name in names]},
    ]
    with MultiDeviceTestContext(devices, process=True, timeout=_START_TIMEOUT) as context:
        source = context.get_device_access("test/source/1")
        first, second = (context.get_device_access(name) for name in names)
        config = tmp_path / "run.json"
        config.write_text(json.dumps({
            "attributes_run": [],
            "attributes_poll": [["a", source, "level", first], ["b", source, "level", second]],
            "attributes_push": [],
        }))
        with DeviceTestContext(
            OfflineConfigurator,
            device_name="test/configurator/1",
            properties={"allowed_experiments": ["demo"], "allowed_aggregators": [first, second]},
            process=True,
            timeout=_START_TIMEOUT,
        ) as configurator:
            configurator.set_timeout_millis(20000)
            configurator.name_experiment = "demo"
            configurator.config_file = str(config)
            configurator.polling_period = 0.1
            configurator.InitializeNewRun()
            yield configurator, *(context.get_device(name) for name in names), tmp_path / "demo"


def test_start_returns_once_every_aggregator_records(system):
    configurator, first, second, root = system
    configurator.StartRecording()
    assert configurator.state() == tango.DevState.RUNNING
    assert first.recording and second.recording
    time.sleep(2.5)  # one look of the watcher
    assert configurator.state() == tango.DevState.RUNNING
    lines = configurator.aggregator_states
    assert len(lines) == 2 and all("RUNNING, recording" in line for line in lines)
    configurator.StopRecording()
    assert configurator.status() == "stopped"
    assert open_run(root / "run_1").aliases == ["a", "b"]


def test_aggregator_that_fails_to_start_fails_the_start(system):
    configurator, first, second, root = system
    blocker = root / "run_1" / "test_aggregator_1.zarr"
    blocker.write_text("not a store")
    with pytest.raises(tango.DevFailed):
        configurator.StartRecording()
    assert configurator.state() == tango.DevState.FAULT
    assert "test/aggregator/1" in configurator.status() and "File exists" in configurator.status()
    assert second.state() == tango.DevState.ON
    blocker.unlink()
    configurator.StopRecording()
    configurator.StartRecording()
    assert configurator.state() == tango.DevState.RUNNING
    configurator.StopRecording()


@pytest.mark.parametrize("command", ["Stop", "Init"])
def test_aggregator_lost_during_the_run_raises_the_alarm(system, command):
    configurator, first, second, _ = system
    configurator.StartRecording()
    first.command_inout(command)
    _wait_state(configurator, tango.DevState.ALARM)
    assert "test/aggregator/1" in configurator.status()
    assert "test/aggregator/2" not in configurator.status()
    assert second.state() == tango.DevState.RUNNING
    with pytest.raises(tango.DevFailed):
        configurator.polling_period = 1.0
    configurator.StopRecording()
    assert configurator.state() == tango.DevState.ON
    assert "Problems during the run" in configurator.status()
    assert "test/aggregator/1" in configurator.status()


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write anywhere")
def test_failed_writes_raise_the_alarm(system):
    configurator, first, _, root = system
    configurator.StartRecording()
    time.sleep(0.5)
    run = root / "run_1"
    shutil.rmtree(run / "test_aggregator_1.zarr")
    run.chmod(0o500)
    try:
        _wait_state(configurator, tango.DevState.ALARM)
        assert first.run_error
        configurator.StopRecording()
        assert "Problems during the run" in configurator.status()
    finally:
        run.chmod(0o700)


def test_aggregator_still_recording_blocks_a_new_run_until_stopped(system):
    configurator, first, second, root = system
    first.Start()
    with pytest.raises(tango.DevFailed):
        configurator.InitializeNewRun()
    assert configurator.state() == tango.DevState.ON
    assert "still recording run 1 of demo" in configurator.status()
    assert configurator.run_number == 1
    assert not (root / "run_2").exists()
    configurator.StopRecording()
    assert first.state() == tango.DevState.ON
    configurator.InitializeNewRun()
    assert configurator.run_number == 2


def test_start_leaves_an_aggregator_started_by_hand_running(system):
    configurator, first, second, _ = system
    first.Start()
    with pytest.raises(tango.DevFailed):
        configurator.StartRecording()
    assert configurator.state() == tango.DevState.FAULT
    assert "already recording run 1 of demo" in configurator.status()
    assert first.state() == tango.DevState.RUNNING
    assert second.state() == tango.DevState.ON
    configurator.StopRecording()
    assert configurator.state() == tango.DevState.ON
    assert first.state() == tango.DevState.ON
