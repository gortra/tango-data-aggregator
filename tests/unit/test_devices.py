"""Device state handling, without a Tango database."""

import enum
import json
import os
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
    # Without a database the run number cannot be stored, so the apply fails.
    configurator.config_file = _write_config(tmp_path / "run.json", "test/aggregator/1")
    configurator.name_experiment = "demo"
    configurator.LoadConfiguration()
    with pytest.raises(tango.DevFailed):
        configurator.ApplyConfiguration()
    assert configurator.state() == tango.DevState.ON
    assert configurator.status().startswith("could not store the run number")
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
