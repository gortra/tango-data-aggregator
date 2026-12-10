import asyncio
import inspect
import time

import tango
import tango.server as ts

from tangods_data_aggregator.config import (
    check_aggregators,
    check_experiment_name,
    configuration_document,
    configuration_summary,
    load_config,
    make_assignment,
)
from tangods_data_aggregator.runs import RunCounter


def is_on(device):
    return device.get_state() == tango.DevState.ON


async def _wait(value):
    if inspect.isawaitable(value):
        return await value
    return value


def _persist_run_number(device_name: str, number: int) -> None:
    database = tango.Database()
    database.put_device_property(device_name, {"last_run_number": [str(number)]})


class RunConfigurator(ts.Device):
    green_mode = tango.GreenMode.Asyncio

    allowed_experiments = ts.device_property(
        dtype=tango.DevVarStringArray,
        mandatory=True,
    )
    allowed_aggregators = ts.device_property(
        dtype=tango.DevVarStringArray,
        mandatory=True,
    )
    last_run_number = ts.device_property(dtype=int, default_value=0)

    async def init_device(self):
        await super().init_device()
        self._name_experiment = ""
        self._config_file = ""
        self._poll_period = 3.0
        self._groups = None
        self._aggregators = {}
        self._time_start = 0.0
        try:
            last = int(self.last_run_number)
        except (TypeError, ValueError):
            last = -1
        if last < 0:
            self._counter = RunCounter(0)
            self.set_state(tango.DevState.FAULT)
            self.set_status("last_run_number must be an integer >= 0")
            return
        self._counter = RunCounter(last)
        self._run_number = last
        allowed = self._allowed()
        if not allowed:
            self.set_state(tango.DevState.FAULT)
            self.set_status("allowed_experiments is empty")
            return
        if not self._aggregator_names():
            self.set_state(tango.DevState.FAULT)
            self.set_status("allowed_aggregators is empty")
            return
        self.set_state(tango.DevState.ON)
        self.set_status("idle")

    def _string_list(self, value):
        if isinstance(value, str):
            return (value,)
        return tuple(value)

    def _allowed(self):
        return self._string_list(self.allowed_experiments)

    def _aggregator_names(self):
        return self._string_list(self.allowed_aggregators)

    @ts.attribute(
        label="Name Experiment",
        dtype=str,
        memorized=True,
        hw_memorized=True,
    )
    async def name_experiment(self):
        return self._name_experiment

    @name_experiment.write
    async def name_experiment(self, name_experiment):
        self._reject_while_running()
        check_experiment_name(name_experiment)
        if name_experiment not in self._allowed():
            raise ValueError(f"Allowed experiments: {list(self._allowed())}")
        self._name_experiment = name_experiment

    @ts.attribute(label="Run Number", dtype=int)
    async def run_number(self):
        return self._run_number

    @ts.attribute(label="Configuration", dtype=str)
    async def configuration(self):
        if self._groups is None:
            return ""
        return configuration_document(self._groups)

    @ts.attribute(
        label="Config File",
        dtype=str,
        memorized=True,
        hw_memorized=True,
    )
    async def config_file(self):
        return self._config_file

    @config_file.write
    async def config_file(self, config_file):
        self._reject_while_running()
        self._config_file = config_file

    @ts.attribute(
        label="Polling period",
        dtype=float,
        unit="s",
        memorized=True,
        hw_memorized=True,
    )
    async def polling_period(self):
        return self._poll_period

    @polling_period.write
    async def polling_period(self, polling_period):
        self._reject_while_running()
        if polling_period <= 0:
            raise ValueError("polling period must be positive")
        self._poll_period = polling_period

    @ts.attribute(label="Run size", dtype=float, unit="MB")
    async def run_size(self):
        total = 0.0
        for proxy in self._aggregators.values():
            reading = await _wait(proxy.read_attribute("file_size"))
            total += float(reading.value)
        return total

    @ts.attribute(label="Run duration", dtype=float, unit="s")
    async def run_duration(self):
        if self.get_state() != tango.DevState.RUNNING:
            return 0.0
        return time.time() - self._time_start

    @ts.command(fisallowed=is_on)
    async def InitializeNewRun(self):
        await self._load_config()
        if self.get_state() == tango.DevState.FAULT:
            return
        await self._apply_config()

    @ts.command(fisallowed=is_on)
    async def LoadConfiguration(self):
        await self._load_config()

    @ts.command(fisallowed=is_on)
    async def ApplyConfiguration(self):
        await self._apply_config()

    @ts.command(fisallowed=is_on)
    async def StartRecording(self):
        if not self._aggregators:
            raise RuntimeError("no data aggregators configured")
        started = []
        errors = []
        for name, proxy in self._aggregators.items():
            try:
                await _wait(proxy.command_inout("Start"))
                started.append(name)
            except tango.DevFailed as err:
                errors.append(f"{name}: {err}")
        if errors:
            for name in started:
                try:
                    await _wait(self._aggregators[name].command_inout("Stop"))
                except tango.DevFailed as err:
                    errors.append(f"stop {name}: {err}")
            self.set_state(tango.DevState.FAULT)
            self.set_status("start failed: " + "; ".join(errors))
            raise RuntimeError(self.get_status())
        self._time_start = time.time()
        self.set_state(tango.DevState.RUNNING)
        self.set_status("recording")

    @ts.command()
    async def StopRecording(self):
        errors = []
        for name, proxy in self._aggregators.items():
            try:
                await _wait(proxy.command_inout("Stop"))
            except tango.DevFailed as err:
                errors.append(f"{name}: {err}")
        if errors:
            self.set_state(tango.DevState.FAULT)
            self.set_status("stop failed: " + "; ".join(errors))
            raise RuntimeError(self.get_status())
        self.set_state(tango.DevState.ON)
        self.set_status("stopped")

    def _reject_while_running(self):
        if self.get_state() == tango.DevState.RUNNING:
            raise RuntimeError("stop recording first")

    async def _load_config(self):
        if not self._config_file:
            raise RuntimeError("config_file is empty")
        try:
            groups = await asyncio.to_thread(load_config, self._config_file)
            check_aggregators(groups, self._aggregator_names())
        except (OSError, ValueError) as err:
            self.set_state(tango.DevState.FAULT)
            self.set_status(f"load failed: {err}")
            raise RuntimeError(self.get_status()) from err
        self._groups = groups
        self.set_state(tango.DevState.ON)
        self.set_status(configuration_summary(groups))

    async def _apply_config(self):
        if not self._name_experiment:
            raise RuntimeError("name_experiment is not set")
        if self._name_experiment not in self._allowed():
            raise RuntimeError(f"Allowed experiments: {list(self._allowed())}")
        if self._groups is None:
            raise RuntimeError("configuration is not loaded")
        number = self._counter.allocate()
        try:
            await asyncio.to_thread(_persist_run_number, self.get_name(), number)
        except Exception as err:
            self._counter.last -= 1
            self.set_state(tango.DevState.FAULT)
            self.set_status(f"could not store the run number: {err}")
            raise RuntimeError(self.get_status()) from err
        self._run_number = number
        aggregators = {}
        errors = []
        for name, sections in self._groups.items():
            payload = make_assignment(
                self._name_experiment,
                number,
                self._poll_period,
                sections,
            )
            try:
                proxy = await _wait(
                    tango.get_device_proxy(name, green_mode=tango.GreenMode.Asyncio)
                )
                await _wait(proxy.write_attribute("assignment", payload.to_json()))
            except (tango.DevFailed, OSError, ValueError) as err:
                errors.append(f"{name}: {err}")
                continue
            aggregators[name] = proxy
        self._aggregators = aggregators
        if errors:
            self.set_state(tango.DevState.FAULT)
            self.set_status("apply failed: " + "; ".join(errors))
            raise RuntimeError(self.get_status())
        names = ", ".join(aggregators)
        self.set_state(tango.DevState.ON)
        self.set_status(f"configured run {number}: {names}")


if __name__ == "__main__":
    RunConfigurator.run_server()
