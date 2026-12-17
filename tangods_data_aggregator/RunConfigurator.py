import asyncio
import time
from dataclasses import dataclass

import tango
import tango.server as ts

from tangods_data_aggregator.config import (
    Assignment,
    check_aggregators,
    check_experiment_name,
    configuration_document,
    configuration_summary,
    load_config,
    make_assignment,
)
from tangods_data_aggregator.devices import is_on, resolve as _wait
from tangods_data_aggregator.runs import RunCounter

_SETTINGS = ("name_experiment", "config_file", "polling_period")
# All in seconds.
_WATCH_PERIOD = 2.0  # between two looks at the aggregators
_ANSWER_TIMEOUT = 5.0  # for one aggregator to answer
_START_GRACE = 2.0  # for StartRecording to see the aggregators record; a Tango client gives up after 3
_STOP_TIMEOUT = 35.0  # for an aggregator to stop; it gives up itself after 30


@dataclass(frozen=True)
class _Report:
    """What one aggregator says about itself, or in ``error`` why it did not."""

    proxy: object = None
    state: object = None
    status: str = ""
    recording: bool = False
    run_error: str = ""
    assignment: Assignment | None = None
    error: str = ""

    @property
    def active(self) -> bool:
        return self.state == tango.DevState.RUNNING

    @property
    def starting(self) -> bool:
        return self.active and not self.recording and not self.run_error

    @property
    def run(self) -> str:
        if self.assignment is None:
            return "an unknown run"
        return f"run {self.assignment.run_number} of {self.assignment.experiment}"

    @property
    def line(self) -> str:
        return f"not reachable: {self.error}" if self.error else f"{self.state}, {self.status}"

    def problem(self) -> str:
        """What keeps it from recording everything it should; empty if nothing."""
        if self.error:
            return f"not reachable: {self.error}"
        if not self.active:
            return f"not recording: {self.run_error or self.status or self.state}"
        if self.starting:
            return "still starting"
        return self.run_error


def _reason(err) -> str:
    """The first line of an error. ``str`` of a DevFailed is a page long."""
    if isinstance(err, asyncio.TimeoutError):
        return f"no answer within {_ANSWER_TIMEOUT:.0f} s"
    text = err.args[0].desc if isinstance(err, tango.DevFailed) and err.args else str(err)
    return (text.strip() or repr(err)).splitlines()[0]


def _join(problems: dict) -> str:
    return "; ".join(f"{name}: {text}" for name, text in problems.items())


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
        # Settings that may be written once although a run is under way: Tango
        # writes the memorized values after init_device.
        self._unset = set()
        self._proxies = {}
        self._lines = {}
        # Latest problem per aggregator since StartRecording.
        self._incidents = {}
        # Commands run one at a time. The watcher drops what it saw if a
        # command ran meanwhile.
        self._commands = asyncio.Lock()
        self._command_count = 0
        self._watcher = None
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
        await self._resume()
        self._watcher = asyncio.create_task(self._watch())

    async def delete_device(self):
        watcher = getattr(self, "_watcher", None)
        if watcher is not None:
            watcher.cancel()
            self._watcher = None
        await super().delete_device()

    # What the aggregators are doing

    async def _ask(self, name) -> _Report:
        try:
            report = await asyncio.wait_for(self._read_report(name), _ANSWER_TIMEOUT)
        except (tango.DevFailed, asyncio.TimeoutError, OSError, ValueError) as err:
            report = _Report(error=_reason(err))
        self._lines[name] = report.line
        return report

    async def _read_report(self, name) -> _Report:
        proxy = self._proxies.get(name)
        if proxy is None:
            proxy = await _wait(tango.get_device_proxy(name, green_mode=tango.GreenMode.Asyncio))
            self._proxies[name] = proxy
        readings = await _wait(proxy.read_attributes(
            ["State", "Status", "recording", "run_error", "assignment"]
        ))
        for reading in readings:
            if reading.has_failed:
                raise tango.DevFailed(*reading.get_err_stack())
        state, status, recording, run_error, assignment = (reading.value for reading in readings)
        return _Report(
            proxy, state, status, bool(recording), run_error,
            Assignment.from_json(assignment) if assignment else None,
        )

    async def _ask_all(self, names) -> dict[str, _Report]:
        names = list(names)
        return dict(zip(names, await asyncio.gather(*(self._ask(name) for name in names))))

    def _is_mine(self, report) -> bool:
        assignment = report.assignment
        return assignment is not None and assignment.configurator.lower() == self.get_name().lower()

    async def _resume(self):
        """Take over the current run if its aggregators are still recording,
        as after a restart of this device."""
        reports = await self._ask_all(self._aggregator_names())
        mine = {name: report for name, report in reports.items() if self._is_mine(report)}
        current = {
            name: report for name, report in mine.items()
            if report.assignment.run_number == self._run_number
        }
        if any(report.active for report in current.values()):
            self._aggregators = {name: report.proxy for name, report in current.items()}
            self._unset = set(_SETTINGS)
            self._time_start = time.time()
            self._judge(current)
            return
        notes = {name: f"still recording {report.run}" for name, report in mine.items() if report.active}
        notes.update({name: report.problem() for name, report in reports.items() if report.error})
        if notes:
            self.set_status("idle. " + _join(notes))

    async def _watch(self):
        while True:
            await asyncio.sleep(_WATCH_PERIOD)
            try:
                count = self._command_count
                names = dict.fromkeys((*self._aggregator_names(), *self._aggregators))
                reports = await self._ask_all(names)
                if self._commands.locked() or count != self._command_count or not self._in_run():
                    continue
                self._judge({name: reports[name] for name in self._aggregators})
            except Exception as err:
                self.error_stream(f"watching the aggregators: {err}")

    def _judge(self, reports):
        """RUNNING if every aggregator of the run records, otherwise ALARM."""
        problems = {name: report.problem() for name, report in reports.items() if report.problem()}
        self._incidents.update({
            name: text for name, text in problems.items() if not reports[name].starting
        })
        text = f"recording run {self._run_number}"
        if problems:
            self.set_state(tango.DevState.ALARM)
            self.set_status(f"{text}. Problems: {_join(problems)}")
        else:
            self.set_state(tango.DevState.RUNNING)
            self.set_status(text)

    def _in_run(self) -> bool:
        return self.get_state() in (tango.DevState.RUNNING, tango.DevState.ALARM)

    def _require_on(self):
        # Again after waiting for the previous command: it may have changed.
        if self.get_state() != tango.DevState.ON:
            raise RuntimeError(f"not possible in state {self.get_state()}")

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
        self._reject_while_running("name_experiment")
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
        self._reject_while_running("config_file")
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
        self._reject_while_running("polling_period")
        if polling_period <= 0:
            raise ValueError("polling period must be positive")
        self._poll_period = polling_period

    @ts.attribute(
        label="Aggregators",
        dtype=(str,),
        max_dim_x=1024,
        doc="State and status of every allowed aggregator, one line each",
    )
    async def aggregator_states(self):
        return [f"{name}: {self._lines[name]}" for name in self._lines]

    @ts.attribute(label="Run size", dtype=float, unit="MB")
    async def run_size(self):
        total = 0.0
        for name, proxy in self._aggregators.items():
            try:
                reading = await _wait(proxy.read_attribute("file_size"))
                total += float(reading.value)
            except (tango.DevFailed, TypeError, ValueError) as err:
                self.debug_stream(f"run_size skips {name}: {err}")
        return total

    @ts.attribute(label="Run duration", dtype=float, unit="s")
    async def run_duration(self):
        if not self._in_run():
            return 0.0
        return time.time() - self._time_start

    @ts.command(fisallowed=is_on)
    async def InitializeNewRun(self):
        async with self._commands:
            self._command_count += 1
            self._require_on()
            await self._load_config()
            await self._apply_config()

    @ts.command(fisallowed=is_on)
    async def LoadConfiguration(self):
        async with self._commands:
            self._command_count += 1
            self._require_on()
            await self._load_config()

    @ts.command(fisallowed=is_on)
    async def ApplyConfiguration(self):
        async with self._commands:
            self._command_count += 1
            self._require_on()
            await self._apply_config()

    @ts.command(fisallowed=is_on)
    async def StartRecording(self):
        async with self._commands:
            self._command_count += 1
            self._require_on()
            await self._start_recording()

    @ts.command()
    async def StopRecording(self):
        async with self._commands:
            self._command_count += 1
            await self._stop_recording()

    async def _start_recording(self):
        if not self._aggregators:
            raise RuntimeError("no data aggregators configured")
        self._incidents = {}
        names = list(self._aggregators)
        answers = dict(zip(names, await asyncio.gather(*(self._start_one(name) for name in names))))
        errors = {name: text for name, (_, text) in answers.items() if text}
        if not errors:
            reports = await self._wait_for_start(names)
            errors = {
                name: report.problem() for name, report in reports.items()
                if report.problem() and not report.starting
            }
        if errors:
            touched = [name for name, (ours, _) in answers.items() if ours]
            for name, outcome in zip(touched, await asyncio.gather(
                *(self._stop_one(name) for name in touched), return_exceptions=True,
            )):
                if isinstance(outcome, BaseException):
                    errors[f"stop {name}"] = _reason(outcome)
            self.set_state(tango.DevState.FAULT)
            self.set_status("start failed: " + _join(errors))
            raise RuntimeError(self.get_status())
        self._time_start = time.time()
        self._unset = set()
        self._judge(reports)

    async def _start_one(self, name) -> tuple[bool, str]:
        """Whether this call may have started it, and what went wrong."""
        before = await self._ask(name)
        if before.error:
            return False, before.problem()
        if before.active:
            return False, f"already recording {before.run}"
        try:
            await _wait(before.proxy.command_inout("Start"))
        except tango.DevFailed as err:
            return True, _reason(err)
        return True, ""

    async def _wait_for_start(self, names) -> dict[str, _Report]:
        """Ask until every aggregator records, one has failed, or the grace
        time is over. One that is still starting then is left to the watcher."""
        deadline = time.monotonic() + _START_GRACE
        while True:
            reports = await self._ask_all(names)
            failed = any(report.problem() and not report.starting for report in reports.values())
            starting = any(report.starting for report in reports.values())
            if failed or not starting or time.monotonic() >= deadline:
                return reports
            await asyncio.sleep(0.1)

    async def _stop_recording(self):
        was_fault = self.get_state() == tango.DevState.FAULT
        in_run = self._in_run()
        names = list(dict.fromkeys((*self._aggregators, *self._aggregator_names())))
        outcomes = dict(zip(names, await asyncio.gather(
            *(self._stop_one(name) for name in names), return_exceptions=True,
        )))
        errors = {}
        problems = {}
        unreachable = {}
        for name, outcome in outcomes.items():
            if isinstance(outcome, BaseException):
                errors[name] = _reason(outcome)
                continue
            before, after = outcome
            if after is None:
                if before.error:
                    unreachable[name] = before.problem()
                continue
            problem = self._incidents.get(name, "")
            if in_run and not problem and not before.starting:
                problem = before.problem()
            if (in_run or was_fault) and not problem:
                problem = after.run_error
            if problem:
                problems[name] = problem
        if errors:
            self._incidents.update(problems)
            self.set_state(tango.DevState.FAULT)
            self.set_status("stop failed: " + _join(errors))
            raise RuntimeError(self.get_status())
        text = "stopped"
        if problems:
            text += ". Problems during the run: " + _join(problems)
        if unreachable and not self._aggregators:
            text += ". May still be recording: " + _join(unreachable)
        self._incidents = {}
        self.set_state(tango.DevState.ON)
        self.set_status(text)

    async def _stop_one(self, name):
        """Stop an aggregator of this run, or one still recording an earlier
        run of this configurator, and wait until it has stopped. Returns the
        reports before and after; the second is None if it was left alone."""
        before = await self._ask(name)
        if name not in self._aggregators and not (before.active and self._is_mine(before)):
            return before, None
        if before.error:
            raise RuntimeError(before.problem())
        refused = ""
        try:
            await _wait(before.proxy.command_inout("Stop"))
        except tango.DevFailed as err:
            # Writing the last samples can outlast the call. What counts is
            # whether the aggregator stops.
            refused = _reason(err)
        deadline = time.monotonic() + _STOP_TIMEOUT
        while True:
            after = await self._ask(name)
            if after.error:
                raise RuntimeError(after.problem())
            if not after.active:
                return before, after
            if time.monotonic() >= deadline:
                raise RuntimeError(f"still recording {after.run}" + (f": {refused}" if refused else ""))
            await asyncio.sleep(0.2)

    def _reject_while_running(self, setting):
        if self._in_run() and setting not in self._unset:
            raise RuntimeError("stop recording first")
        self._unset.discard(setting)

    async def _load_config(self):
        if not self._config_file:
            raise RuntimeError("config_file is empty")
        try:
            groups = await asyncio.to_thread(load_config, self._config_file)
            check_aggregators(groups, self._aggregator_names())
        except (OSError, ValueError) as err:
            self.set_status(f"load failed: {err}")
            raise RuntimeError(self.get_status()) from err
        self._groups = groups
        self.set_status(configuration_summary(groups))

    async def _save_run_number(self, number):
        await asyncio.to_thread(_persist_run_number, self.get_name(), number)

    async def _apply_config(self):
        if not self._name_experiment:
            raise RuntimeError("name_experiment is not set")
        if self._name_experiment not in self._allowed():
            raise RuntimeError(f"Allowed experiments: {list(self._allowed())}")
        if self._groups is None:
            raise RuntimeError("configuration is not loaded")
        self._aggregators = {}
        # Before a run number is used up.
        reports = await self._ask_all(self._groups)
        busy = {
            name: report.problem() if report.error else f"still recording {report.run}"
            for name, report in reports.items() if report.error or report.active
        }
        if busy:
            self.set_status("not ready for a new run: " + _join(busy))
            raise RuntimeError(self.get_status())
        number = self._counter.allocate()
        try:
            await self._save_run_number(number)
        except Exception as err:
            self._counter.last -= 1
            self.set_status(f"could not store the run number: {_reason(err)}")
            raise RuntimeError(self.get_status()) from None
        self._run_number = number
        aggregators = {}
        errors = {}
        for name, sections in self._groups.items():
            payload = make_assignment(
                self._name_experiment,
                number,
                self._poll_period,
                sections,
                self.get_name(),
            )
            proxy = reports[name].proxy
            try:
                await _wait(proxy.write_attribute("assignment", payload.to_json()))
            except (tango.DevFailed, OSError, ValueError) as err:
                errors[name] = _reason(err)
                continue
            aggregators[name] = proxy
        if errors:
            self.set_status(f"apply failed, run {number} not usable: " + _join(errors))
            raise RuntimeError(self.get_status())
        self._aggregators = aggregators
        names = ", ".join(aggregators)
        self.set_status(f"configured run {number}: {names}")


if __name__ == "__main__":
    RunConfigurator.run_server()
