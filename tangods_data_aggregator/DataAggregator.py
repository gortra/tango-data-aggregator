import asyncio
import os
import time

import tango
import tango.server as ts

from tangods_data_aggregator.config import KINDS, SECTIONS, Assignment
from tangods_data_aggregator.devices import is_on as is_start_allowed, resolve as _wait
from tangods_data_aggregator.runs import ensure_run_directory, next_deadline, store_name
from tangods_data_aggregator.store import RunStore


def _unpack(reading):
    value = reading.value
    if isinstance(value, tango.DevState):
        value = str(value)
    if value is None:
        raise ValueError("attribute has no value")
    return value, reading.time.totime(), int(reading.quality)


class _Source:
    def __init__(self, spec, kind):
        self.spec = spec
        self.kind = kind
        self.proxy = None
        self.event_id = None
        self.labels = None


class DataAggregator(ts.Device):
    green_mode = tango.GreenMode.Asyncio

    root_directory = ts.device_property(dtype=str, mandatory=True)
    buffer_size = ts.device_property(dtype=int, default_value=1000)
    chunk_size = ts.device_property(dtype=float, default_value=16.0)
    flush_interval = ts.device_property(dtype=float, default_value=10.0)

    async def init_device(self):
        await super().init_device()
        self._assignment = None
        self._file_path = ""
        self._file_name = ""
        self._file_size = 0.0
        self._poll_period = 0.0
        self._cycle_duration = 0.0
        self._n_buffer_current = 0
        self._buffer_size = 1000
        self._chunk_bytes = 16 << 20
        self._flush_interval = 10.0
        self._pending_bytes = 0
        self._store = None
        self._sources = []
        self._discarded = []
        self._stop = asyncio.Event()
        self._task = None
        self._store_path = ""
        self._ready = False

        try:
            self._buffer_size = int(self.buffer_size)
        except (TypeError, ValueError):
            self._buffer_size = 0
        if self._buffer_size < 1:
            self.set_state(tango.DevState.FAULT)
            self.set_status("buffer_size must be an integer >= 1")
            return
        try:
            chunk_mb = float(self.chunk_size)
            self._flush_interval = float(self.flush_interval)
        except (TypeError, ValueError):
            chunk_mb = self._flush_interval = 0.0
        if not chunk_mb > 0:
            self.set_state(tango.DevState.FAULT)
            self.set_status("chunk_size must be a positive number of MB")
            return
        if not self._flush_interval > 0:
            self.set_state(tango.DevState.FAULT)
            self.set_status("flush_interval must be a positive number of seconds")
            return
        self._chunk_bytes = max(1, int(chunk_mb * (1 << 20)))
        if not self.root_directory:
            self.set_state(tango.DevState.FAULT)
            self.set_status("root_directory is empty")
            return
        self._ready = True
        self.set_state(tango.DevState.ON)
        self.set_status("idle")

    async def delete_device(self):
        await self._finish(timeout=10)
        await super().delete_device()

    @ts.attribute(label="Assignment", dtype=str)
    async def assignment(self):
        if self._assignment is None:
            return ""
        return self._assignment.to_json()

    @assignment.write
    async def assignment(self, text):
        if self.get_state() == tango.DevState.RUNNING:
            raise RuntimeError("stop recording before changing the assignment")
        parsed = Assignment.from_json(text)
        path = await asyncio.to_thread(
            ensure_run_directory,
            self.root_directory,
            parsed.experiment,
            parsed.run_number,
        )
        self._assignment = parsed
        self._file_path = path
        self._file_name = store_name(self.get_name())
        self._store_path = os.path.join(path, self._file_name)
        self._poll_period = parsed.polling_period
        self._file_size = 0.0
        self.set_status(f"run {parsed.run_number} ({parsed.experiment})")

    @ts.attribute(label="Polling period", dtype=float, unit="s")
    async def polling_period(self):
        return self._poll_period

    @ts.attribute(label="File Path", dtype=str)
    async def file_path(self):
        return self._file_path

    @ts.attribute(label="File Name", dtype=str)
    async def file_name(self):
        return self._file_name

    @ts.attribute(label="File Size", dtype=float, unit="MB", format="%3.3f")
    async def file_size(self):
        return self._file_size

    @ts.attribute(label="Cycle processing time", dtype=float, unit="ms")
    async def cycle_duration(self):
        return self._cycle_duration * 1000.0

    @ts.attribute(label="Maximum buffer load", dtype=float, unit="%", format="%3.2f")
    async def buffer_load(self):
        if self._buffer_size < 1:
            return 0.0
        return self._n_buffer_current / self._buffer_size * 100.0

    @ts.attribute(label="Unwritten data", dtype=float, unit="MB", format="%3.3f")
    async def pending_size(self):
        return self._pending_bytes / (1024 ** 2)

    @ts.command(fisallowed=is_start_allowed)
    async def Start(self):
        if self._assignment is None:
            raise RuntimeError("no assignment")
        if self._task is not None and not self._task.done():
            raise RuntimeError("already recording")
        self._stop = asyncio.Event()
        self._discarded = []
        self._task = asyncio.create_task(self._run())
        self._task.add_done_callback(self._on_task_done)
        self.set_state(tango.DevState.RUNNING)
        self.set_status("starting")

    @ts.command()
    async def Stop(self):
        await self._finish(timeout=30)

    def _on_task_done(self, task):
        if task.cancelled():
            return
        try:
            exc = task.exception()
        except asyncio.CancelledError:
            return
        if exc is not None and self.get_state() == tango.DevState.RUNNING:
            self.error_stream(f"recording failed: {exc}")
            self.set_state(tango.DevState.FAULT)
            self.set_status(f"recording failed: {exc}")

    async def _finish(self, timeout):
        task = self._task
        if task is None:
            if self._ready:
                self.set_state(tango.DevState.ON)
                self.set_status("idle")
            return
        if not task.done():
            self._stop.set()
        error = None
        try:
            await asyncio.wait_for(task, timeout=timeout)
        except asyncio.TimeoutError:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None
            self.set_state(tango.DevState.FAULT)
            self.set_status("stop timed out")
            return
        except asyncio.CancelledError:
            error = None
        except Exception as err:
            error = err
        self._task = None
        self.set_state(tango.DevState.ON)
        if error is None:
            self.set_status(self._status_text([]))
        else:
            self.set_status(f"idle. Previous run failed: {error}")

    async def _run(self):
        try:
            await self._open_sources()
            if self._stop.is_set():
                return
            assignment = self._assignment
            store = RunStore(
                self._store_path,
                experiment=assignment.experiment,
                run_number=assignment.run_number,
                poll_period=assignment.polling_period,
                buffer_size=self._buffer_size,
                chunk_bytes=self._chunk_bytes,
            )
            await asyncio.to_thread(store.open)
            self._store = store
            if self._stop.is_set():
                return
            await self._write_run_attributes()
            await self._update_file_size()
            if self._stop.is_set():
                return
            self._publish_status([])
            deadline = time.monotonic()
            flushed = deadline
            while not self._stop.is_set():
                started = time.monotonic()
                problems = await self._cycle()
                if started - flushed >= self._flush_interval:
                    problems.extend(await self._flush())
                    flushed = started
                elapsed = time.monotonic() - started
                self._cycle_duration = (self._cycle_duration + elapsed) / 2.0
                self._publish_status(problems)
                deadline = next_deadline(deadline, self._poll_period, time.monotonic())
                delay = deadline - time.monotonic()
                if delay > 0 and await self._wait_stop(delay):
                    return
        finally:
            await self._shutdown()

    async def _wait_stop(self, delay):
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=delay)
            return True
        except asyncio.TimeoutError:
            return False

    async def _open_sources(self):
        assignment = self._assignment
        proxies = {}
        sources = []
        discarded = []
        for section in SECTIONS:
            kind = KINDS[section]
            for spec in assignment.section(section):
                source = _Source(spec, kind)
                try:
                    proxy = proxies.get(spec.device)
                    if proxy is None:
                        proxy = await _wait(
                            tango.get_device_proxy(
                                spec.device, green_mode=tango.GreenMode.Asyncio
                            )
                        )
                        await _wait(proxy.set_source(tango.DevSource.DEV))
                        proxies[spec.device] = proxy
                    source.proxy = proxy
                    if kind == KINDS["attributes_push"]:
                        source.event_id = await _wait(proxy.subscribe_event(
                            spec.attribute,
                            tango.EventType.CHANGE_EVENT,
                            self._buffer_size,
                        ))
                except tango.DevFailed as err:
                    self.error_stream(f"{spec.full_name}: {err}")
                    discarded.append(spec.alias)
                    continue
                source.labels = await self._enum_labels(source)
                sources.append(source)
        self._sources = sources
        self._discarded = discarded

    async def _enum_labels(self, source):
        try:
            config = await _wait(source.proxy.get_attribute_config(source.spec.attribute))
        except tango.DevFailed as err:
            self.debug_stream(f"{source.spec.full_name}: no attribute config: {err}")
            return None
        if config.data_type != tango.CmdArgType.DevEnum:
            return None
        return list(config.enum_labels) or None

    async def _write_run_attributes(self):
        pending = []
        for source in self._sources:
            if source.kind != KINDS["attributes_run"]:
                continue
            try:
                reading = await _wait(source.proxy.read_attribute(source.spec.attribute))
                value, timestamp, quality = _unpack(reading)
            except (tango.DevFailed, ValueError) as err:
                self.error_stream(f"{source.spec.full_name}: {err}")
                self._discarded.append(source.spec.alias)
                continue
            pending.append((source, value, timestamp, quality))

        def write_all():
            errors = []
            for source, value, timestamp, quality in pending:
                message = self._store.write_run(
                    source.spec.alias,
                    source.spec.full_name,
                    value,
                    timestamp,
                    quality,
                    source.labels,
                )
                if message:
                    errors.append(message)
            return errors

        for message in await asyncio.to_thread(write_all):
            self.error_stream(message)
            self._discarded.append(message.split(":", 1)[0])

    async def _cycle(self):
        problems = []
        batches = []
        fullest = 0
        polled = [source for source in self._sources if source.kind == KINDS["attributes_poll"]]
        readings = await asyncio.gather(
            *(_wait(source.proxy.read_attribute(source.spec.attribute)) for source in polled),
            return_exceptions=True,
        )
        for source, reading in zip(polled, readings):
            try:
                if isinstance(reading, BaseException):
                    raise reading
                batches.append((source, [_unpack(reading)]))
            except (tango.DevFailed, ValueError) as err:
                self.debug_stream(f"{source.spec.full_name}: {err}")
                problems.append(source.spec.alias)
        for source in self._sources:
            if source.kind != KINDS["attributes_push"] or source.event_id is None:
                continue
            try:
                events = list(await _wait(source.proxy.get_events(source.event_id)) or [])
            except tango.DevFailed as err:
                self.debug_stream(f"{source.spec.full_name}: {err}")
                problems.append(source.spec.alias)
                continue
            fullest = max(fullest, len(events))
            samples = []
            for event in events:
                if event.err or event.attr_value is None:
                    problems.append(source.spec.alias)
                    continue
                try:
                    samples.append(_unpack(event.attr_value))
                except (TypeError, ValueError) as err:
                    self.debug_stream(f"{source.spec.full_name}: {err}")
                    problems.append(source.spec.alias)
            if samples:
                batches.append((source, samples))
        self._n_buffer_current = fullest

        def write_all():
            errors = []
            for source, samples in batches:
                errors.extend(self._store.append_recorded(
                    source.spec.alias,
                    source.spec.full_name,
                    source.kind,
                    samples,
                    source.labels,
                ))
            return errors

        if batches:
            for message in await asyncio.to_thread(write_all):
                self.error_stream(message)
                problems.append(message.split(":", 1)[0])
        if self._store is not None:
            self._pending_bytes = self._store.pending_bytes()
        return problems

    async def _flush(self):
        store = self._store
        if store is None:
            return []
        problems = []
        for message in await asyncio.to_thread(store.flush):
            self.error_stream(message)
            problems.append(message.split(":", 1)[0])
        self._pending_bytes = store.pending_bytes()
        await self._update_file_size()
        return problems

    async def _update_file_size(self):
        store = self._store
        if store is not None:
            self._file_size = await asyncio.to_thread(store.nbytes) / (1024 ** 2)

    async def _shutdown(self):
        for source in self._sources:
            if source.event_id is None or source.proxy is None:
                continue
            try:
                await _wait(source.proxy.unsubscribe_event(source.event_id))
            except tango.DevFailed as err:
                self.error_stream(f"unsubscribe {source.spec.full_name}: {err}")
            source.event_id = None
        self._sources = []
        store = self._store
        if store is not None:
            for message in await asyncio.to_thread(store.close, time.time()):
                self.error_stream(message)
            self._file_size = await asyncio.to_thread(store.nbytes) / (1024 ** 2)
            self._pending_bytes = 0
            self._store = None

    def _publish_status(self, problems):
        self.set_status(self._status_text(problems))

    def _status_text(self, problems):
        text = "recording" if self.get_state() == tango.DevState.RUNNING else "idle"
        discarded = list(dict.fromkeys(self._discarded))
        if discarded:
            text += f". Discard: {discarded}"
        current = list(dict.fromkeys(problems))
        if current:
            text += f". Problem: {current}"
        return text


if __name__ == "__main__":
    DataAggregator.run_server()
