"""Same device as background_loop.py, with an asyncio task instead of a thread.

Start() schedules the loop and returns. Pause() and Stop() run on the same
event loop, so the loop must hit an ``await`` for them to get in. The slow
step is awaited via ``asyncio.to_thread``; the wait between cycles is
``await`` on the stop event.

- ``_stop``  is set by Stop. The current ``to_thread`` call finishes, then
  the task leaves the loop.
- ``_resume`` is set while acquisition is allowed. Pause clears it. The
  task stays alive, parked on ``await``.

Run without a Tango database::

    python examples/background_loop_asyncio.py lab -nodb -port 45633 -dlist lab/loop/1

Client::

    import tango
    dev = tango.DeviceProxy("tango://127.0.0.1:45633/lab/loop/1#dbase=no")
    dev.Start()
    dev.Pause()
    dev.Resume()
    dev.Stop()
"""

import asyncio
import time

import tango
import tango.server as ts


class BackgroundLoopAsync(ts.Device):
    green_mode = tango.GreenMode.Asyncio

    async def init_device(self):
        await super().init_device()
        self._stop = asyncio.Event()
        self._resume = asyncio.Event()
        self._task = None
        self._cycle = 0
        self._period = 0.5
        self.set_state(tango.DevState.ON)
        self.set_status("idle")

    async def delete_device(self):
        self._stop.set()
        self._resume.set()
        task = self._task
        if task is not None and not task.done():
            try:
                await asyncio.wait_for(task, timeout=2.0)
            except asyncio.TimeoutError:
                task.cancel()
        await super().delete_device()

    @ts.attribute(dtype=int)
    async def cycle(self):
        return self._cycle

    @ts.attribute(dtype=float, unit="s")
    async def period(self):
        return self._period

    @period.write
    async def period(self, value):
        self._period = value

    @ts.command
    async def Start(self):
        task = self._task
        if task is not None and not task.done():
            raise RuntimeError("loop is already running")
        self._cycle = 0
        self._stop.clear()
        self._resume.set()
        self._task = asyncio.create_task(self._loop())
        self.set_state(tango.DevState.RUNNING)
        self.set_status("recording")

    @ts.command
    async def Pause(self):
        if self.get_state() != tango.DevState.RUNNING:
            raise RuntimeError("Pause is available while the device is RUNNING")
        self._resume.clear()
        self.set_state(tango.DevState.STANDBY)
        self.set_status("paused")

    @ts.command
    async def Resume(self):
        if self.get_state() != tango.DevState.STANDBY:
            raise RuntimeError("Resume is available while the device is paused")
        self._resume.set()
        self.set_state(tango.DevState.RUNNING)
        self.set_status("recording")

    @ts.command
    async def Stop(self):
        self._stop.set()
        self._resume.set()
        task = self._task
        if task is not None and not task.done():
            try:
                await asyncio.wait_for(task, timeout=2.0)
            except asyncio.TimeoutError:
                task.cancel()
        self._task = None
        self.set_state(tango.DevState.ON)
        self.set_status("idle")

    async def _loop(self):
        while not self._stop.is_set():
            if not self._resume.is_set():
                if await self._wait_stop(0.05):
                    return
                continue

            started = time.monotonic()
            await asyncio.to_thread(self._blocking_work)
            self._cycle += 1

            remaining = self._period - (time.monotonic() - started)
            if remaining > 0 and await self._wait_stop(remaining):
                return

    async def _wait_stop(self, timeout):
        if self._stop.is_set():
            return True
        try:
            await asyncio.wait_for(self._stop.wait(), timeout)
        except asyncio.TimeoutError:
            return False
        return True

    def _blocking_work(self):
        # Stand-in for a proxy read or an HDF5 write. This runs on a worker
        # thread so the event loop stays free. Stop cannot interrupt the
        # call itself; it takes effect at the next await above.
        time.sleep(0.2)


if __name__ == "__main__":
    BackgroundLoopAsync.run_server()
