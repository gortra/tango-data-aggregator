"""Minimal Tango device with a background acquisition loop.

Start() returns as soon as the worker thread is running. Pause() and Stop()
are therefore accepted while a slow iteration is still in progress.

The loop itself never runs inside a command. Commands only change two
threading.Event flags:

- ``_stop``  is set by Stop. The worker finishes the current blocking step,
  then leaves the loop.
- ``_resume`` is set while acquisition is allowed. Pause clears it. The
  thread stays alive and waits.

Run without a Tango database::

    python examples/background_loop.py lab -nodb -port 45632 -dlist lab/loop/1

Client::

    import tango
    dev = tango.DeviceProxy("tango://127.0.0.1:45632/lab/loop/1#dbase=no")
    dev.Start()
    dev.Pause()
    dev.Resume()
    dev.Stop()
"""

import threading
import time

import tango
import tango.server as ts


class BackgroundLoop(ts.Device):
    def init_device(self):
        super().init_device()
        self._stop = threading.Event()
        self._resume = threading.Event()
        self._lock = threading.Lock()
        self._thread = None
        self._cycle = 0
        self._period = 0.5
        self.set_state(tango.DevState.ON)
        self.set_status("idle")

    def delete_device(self):
        self._stop.set()
        self._resume.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=2.0)
        super().delete_device()

    @ts.attribute(dtype=int)
    def cycle(self):
        with self._lock:
            return self._cycle

    @ts.attribute(dtype=float, unit="s")
    def period(self):
        return self._period

    @period.write
    def period(self, value):
        self._period = value

    @ts.command
    def Start(self):
        thread = self._thread
        if thread is not None and thread.is_alive():
            raise RuntimeError("loop is already running")
        self._cycle = 0
        self._stop.clear()
        self._resume.set()
        self._thread = threading.Thread(target=self._loop, name="acq", daemon=False)
        self._thread.start()
        self.set_state(tango.DevState.RUNNING)
        self.set_status("recording")

    @ts.command
    def Pause(self):
        if self.get_state() != tango.DevState.RUNNING:
            raise RuntimeError("Pause is available while the device is RUNNING")
        self._resume.clear()
        self.set_state(tango.DevState.STANDBY)
        self.set_status("paused")

    @ts.command
    def Resume(self):
        if self.get_state() != tango.DevState.STANDBY:
            raise RuntimeError("Resume is available while the device is paused")
        self._resume.set()
        self.set_state(tango.DevState.RUNNING)
        self.set_status("recording")

    @ts.command
    def Stop(self):
        self._stop.set()
        self._resume.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=2.0)
        self._thread = None
        self.set_state(tango.DevState.ON)
        self.set_status("idle")

    def _loop(self):
        while not self._stop.is_set():
            if not self._resume.is_set():
                if self._stop.wait(0.05):
                    return
                continue

            started = time.monotonic()
            self._blocking_work()
            with self._lock:
                self._cycle += 1

            remaining = self._period - (time.monotonic() - started)
            if remaining > 0 and self._stop.wait(remaining):
                return

    def _blocking_work(self):
        # Stand-in for a proxy read or an HDF5 write. Stop cannot interrupt
        # this call. It takes effect at the next flag check above.
        time.sleep(0.2)


if __name__ == "__main__":
    BackgroundLoop.run_server()
