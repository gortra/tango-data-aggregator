# 2026-12-03 — Running the background-loop examples

Two minimal device servers, same behavior, different way of hosting the loop.

| | Thread | Asyncio |
|---|---|---|
| File | `examples/background_loop.py` | `examples/background_loop_asyncio.py` |
| Device class | `BackgroundLoop` | `BackgroundLoopAsync` |
| Port used below | 45632 | 45633 |
| Device name | `lab/loop/1` | `lab/loop/1` |

Both export one device with commands `Start`, `Pause`, `Resume`, `Stop` and attributes `cycle` (samples taken) and `period` (seconds between samples, default 0.5). Each sample spends 0.2 s in a blocking call. `Start` returns while that call is still going, so `Pause` and `Stop` can be issued during it.

No Tango database is required. `-nodb` keeps the device out of the Tango DB, `-port` is the port the server listens on, and `-dlist` is the device name to export. The first argument (`lab`) is the server instance name.

Use the environment that has PyTango installed. On this machine that is `/home/rafael/Environments/tango-da`. From the repository root:

```bash
source /home/rafael/Environments/tango-da/bin/activate
```

## Thread example

Terminal 1, the server:

```bash
python examples/background_loop.py lab -nodb -port 45632 -dlist lab/loop/1
```

Leave it running. Terminal 2, a client:

```bash
python - <<'PY'
import time
import tango

dev = tango.DeviceProxy("tango://127.0.0.1:45632/lab/loop/1#dbase=no")
print(dev.State(), dev.Status())

dev.Start()
time.sleep(1.0)
print("running", dev.State(), "cycle", dev.cycle)

dev.Pause()
held = dev.cycle
time.sleep(1.0)
print("paused", dev.State(), "cycle", held, "->", dev.cycle)

dev.Resume()
time.sleep(1.0)
print("resumed", dev.State(), "cycle", dev.cycle)

dev.Stop()
print("stopped", dev.State(), "cycle", dev.cycle)
PY
```

`#dbase=no` belongs on the URL. It tells the client not to look the device up in the Tango database.

What a healthy run looks like: `Start` and `Pause` return in about a millisecond, `State` goes `ON` → `RUNNING` → `STANDBY` → `RUNNING` → `ON`, and `cycle` stays still while the state is `STANDBY`. `Stop` can take a fraction of a second, because it waits for the current 0.2 s slice to finish.

Stop the server with Ctrl-C in terminal 1.

## Asyncio example

Same session, different file and port. The two servers can run at the same time; the ports are the only thing that must differ.

Terminal 1:

```bash
python examples/background_loop_asyncio.py lab -nodb -port 45633 -dlist lab/loop/1
```

Terminal 2:

```bash
python - <<'PY'
import time
import tango

dev = tango.DeviceProxy("tango://127.0.0.1:45633/lab/loop/1#dbase=no")
print(dev.State(), dev.Status())

dev.Start()
time.sleep(1.0)
print("running", dev.State(), "cycle", dev.cycle)

dev.Pause()
held = dev.cycle
time.sleep(1.0)
print("paused", dev.State(), "cycle", held, "->", dev.cycle)

dev.Resume()
time.sleep(1.0)
print("resumed", dev.State(), "cycle", dev.cycle)

dev.Stop()
print("stopped", dev.State(), "cycle", dev.cycle)
PY
```

The trace matches the thread server. `cycle` advances while `RUNNING`, holds while `STANDBY`, and stops for good after `Stop`.

## Changing the period

`period` is in seconds. A longer value makes it obvious that `Stop` does not wait for the whole period, only for the current 0.2 s slice:

```python
dev.period = 2.0
dev.Start()
dev.Stop()
```
