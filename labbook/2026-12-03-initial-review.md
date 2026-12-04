# 2026-12-03 — Initial review

First pass over `tango-da` (version 2.0). This note records what the package is inside the Tango Controls ecosystem, how the two device classes behave, and the problems found by reading the code. Nothing here has been fixed yet.

## What this repository is

`tango-da` is a small run-based data-acquisition layer on top of Tango Controls. It was written at INFICON. The experiment/run file layout is inspired by the scheme used at European XFEL. XFEL's control system is Karabo, so the borrowed idea is the data organization, not any XFEL Tango code.

Tango is the distributed control system used at most synchrotron labs and many FELs. Hardware and software are exposed as devices. Each device has attributes, commands, properties stored in the Tango database, and a state (`INIT`, `ON`, `RUNNING`, `FAULT`, …). Clients talk to devices through proxies. A value can be read synchronously, or the server can push events (change, periodic, archive, data-ready) over ZeroMQ. A change event only arrives if the source attribute is set up for it: the server polls it with absolute and relative change thresholds, or the device code calls `push_change_event`. PyTango can host device servers in several green modes. Both classes in this package use `tango.GreenMode.Asyncio`.

Two other Tango tools cover nearby jobs and are worth keeping distinct from this package:

- **HDB++** is the usual long-term recorder. It subscribes to archive events and writes a continuous, attribute-centric history into TimescaleDB, MySQL, or Cassandra. It has no notion of an experiment or a run.
- **Sardana** is scan-oriented. A macro moves motors, counts detectors, and a recorder writes one NeXus/HDF5 file per scan.

This package is a third pattern. `DataAggregator` and `RunConfigurator` are PyTango device classes that record a chosen set of attributes into one HDF5 file per aggregator, under `<root>/<experiment>/run_N/`. Dependencies are PyTango, h5py, and NumPy (`pyproject.toml`). Python `>= 3.10`.

## How a run works

The operator does not drive the aggregators directly. `RunConfigurator` is the front door.

1. An administrator sets two mandatory device properties before the server starts: `root_directory` and `allowed_experiments`. On `init_device` the configurator creates `<root>/<experiment>/` and `<root>/<experiment>/run_1/` for each allowed name.
2. The user sets `name_experiment` (rejected if it is not in `allowed_experiments`), `config_file`, and `polling_period`. The name, config path, and poll period are memorized attributes.
3. `InitializeNewRun()` loads the JSON config and applies it. `LoadConfiguration()` and `ApplyConfiguration()` do the two halves separately.
4. The config lists attributes in three groups. Each entry is `[label, device, attribute, aggregator-device-name]`.

| Config key | When it is stored | Tango mechanism |
|---|---|---|
| `attributes_run` | Once, at the start of the run (static metadata) | `AttributeProxy.read()` |
| `attributes_poll` | Every poll period | `AttributeProxy.read()` |
| `attributes_push` | Every change event | `subscribe_event(CHANGE_EVENT, buffer_size)` then `get_events()` |

5. Apply finds the highest existing `run_N`. An empty last run is reused; otherwise `run_{N+1}` is created. Each named aggregator receives, through Tango pipes, only the attributes assigned to it, plus `file_path` (the run directory) and `polling_period`.
6. `StartRecording()` calls `Start()` on every aggregator proxy and moves the configurator to `RUNNING`. `StopRecording()` calls `Stop()` and returns to `ON`. `run_size` sums file sizes in the run directory. `run_duration` counts seconds since start while the state is `RUNNING`.

`DataAggregator.Start()` schedules `_da_thread` as an asyncio task and sets the state to `RUNNING`. The thread waits 3 seconds, builds an `AttributeProxy` per attribute (`DAData`), opens the HDF5 file, drops the run-attribute proxies (they have already been written), then loops: sleep for `polling_period`, read or drain every remaining proxy, append to the file.

Output files are `<aggregator-name>_<n>.h5` in the run directory. The name is the last field of the Tango device name. If that filename already exists, the number is incremented. The file has two groups:

- `data_run/<label>/` — scalar datasets `timestamp` and `data`, written once.
- `data_recorded/<label>/` — resizable datasets `timestamp` (shape `(N, 1)`) and `data` (first axis grows). The initial shape comes from `dim_x` / `dim_y` of the first read.

File-level HDF5 attributes: `time_start`, `time_stop` (written on `Stop`), `name_experiment` (parent directory of the run directory), `poll_period`, `size_buffer_stream`. Each attribute group stores `attribute_id` and `attribute_type`.

Published aggregator attributes: `polling_period`, `file_path`, `file_name`, `file_size` (MB), `cycle_duration` (ms, exponential moving average of processing time), `buffer_load` (percent of `buffer_size` occupied by the fullest batch this cycle). `buffer_size` is a device property, default 1000. That size is the client-side event queue. Past it, events are dropped. `buffer_load` is how full the fullest queue was on the last cycle.

## Flagged problems

### 1. Configuration is passed through Tango pipes

`RunConfigurator` writes `attrs_run`, `attrs_poll`, and `attrs_push`. `DataAggregator` reads those same pipes. Pipes are the Tango 9 mechanism for structured data. They are rarely used, awkward from PyTango, and a poor long-term choice. The practical replacement is a JSON string attribute, a `DevEncoded` attribute, or a command argument.

The pipe payload built in `_load_config` is `("Attributes", OrderedDict[label -> [device, attribute, aggregator]])`. On the aggregator side `_da_thread` expects the write-converted form: a list of `{"name", "value"}` entries, with `value[0]` the device and `value[1]` the attribute. The label becomes the HDF5 group name (`attr_key`).

### 2. Blocking calls inside asyncio green mode

Both classes set `green_mode = tango.GreenMode.Asyncio`, so every device in the server process shares one event loop. These calls are synchronous and block that loop:

- `AttributeProxy` construction, `read()`, `subscribe_event`, and `get_events()` in `DAData` and `_da_thread`.
- h5py writes in `_init_file`, `_create_dset`, `_store_data`, and `Stop`.
- `tango.DeviceProxy` construction and `dev_da.Start()` / `dev_da.Stop()` in `RunConfigurator._apply_config` and the start/stop commands.

While one aggregator is inside `_store_data`, no other device on that server can answer a command or publish an attribute. The 3 second `await asyncio.sleep(3.0)` at the top of `_da_thread` exists so `Start()` can return before the heavy subscribe-and-read work begins. Without it, several aggregators in one server make the configurator's `Start()` calls time out. The README's note about the GIL is the smaller half of this: the event loop is blocked even when the GIL is not the limit. The README also says the usual ceiling is network bandwidth rather than CPU time.

The asyncio-friendly path is `tango.asyncio` proxies (and `asyncio.to_thread` for the HDF5 writes, which have no async API).

### 3. Instance state is stored on the class

In PyTango, attributes assigned in the class body are shared by every instance in the process. Instance state has to be created in `init_device`.

`DataAggregator` class body:

- `_var_run`, `_var_poll`, `_var_push` (and they alias the same `_v_init` tuple)
- `_proxy_handles = []`
- `_run_task = None`
- `_name_da`, `_file_number`, `_file_path`, `_file_name`, `_file_size`
- `_poll_period`, `_cycle_duration`, `_n_buffer_current`, `_size_buffer_stream`

`RunConfigurator` class body:

- `_var_run`, `_var_poll`, `_var_push` (again the same initial tuple)
- `_data_aggregators = {}`
- `_group_da = tango.Group("data_aggregators")` — one group object for every configurator instance
- `_config_file`, `_run_number`, `_name_experiment`, `_dir_exp`, `_dir_run`, `_poll_period`, `_time_start`

Writing `self._file_path = ...` or `self._proxy_handles = []` rebinds the name on that instance, so some of these become per-instance after the first write. Until that happens, and for any name that is only ever mutated in place (`.append`, `.add`, item assignment on a dict that was never rebound), every device of that class in the process shares the object. Two aggregators in one server can alias each other's proxy list and run task. That conflicts with the README, which suggests running several aggregators in one server and only splitting servers when a cycle gets too slow.

`_da_thread` does assign `self._proxy_handles = []` before filling it, and `Start` assigns `self._run_task = set()`. Those two are safe after `Start`. The pipe fields and the configurator's group are not.

### 4. Push attributes depend on source-side event setup

`DAData` subscribes with `subscribe_event(CHANGE_EVENT, size_buffer)` and later drains with `get_events`. That integer form is the pull-style subscription: events queue in a client buffer of that size. It only works when the source attribute is polled on its own server with change thresholds set, or when that device pushes events itself. Otherwise `subscribe_event` raises `DevFailed`. The aggregator catches that, appends the attribute id to `attr_fail`, and the status line becomes `Recording. Discard: [...]`. The attribute is then absent from the file, with no separate error record.

Events with `e.err` set are skipped. There is no reconnect if a source disappears after the subscription succeeded.

### 5. Polled reads can return the server cache

`get_data` for run and poll attributes calls `AttributeProxy.read()` with the default source. If the source attribute is itself polled on its server, that read can return the cached value, and the same timestamp is stored again on the next cycle. The timestamp that is stored (`time.totime()`) is the attribute's own Tango time, which is the right clock to keep — it is only meaningful if each read is a new sample.

### 6. Event subscriptions are never removed

`Stop` cancels the task, opens the HDF5 file to write `time_stop`, then `del self._proxy_handles`. `DAData` never calls `unsubscribe_event`. The subscription stays registered on the source server until the proxy is destroyed, and destruction is not explicit. `push_event` on `DAData` is an empty callback and is not used; the code uses the queue form of `subscribe_event` only.

`Stop` also handles `asyncio.CancelledError` and `KeyError` / `AttributeError` locally. Cancelling the task does not wait for `_da_thread` to finish, so a cycle already inside `_store_data` can still be writing when the handles are dropped.

### 7. The poll period drifts

The loop is `sleep(polling_period)`, then `_store_data()`, then update `cycle_duration`. The gap between samples is the configured period plus the processing time of the previous cycle. A slow HDF5 append or a slow remote read stretches every following period. `cycle_duration` is a smoothed processing time (`(previous + this) / 2`), in seconds internally and milliseconds on the attribute, so it does not by itself show the drift.

### 8. String (and other non-numeric scalar) attributes break the resizable datasets

`DAData.data_type` returns `type(value)` for scalars and `value.dtype` for spectra and images. `_create_dset` uses that as the h5py `dtype` of a resizable dataset, and only for poll and push attributes. h5py accepts NumPy dtypes there. A Python `str` (Tango `DevString`) does not work as the dtype of a resizable dataset. Run attributes are written with `data=val` in one shot, so a string metadata field can succeed. The same string in `attributes_poll` or `attributes_push` fails while the file is being created.

`_create_dset` also indexes `get_data()[0]` with no check. A failed first read (`data_new == []`) raises `IndexError` during startup.

`data_shape` always starts with a leading 1 (the sample axis). A scalar becomes `(1,)`, a spectrum `(1, dim_x)`, an image `(1, dim_y, dim_x)`. `maxshape` is `(None,)` plus the rest, so only the sample axis grows. A later sample with a different spectrum length or image size will not fit the dataset created from the first sample.

### 9. Errors are swallowed

`get_data` stores `DevFailed` / `ConnectionFailed` on `last_error` and ignores `DevError`. `_store_data` logs `last_error` and, when a batch is empty, adds the label to the status string `Recording. Problem occurred: ...`. The value is simply missing from the file for that cycle. Poll attributes produce one sample per successful read, so a failed read leaves a gap with no placeholder. Push attributes produce one sample per queued event, so a quiet source and a broken source look the same: `n_new == 0`.

`RunConfigurator` start/stop set `FAULT` when a proxy raises, then fall through and set `RUNNING` or `ON` anyway. The fault state does not stick.

### 10. Smaller issues

- The README tells the user to run `.tango_da/dserver/DA.py` and `.tango_da/dserver/RunConfigurator.py`. There is no `dserver` directory. The servers are the `if __name__ == "__main__"` blocks at the bottom of `tango_da/DataAggregator.py` and `tango_da/RunConfigurator.py`, which call `run_server()`. The instance name still has to be registered in the Tango database.
- `_group_da` is filled in `_apply_config` and only used to build the status string from `get_device_list()`. `Start` and `Stop` are invoked one proxy at a time. The comments say the group will be used once documentation is available. Devices are added to the group on every apply and never removed, so a second run with a different config keeps stale members. Because the group lives on the class, those members also survive across instances.
- `is_stop_allowed` in `DataAggregator.py` is defined and never referenced. `Start` uses `is_start_allowed` (state must be `ON`). `Stop` has no `fisallowed` guard. On the configurator, `is_cmd_allowed` (state `ON`) gates init, load, apply, and start. `StopRecording` is always allowed.
- `is_start_allowed` and `is_stop_allowed` are the same function.
- The only test (`tango_da/test/test_lib.py`) is `assert tda.__version__ is not "0.0.0"`. `is not` compares identity, not equality. It passes only when the installed package version happens to be the same interned literal, and it fails the style of a real assertion. Version `0.0.0` is the fallback in `tango_da/__init__.py` when the distribution is not installed.
- `_init_file` derives `name_experiment` from `file_path.split("/")[-2]`, i.e. the parent directory name. That matches the configurator's `<experiment>/run_N` layout and is wrong if `file_path` is set by hand to something else.
- `Stop` writes `time_stop` with `time.time()` (local Unix time, float seconds). Samples use Tango `time.totime()`. The two clocks are only comparable if the Tango time is also Unix time.
- A push batch stores `n_new` samples and updates `_n_buffer_current` to the max batch length seen this cycle. `buffer_load` divides that by `_size_buffer_stream`. It measures the last drain, not the high-water mark inside the queue between cycles.

## Code map

| Piece | Where |
|---|---|
| Package exports and version | `tango_da/__init__.py` |
| Aggregator device, `DAData`, HDF5 writing | `tango_da/DataAggregator.py` |
| Configurator device, JSON loading, run directories | `tango_da/RunConfigurator.py` |
| Version smoke test | `tango_da/test/test_lib.py` |
| Operator-facing description and example config | `README.md` |

## Not done in this session

Review only. No code was changed. The items above are the list to work from.
