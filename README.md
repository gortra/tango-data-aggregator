# Tango Data Aggregator

Tango Data Aggregator records values from a Tango control system during an experiment. You choose which values to record, start a run, and every sample is saved together with its time stamp. After the run, the recorded series can be lined up by time and analysed.

```
operator ──> RunConfigurator ──> DataAggregator(s) ──> one folder of data files per run
```

## Tango Controls

[Tango Controls](https://tango-controls.readthedocs.io/) is an open-source control system for scientific instruments and facilities. Every piece of equipment or software service appears as a **device** with a name such as `sys/aggregator/1`. Programs talk to a device by reading and writing its **attributes** (values such as a temperature or a camera image) and by calling its **commands**.

A **device class** defines what a kind of device can do. A **device server** is the program that runs one or more devices. Each device has its own settings, called **properties**, so the same class can, for example, record one experiment on one device and a different experiment on another.

A central Tango database keeps track of all servers, devices, and properties. Programs find it through the `TANGO_HOST` environment variable (usually `host:10000`). The database is part of a Tango installation and is not included in this package.

## What this package provides

The package contains two device classes:

- **`RunConfigurator`** is the device the operator works with. It reads a configuration file that lists what to record, numbers the runs, and starts and stops recording.
- **`DataAggregator`** does the actual recording. It collects the chosen attributes and writes them to disk.

Each aggregator belongs to one configurator, but a configurator can drive several aggregators, for example one per computer that has its own storage. Each aggregator only records the attributes assigned to it. Several configurators, each with its own aggregators, can run side by side for different experiments. The configurator and the aggregators can run on different machines.

Tango offers two ways to get a value, and the aggregator supports both:

- **polling**: the aggregator reads the attribute at a fixed interval;
- **push events**: the device sends a new value whenever it changes.

There is also an optional **config page**, a small web page for building the configuration file by clicking through the devices in the control system, and a **reader** that opens a recorded run in Python (see [Reading a recording](#reading-a-recording)).

## Installation

You need Python 3.11 or newer. The package is installed in parts, called extras, so that each machine only gets what it needs. From a copy of this repository:

```bash
python -m venv .venv
source .venv/bin/activate
pip install '.[server]'
```

| Install | For | Adds |
|---|---|---|
| `pip install .` | reading recordings | NumPy and Zarr (the file format used for the recordings) |
| `pip install '.[server]'` | running the device servers | PyTango (the Python interface to Tango) |
| `pip install '.[gui]'` | the config page | NiceGUI and PyTango |
| `pip install '.[analysis]'` | reading into xarray, pandas, or dask | xarray, pandas, and dask |
| `pip install '.[hdf5]'` | exporting a run to HDF5 | h5py |

Extras can be combined, for example `pip install '.[server,gui]'`. The device servers and the config page need access to a Tango database (through `TANGO_HOST`); reading a recording does not.

If you plan to change the source code, use `pip install -e '.[server]'` instead, so the installed package follows your changes.

If you use conda, you can also install PyTango from conda-forge (`conda install -c conda-forge pytango`). This also gives you Jive and the other Tango tools. Then run `pip install '.[server]'` in that environment.

## Recording a run

### 1. Register and configure the devices

Register a `RunConfigurator` device and one or more `DataAggregator` devices in the Tango database (for example with Jive), and set their properties (see [Device properties](#device-properties)). In particular:

- On the configurator, list the experiments it may record (`allowed_experiments`) and the aggregators it may use (`allowed_aggregators`).
- On each aggregator, set the folder it writes into (`root_directory`).
- Create a folder for each experiment inside each aggregator's `root_directory`. The software does not create these folders itself.

### 2. Start the servers

With `TANGO_HOST` set, start each server with the instance name you registered it under:

```bash
python -m tangods_data_aggregator.DataAggregator <instance>
python -m tangods_data_aggregator.RunConfigurator <instance>
```

### 3. Choose the experiment and the configuration

Set three attributes on the configurator. They are remembered across restarts.

- `name_experiment`: one of the `allowed_experiments`
- `config_file`: the path to the configuration file (see [Choosing what to record](#choosing-what-to-record))
- `polling_period`: the time in seconds between two readings of the polled attributes

### 4. Run

1. `InitializeNewRun()` reads the configuration file, gives the run the next number, and tells each aggregator what to record.
2. `StartRecording()` starts all aggregators.
3. `StopRecording()` stops them and closes the files.

You can stop and start again within the same run; the new data is added to the same files. To begin a new run, call `InitializeNewRun()` again.

## Choosing what to record

### The configuration file

The configuration file is a JSON file with three lists. Each entry has four parts: an **alias** (the name the series gets in the recording), the **device**, the **attribute**, and the **aggregator** that records it.

```json
{
  "attributes_run": [
    ["string_scalar", "sys/tg_test/1", "string_scalar", "sys/aggregator/1"]
  ],
  "attributes_poll": [
    ["double_scalar", "sys/tg_test/1", "double_scalar", "sys/aggregator/1"]
  ],
  "attributes_push": [
    ["short_scalar_ro", "sys/tg_test/1", "short_scalar_ro", "sys/aggregator/1"]
  ]
}
```

- `attributes_run` are read once, when recording starts. Use them for settings that do not change during the run.
- `attributes_poll` are read every polling period, directly from the device.
- `attributes_push` are recorded whenever the device sends a change event. The attribute must be set up to send those events, either through change thresholds in its configuration or by the device itself. An attribute that cannot be subscribed to is skipped, and the aggregator's status names it.

Each alias may appear only once in the whole file, because it is how you find a series after the run. Every aggregator named in the file must be listed in the configurator's `allowed_aggregators`. This example is also the file used by the integration test, `tests/integration/run.json`.

### The config page

Instead of writing the file by hand, you can build it in your browser (requires the `gui` extra):

```bash
python -m tangods_data_aggregator.configui
```

Run this on a machine that can reach the control system, with `TANGO_HOST` set, and open <http://127.0.0.1:8765/>.

- Browse the device tree, tick the attributes you want, adjust their aliases and aggregator, and add them to the file.
- The page checks that aliases are unique, and that push attributes really send change events, before it lets you save.
- It marks unsaved changes and asks before overwriting a file or discarding your edits.
- File paths refer to the machine running the page. Use the same path as the configurator's `config_file`.
- `--config-dir <directory>` restricts loading and saving to the JSON files in one folder. Use it whenever other people can reach the page over the network.
- `--host` and `--port` change the address the page listens on (by default only the local machine, `127.0.0.1`).

The page only edits files. It does not talk to the configurator or start a run.

## What gets recorded

Each aggregator writes one Zarr store per run. A Zarr store is a folder of compressed array files that can be opened from Python and other languages. The location is:

```
<root_directory>/<experiment>/run_<N>/<aggregator device name>.zarr
```

Inside, every alias has its own group:

```
data_run/<alias>/       run attributes, one sample each
data_recorded/<alias>/  polled and push attributes
```

Each group holds three arrays of equal length:

- `data`: the values. One entry per sample: a single number or text, a 1D array (spectrum), or a 2D array (image).
- `timestamp`: the time the device took the value, in seconds since 1970 (Unix time).
- `quality`: the Tango quality of each sample: 0 valid, 2 alarm, 3 changing, 4 warning.

Some details:

- Values keep their Tango type, so a `DevShort` is stored as a 16-bit integer and a `DevFloat` as a 32-bit float. Enums are stored as numbers, and their labels are kept in the group's `enum_labels` attribute.
- If a reading fails or is invalid, there is simply no sample for it. A push attribute that does not change produces no samples, which is not an error.
- If a sample's shape differs from the first one (for example an image of a different size), it is skipped and the aggregator's status names it.
- The store also records information about the run: `time_start`, `time_stop`, `name_experiment`, `run_number`, `poll_period`, `size_buffer_stream`, and `chunk_bytes`. Each group records its `attribute_id` and `attribute_type`.
- `format_version` names the version of this layout. A store is only continued by an aggregator that writes the same version.

### About time stamps

The series are stored separately on purpose: after the run you combine them by sorting on their time stamps. Keep in mind that each time stamp comes from the clock of the computer running the device that produced the value. If those computers keep their clocks in sync over the network (NTP), time stamps from different machines agree to within a few milliseconds. Don't expect a finer comparison between devices on different machines than that.

## Reading a recording

The package includes a reader. It opens all the stores of a run as one collection, so you don't need to know which aggregator recorded which series: every series is found by its alias. The plain install (`pip install .`) is enough to read into NumPy. For xarray, pandas, and dask, install the `analysis` extra; for HDF5 export, the `hdf5` extra.

```python
from tangods_data_aggregator import list_runs, open_run, run_path

list_runs("/data", "demo")                   # [1, 2, 3]
run = open_run(run_path("/data", "demo", 3))  # /data/demo/run_3, every store in it
run.info()                                   # time window, settings, and every alias with its shape and sample count
```

### Finding series

- `run.aliases` lists all series. `run.run_aliases`, `run.polled_aliases`, and `run.pushed_aliases` list them by kind, and `run.attribute_id("temperature")` gives the Tango attribute behind an alias.
- `run.run_values()` gives the run attributes as a dictionary, alias to value.
- `run.select("temp*")` keeps the series whose alias or attribute id matches a pattern (`*` matches anything); `run.deselect(...)` drops them. A list of patterns works too, for example `run.select(["temperature", "sys/tg_test/1/*"])`.
- `run.select_time(start, stop)` keeps the samples from `start` up to, but not including, `stop`. Times can be Unix seconds, Python `datetime`s, or text such as `"2026-12-11T10:15:00"`; times without a time zone are UTC. Run attributes are always kept.
- Selecting gives a new collection and leaves `run` as it was, so selections can be chained: `run.select("cam*").select_time(t0, t0 + 60)`.
- `open_run(path, include="sys/aggregator/2")` opens the stores of only some aggregators.

### Getting the data

There is one method per output format:

| Method | Gives | Needs |
|---|---|---|
| `run.get_numpy("temperature")` | `(data, timestamp, quality)` as NumPy arrays, time in Unix seconds | – |
| `run.get_array("camera")` | an xarray `DataArray` with dimension `time` (and `x` for a spectrum, `y` and `x` for an image) | `analysis` |
| `run.get_series("temperature")` | a pandas `Series` of one scalar series, indexed by time | `analysis` |
| `run.get_dataframe(["temperature", "pressure"])` | a pandas `DataFrame`, one column per scalar series | `analysis` |
| `run.get_dask_array("camera")` | a dask array that reads the files only when computed | `analysis` |

```python
temperature = run.get_array("temperature")
valid = temperature[temperature.quality == 0]   # quality travels with each sample

frame = run.get_dataframe(["temperature", "pressure"])
frame.interpolate(method="time")                # one row per time stamp, NaN where a series had no sample

images = run.get_array("camera", lazy=True)     # large image series, read on demand
mean_image = images.mean("time").compute()
```

Some details:

- In xarray and pandas, time is a `datetime64` in UTC. `get_numpy` gives Unix seconds.
- In `get_array`, the Tango quality is the `quality` coordinate (0 valid, 2 alarm, 3 changing, 4 warning); `get_array(alias, quality=False)` leaves it out. Invalid readings are already missing.
- Enums stay numbers. Their labels are in `get_array(alias).attrs["enum_labels"]`, together with the `attribute_id`.
- `get_dataframe()` without aliases takes every polled and pushed scalar series. If one series has two samples with the same time stamp, the frame keeps the last.
- Samples are returned in the order they were recorded.

### Exporting to HDF5

`run.write_hdf5("run_3.h5")` writes the selected series and time window to one HDF5 file with the same groups as the Zarr stores (`data_run/<alias>/` and `data_recorded/<alias>/`, each with `data`, `timestamp`, and `quality`). The run information is kept as attributes. It needs the `hdf5` extra.

### Format version

Each store carries a `format_version`. The reader refuses a store whose version it does not know and asks you to update the package. Recordings of the earlier HDF5-based aggregator are not supported.

## Reference

### Device properties

Set these in the Tango database before starting the servers.

**`RunConfigurator`**

| Property | Default | Meaning |
|---|---|---|
| `allowed_experiments` | – | Experiments the operator may choose. Each needs an existing folder in every aggregator's `root_directory`. |
| `allowed_aggregators` | – | Aggregators this configurator may use. A configuration file naming any other aggregator is rejected. |
| `last_run_number` | 0 | The last run number given out. The device updates it itself, so numbering continues after a restart. The first run is 1. |

**`DataAggregator`**

| Property | Default | Meaning |
|---|---|---|
| `root_directory` | – | Folder on this machine that contains the experiment folders. |
| `buffer_size` | 1000 | How many push events per attribute can wait to be recorded. Further events are dropped. This counts events, not bytes: 1000 events of a 1 MB image use 1 GB of memory. |
| `chunk_size` | 16 | Size in MB of each data file, before compression. |
| `flush_interval` | 10 | Seconds between saves of the data still in memory. If the server crashes, at most this much data is lost. |

### Status attributes

**`DataAggregator`**

- `file_path`: the run folder. `file_name`: the store's folder name, built from the full device name so that two aggregators ending in `/1` don't collide.
- `file_size`: size of the store on disk in MB, updated after each save.
- `pending_size`: recorded data in MB still waiting in memory. It is measured before compression, so it can be larger than what the next save adds to `file_size`.
- `cycle_duration`: average time in ms to collect one round of values (writing to disk is not included).
- `buffer_load`: how full the fullest push-event queue was in the last round.
- `polling_period`: the polling period of the current run.

**`RunConfigurator`**

- `run_size`: the sum of the aggregators' file and pending sizes. Aggregators that don't respond are left out.
- `run_duration`: seconds since `StartRecording()` while recording.
- `run_number`: the last run number given out.
- `configuration`: the accepted configuration, as JSON, one entry per aggregator.

### Step by step, and when something goes wrong

`InitializeNewRun()` is a shortcut for two commands, which you can also call yourself:

- `LoadConfiguration()` checks the file. If it is valid, the status lists each aggregator with how many run, poll, and push attributes it got, and `configuration` shows the result. If not, the status explains why, and nothing changes. Fix the file and load it again.
- `ApplyConfiguration()` gives the run a new number and sends each aggregator its part. Each aggregator then creates its `run_<N>` folder. A new number is used every time, even if the previous run recorded nothing.

If applying fails for some aggregators, the run number is still used up, since the others have already created their folders. Fix the problem and apply again. `StartRecording()` is only possible after a successful apply.

If starting or stopping fails, the configurator goes into the `FAULT` state and reports the error. Once the aggregators can be reached again, call `StopRecording()` to return to `ON`.

Runs are never deleted by the software, and run numbers only go up.

## How storage works

This section is for readers interested in the internals.

- Both device classes are built on Python's asyncio. Reading values and writing files happen in parallel, so one slow device does not hold up the others.
- The aggregator keeps recorded samples in memory until they fill a chunk of `chunk_size` MB, then writes that chunk as one compressed file (Zarr uses zstd compression). TangoTest spectra shrink 5 to 30 times; noisy images about 1.7 times.
- Writing happens in a separate background task, so saving never delays the next reading.
- Every `flush_interval` seconds, and when recording stops, the incomplete last chunk of each series is saved as well. The store can therefore be opened during a run and is never more than one interval behind.
- With the default settings, each series uses at most about 16 MB of memory. As an example, a 1000-point spectrum of doubles recorded at 0.5 MB/s produces about 120 files per hour.
- Polled attributes are read directly from the device, not from Tango's polling cache.
- The polling loop aims at a fixed period. If one round takes too long, the next one starts as soon as possible, without trying to catch up with a burst of extra readings.
- Stopping closes the store but does not convert it. An HDF5 file can be produced afterwards with the reader's `write_hdf5`.

## Tests

### Unit tests

```bash
pip install '.[tests,server,gui,analysis,hdf5]'
pytest
```

The unit tests in `tests/unit` start the devices without a Tango database and record from a small test device. They also run on GitHub Actions on every push. On networks with slow reverse DNS lookups (for example Docker networks behind a home router), each test server can take about 20 seconds to start instead of under one.

### Integration test (Docker)

The integration test starts a complete small Tango system in Docker: a database, a TangoTest device, a configurator, and an aggregator. It records a few seconds of data, checks the result, and then starts a second run.

```bash
cd tests/integration
./run.sh
```

More details, including how to keep the system running and look at it in Jive, are in `tests/integration/README.md`.

## License

Copyright 2024-2026 Rafael Gort. This project is released under the GNU General Public License, version 3 or any later version. The license text is in `LICENSE`.
