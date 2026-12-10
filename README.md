# Tango Data Aggregator

Python Tango device classes that record a chosen set of attributes for the length of a run and store the samples as Zarr.

## Tango Controls

[Tango Controls](https://tango-controls.readthedocs.io/) is a distributed control system for instruments and facilities. Equipment and services show up as **devices**. A client looks up a device by name, then reads attributes, writes attributes, or calls commands.

A **device class** is the reusable definition of that behavior: the attributes, the commands, and the code behind them. A **device server** is the process that runs one or more classes. Each device in that process is one instance of a class. The instance has its own name, `domain/family/member`, and its own **properties**. The class is shared. The properties are what make one instance record one experiment and another record a different one.

In a facility installation a Tango database records the servers, the device names, and the properties. Clients use a short name such as `sys/aggregator/1`. `TANGO_HOST` (usually `host:10000`) is how a process finds that database. The servers in this package are started that way. The database is part of a Tango installation, not of this package.

## The classes in this package

Tango Controls can deliver an attribute in two ways. A client can read it on a period, or the server can push a change event. `DataAggregator` records a chosen set of attributes either way. `RunConfigurator` is the device an operator drives. It can sit on a different host from the aggregators. One aggregator belongs to one configurator. Several configurators can run at once, each with its own aggregators, for different experiments. Several aggregators of one configurator may share a run, and each one writes only the attributes assigned to it.

A run is stored as one Zarr store per aggregator:

```
<root>/<experiment>/run_<N>/<device name>.zarr
```

The administrator creates the experiment directory on the storage that aggregator can write. The configurator does not create it, and it does not need to see that disk. It keeps the run number, which only increases. There is no command to delete a run. Applying a configuration allocates the next number and tells each aggregator the experiment, the number, the poll period, and that aggregator's attributes. The aggregator creates `run_<N>` and, when recording starts, opens the store.

`Stop` closes the store. It does not convert the data. A file in another format can be produced afterwards, from the Zarr store.

Both device classes use asyncio. Reads and event subscriptions go through awaitable PyTango proxies, and Zarr writes run in a worker thread, so a slow sample does not stop the other devices in the same server from answering.

## Installation

Python 3.11 or newer. The package depends on PyTango, NumPy, and Zarr 3. PyTango is the Tango binding and includes the Tango client library. NumPy is the array library the stores are built on. Zarr is the format of a run store.

A running configurator and its aggregators need a Tango database reachable through `TANGO_HOST`. The config page is a client of that same database. Neither the database nor Jive comes with this package.

From a checkout of this repository:

```bash
python -m venv .venv
source .venv/bin/activate
pip install .
```

`pip install .` installs `tangods-data-aggregator` together with PyTango, NumPy, and Zarr. Use `pip install -e .` while you are changing the source, so a running server follows this checkout.

The config page is optional, so the device servers stay free of it:

```bash
pip install '.[gui]'
```

Unit tests are the other extra. `pip install '.[tests]'` installs pytest. The commands are under Tests below.

PyTango is also commonly installed from conda-forge (`conda install -c conda-forge pytango`), which is the usual way to get Jive and the other Tango tools as well. Activate that environment and run `pip install .` there.

## Device properties

Set these before the servers start.

`RunConfigurator`:

- `allowed_experiments`: names the operator is allowed to select. The experiment directory must already exist under each aggregator's root.
- `allowed_aggregators`: device names of the data aggregators this configurator may drive. There is no default list. When the configuration file is read, every aggregator named in it has to be on this list. A device that is not is rejected, and the status names it. No run number is allocated.
- `last_run_number`: the last allocated run. Optional, default 0, so the first run is 1. The device writes this property as it allocates runs. It survives a restart of the configurator.

`DataAggregator`:

- `root_directory`: the directory that contains the experiment directories on this host.
- `buffer_size`: change-event queue length. Optional, default 1000. Events past this are dropped. The queue counts events, not bytes: 1000 events of a 1 MB image are 1 GB.
- `chunk_size`: size of one chunk in MB, before compression. Optional, default 16.
- `flush_interval`: seconds between writes of the partial chunks. Optional, default 10. A crash loses at most this much recorded data.

## Usage

Set `TANGO_HOST` to the database these servers are registered in. The argument is the instance name from that registration. The two servers do not have to be on the same machine.

```bash
python -m tangods_data_aggregator.DataAggregator <instance>
python -m tangods_data_aggregator.RunConfigurator <instance>
```

The operator sets three memorized attributes on the configurator:

- `name_experiment`, which must be one of `allowed_experiments`
- `config_file`, the JSON file below
- `polling_period`, seconds between reads of the polled attributes

Then:

1. `InitializeNewRun()` loads the file, allocates the next run number, and sends each aggregator its assignment.
2. `StartRecording()` starts every aggregator.
3. `StopRecording()` stops them and closes the stores.

`LoadConfiguration()` and `ApplyConfiguration()` are the two halves of `InitializeNewRun()`. `LoadConfiguration()` checks the file. On success the status names each aggregator and how many run, poll, and push rows it received. The read-only `configuration` attribute is that accepted result, as JSON, one object per aggregator. A failed load leaves the attribute as it was, keeps the state `ON`, and reports the reason in the status. Fix the file and load again. `ApplyConfiguration()` sends those rows and always allocates a new number. An empty run is not reused. An apply that fails part-way also keeps `ON` and still uses its number: the aggregators that accepted the assignment have already created `run_<N>`. `StartRecording()` is refused until an apply succeeds.

If a start or a stop fails, the configurator stays in `FAULT` and the command reports the error. `StopRecording()` again, once the aggregators can be stopped, returns it to `ON`.

### Configuration file

Each row is an alias, a device, an attribute, and the aggregator that records it. The alias is the name of the group in the store. The Docker stack loads `tests/integration/run.json`:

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

- `attributes_run` is read once when recording starts. Use it for values that do not move during the run.
- `attributes_poll` is read every poll period, from the device rather than from the Tango polling cache.
- `attributes_push` must produce change events. The source attribute needs absolute or relative change thresholds, or the device has to push the events itself. An attribute that cannot be subscribed is named in the aggregator status and is left out of the store. The config page tries that subscription before it keeps a push row.

An alias appears once in the file, across every list and every aggregator. That name is how a series is found after the run. Two aggregators in one server, or on two hosts, receive only their own rows. Each of those aggregators has to be named in `allowed_aggregators`.

A browser page can build this file. It is the `gui` extra from Installation, so the device servers stay free of it:

```bash
python -m tangods_data_aggregator.configui
```

Run that on a machine that can reach the control system, with `TANGO_HOST` set the same way as any other Tango client, and open <http://127.0.0.1:8765/>. `--host` and `--port` change the bind address; the default host is `127.0.0.1`. The tree opens one level at a time. Tick the attributes you want, edit their aliases and aggregator in the selection table, and add them to the file together. Save refuses a repeated alias, and a push row whose change-event subscription fails. The path you load or save is a path on that machine, the same path you will give the configurator as `config_file`. With `--config-dir <directory>` the page lists the JSON files in that directory and loads and saves only there; use it whenever the page is reachable from other machines. The page marks unsaved changes and asks before it overwrites a file you did not load, or loads over unsaved changes. The page does not talk to `RunConfigurator` and does not start a run.

### What is in the store

```
data_run/<alias>/timestamp
data_run/<alias>/data
data_recorded/<alias>/timestamp
data_recorded/<alias>/quality
data_recorded/<alias>/data
```

`data_run/<alias>/quality` exists as well.

`data_run` holds the run attributes, one sample each. `data_recorded` holds polled and push attributes. All arrays grow on the first axis. A scalar is `(N,)`, a spectrum is `(N, length)`, an image is `(N, height, width)`. Timestamps are the attribute's own Tango time, in Unix seconds. `quality` is the Tango attribute quality as a number: 0 valid, 2 alarm, 3 changing, 4 warning. An invalid reading has no value and is a gap. Numbers keep the attribute's Tango type: a `DevShort` is `int16`, a `DevFloat` is `float32`. An enum is stored as its integer, and its labels are in the group attribute `enum_labels`. The series stay separate so that, after the run, they can be sorted against each other by those timestamps. Strings are variable-length text. A later sample whose shape does not match the first one is skipped and named in the status. A failed poll is a gap: that cycle has no sample. A push attribute with no events in a cycle is quiet, not an error.

Store attributes include `time_start`, `time_stop`, `name_experiment`, `run_number`, `poll_period`, `size_buffer_stream`, and `chunk_bytes`. Each alias group has `attribute_id` and `attribute_type`.

Each chunk is one file, `chunk_size` MB of samples before compression. Zarr compresses every chunk with zstd, so the files are smaller: TangoTest spectra shrink 5 to 30 times, noisy images about 1.7 times. The aggregator keeps recorded samples in memory until they fill a chunk, then writes that chunk once. The writes run in a task of their own, beside the poll loop, so a flush does not delay the next read. Every `flush_interval` seconds, and at stop, it also writes the partial last chunk of each series, so the store can be read during a run and is never more than one interval behind. At the defaults, memory is at most about 16 MB per series. A 1000-point double spectrum at 0.5 MB/s makes about 120 files per hour. Stopping and starting again in the same run reopens the store and appends. A new store belongs to a new run number.

The poll loop aims at a fixed period. If one cycle runs long, the next one starts when it can, and the aggregator does not fire a burst to catch up.

Another point about the post-run data sorting is worth mentioning. Each timestamp is the clock of the device server that produced the attribute. With NTP on the same network, comparison between the stamps is good on the order of milliseconds.

### Aggregator attributes

`file_path` is the run directory. `file_name` is the store directory name, taken from the full device name so two devices that both end in `/1` do not collide. `file_size` is the store size in MB, updated after each flush. `pending_size` is the recorded data in MB that is still in memory, uncompressed, so it can exceed what a flush then adds to `file_size`. `cycle_duration` is the smoothed time in ms to read and buffer one cycle. Disk writes are not part of it. `buffer_load` is how full the fullest event queue was on the last cycle, counting error events too. `polling_period` is the period from the assignment.

The configurator's `run_size` is the sum of those sizes. An aggregator that does not answer is left out. `run_duration` counts seconds since `StartRecording()` while the state is `RUNNING`. `run_number` is the last allocated number.

## Tests

### Unit tests

```bash
pip install '.[tests]'
pytest
```

`pytest` collects `tests/unit` only. `tests/unit/test_devices.py` starts the devices without a database, with PyTango's test contexts, and records from a small source device. The same tests run on GitHub Actions on every push.

Each of those test servers resolves the host's addresses when it starts. On a machine whose network has slow reverse DNS, for example Docker bridges behind a home router, one start takes about 20 s instead of under one.

### Integration test (docker)

The integration stack is a separate command, run from `tests/integration`. The Compose project and the bridge are both named `tango-da-test`. It starts a database, one TangoTest, one configurator, and one aggregator. The configurator does not see the data volume. The check records for a few seconds, opens the Zarr store, and then opens a second run.

```bash
cd tests/integration
./run.sh
```

The check uses `run.json` in that directory, which records three attributes of `sys/tg_test/1`. How the stack is put together, how to leave it running, and how to open it in Jive are described in `tests/integration/README.md`.

## License

Copyright 2024-2026 Rafael Gort. This project is released under the GNU General Public License, version 3 or any later version. The license text is in `LICENSE`.
