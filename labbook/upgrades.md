# Upgrades

Review of v3.0 and the changes agreed on 10 December 2026. Items 1 to 7 are implemented on the branch `cursor/store-write-path-e436`. Notes on what changed are under each item.

## Scope of the data rates

The aggregator is for the rates a normal Tango system produces. A typical setup is a few aggregators that together record about 100 run attributes, about 100 polled attributes at 1 to 3 s, and about 20 pushed attributes with events every 15 to 150 ms. Most of these are scalars and spectra. Images are small, in the range of the TangoTest images (50 by 50 here).

Large images at a high frame rate are out of scope. An earlier attempt with a fast camera was at the limit of what the interfaces could carry. Those images belong on the detector's own server, for example LImA, which writes them itself. A run can record the file name and frame number from that server instead of the pixels.

## 1. Store write path

The store currently uses Zarr 3 shards of about 1 GB. A shard is one file, and an update to a shard that is not full rewrites the whole file. The aggregator appends every cycle, so each append rewrites everything that series has written since its current shard began. The cost grows with the length of the run. A scalar series never fills a 1 GB shard. A long run should show `cycle_duration` climbing.

Smaller shards reduce how much is rewritten, but it still happens every cycle. The fix is in the write path:

- No sharding. The chunk is the file. Each series gets a chunk of fixed byte size, for example 16 to 64 MB. `_chunking` already sizes chunks by bytes.
- Each series keeps its current chunk in memory and writes it once when it is full. A finished chunk is never touched again.
- Every N seconds, and at `Stop`, the partial last chunk is written. That rewrites one small file per series. A crash loses at most N seconds.
- Two device properties, for example `chunk_size_mb` and `flush_interval` (default about 10 s).
- Memory is about the number of series times the chunk size. Twenty fast series at 16 MB is about 320 MB. Report it, the way `buffer_load` reports the event queue.

Example: a 1000-point double spectrum pushed every 15 ms is about 0.5 MB/s, about 2 GB per hour. With 16 MB chunks that is about 120 files per hour for that series. The 1 GB file limit from the HDF5 version becomes the chunk size. The store is a directory and has no single large file.

Reading a run while it is written becomes possible:

- Finished chunks do not change.
- The array length is in a small metadata file. A reader has to reopen the array to see new samples.
- `timestamp` and `data` are written one after the other. A reader stops at the shorter of the two. The store should write `data` before `timestamp`, or check both lengths when it reopens.
- The partial chunk is rewritten on each flush. Check whether Zarr's local store writes through a temporary file and a rename. If not, the aggregator should, so a reader never sees half a file.

`buffer_size` counts events, not bytes. That is acceptable for small images, but it should be documented. A queue of 1000 events of a 1 MB image is 1 GB.

### Measurement first

A script under `tests/benchmark/`, not collected by `pytest`, with no Tango. It feeds `RunStore` synthetic NumPy data in the aggregator's append pattern:

- a scalar every 1 s
- a 1000-point double spectrum every 15 ms
- a 50 by 50 image at the TangoTest rates

For each series, as the run grows: time per append, bytes actually written (from `/proc/self/io`), number of files, memory. Then the same data through a buffered whole-chunk version. Run it on the disk a recording would use. The numbers set the default chunk size and flush interval.

### Done

`RunStore` now buffers per series and writes whole chunks without sharding. It flushes partial chunks through `flush()` and at `close()`. Zarr's local store writes each file under a `.partial` name and renames it, so no extra step is needed. `data` is written before `timestamp`, and a reopen trims the longer of the two. The aggregator has the properties `chunk_size` (MB, default 16) and `flush_interval` (s, default 10) and the attribute `pending_size`. `file_size` is now measured after each flush instead of every cycle.

`python tests/benchmark/bench_store.py --seconds 120` on a laptop SSD, same data for both:

| Write path | Logical | Written | Amplification | ms per cycle |
|---|---|---|---|---|
| v3.0, 1 MB chunks, 1 GB shards | 72.6 MB | 4113 MB | 56.6, growing with the run | 108 at the end |
| buffered, 16 MB chunks, flush 10 s | 72.6 MB | 201 MB | 2.8, bounded | about 11 |

The remaining amplification comes from rewriting the partial chunks at each flush. It is bounded by the chunk size, and a longer `flush_interval` lowers it.

### After the first deploy test

On the deploy overlay `cycle_duration` was 15 to 30 ms and jumped to 150 to 250 ms on every flush. The cost was per series, not per byte: 17 near-empty spectra took 210 to 300 ms. Each series looked up its group and arrays, and each append read the partial chunk back before rewriting it. Now the array handles stay open, and the samples of the current partial chunk stay in memory, so the chunk is rewritten from its start without a read: about 95 ms for the same 17 series. The rest is Zarr's own overhead of about 2 ms per write. Zarr's async API did not help (about 90 ms). So the writes moved out of the poll loop: `append_recorded` only buffers, and a writer task calls `write_full` when a chunk is full and `flush` every `flush_interval`. The store locks between buffering and writing.

`pending_size` grew past what a flush added to `file_size`. Zarr compresses each chunk with zstd. In run 5, aggregator 1 had 142 MB of samples in 5 MB on disk. Most of it was an almost uniform 251 by 251 image, about 200 times smaller. The TangoTest images compressed about 1.7 times.

Integer scalars were stored as `int64`, because PyTango returns Python numbers. The aggregator now reads the Tango type from the attribute config at start, and the store casts to it.

## 2. A failed load locks the configurator

A bad `config_file`, or an apply error, sets `RunConfigurator` to `FAULT`. `LoadConfiguration`, `ApplyConfiguration`, and `InitializeNewRun` are only allowed in `ON`, so the operator has to call `StopRecording` or `Init` before trying again. A load error is an operator mistake. Keep the state `ON` and put the error in the status. The README describes a failed load without mentioning `FAULT`.

Done. A load, apply, or run-number error keeps `ON` and puts the reason in the status. A failed apply clears the aggregator list, so `StartRecording` is refused until an apply succeeds. `FAULT` is left for a start or a stop that fails, where the aggregators may be in mixed states. Device tests cover it.

## 3. Polled reads one after another

`_cycle` awaits each `read_attribute` in turn. With 100 polled attributes on several hosts, a cycle is the sum of the round trips, and the samples of one cycle are spread over that time. Read them together with `asyncio.gather`.

Done. Polled reads go out together through `asyncio.gather`. Push queues are local and are still read one after another.

## 4. Aggregator details

- `file_size` walks the whole store directory every cycle. Every few seconds is enough.
- `buffer_load` counts the samples kept, not the events that arrived. Error events are left out, so it reads low.
- Attribute quality is dropped. `ATTR_INVALID` becomes a gap, which is fine. `ATTR_ALARM` and `ATTR_WARNING` are stored with no mark. Add a quality array next to `timestamp`.
- An enum is stored as its integer. Put the labels in the group attributes.

Done. `file_size` is measured after each flush (item 1). `buffer_load` counts every event that arrived, errors included. A `quality` array is stored next to `timestamp`, and `enum_labels` is a group attribute, read from the attribute config at start.

## 5. Configurator details

- An apply that fails part-way still uses the run number. The aggregators that accepted the assignment have already created `run_<N>`. Say so in the README.
- `run_size` raises when one aggregator does not answer. Skip it, or return what is known.
- In `InitializeNewRun`, `if self.get_state() == FAULT: return` never runs. `_load_config` raises first.

Done. The README describes the partial apply. `run_size` skips an aggregator that does not answer. The dead check is gone.

## 6. Structure

- `_wait` and the `ON` state check are written in both device modules. Share them.
- `__init__.py` imports both device classes. Importing the config module, which the config page does, loads PyTango and Zarr.
- The section-to-kind mapping is in `DataAggregator.py`, and the same strings are checked again in `store.py`.

Done in part. `is_on` and `resolve` are in `devices.py`. The section-to-kind mapping is `config.KINDS`, used by the aggregator and the store. The package still imports both device classes. A lazy `__getattr__` was tried, but importing the submodule `DataAggregator` replaces the package attribute of the same name with the module. The config page needs PyTango anyway, so only Zarr would be saved.

## 7. Tests and CI

The unit tests cover config parsing, the store, and run numbering. Nothing tests the device state handling: recovery from `FAULT`, a partial apply, a stop timeout. PyTango's `DeviceTestContext` and `MultiDeviceTestContext` run both classes without a database. Item 2 should get its regression test there.

No CI yet. Add a GitHub Actions job that runs `pytest` before the repository is public.

Done. `tests/unit/test_devices.py` runs the configurator, a failing aggregator, and an aggregator recording from a small asyncio source device, all without a database, each in its own process. `.github/workflows/tests.yml` runs `pytest` on Python 3.11 and 3.13. On this machine a test server takes about 20 s to start, because Tango resolves every local address and the Docker bridges have slow reverse DNS.

## Order

1. Benchmark, then the new write path (item 1).
2. Configurator recovery (item 2).
3. Concurrent polling (item 3).
4. The rest.
