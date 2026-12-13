# What gets recorded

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

## About time stamps

The series are stored separately on purpose: after the run you combine them by sorting on their time stamps. Keep in mind that each time stamp comes from the clock of the computer running the device that produced the value. If those computers keep their clocks in sync over the network (NTP), time stamps from different machines agree to within a few milliseconds. Don't expect a finer comparison between devices on different machines than that.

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
