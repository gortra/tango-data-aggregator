# 2026-12-04 — HDF5, Zarr, and Parquet for this acquisition

Comparison of the three formats against the runs this package actually records. No code was changed.

## The workload

A typical deployment is 4 device servers, 2 aggregator devices each. Per device:

- about 25 run attributes, written once
- about 25 polled attributes, period usually 3 s
- 5–10 push attributes

Push streams are mostly scalars at about 20 ms and spectra at about 50 ms. Cameras have been used at about 30 fps. The arrays of one device grow independently of each other, and the number of timestamped samples gets large. Several servers on one host write distinct files. Two devices in one server share a process.

## The three formats

Zarr fits this recording. HDF5 is the file other tools already open. Parquet fits the scalar streams and fits spectra and frames poorly.

| | HDF5 | Zarr | Parquet |
|---|---|---|---|
| What a run looks like | One file, groups, one dataset per attribute | One directory, same groups, one array per attribute | One table per attribute. A directory of files if they are rolled |
| Scalars, spectra, frames | All native | All native | Scalars are native. Fixed-length spectra go in as fixed-size lists. Frames are blobs |
| Appending during a run | Resize the dataset, keep the file open | Append along the time axis. Data lands in chunks | Append row groups to an open writer |
| Crossing 1 GB | Close the file, open the next one. A virtual dataset can stitch them later | Keep one array. Set the chunk/shard size near 1 GB and let the store roll underneath | Close the file so the footer is written, open the next one |
| Two devices in one server | One process-wide lock. A clash aborts the process | Separate arrays, no shared C lock. A bad write raises | Separate files, no shared lock. A bad write raises |
| Two servers on one host | Safe, provided they do not open the same file | Safe for the same reason | Safe for the same reason |
| Process killed mid-write | The open file can be unreadable | Loses the chunk that was being written. Earlier chunks stay valid | An unclosed file has no footer and is unreadable. Closed segments are fine |
| Reading one attribute back | Excellent, including slices of a spectrum or a frame | Excellent, same kind of slice | Excellent for scalars. Slicing along a spectrum or a frame is awkward |
| Who opens it today | MATLAB, Python, Igor, Origin, NeXus tools | Python, xarray. Other languages exist and are less common in labs | DuckDB, Polars, pandas, Spark |

## What decides it at these rates

Zarr already does "keep streaming, roll the storage" without a file per read. A chunk is the unit that gets written. A v3 shard packs many chunks into one larger file, which is the knob to set near 1 GB. A scalar at 50 Hz produces tiny chunks, and sharding stops that from becoming a directory of millions of files. A camera at 30 fps produces chunks that are naturally large. A reader can open yesterday's chunks while today's shard is still growing.

Parquet becomes a valid file only when the writer closes it and writes the footer. Rolling every 1 GB works: each finished segment is durable, and a crash costs the segment that was still open. That is acceptable for scalars, and DuckDB will bin those timestamps without extra code. It is a bad home for a spectrum that needs slicing at one wavelength, and a worse one for a frame.

HDF5 remains the file to hand to someone who asks for HDF5. Recording straight into it means living with the process-wide lock, or with the one-writer-thread discipline. Either is reasonable for a converter that runs after the aggregators have stopped, one process per file.

## Choice

Use Zarr as the format the aggregators write. Keep Parquet as an export for the scalar and run attributes when a table tool is the consumer. Produce HDF5 the same way, after the run, when a collaborator needs it.
