# 2026-12-11 — A reader for recorded runs

Notes on the decisions taken before writing a reader for the Zarr stores, so they are not forgotten. Nothing is implemented yet.

## Decisions

- **The reader lives in this repository**, as part of `tangods-data-aggregator`. The writer (`store.py`) and the reader then change in the same commit, and the tests write a store and read it back. There is no second release to keep in step.
- **Analysis stays out.** Binning, resampling, and notebook helpers go into a separate data handler package (`tango_data_handler`), which depends on this package and only uses the reader's public functions. See `tango_data_handler/labbook/2026-12-10-old-inficon-data-handler.md` for what the old binning did.
- **A plain install is the reader only.** `pip install tangods-data-aggregator` gives NumPy and Zarr. The device servers need `pip install 'tangods-data-aggregator[server]'`, which adds PyTango. The config page keeps its own extra.
- **Each store records a format version.** The writer adds a root attribute `format_version`. The reader refuses a store whose version it does not know, with a message to update the package.
- **Old recordings are not supported.** The HDF5 files of the earlier aggregator, and the old reader, are not carried over. No backwards compatibility.
- **The model is karabo_data** ([reading files](https://karabo-data.readthedocs.io/en/latest/reading_files.html), now EXtra-data). The old reader followed it as well, but only implemented xarray output. This one should offer xarray, pandas, and dask.

## How karabo_data concepts map onto a run

karabo_data addresses data by *source* (a device) and *key* (a property), and aligns everything on *train IDs*, a shared 10 Hz counter. Here:

- A series is addressed by its **alias**, which is unique in a run across all aggregators. Its `attribute_id` (`device/attribute`) is kept as metadata and can also be used for selection.
- There is no shared counter. Every sample has its own **timestamp** from the source device's clock. Time takes the place of the train ID as the index, and series are combined by sorting or joining on it.
- A run is a directory with one store per aggregator. Opening a run means opening all of them as one collection, the way karabo_data opens a directory of files.

## Planned interface

Module `tangods_data_aggregator/reader.py`, exported from the package root.

Opening:

- `RunDirectory(path)` opens `run_<N>/` with every `*.zarr` in it. An `include` glob limits it to some aggregators.
- `open_run(root, experiment, run)` builds that path, like karabo_data's lookup by proposal and run number.
- `list_runs(root, experiment)` returns the run numbers present.

The collection (`RunData`, the counterpart of `DataCollection`):

- `info()` prints the run window, experiment, run number, poll period, and the aliases by kind.
- `aliases`, `run_aliases`, `polled_aliases`, `pushed_aliases`, and `attribute_id(alias)`.
- `run_values()` returns the run attributes as a dict, alias to value.
- `select(pattern)` and `deselect(pattern)` with globs on aliases (or attribute ids), returning a new collection. `select_time(start, stop)` restricts the time window, the counterpart of `select_trains`.

Getting data, one method per output format:

| Method | Returns | Notes |
|---|---|---|
| `get_array(alias)` | xarray `DataArray` | First dimension `time`; spectrum and image axes keep their own dimensions. Quality as a coordinate, enum labels and the attribute id as attributes. |
| `get_series(alias)` | pandas `Series` | Scalars only, indexed by time. |
| `get_dataframe(aliases)` | pandas `DataFrame` | Several scalar series joined on time; missing values are NaN, as in karabo_data. |
| `get_dask_array(alias)` | dask array | Read lazily from the Zarr chunks, so large image series need not fit in memory. |
| `get_numpy(alias)` | `(data, timestamp, quality)` | No extra dependency. |

Open choices for the implementation: whether time is returned as float Unix seconds or `datetime64` (probably `datetime64` for xarray and pandas, with seconds still available), and whether invalid samples (quality other than valid) are dropped or kept and marked.

Conversion:

- `write_hdf5(path)` writes the selected data to one HDF5 file with the same group layout (needs `h5py`, an extra).

Left out for now: karabo_data's train-by-train iteration (`trains()`), virtual datasets, and data-map caching. The first has no natural counterpart without a shared counter; the others solve problems of many small HDF5 files on a cluster file system.

## Packaging

- `dependencies`: `numpy`, `zarr>=3,<4`.
- Extras: `server` (PyTango), `gui` (NiceGUI, and PyTango, since the page talks to the database), `xarray`, `pandas`, `dask`, `hdf5` (h5py), and `tests`. Possibly one `analysis` extra that bundles xarray, pandas, and dask.
- The reader imports xarray, pandas, dask, and h5py only inside the methods that need them, with a clear message naming the extra when one is missing.
- `tangods_data_aggregator/__init__.py` currently imports both device classes, which imports PyTango. It has to import them lazily, so `import tangods_data_aggregator` works without PyTango.
- Places that install the servers need the new extra: the README, `tests/integration/Dockerfile`, the CI workflow, and `tango_docker/setup_develop/README.md`.

## Steps

1. Packaging: move PyTango to the `server` extra, make the package import lazy, update the Dockerfile, CI, and install docs.
2. Writer: add `format_version` to the store.
3. Reader: opening, catalogue, selection, `info()`, NumPy access.
4. Output formats: xarray, pandas, dask.
5. HDF5 export.
6. Tests: write stores with `RunStore` (all kinds, scalar, spectrum, image, enum, strings, gaps, two aggregators) and read them back in every format. Use the reader in `tests/integration/check_run.py`.
7. README: replace the hand-written Zarr example with the reader, and keep a short description of the layout.
