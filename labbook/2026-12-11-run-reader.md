# 2026-12-11 — A reader for recorded runs

Notes on the decisions taken before writing a reader for the Zarr stores, so they are not forgotten.

Status: implemented. Each step has its own entry, `2026-12-11-run-reader-<step>-*.md`; the last one lists the open points.

## Decisions

- **The reader lives in this repository**, as part of `tangods-data-aggregator`. The writer (`store.py`) and the reader then change in the same commit, and the tests write a store and read it back. There is no second release to keep in step.
- **Analysis stays out.** Binning, resampling, and notebook helpers go into a separate data handler package (`tango_data_handler`), which depends on this package and only uses the reader's public functions. See `tango_data_handler/labbook/2026-12-10-old-inficon-data-handler.md` for what the old binning did.
- **A plain install is the reader only.** `pip install tangods-data-aggregator` gives NumPy and Zarr. The device servers need `pip install 'tangods-data-aggregator[server]'`, which adds PyTango. The config page keeps its own extra.
- **Each store records a format version.** The writer adds a root attribute `format_version`. The reader refuses a store whose version it does not know, with a message to update the package.
- **Old recordings are not supported.** The HDF5 files of the earlier aggregator, and the old reader, are not carried over. No backwards compatibility.
- **Inspired by karabo_data, not tied to it.** A few ideas from its [reading interface](https://karabo-data.readthedocs.io/en/latest/reading_files.html) are worth having: a run opens as one collection, selecting returns a new collection, and there is one method per output format. Beyond that this is an independent project, much smaller, with no shared code and no aim to match its names or behaviour. The old reader offered xarray only; this one should offer xarray, pandas, and dask.

## How a run is addressed

- A series is addressed by its **alias**, which is unique in a run across all aggregators. Its `attribute_id` (`device/attribute`) is kept as metadata and can also be used for selection.
- Every sample has its own **timestamp** from the source device's clock. Time is the index, and series are combined by sorting or joining on it.
- A run is a directory with one store per aggregator. Opening a run opens all of them as one collection.

## Planned interface

Module `tangods_data_aggregator/reader.py`, exported from the package root.

Opening:

- `open_run(path)` opens `run_<N>/` with every `*.zarr` in it. An `include` glob limits it to some aggregators.
- `run_path(root, experiment, run)` builds that path.
- `list_runs(root, experiment)` returns the run numbers present.

The collection, `Run`:

- `info()` prints the run window, experiment, run number, poll period, and the aliases by kind.
- `aliases`, `run_aliases`, `polled_aliases`, `pushed_aliases`, and `attribute_id(alias)`.
- `run_values()` returns the run attributes as a dict, alias to value.
- `select(pattern)` and `deselect(pattern)` with globs on aliases (or attribute ids), returning a new collection. `select_time(start, stop)` restricts the time window.

Getting data, one method per output format:

| Method | Returns | Notes |
|---|---|---|
| `get_array(alias)` | xarray `DataArray` | First dimension `time`; spectrum and image axes keep their own dimensions. Quality as a coordinate, enum labels and the attribute id as attributes. |
| `get_series(alias)` | pandas `Series` | Scalars only, indexed by time. |
| `get_dataframe(aliases)` | pandas `DataFrame` | Several scalar series joined on time; missing values are NaN. |
| `get_dask_array(alias)` | dask array | Read lazily from the Zarr chunks, so large image series need not fit in memory. |
| `get_numpy(alias)` | `(data, timestamp, quality)` | No extra dependency. |

In `get_array`, `time` is the dimension coordinate (the index used for selecting and aligning). `quality` is a non-dimension coordinate along `time`: one value per sample, carried along when the array is sliced or sorted, and used for filtering (`arr[arr.quality == 0]`) rather than selection. `get_array(alias, quality=False)` leaves it out. Enum values stay integers; their labels are in `attrs["enum_labels"]`.

Time is `datetime64` in xarray and pandas, with Unix seconds still available. Invalid readings are already gaps in the store; warning and alarm samples are kept with their quality.

Conversion:

- `write_hdf5(path)` writes the selected data to one HDF5 file with the same group layout (needs `h5py`, an extra).

Left out: iteration sample by sample across series, virtual datasets, and caching of file maps. None of them is needed for runs of this size.

## Packaging

- `dependencies`: `numpy`, `zarr>=3,<4`.
- Extras: `server` (PyTango), `gui` (NiceGUI, and PyTango, since the page talks to the database), `analysis` (xarray, pandas, dask), `hdf5` (h5py), and `tests`.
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
