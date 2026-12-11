# 2026-12-11 — Run reader, step 5: HDF5 export

Step 5 of the plan in `2026-12-11-run-reader.md`.

`Run.write_hdf5(path, overwrite=False, compression="gzip")` writes the current selection (aliases and time window) of all stores into one HDF5 file:

- `data_run/<alias>/` and `data_recorded/<alias>/`, each with `data`, `timestamp` (Unix seconds, float64), `quality` (uint8). Group attributes are copied from the store (`attribute_id`, `attribute_type`, `enum_labels`), plus `store`, the store the series came from.
- Root attributes: `format_version` (the store layout it came from), `name_experiment`, `run_number`, `poll_period`, `time_start`, `time_stop` (if stopped), `stores`, and `window_start` / `window_stop` for a time selection.
- Data is copied one Zarr chunk of rows at a time, so a large image series does not have to fit in memory. HDF5 chunks follow the Zarr chunk rows; gzip by default because every HDF5 reader has it; `compression=None` turns it off.
- Strings are HDF5 variable-length UTF-8 (h5py returns bytes).
- The file must not exist (`h5py` mode `w-`) unless `overwrite=True`.
- h5py is imported only here; without it the error names the `hdf5` extra.

Tests: layout and attributes, selection and window, a copy across several chunks with unsorted times, no overwrite by default.

Next: step 6, the remaining tests and `tests/integration/check_run.py` on the reader.
