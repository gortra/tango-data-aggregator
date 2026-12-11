# 2026-12-11 — Run reader, step 4: xarray, pandas, dask

Step 4 of the plan in `2026-12-11-run-reader.md`. All in `tangods_data_aggregator/reader.py`.

- `get_array(alias, quality=True, lazy=False)`: xarray `DataArray`, named after the alias. Dimensions `time`, then `x` for a spectrum, `y`, `x` for an image (Tango's `dim_y`, `dim_x`). `quality` is a non-dimension coordinate on `time`. `attrs`: `attribute_id`, `attribute_type`, `store`, and `enum_labels` for an enum. `lazy=True` puts a dask array behind it; this is an addition to the plan, because a dask array alone has no times.
- `get_series(alias)`: pandas `Series` for scalars, index `DatetimeIndex` named `time`. A spectrum or image raises `ValueError` pointing to `get_array`.
- `get_dataframe(aliases=None)`: outer join of scalar series on time, sorted, NaN where a series has no sample. Default: every scalar polled and pushed series of the selection. If one series has several samples at the same time, the last is kept (a frame row cannot hold two); this is documented in the docstring.
- `get_dask_array(alias)`: `dask.array.from_zarr` on the data array, then the window rows (a slice, or an index array for unsorted times).
- Times are naive UTC `datetime64[ns]`. Unix seconds: `get_numpy`, or `times.astype("int64") / 1e9`.
- Strings (`StringDType` in the store) become Python strings (`object`) for xarray and pandas. NumPy and dask keep `StringDType`.
- Missing libraries: `_optional()` raises `ImportError` naming `pip install 'tangods-data-aggregator[analysis]'`. Only the methods import xarray, pandas, or dask.

Tests in `tests/unit/test_reader.py`: dimensions, coordinates, attrs, quality filtering, enums and strings, lazy arrays, windows, the joined frame, duplicate times, the missing-extra message.

Next: step 5, `Run.write_hdf5(path)`.
