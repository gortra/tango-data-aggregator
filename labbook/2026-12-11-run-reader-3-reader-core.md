# 2026-12-11 — Run reader, step 3: opening, catalogue, selection, NumPy

Step 3 of the plan in `2026-12-11-run-reader.md`. Module `tangods_data_aggregator/reader.py`; `open_run`, `run_path`, `list_runs`, and `Run` are exported from the package root.

What exists:

- `run_path(root, experiment, run)`, `list_runs(root, experiment)` (directories `run_<N>`, N >= 1, sorted).
- `open_run(path, include="*")`: every `*.zarr` directory in the run. `include` matches the store name with or without `.zarr`; a device name `sys/aggregator/1` is turned into `sys_aggregator_1`. Refused: no matching store, a missing or unknown `format_version` (`reader.FORMAT_VERSIONS = (1,)`), the same alias in two stores, stores that disagree on `name_experiment` or `run_number`.
- `Run` metadata: `path`, `stores`, `experiment`, `run_number`, `poll_period`, `time_start` (earliest), `time_stop` (latest, None while a store has no `time_stop`), `window`.
- Catalogue: `aliases` (run, then polled, then pushed; each sorted), `run_aliases`, `polled_aliases`, `pushed_aliases`, `attribute_id(alias)`, `info()`. `info()` prints, per alias, the attribute id, shape, dtype, and sample count (all from metadata, no data read).
- `select` / `deselect`: a glob or a list of globs on alias or attribute id. `select` raises if nothing matches, so a typo does not give an empty run.
- `select_time(start, stop)`: `start <= t < stop`, either end None; a second call intersects. Accepts Unix seconds, `datetime` (naive = UTC), `datetime64`, ISO strings. Applies to polled and pushed series only; run attributes keep their one sample.
- `run_values()`: alias to value; scalars as Python values, arrays as NumPy.
- `get_numpy(alias)`: `(data, timestamp, quality)`. Every read stops at the shortest of the three arrays, as the writer docstring promises. A contiguous window is read as a slice; unsorted timestamps give an index array and an orthogonal selection.

Decisions taken here, beyond the plan:

- Times are naive UTC everywhere (also the coming datetime64 outputs).
- Samples stay in stored order; the reader does not sort.

Tests: `tests/unit/test_reader.py` builds a run with two aggregators (run, poll, push; scalar, spectrum, image, enum, strings, a gap, a quality) through `RunStore` and reads it back.

Next: step 4, `get_array`, `get_series`, `get_dataframe`, `get_dask_array`.
