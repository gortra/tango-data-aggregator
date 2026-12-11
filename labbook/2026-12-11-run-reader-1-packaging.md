# 2026-12-11 — Run reader, step 1: packaging

Step 1 of the plan in `2026-12-11-run-reader.md`.

- `pyproject.toml`: the plain install is `numpy` and `zarr>=3,<4`. Extras: `server` (PyTango), `gui` (NiceGUI and PyTango), `analysis` (xarray, pandas, `dask[array]`), `hdf5` (h5py), `tests` (pytest).
- `tangods_data_aggregator/__init__.py` loads `DataAggregator` and `RunConfigurator` through a module `__getattr__`. Importing the submodule binds the module object to the same name in the package, so `__getattr__` stores the class in `globals()` afterwards; without that, a second access would return the module.
- `tests/unit/test_lib.py` checks in a subprocess that the package and `store` import with `tango` blocked.
- The integration Dockerfile installs `.[server,gui]`. CI installs `.[tests,server,gui,analysis,hdf5]`, so the reader tests run there with every format.
- README: an install table, one row per extra. The test command installs all extras.
- `tango_docker/setup_develop/README.md` (separate repository) says which extras the image gets. That edit is not committed here.

Test environment: `~/Environments/tango-data-aggregator`, installed with `pip install -e '.[tests,server,gui,analysis,hdf5]'`.

Next: step 2, `format_version` in the writer.
