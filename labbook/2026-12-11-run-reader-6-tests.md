# 2026-12-11 — Run reader, step 6: tests and the integration check

Step 6 of the plan in `2026-12-11-run-reader.md`.

- `tests/unit/test_reader.py` (written along steps 3 to 5) covers two aggregators, run / poll / push, scalar, spectrum, image, enum, strings, a gap, quality, every output format, windows, unsorted times, and HDF5. Added here: reading a store while it is recorded (after `write_full`, after `flush`, and an open `Run` seeing data written later).
- `tests/unit/test_devices.py::test_aggregator_records_poll_push_and_run` now also reads the device's store through `open_run`, so the device-to-reader path is covered without Docker.
- `tests/integration/check_run.py` checks the run with `list_runs`, `run_path`, `open_run`, `info()`, `run_values()`, and `get_numpy()` instead of opening Zarr directly. It needs only the base install, which the image has.

Fix of step 1 found by the full suite: when a test imports `tangods_data_aggregator.DataAggregator` (the submodule) before touching the package attribute, the import system sets the package attribute to the submodule, and `tda.DataAggregator` was the module. The package module now has a `ModuleType` subclass whose `__setattr__` replaces such a submodule by its class. `test_lib.py` checks that order in a subprocess.

Checked: the full unit suite passes (111 tests) in `~/Environments/tango-data-aggregator`. A throwaway venv with a plain `pip install .` has no PyTango, imports the package, reads a run with `get_numpy`, and names the `analysis` extra on `get_array`.

Not run: the Docker integration test (`tests/integration/run.sh`); the agent's shell had no access to the Docker socket. Run it before merging.

Next: step 7, README.
