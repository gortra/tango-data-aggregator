# Tango Data Aggregator

Tango Data Aggregator records values from a Tango control system during an experiment. You choose which values to record, start a run, and every sample is saved together with its time stamp. After the run, the recorded series can be lined up by time and analysed.

```
operator ──> RunConfigurator ──> DataAggregator(s) ──> one folder of data files per run
```

**Documentation** lives in [`docs/`](docs/index.md). Build it locally with `pip install '.[docs]'` and `mkdocs serve`. After the project is connected to Read the Docs, the same pages will be published there.

## What this package provides

- **`RunConfigurator`** — the device the operator works with: configuration file, run numbers, start and stop.
- **`DataAggregator`** — collects the chosen attributes (polling or push events) and writes them to disk.
- **Config page** (optional) — build the configuration file in the browser.
- **Reader** — open a recorded run in Python (NumPy; optionally xarray, pandas, dask, HDF5).

Several aggregators can belong to one configurator (for example one per machine with storage). See the [overview](docs/index.md) for how this fits into [Tango Controls](https://tango-controls.readthedocs.io/).

## Installation

You need Python 3.11 or newer. From a copy of this repository:

```bash
python -m venv .venv
source .venv/bin/activate
pip install '.[server]'
```

| Install | For |
|---|---|
| `pip install .` | reading recordings (NumPy, Zarr) |
| `pip install '.[server]'` | device servers (PyTango) |
| `pip install '.[gui]'` | config page (NiceGUI, PyTango) |
| `pip install '.[analysis]'` | xarray, pandas, dask |
| `pip install '.[hdf5]'` | HDF5 export |
| `pip install '.[docs]'` | MkDocs Material |

Extras can be combined, for example `pip install '.[server,gui]'`. Use `pip install -e '.[server]'` when changing the source. Conda users can install PyTango from conda-forge first, then `pip install '.[server]'`.

Details: [Installation](docs/installation.md).

## Quick start

1. Register a `RunConfigurator` and one or more `DataAggregator` devices; set their properties and create experiment folders under each aggregator's `root_directory`.
2. Start the servers (`TANGO_HOST` set):

   ```bash
   python -m tangods_data_aggregator.DataAggregator <instance>
   python -m tangods_data_aggregator.RunConfigurator <instance>
   ```

3. Set `name_experiment`, `config_file`, and `polling_period` on the configurator.
4. Call `InitializeNewRun()`, then `StartRecording()` / `StopRecording()`.

Full walkthrough, configuration file format, and config page: [Recording a run](docs/recording.md).

## Reading a recording

```python
from tangods_data_aggregator import list_runs, open_run, run_path

list_runs("/data", "demo")
run = open_run(run_path("/data", "demo", 3))
run.info()
temperature = run.get_array("temperature")   # needs '.[analysis]'
```

More on selection, formats, and HDF5 export: [Reading a recording](docs/reading.md).

## Tests

```bash
pip install '.[tests,server,gui,analysis,hdf5]'
pytest
```

Docker integration test: `cd tests/integration && ./run.sh`. See [Development](docs/development.md).

## License

Copyright 2024-2026 Rafael Gort. This project is released under the GNU General Public License, version 3 or any later version. The license text is in `LICENSE`.
