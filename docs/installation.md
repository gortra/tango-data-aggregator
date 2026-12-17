# Installation

You need Python 3.11 or newer. The package is installed in parts, called extras, so that each machine only gets what it needs. From a copy of this repository:

```bash
python -m venv .venv
source .venv/bin/activate
pip install '.[server]'
```

| Install | For | Adds |
|---|---|---|
| `pip install .` | reading recordings | NumPy and Zarr (the file format used for the recordings) |
| `pip install '.[server]'` | running the device servers | PyTango (the Python interface to Tango) |
| `pip install '.[gui]'` | the config page | NiceGUI and PyTango |
| `pip install '.[analysis]'` | reading into xarray, pandas, or dask | xarray, pandas, and dask |
| `pip install '.[hdf5]'` | exporting a run to HDF5, and reading such a file | h5py |
| `pip install '.[docs]'` | building this documentation | MkDocs Material |

Extras can be combined, for example `pip install '.[server,gui]'`. The device servers and the config page need access to a Tango database (through `TANGO_HOST`); reading a recording does not.

If you plan to change the source code, use `pip install -e '.[server]'` instead, so the installed package follows your changes.

If you use conda, you can also install PyTango from conda-forge (`conda install -c conda-forge pytango`). This also gives you Jive and the other Tango tools. Then run `pip install '.[server]'` in that environment.

## Documentation

The published docs are at [tango-data-aggregator.readthedocs.io](https://tango-data-aggregator.readthedocs.io/). To build them locally:

```bash
pip install -e '.[docs]'
mkdocs serve
```

Then open <http://127.0.0.1:8000/>. To write a static site into `site/`, run `mkdocs build`.
