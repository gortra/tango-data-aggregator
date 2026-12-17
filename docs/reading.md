# Reading a recording

The package includes a reader. It opens all the stores of a run as one collection, so you don't need to know which aggregator recorded which series: every series is found by its alias. The plain install (`pip install .`) is enough to read into NumPy. For xarray, pandas, and dask, install the `analysis` extra; for writing and reading HDF5 files, the `hdf5` extra.

```python
from tangods_data_aggregator import list_runs, open_run, run_path

list_runs("/data", "laser")                   # [1, 2, 3]
run = open_run(run_path("/data", "laser", 3))  # /data/laser/run_3, every store in it
run.info()                                   # time window, settings, and every alias with its shape and sample count
```

## Synthetic demo runs

If you have no real recording yet, the package can write a small laser-style experiment for practice: a matching configuration file and two runs with run, polled, and pushed series (scalars, a spectrum, a small image, an enum shutter, and mixed sampling rates).

```python
from tangods_data_aggregator import open_run, run_path
from tangods_data_aggregator.demo import write_laser_experiment

write_laser_experiment("./scratch")   # ./scratch/laser.json and laser/run_1, run_2
run = open_run(run_path("./scratch", "laser", 1))
run.info()
```

A second write to the same folder fails if those run directories already exist. The same data can also be created from the shell with `python -m tangods_data_aggregator ./scratch`. The configuration is checked into the repository as `examples/laser.json`.

## Finding series

- `run.aliases` lists all series. `run.run_aliases`, `run.polled_aliases`, and `run.pushed_aliases` list them by kind, and `run.attribute_id("temperature")` gives the Tango attribute behind an alias.
- `run.run_values()` gives the run attributes as a dictionary, alias to value.
- `run.select("temp*")` keeps the series whose alias or attribute id matches a pattern (`*` matches anything); `run.deselect(...)` drops them. A list of patterns works too, for example `run.select(["temperature", "sys/tg_test/1/*"])`.
- `run.select_time(start, stop)` keeps the samples from `start` up to, but not including, `stop`. Times can be Unix seconds, Python `datetime`s, or text such as `"2026-12-11T10:15:00"`; times without a time zone are UTC. Run attributes are always kept.
- Selecting gives a new collection and leaves `run` as it was, so selections can be chained: `run.select("cam*").select_time(t0, t0 + 60)`.
- `open_run(path, include="sys/aggregator/2")` opens the stores of only some aggregators.

## Getting the data

There is one method per output format:

| Method | Gives | Needs |
|---|---|---|
| `run.get_numpy("temperature")` | `(data, timestamp, quality)` as NumPy arrays, time in Unix seconds | – |
| `run.get_array("camera")` | an xarray `DataArray` with dimension `time` (and `x` for a spectrum, `y` and `x` for an image) | `analysis` |
| `run.get_series("temperature")` | a pandas `Series` of one scalar series, indexed by time | `analysis` |
| `run.get_dataframe(["temperature", "pressure"])` | a pandas `DataFrame`, one column per scalar series | `analysis` |
| `run.get_dask_array("camera")` | a dask array that reads the files only when computed | `analysis` |

```python
temperature = run.get_array("temperature")
valid = temperature[temperature.quality == 0]   # quality travels with each sample

frame = run.get_dataframe(["temperature", "pressure"])
frame.interpolate(method="time")                # one row per time stamp, NaN where a series had no sample

images = run.get_array("camera", lazy=True)     # large image series, read on demand
mean_image = images.mean("time").compute()
```

Some details:

- In xarray and pandas, time is a `datetime64` in UTC. `get_numpy` gives Unix seconds.
- In `get_array`, the Tango quality is the `quality` coordinate (0 valid, 2 alarm, 3 changing, 4 warning); `get_array(alias, quality=False)` leaves it out. Invalid readings are already missing.
- Enums stay numbers. Their labels are in `get_array(alias).attrs["enum_labels"]`, together with the `attribute_id`.
- `get_dataframe()` without aliases takes every polled and pushed scalar series. If one series has two samples with the same time stamp, the frame keeps the last.
- Samples are returned in the order they were recorded.

## Exporting to HDF5

`run.write_hdf5("run_3.h5")` writes the selected series and time window to one HDF5 file with the same groups as the Zarr stores (`data_run/<alias>/` and `data_recorded/<alias>/`, each with `data`, `timestamp`, and `quality`). The run information is kept as attributes. It needs the `hdf5` extra.

## Reading an HDF5 file

A file written by `write_hdf5` opens like a recorded run. The Zarr stores are not needed, so you can copy just the file to another computer. Install this package there with `pip install '.[hdf5]'`; no Tango installation is required.

```python
run = open_run("run_3.h5")
run.info()
data, timestamp, quality = run.get_numpy("temperature")
```

- `info`, `run_values`, `select`, `deselect`, and `select_time` work as they do for the stores.
- If the file holds only a time window of the run, `run.info()` shows that window.
- Name the files `run_<N>.h5` and put them in a folder named after the experiment, and `list_runs` and `run_path` find them too. If a run is there both as a folder and as a file, the folder is used.
- `get_numpy` is the way to get the data. Dask arrays (`get_dask_array` and `lazy=True`) are only available from the Zarr stores.
- Other HDF5 files, and exports that were interrupted, are refused.

## Format version

Each store carries a `format_version`. The reader refuses a store whose version it does not know and asks you to update the package. HDF5 files carry the same number. Recordings of the earlier HDF5-based aggregator are not supported.
