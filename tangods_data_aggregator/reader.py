"""Read the Zarr stores of a recorded run.

A run is the directory ``<root>/<experiment>/run_<N>`` with one store per
aggregator. :func:`open_run` opens all of them as one :class:`Run`. A series
is addressed by its alias, which is unique in a run; its ``attribute_id``
(``device/attribute``) can be used for selection as well.

``select``, ``deselect``, and ``select_time`` return a new :class:`Run` and
leave the original alone. Data is only read by the ``get_*`` methods.

A file written by :meth:`Run.write_hdf5` opens the same way and needs no Zarr
stores, only the ``hdf5`` extra. Named ``run_<N>.h5`` in the experiment
directory, it is found by :func:`list_runs` and :func:`run_path` too.

Time windows apply to the polled and pushed series. A run attribute has one
sample, taken when recording started, and is kept whatever the window.

Times given to ``select_time`` are Unix seconds, ``datetime`` objects, or
``numpy.datetime64`` values and ISO strings. Naive ones are UTC.

There is one method per output format. ``get_numpy`` needs nothing beyond
this package and gives time as Unix seconds. ``get_array`` (xarray),
``get_series`` and ``get_dataframe`` (pandas), and ``get_dask_array`` need the
``analysis`` extra; they give time as naive UTC ``datetime64[ns]``. Unix
seconds are ``times.astype("int64") / 1e9``.
"""

from __future__ import annotations

import datetime as _dt
import fnmatch
import importlib
import os
import re
from dataclasses import dataclass

import numpy as np
import zarr

from tangods_data_aggregator.config import KINDS, check_experiment_name

__all__ = ("Run", "list_runs", "open_run", "run_path")

FORMAT_VERSIONS = (1,)

_RUN = KINDS["attributes_run"]
_POLL = KINDS["attributes_poll"]
_PUSH = KINDS["attributes_push"]
_GROUPS = {"data_run": (_RUN,), "data_recorded": (_POLL, _PUSH)}
_RUN_DIRECTORY = re.compile(r"run_([1-9][0-9]*)")
_RUN_FILE = re.compile(r"run_([1-9][0-9]*)\.h5")
# Dimensions after time. A Tango image is (dim_y, dim_x).
_AXES = {0: (), 1: ("x",), 2: ("y", "x")}


def run_path(root: str | os.PathLike, experiment: str, run: int) -> str:
    """The directory of one run: ``<root>/<experiment>/run_<run>``.

    If there is no such directory but an HDF5 file ``run_<run>.h5``, that file.
    """
    check_experiment_name(experiment)
    if isinstance(run, bool) or not isinstance(run, (int, np.integer)) or run < 1:
        raise ValueError(f"run number must be an integer >= 1, got {run!r}")
    directory = os.path.join(os.fspath(root), experiment, f"run_{int(run)}")
    if not os.path.isdir(directory) and os.path.isfile(f"{directory}.h5"):
        return f"{directory}.h5"
    return directory


def list_runs(root: str | os.PathLike, experiment: str) -> list[int]:
    """The run numbers present for one experiment, in ascending order.

    Counts the directories ``run_<N>`` and the HDF5 files ``run_<N>.h5``.
    """
    check_experiment_name(experiment)
    directory = os.path.join(os.fspath(root), experiment)
    if not os.path.isdir(directory):
        raise FileNotFoundError(f"experiment directory does not exist: {directory}")
    numbers = set()
    for name in os.listdir(directory):
        path = os.path.join(directory, name)
        for pattern, exists in ((_RUN_DIRECTORY, os.path.isdir), (_RUN_FILE, os.path.isfile)):
            match = pattern.fullmatch(name)
            if match and exists(path):
                numbers.add(int(match.group(1)))
    return sorted(numbers)


def open_run(path: str | os.PathLike, include: str = "*") -> Run:
    """Open every ``*.zarr`` store in a run directory as one :class:`Run`, or
    a file written by :meth:`Run.write_hdf5`.

    ``include`` is a glob on the store name, with or without ``.zarr``. An
    aggregator's device name works too: ``sys/aggregator/1`` is the store
    ``sys_aggregator_1.zarr``.
    """
    path = os.fspath(path)
    pattern = include.replace("/", "_")
    if os.path.isfile(path):
        return _open_hdf5(path, pattern)
    if not os.path.isdir(path):
        raise FileNotFoundError(f"run directory does not exist: {path}")
    names = sorted(
        name for name in os.listdir(path)
        if name.endswith(".zarr")
        and os.path.isdir(os.path.join(path, name))
        and (fnmatch.fnmatchcase(name, pattern) or fnmatch.fnmatchcase(name[:-5], pattern))
    )
    if not names:
        raise FileNotFoundError(f"no store matching {include!r} in {path}")
    stores = []
    series: dict[str, _Series] = {}
    for name in names:
        store_path = os.path.join(path, name)
        root = zarr.open_group(store_path, mode="r")
        _check_format(store_path, root.attrs.get("format_version"))
        store = _Store(name[:-5], dict(root.attrs))
        stores.append(store)
        for item in _read_series(root, store.name):
            if item.alias in series:
                raise ValueError(
                    f"alias {item.alias!r} is in both {series[item.alias].store} and {item.store}"
                )
            series[item.alias] = item
    _check_same_run(stores)
    return Run(path, tuple(stores), series, None)


def _open_hdf5(path: str, pattern: str) -> Run:
    h5py = _optional("h5py", "hdf5")
    # The file closes when the last series read from it is gone.
    handle = h5py.File(path, "r")
    attrs = _hdf5_attrs(handle)
    _check_format(path, attrs.get("format_version"))
    stores = tuple(
        _Store(name, attrs) for name in attrs["stores"]
        if fnmatch.fnmatchcase(name, pattern) or fnmatch.fnmatchcase(f"{name}.zarr", pattern)
    )
    if not stores:
        raise FileNotFoundError(f"no store matching {pattern!r} in {path}")
    names = {store.name for store in stores}
    series = {}
    for group_name, kinds in _GROUPS.items():
        for alias, source in handle.get(group_name, {}).items():
            group = _Hdf5Group(h5py, source)
            if group.attrs["store"] in names:
                series[alias] = _make_series(alias, group, kinds, group.attrs["store"])
    window = (attrs.get("window_start"), attrs.get("window_stop"))
    return Run(path, stores, series, None if window == (None, None) else window)


def _hdf5_attrs(source) -> dict:
    """The attributes as Python values, the way Zarr gives them."""
    return {
        key: value.tolist() if isinstance(value, (np.ndarray, np.generic)) else value
        for key, value in source.attrs.items()
    }


class _Hdf5Group(dict):
    """One series of an HDF5 file, with what the reader uses of a Zarr group."""

    def __init__(self, h5py, source):
        super().__init__({name: _Hdf5Array(h5py, source[name]) for name in ("data", "timestamp", "quality")})
        self.attrs = _hdf5_attrs(source)


class _Hdf5Array:
    """One HDF5 dataset, with what the reader uses of a Zarr array."""

    def __init__(self, h5py, dataset):
        self._string = h5py.check_string_dtype(dataset.dtype) is not None
        self._dataset = dataset.asstr() if self._string else dataset
        self.dtype = np.dtypes.StringDType() if self._string else dataset.dtype
        self.shape = dataset.shape
        self.ndim = dataset.ndim
        self.chunks = dataset.chunks or tuple(max(1, n) for n in dataset.shape)

    def __getitem__(self, rows) -> np.ndarray:
        data = self._dataset[rows]
        return data.astype(self.dtype) if self._string else data

    get_orthogonal_selection = __getitem__


@dataclass(frozen=True)
class _Store:
    name: str
    attrs: dict


@dataclass(frozen=True)
class _Series:
    alias: str
    attribute_id: str
    kind: str
    store: str
    group: zarr.Group | _Hdf5Group

    def length(self) -> int:
        group = self.group
        return min(group["data"].shape[0], group["quality"].shape[0], group["timestamp"].shape[0])

    @property
    def enum_labels(self) -> list[str] | None:
        labels = self.group.attrs.get("enum_labels")
        return list(labels) if labels else None


class Run:
    """The series of one run, possibly narrowed by selection."""

    def __init__(self, path, stores, series, window):
        self._path = path
        self._stores = stores
        self._series = series
        self._window = window

    def __repr__(self) -> str:
        return (
            f"<Run {self.run_number} of {self.experiment!r}: "
            f"{len(self._series)} series from {len(self._stores)} store(s)>"
        )

    # Run metadata

    @property
    def path(self) -> str:
        return self._path

    @property
    def stores(self) -> list[str]:
        """Store names, one per aggregator, without ``.zarr``."""
        return [store.name for store in self._stores]

    @property
    def experiment(self) -> str:
        return self._stores[0].attrs.get("name_experiment")

    @property
    def run_number(self) -> int:
        return self._stores[0].attrs.get("run_number")

    @property
    def poll_period(self) -> float:
        return self._stores[0].attrs.get("poll_period")

    @property
    def time_start(self) -> float:
        """Earliest start of recording over the stores, in Unix seconds."""
        return min(float(store.attrs["time_start"]) for store in self._stores)

    @property
    def time_stop(self) -> float | None:
        """Latest stop over the stores, or None while a store is still recording."""
        stops = [store.attrs.get("time_stop") for store in self._stores]
        if any(stop is None for stop in stops):
            return None
        return max(float(stop) for stop in stops)

    @property
    def window(self) -> tuple[float | None, float | None] | None:
        """The ``select_time`` window as Unix seconds, or None."""
        return self._window

    # Catalogue

    @property
    def aliases(self) -> list[str]:
        return self.run_aliases + self.polled_aliases + self.pushed_aliases

    @property
    def run_aliases(self) -> list[str]:
        return self._of_kind(_RUN)

    @property
    def polled_aliases(self) -> list[str]:
        return self._of_kind(_POLL)

    @property
    def pushed_aliases(self) -> list[str]:
        return self._of_kind(_PUSH)

    def attribute_id(self, alias: str) -> str:
        return self._get(alias).attribute_id

    def info(self) -> None:
        """Print the run window, the run's settings, and the aliases by kind."""
        stop = self.time_stop
        lines = [
            f"Run {self.run_number} of experiment {self.experiment}",
            f"  path:        {self._path}",
            f"  stores:      {', '.join(self.stores)}",
            f"  start:       {_format_time(self.time_start)}",
            f"  stop:        {_format_time(stop) if stop is not None else 'still recording'}",
        ]
        if stop is not None:
            lines.append(f"  duration:    {stop - self.time_start:.1f} s")
        lines.append(f"  poll period: {self.poll_period} s")
        if self._window is not None:
            start, end = self._window
            lines.append(
                f"  selected:    {_format_time(start) if start is not None else 'start'}"
                f" to {_format_time(end) if end is not None else 'end'}"
            )
        for title, aliases in (
            ("run attributes", self.run_aliases),
            ("polled attributes", self.polled_aliases),
            ("pushed attributes", self.pushed_aliases),
        ):
            lines.append(f"  {title} ({len(aliases)}):")
            width = max((len(alias) for alias in aliases), default=0)
            id_width = max((len(self._series[alias].attribute_id) for alias in aliases), default=0)
            for alias in aliases:
                item = self._series[alias]
                data = item.group["data"]
                shape = "x".join(str(n) for n in data.shape[1:]) or "scalar"
                dtype = "string" if data.dtype.kind in "TUS" else str(data.dtype)
                lines.append(
                    f"    {alias:<{width}}  {item.attribute_id:<{id_width}}  "
                    f"{shape} {dtype}, {item.length()} samples"
                )
        print("\n".join(lines))

    # Selection

    def select(self, pattern: str | list[str] | tuple[str, ...]) -> Run:
        """Keep the series whose alias or attribute id matches a glob."""
        patterns = _patterns(pattern)
        kept = {alias: item for alias, item in self._series.items() if _matches(item, patterns)}
        if not kept:
            raise ValueError(f"no series matches {pattern!r}")
        return Run(self._path, self._stores, kept, self._window)

    def deselect(self, pattern: str | list[str] | tuple[str, ...]) -> Run:
        """Drop the series whose alias or attribute id matches a glob."""
        patterns = _patterns(pattern)
        kept = {alias: item for alias, item in self._series.items() if not _matches(item, patterns)}
        return Run(self._path, self._stores, kept, self._window)

    def select_time(self, start=None, stop=None) -> Run:
        """Keep samples with ``start <= time < stop``. Either end may be None.

        A second call narrows the window further.
        """
        start, stop = _to_seconds(start), _to_seconds(stop)
        if self._window is not None:
            old_start, old_stop = self._window
            if old_start is not None:
                start = old_start if start is None else max(start, old_start)
            if old_stop is not None:
                stop = old_stop if stop is None else min(stop, old_stop)
        return Run(self._path, self._stores, self._series, (start, stop))

    # Data

    def run_values(self) -> dict:
        """The run attributes, alias to value.

        A scalar is a Python number or string, a spectrum or image a NumPy array.
        """
        values = {}
        for alias in self.run_aliases:
            data, _, _ = self.get_numpy(alias)
            value = data[0] if len(data) else None
            values[alias] = value.item() if isinstance(value, np.generic) else value
        return values

    def get_numpy(self, alias: str) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """``(data, timestamp, quality)``: values, Unix seconds, Tango quality.

        The first axis of each is the sample. Samples are in stored order.
        """
        item = self._get(alias)
        rows, times = self._rows(item)
        data = _take(item.group["data"], rows)
        quality = _take(item.group["quality"], rows)
        return data, times, quality

    def get_array(self, alias: str, quality: bool = True, lazy: bool = False):
        """An xarray ``DataArray`` with first dimension ``time``.

        A spectrum adds the dimension ``x``, an image ``y`` and ``x``. Unless
        ``quality`` is False, the Tango quality is the coordinate ``quality``
        along ``time``: ``arr[arr.quality == 0]`` keeps the valid samples.
        ``attrs`` hold ``attribute_id``, ``attribute_type``, ``store``, and for
        an enum ``enum_labels``. With ``lazy`` the data is a dask array.
        """
        xr = _optional("xarray")
        item = self._get(alias)
        rows, times = self._rows(item)
        if lazy:
            data = self._dask(item, rows)
        else:
            data = _for_pandas(_take(item.group["data"], rows))
        extra = data.ndim - 1
        dims = ("time",) + _AXES.get(extra, tuple(f"dim_{i}" for i in range(extra)))
        coords = {"time": _datetimes(times)}
        if quality:
            coords["quality"] = ("time", _take(item.group["quality"], rows))
        attrs = {"attribute_id": item.attribute_id, "attribute_type": item.kind, "store": item.store}
        if item.enum_labels:
            attrs["enum_labels"] = item.enum_labels
        return xr.DataArray(data, dims=dims, coords=coords, name=alias, attrs=attrs)

    def get_series(self, alias: str):
        """A pandas ``Series`` of a scalar series, indexed by ``time``."""
        pd = _optional("pandas")
        item = self._get(alias)
        if item.group["data"].ndim != 1:
            raise ValueError(f"{alias} is not a scalar series; use get_array")
        rows, times = self._rows(item)
        data = _for_pandas(_take(item.group["data"], rows))
        return pd.Series(data, index=pd.DatetimeIndex(_datetimes(times), name="time"), name=alias)

    def get_dataframe(self, aliases: str | list[str] | None = None):
        """Scalar series as the columns of one pandas ``DataFrame``.

        Rows are the union of the sample times, sorted; a series without a
        sample at a time has NaN there. Without ``aliases``, every scalar
        polled and pushed series of the selection. Where one series has
        several samples at the same time, the last one is kept.
        """
        pd = _optional("pandas")
        if aliases is None:
            aliases = [
                alias for alias in self.polled_aliases + self.pushed_aliases
                if self._series[alias].group["data"].ndim == 1
            ]
        elif isinstance(aliases, str):
            aliases = [aliases]
        columns = []
        for alias in aliases:
            series = self.get_series(alias)
            columns.append(series[~series.index.duplicated(keep="last")])
        if not columns:
            return pd.DataFrame(index=pd.DatetimeIndex([], dtype="datetime64[ns]", name="time"))
        frame = pd.concat(columns, axis=1, join="outer", sort=True).sort_index()
        frame.index.name = "time"
        return frame

    def get_dask_array(self, alias: str):
        """The data of one series as a dask array, read from the Zarr chunks
        only when computed. Times and quality come from ``get_numpy`` or
        ``get_array(alias, lazy=True)``."""
        item = self._get(alias)
        rows, _ = self._rows(item)
        return self._dask(item, rows)

    # Conversion

    def write_hdf5(self, path: str | os.PathLike, overwrite: bool = False, compression: str | None = "gzip") -> None:
        """Write the selection to one HDF5 file, with the stores' layout.

        Groups ``data_run/<alias>`` and ``data_recorded/<alias>`` hold
        ``data``, ``timestamp`` (Unix seconds), and ``quality``, with the
        group attributes of the store plus ``store``. The root attributes are
        the run's, plus ``stores`` and, for a time selection,
        ``window_start`` and ``window_stop``. Needs the ``hdf5`` extra.
        """
        h5py = _optional("h5py", "hdf5")
        path = os.fspath(path)
        with h5py.File(path, "w" if overwrite else "w-") as handle:
            for key in ("name_experiment", "run_number", "poll_period"):
                value = self._stores[0].attrs.get(key)
                if value is not None:
                    handle.attrs[key] = value
            handle.attrs["time_start"] = self.time_start
            if self.time_stop is not None:
                handle.attrs["time_stop"] = self.time_stop
            handle.attrs["stores"] = self.stores
            if self._window is not None:
                start, stop = self._window
                if start is not None:
                    handle.attrs["window_start"] = start
                if stop is not None:
                    handle.attrs["window_stop"] = stop
            for alias in self.aliases:
                item = self._series[alias]
                parent = "data_run" if item.kind == _RUN else "data_recorded"
                group = handle.require_group(parent).create_group(alias)
                for key, value in item.group.attrs.items():
                    group.attrs[key] = value
                group.attrs["store"] = item.store
                rows, times = self._rows(item)
                _copy_hdf5(h5py, group, item.group, rows, times, compression)
            # Last, so that the reader refuses an export that was interrupted.
            handle.attrs["format_version"] = FORMAT_VERSIONS[-1]

    # Internals

    def _dask(self, item: _Series, rows):
        if isinstance(item.group, _Hdf5Group):
            raise ValueError("dask arrays need the Zarr stores; an HDF5 file is read with get_numpy")
        da = _optional("dask.array")
        return da.from_zarr(item.group["data"])[rows]

    def _get(self, alias: str) -> _Series:
        try:
            return self._series[alias]
        except KeyError:
            raise KeyError(f"no series {alias!r} in this selection") from None

    def _of_kind(self, kind: str) -> list[str]:
        return sorted(alias for alias, item in self._series.items() if item.kind == kind)

    def _rows(self, item: _Series):
        """Rows inside the window, as a slice or an index array, and their times."""
        count = item.length()
        times = item.group["timestamp"][:count]
        if self._window is None or item.kind == _RUN:
            return slice(0, count), times
        start, stop = self._window
        mask = np.ones(count, dtype=bool)
        if start is not None:
            mask &= times >= start
        if stop is not None:
            mask &= times < stop
        index = np.flatnonzero(mask)
        if index.size == 0:
            return slice(0, 0), times[:0]
        if index[-1] - index[0] + 1 == index.size:
            rows = slice(int(index[0]), int(index[-1]) + 1)
            return rows, times[rows]
        return index, times[index]


def _check_format(path: str, version) -> None:
    if version is None:
        raise ValueError(
            f"{path} has no format_version. It was written by an aggregator older "
            "than this reader, which is not supported, or it is an HDF5 file that "
            "write_hdf5 did not write or did not finish."
        )
    if version not in FORMAT_VERSIONS:
        raise ValueError(
            f"{path} has format version {version}, which this reader does not know "
            f"(it reads {', '.join(map(str, FORMAT_VERSIONS))}). "
            "Update tangods-data-aggregator."
        )


def _check_same_run(stores) -> None:
    for key in ("name_experiment", "run_number"):
        values = {store.attrs.get(key) for store in stores}
        if len(values) > 1:
            raise ValueError(f"the stores disagree on {key}: {sorted(map(str, values))}")


def _read_series(root: zarr.Group, store: str):
    for group_name, kinds in _GROUPS.items():
        if group_name not in root:
            continue
        for alias, group in sorted(root[group_name].groups()):
            if "data" not in group or "timestamp" not in group or "quality" not in group:
                continue
            yield _make_series(alias, group, kinds, store)


def _make_series(alias: str, group, kinds, store: str) -> _Series:
    kind = group.attrs.get("attribute_type")
    if kind not in kinds:
        kind = kinds[0]
    return _Series(alias, group.attrs.get("attribute_id", ""), kind, store, group)


def _patterns(pattern) -> tuple[str, ...]:
    if isinstance(pattern, str):
        return (pattern,)
    patterns = tuple(pattern)
    if not patterns or not all(isinstance(item, str) for item in patterns):
        raise TypeError("a pattern is a glob string or a list of them")
    return patterns


def _matches(item: _Series, patterns) -> bool:
    return any(
        fnmatch.fnmatchcase(item.alias, pattern) or fnmatch.fnmatchcase(item.attribute_id, pattern)
        for pattern in patterns
    )


def _take(array: zarr.Array, rows) -> np.ndarray:
    if isinstance(rows, slice):
        return array[rows]
    return array.get_orthogonal_selection((rows,) + (slice(None),) * (array.ndim - 1))


def _copy_hdf5(h5py, target, source: zarr.Group, rows, times: np.ndarray, compression) -> None:
    """Copy one series a Zarr chunk's worth of rows at a time."""
    data = source["data"]
    count = len(times)
    string = data.dtype.kind == "T"
    dtype = h5py.string_dtype() if string else data.dtype
    options = {"compression": compression} if compression and count else {}
    if count:
        options["chunks"] = (min(count, data.chunks[0]), *data.shape[1:])
    out = target.create_dataset("data", shape=(count, *data.shape[1:]), dtype=dtype, **options)
    step = data.chunks[0]
    for start in range(0, count, step):
        if isinstance(rows, slice):
            block = data[rows.start + start:rows.start + min(start + step, count)]
        else:
            block = _take(data, rows[start:start + step])
        out[start:start + len(block)] = block.astype(object) if string else block
    target.create_dataset("timestamp", data=times.astype(np.float64))
    target.create_dataset("quality", data=_take(source["quality"], rows).astype(np.uint8))


def _optional(module: str, extra: str = "analysis"):
    try:
        return importlib.import_module(module)
    except ImportError as err:
        raise ImportError(
            f"{module.split('.')[0]} is not installed. "
            f"Install it with: pip install 'tangods-data-aggregator[{extra}]'"
        ) from err


def _datetimes(seconds: np.ndarray) -> np.ndarray:
    return np.round(np.asarray(seconds, dtype=np.float64) * 1e9).astype(np.int64).astype("datetime64[ns]")


def _for_pandas(data: np.ndarray) -> np.ndarray:
    """NumPy's variable-length strings as Python strings, which pandas and
    xarray handle throughout."""
    if data.dtype.kind == "T":
        return data.astype(object)
    return data


def _to_seconds(value) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError("a time is Unix seconds, a datetime, or a datetime64")
    if isinstance(value, (int, float, np.integer, np.floating)):
        return float(value)
    if isinstance(value, _dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=_dt.timezone.utc)
        return value.timestamp()
    if isinstance(value, (str, np.datetime64)):
        nanoseconds = np.datetime64(value, "ns").astype(np.int64)
        return int(nanoseconds) / 1e9
    raise TypeError(f"cannot read {value!r} as a time")


def _format_time(seconds: float) -> str:
    moment = _dt.datetime.fromtimestamp(seconds, _dt.timezone.utc)
    return moment.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " UTC"
