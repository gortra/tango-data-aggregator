"""One Zarr store for one aggregator and one run.

Layout, per attribute alias::

    data_run/<alias>/timestamp
    data_run/<alias>/data
    data_recorded/<alias>/timestamp
    data_recorded/<alias>/data

``timestamp`` and ``data`` both grow on the first axis. A scalar sample has
data shape ``(N,)``. A spectrum or image keeps its own shape after that.
Strings are variable-length text. A sample whose shape does not match the
first one is skipped.

Each chunk is one file of about ``chunk_bytes``. Recorded samples are kept in
memory until they complete a chunk, which is then written once. ``flush``
writes the partial last chunk of every series, so a reader sees the data and
a crash loses only what came after the last flush. Zarr writes each file
under a temporary name and renames it, so a reader never sees half a chunk.
``data`` is written before ``timestamp``. A reader stops at the shorter one.
"""

from __future__ import annotations

import time

import numpy as np
import zarr

from tangods_data_aggregator.runs import directory_nbytes

_STRING = np.dtypes.StringDType()
_CHUNK_BYTES = 16 << 20
_STRING_ITEM_BYTES = 64


class _Series:
    def __init__(self, shape, dtype, rows: int, stored: int):
        self.shape = shape
        self.dtype = dtype
        self.rows = rows
        self.stored = stored
        self.values: list[np.ndarray] = []
        self.stamps: list[float] = []
        self.nbytes = 0

    def room(self) -> int:
        return self.rows - self.stored % self.rows

    def take(self, count: int):
        values, self.values = self.values[:count], self.values[count:]
        stamps, self.stamps = self.stamps[:count], self.stamps[count:]
        self.nbytes = sum(_sample_bytes(value) for value in self.values)
        return values, stamps


class RunStore:
    def __init__(
        self,
        path: str,
        *,
        experiment: str,
        run_number: int,
        poll_period: float,
        buffer_size: int,
        chunk_bytes: int = _CHUNK_BYTES,
    ):
        self.path = path
        self.experiment = experiment
        self.run_number = run_number
        self.poll_period = poll_period
        self.buffer_size = buffer_size
        self.chunk_bytes = chunk_bytes
        self._root: zarr.Group | None = None
        self._series: dict[str, _Series] = {}

    def open(self) -> None:
        root = zarr.open_group(self.path, mode="a", zarr_format=3)
        if "time_start" not in root.attrs:
            root.attrs["time_start"] = time.time()
        root.attrs["name_experiment"] = self.experiment
        root.attrs["poll_period"] = self.poll_period
        root.attrs["run_number"] = self.run_number
        root.attrs["size_buffer_stream"] = self.buffer_size
        root.attrs["chunk_bytes"] = self.chunk_bytes
        if "time_stop" in root.attrs:
            del root.attrs["time_stop"]
        self._root = root
        self._series = {}

    def close(self, time_stop: float) -> list[str]:
        root = self._root
        if root is None:
            return []
        errors = self.flush()
        root.attrs["time_stop"] = float(time_stop)
        root.store.close()
        self._root = None
        self._series = {}
        return errors

    def nbytes(self) -> int:
        return directory_nbytes(self.path)

    def pending_bytes(self) -> int:
        """Recorded samples held in memory, not yet written."""
        return sum(series.nbytes for series in self._series.values())

    def write_run(self, alias: str, attribute_id: str, value, timestamp: float) -> str | None:
        """Write one run attribute now. A second call for the same alias does nothing."""
        root = self._require_root()
        if _array(root, f"data_run/{alias}", "data") is not None:
            return None
        try:
            array = normalize(value)
        except (TypeError, ValueError) as err:
            return f"{alias}: {err}"
        if _is_empty(array):
            return f"{alias}: empty sample"
        group = _descend(root, f"data_run/{alias}")
        data, times = _create(group, array, 1, attribute_id, "run_attribute")
        _write(data, times, [array], [float(timestamp)])
        return None

    def append_recorded(self, alias: str, attribute_id: str, kind: str, samples: list) -> list[str]:
        """Queue polled or pushed samples. Full chunks are written at once."""
        if kind not in ("poll_attribute", "push_attribute"):
            raise ValueError(f"unknown attribute kind: {kind}")
        if not samples:
            return []
        root = self._require_root()
        series = self._series.get(alias)
        errors = []
        for value, timestamp in samples:
            try:
                array = normalize(value)
            except (TypeError, ValueError) as err:
                errors.append(f"{alias}: {err}")
                continue
            if _is_empty(array):
                errors.append(f"{alias}: empty sample")
                continue
            if series is None:
                series = self._open_series(root, alias, attribute_id, kind, array)
                self._series[alias] = series
            if not _compatible(array.dtype, series.dtype):
                errors.append(f"{alias}: dtype {array.dtype} does not match {series.dtype}")
                continue
            if array.shape != series.shape:
                errors.append(f"{alias}: shape {array.shape} does not match {series.shape}")
                continue
            series.values.append(array)
            series.stamps.append(float(timestamp))
            series.nbytes += _sample_bytes(array)
            while len(series.values) >= series.room():
                errors.extend(self._write_series(root, alias, series, series.room()))
        return errors

    def flush(self) -> list[str]:
        """Write every series' partial chunk."""
        root = self._root
        if root is None:
            return []
        errors = []
        for alias, series in self._series.items():
            if series.values:
                errors.extend(self._write_series(root, alias, series, len(series.values)))
        return errors

    def _open_series(self, root, alias, attribute_id, kind, sample) -> _Series:
        existing = _array(root, f"data_recorded/{alias}", "data")
        if existing is not None:
            times = root[f"data_recorded/{alias}/timestamp"]
            stored = min(existing.shape[0], times.shape[0])
            for array in (existing, times):
                if array.shape[0] != stored:
                    array.resize((stored, *array.shape[1:]))
            dtype = _STRING if _is_string(existing.dtype) else existing.dtype
            return _Series(existing.shape[1:], dtype, existing.chunks[0], stored)
        rows = _chunk_rows(sample, self.chunk_bytes)
        group = _descend(root, f"data_recorded/{alias}")
        data, _ = _create(group, sample, rows, attribute_id, kind)
        return _Series(sample.shape, data.dtype, rows, 0)

    def _write_series(self, root, alias, series: _Series, count: int) -> list[str]:
        values, stamps = series.take(count)
        if not values:
            return []
        group = root[f"data_recorded/{alias}"]
        try:
            _write(group["data"], group["timestamp"], values, stamps)
        except (OSError, ValueError, TypeError) as err:
            series.stored = group["data"].shape[0]
            return [f"{alias}: write failed: {err}"]
        series.stored += len(values)
        return []

    def _require_root(self) -> zarr.Group:
        if self._root is None:
            raise RuntimeError("store is not open")
        return self._root


def normalize(value) -> np.ndarray:
    if isinstance(value, str):
        return np.asarray(value, dtype=_STRING)
    if isinstance(value, (bytes, bytearray)):
        return np.frombuffer(bytes(value), dtype=np.uint8).copy()
    if isinstance(value, np.ndarray):
        if value.dtype.kind in ("U", "S", "T"):
            return value.astype(_STRING)
        if value.dtype.hasobject:
            raise TypeError(f"unsupported dtype {value.dtype}")
        return np.array(value, copy=True)
    array = np.array(value)
    if array.dtype.kind in ("U", "S", "T"):
        return array.astype(_STRING)
    if array.dtype.hasobject:
        raise TypeError(f"unsupported value type {type(value).__name__}")
    return array


def _is_empty(array: np.ndarray) -> bool:
    return array.size == 0 or any(dim == 0 for dim in array.shape)


def _is_string(dtype) -> bool:
    return np.dtype(dtype).kind in ("U", "S", "T")


def _compatible(sample_dtype, stored_dtype) -> bool:
    if _is_string(sample_dtype) or _is_string(stored_dtype):
        return _is_string(sample_dtype) and _is_string(stored_dtype)
    return np.can_cast(sample_dtype, stored_dtype, casting="safe")


def _sample_bytes(array: np.ndarray) -> int:
    if _is_string(array.dtype):
        return _STRING_ITEM_BYTES * max(1, int(array.size))
    return max(1, int(array.nbytes))


def _chunk_rows(sample: np.ndarray, chunk_bytes: int) -> int:
    return max(1, int(chunk_bytes) // _sample_bytes(sample))


def _create(group: zarr.Group, sample: np.ndarray, rows: int, attribute_id: str, kind: str):
    dtype = _STRING if _is_string(sample.dtype) else sample.dtype
    data = group.create_array("data", shape=(0, *sample.shape), chunks=(rows, *sample.shape), dtype=dtype)
    times = group.create_array("timestamp", shape=(0,), chunks=(rows,), dtype="f8")
    group.attrs["attribute_id"] = attribute_id
    group.attrs["attribute_type"] = kind
    return data, times


def _write(data: zarr.Array, times: zarr.Array, values: list, stamps: list) -> None:
    stacked = np.stack(values, axis=0)
    if _is_string(data.dtype):
        stacked = stacked.astype(_STRING)
    elif stacked.dtype != data.dtype:
        stacked = stacked.astype(data.dtype, copy=False)
    data.append(stacked)
    times.append(np.asarray(stamps, dtype=np.float64))


def _array(root: zarr.Group, group_path: str, name: str):
    node = root
    for part in group_path.split("/"):
        if part not in node:
            return None
        node = node[part]
    if name not in node:
        return None
    return node[name]


def _descend(root: zarr.Group, path: str) -> zarr.Group:
    node = root
    for part in path.split("/"):
        if part not in node:
            node = node.create_group(part)
        else:
            node = node[part]
    return node
