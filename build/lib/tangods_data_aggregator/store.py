"""One Zarr store for one aggregator and one run.

Layout, per attribute alias::

    data_run/<alias>/timestamp
    data_run/<alias>/data
    data_recorded/<alias>/timestamp
    data_recorded/<alias>/quality
    data_recorded/<alias>/data

``timestamp``, ``quality`` and ``data`` all grow on the first axis.
``quality`` is the Tango ``AttrQuality`` as an integer: 0 valid, 2 alarm,
3 changing, 4 warning. An invalid reading carries no value and is a gap. A scalar sample has
data shape ``(N,)``. A spectrum or image keeps its own shape after that.
Strings are variable-length text. A sample whose shape does not match the
first one is skipped.

Each chunk is one file of about ``chunk_bytes`` before compression.
``append_recorded`` only keeps samples in memory. ``write_full`` writes the
chunks that are complete, and ``flush`` also writes the partial last chunk of
every series, so a reader sees the data and a crash loses only what came
after the last flush. The samples of a partial chunk stay in memory, so the
next write of that chunk does not read it back. Buffering and writing may run
in different threads; only one write runs at a time. Zarr writes each file
under a temporary name and renames it, so a reader never sees half a chunk.
``data`` is written first and ``timestamp`` last. A reader stops at the
shortest array, and a reopen trims the others to it.

An enum attribute stores its integer value. Its labels are in the group
attribute ``enum_labels``, indexed by that value.

The root attribute ``format_version`` is ``FORMAT_VERSION``. Change it with
any change to this layout that a reader has to know about, and teach the
reader the new version in the same commit.
"""

from __future__ import annotations

import threading
import time

import numpy as np
import zarr

from tangods_data_aggregator.config import KINDS
from tangods_data_aggregator.runs import directory_nbytes

FORMAT_VERSION = 1

_STRING = np.dtypes.StringDType()
_CHUNK_BYTES = 16 << 20
_STRING_ITEM_BYTES = 64


class _Series:
    """One recorded series: its arrays, the unwritten samples, and the
    already written samples of the chunk that is not full yet."""

    def __init__(self, data: zarr.Array, quality: zarr.Array, times: zarr.Array):
        self.data = data
        self.quality = quality
        self.times = times
        self.shape = data.shape[1:]
        self.dtype = _STRING if _is_string(data.dtype) else data.dtype
        self.rows = data.chunks[0]
        self.stored = data.shape[0]
        self.values: list[np.ndarray] = []
        self.stamps: list[float] = []
        self.qualities: list[int] = []
        self.nbytes = 0
        self.tail = ([], [], [])
        self.reload_tail()

    def room(self) -> int:
        return self.rows - self.stored % self.rows

    def take(self, count: int):
        values, self.values = self.values[:count], self.values[count:]
        stamps, self.stamps = self.stamps[:count], self.stamps[count:]
        qualities, self.qualities = self.qualities[:count], self.qualities[count:]
        self.nbytes = sum(_sample_bytes(value) for value in self.values)
        return values, stamps, qualities

    def reload_tail(self) -> None:
        start = self.stored - self.stored % self.rows
        if start == self.stored:
            self.tail = ([], [], [])
            return
        data = self.data[start:self.stored]
        self.tail = (
            [normalize(row) for row in data],
            [float(stamp) for stamp in self.times[start:self.stored]],
            [int(q) for q in self.quality[start:self.stored]],
        )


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
        self._lock = threading.Lock()
        self._write_lock = threading.Lock()

    def open(self) -> None:
        root = zarr.open_group(self.path, mode="a", zarr_format=3)
        if "time_start" not in root.attrs:
            root.attrs["time_start"] = time.time()
            root.attrs["format_version"] = FORMAT_VERSION
        elif root.attrs.get("format_version") != FORMAT_VERSION:
            found = root.attrs.get("format_version", "none")
            raise ValueError(
                f"{self.path} has format version {found}, this aggregator writes "
                f"version {FORMAT_VERSION}. Start a new run."
            )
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
        with self._write_lock:
            root.attrs["time_stop"] = float(time_stop)
        root.store.close()
        self._root = None
        self._series = {}
        return errors

    def nbytes(self) -> int:
        return directory_nbytes(self.path)

    def pending_bytes(self) -> int:
        """Recorded samples held in memory, not yet written."""
        with self._lock:
            return sum(series.nbytes for series in self._series.values())

    def has_full_chunk(self) -> bool:
        with self._lock:
            return any(len(series.values) >= series.room() for series in self._series.values())

    def write_run(
        self,
        alias: str,
        attribute_id: str,
        value,
        timestamp: float,
        quality: int = 0,
        labels=None,
        dtype=None,
    ) -> str | None:
        """Write one run attribute now. A second call for the same alias does nothing."""
        root = self._require_root()
        if _array(root, f"data_run/{alias}", "data") is not None:
            return None
        try:
            array = normalize(value, dtype)
        except (TypeError, ValueError) as err:
            return f"{alias}: {err}"
        if _is_empty(array):
            return f"{alias}: empty sample"
        with self._write_lock:
            group = _descend(root, f"data_run/{alias}")
            arrays = _create(group, array, 1, attribute_id, KINDS["attributes_run"], labels)
            _write(*arrays, [array], [float(timestamp)], [int(quality)])
        return None

    def append_recorded(
        self,
        alias: str,
        attribute_id: str,
        kind: str,
        samples: list,
        labels=None,
        dtype=None,
    ) -> list[str]:
        """Keep polled or pushed samples in memory until a write.

        A sample is ``(value, timestamp)`` or ``(value, timestamp, quality)``.
        ``dtype`` is the attribute's own type; Python scalars are cast to it.
        """
        if kind not in (KINDS["attributes_poll"], KINDS["attributes_push"]):
            raise ValueError(f"unknown attribute kind: {kind}")
        if not samples:
            return []
        root = self._require_root()
        errors = []
        accepted = []
        for sample in samples:
            value, timestamp = sample[0], sample[1]
            quality = sample[2] if len(sample) > 2 else 0
            try:
                array = normalize(value, dtype)
            except (TypeError, ValueError) as err:
                errors.append(f"{alias}: {err}")
                continue
            if _is_empty(array):
                errors.append(f"{alias}: empty sample")
                continue
            accepted.append((array, float(timestamp), int(quality)))
        if not accepted:
            return errors
        series = self._series.get(alias)
        if series is None:
            with self._write_lock:
                series = self._open_series(root, alias, attribute_id, kind, accepted[0][0], labels)
            with self._lock:
                self._series[alias] = series
        with self._lock:
            for array, timestamp, quality in accepted:
                if not _compatible(array.dtype, series.dtype):
                    errors.append(f"{alias}: dtype {array.dtype} does not match {series.dtype}")
                    continue
                if array.shape != series.shape:
                    errors.append(f"{alias}: shape {array.shape} does not match {series.shape}")
                    continue
                series.values.append(array)
                series.stamps.append(timestamp)
                series.qualities.append(quality)
                series.nbytes += _sample_bytes(array)
        return errors

    def write_full(self) -> list[str]:
        """Write the complete chunks of every series."""
        return self._write_all(full_only=True)

    def flush(self) -> list[str]:
        """Write everything in memory, the partial last chunks included."""
        return self._write_all(full_only=False)

    def _write_all(self, full_only: bool) -> list[str]:
        if self._root is None:
            return []
        errors = []
        with self._write_lock:
            with self._lock:
                series_items = list(self._series.items())
            for alias, series in series_items:
                while True:
                    with self._lock:
                        room = series.room()
                        if len(series.values) >= room:
                            batch = series.take(room)
                        elif series.values and not full_only:
                            batch = series.take(len(series.values))
                        else:
                            break
                    errors.extend(self._write_series(alias, series, batch))
        return errors

    def _open_series(self, root, alias, attribute_id, kind, sample, labels) -> _Series:
        existing = _array(root, f"data_recorded/{alias}", "data")
        if existing is None:
            rows = _chunk_rows(sample, self.chunk_bytes)
            group = _descend(root, f"data_recorded/{alias}")
            return _Series(*_create(group, sample, rows, attribute_id, kind, labels))
        group = root[f"data_recorded/{alias}"]
        times = group["timestamp"]
        if "quality" not in group:
            quality = group.create_array(
                "quality", shape=(times.shape[0],), chunks=times.chunks, dtype="u1", fill_value=0,
            )
        else:
            quality = group["quality"]
        stored = min(existing.shape[0], quality.shape[0], times.shape[0])
        for array in (existing, quality, times):
            if array.shape[0] != stored:
                array.resize((stored, *array.shape[1:]))
        if labels and "enum_labels" not in group.attrs:
            group.attrs["enum_labels"] = list(labels)
        return _Series(existing, quality, times)

    def _write_series(self, alias, series: _Series, batch) -> list[str]:
        values, stamps, qualities = batch
        tail_values, tail_stamps, tail_qualities = series.tail
        start = series.stored - len(tail_values)
        values = tail_values + values
        stamps = tail_stamps + stamps
        qualities = tail_qualities + qualities
        end = start + len(values)
        try:
            # The current chunk is written whole from memory, so Zarr does not
            # read the partial chunk back. timestamp goes last: a reader stops
            # at the shortest array.
            _write_block(series.data, start, end, _stack(values, series.dtype))
            _write_block(series.quality, start, end, np.asarray(qualities, dtype=np.uint8))
            _write_block(series.times, start, end, np.asarray(stamps, dtype=np.float64))
        except (OSError, ValueError, TypeError) as err:
            stored = min(series.data.shape[0], series.quality.shape[0], series.times.shape[0])
            with self._lock:
                series.stored = stored
            series.reload_tail()
            return [f"{alias}: write failed: {err}"]
        with self._lock:
            series.stored = end
        series.tail = ([], [], []) if end % series.rows == 0 else (values, stamps, qualities)
        return []

    def _require_root(self) -> zarr.Group:
        if self._root is None:
            raise RuntimeError("store is not open")
        return self._root


def normalize(value, dtype=None) -> np.ndarray:
    array = _as_array(value)
    if dtype is not None and not _is_string(array.dtype) and array.dtype != dtype:
        source, target = array.dtype.kind, np.dtype(dtype).kind
        if source == target or (source in "iu" and target in "iuf"):
            array = array.astype(dtype)
    return array


def _as_array(value) -> np.ndarray:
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


def _create(group: zarr.Group, sample: np.ndarray, rows: int, attribute_id: str, kind: str, labels=None):
    dtype = _STRING if _is_string(sample.dtype) else sample.dtype
    data = group.create_array("data", shape=(0, *sample.shape), chunks=(rows, *sample.shape), dtype=dtype)
    quality = group.create_array("quality", shape=(0,), chunks=(rows,), dtype="u1", fill_value=0)
    times = group.create_array("timestamp", shape=(0,), chunks=(rows,), dtype="f8")
    group.attrs["attribute_id"] = attribute_id
    group.attrs["attribute_type"] = kind
    if labels:
        group.attrs["enum_labels"] = list(labels)
    return data, quality, times


def _stack(values: list, dtype) -> np.ndarray:
    stacked = np.stack(values, axis=0)
    if _is_string(dtype):
        return stacked.astype(_STRING)
    if stacked.dtype != dtype:
        return stacked.astype(dtype, copy=False)
    return stacked


def _write_block(array: zarr.Array, start: int, end: int, block: np.ndarray) -> None:
    if array.shape[0] < end:
        array.resize((end, *array.shape[1:]))
    array[start:end] = block


def _write(data: zarr.Array, quality: zarr.Array, times: zarr.Array, values: list, stamps: list, qualities: list) -> None:
    data.append(_stack(values, data.dtype))
    quality.append(np.asarray(qualities, dtype=np.uint8))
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
