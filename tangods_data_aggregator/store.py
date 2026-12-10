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
"""

from __future__ import annotations

import time

import numpy as np
import zarr

from tangods_data_aggregator.runs import directory_nbytes

_STRING = np.dtypes.StringDType()
_CHUNK_BYTES = 1 << 20
_SHARD_BYTES = 1 << 30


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
        shard_bytes: int = _SHARD_BYTES,
    ):
        self.path = path
        self.experiment = experiment
        self.run_number = run_number
        self.poll_period = poll_period
        self.buffer_size = buffer_size
        self.chunk_bytes = chunk_bytes
        self.shard_bytes = shard_bytes
        self._root: zarr.Group | None = None

    def open(self) -> None:
        root = zarr.open_group(self.path, mode="a", zarr_format=3)
        if "time_start" not in root.attrs:
            root.attrs["time_start"] = time.time()
        root.attrs["name_experiment"] = self.experiment
        root.attrs["poll_period"] = self.poll_period
        root.attrs["run_number"] = self.run_number
        root.attrs["size_buffer_stream"] = self.buffer_size
        if "time_stop" in root.attrs:
            del root.attrs["time_stop"]
        self._root = root

    def close(self, time_stop: float) -> None:
        root = self._root
        if root is None:
            return
        root.attrs["time_stop"] = float(time_stop)
        root.store.close()
        self._root = None

    def nbytes(self) -> int:
        return directory_nbytes(self.path)

    def write_run(self, alias: str, attribute_id: str, value, timestamp: float) -> str | None:
        """Write one run attribute. A second call for the same alias does nothing."""
        if self._array(f"data_run/{alias}", "data") is not None:
            return None
        errors = self._append("data_run", "run_attribute", alias, attribute_id, [(value, timestamp)])
        return errors[0] if errors else None

    def append_recorded(self, alias: str, attribute_id: str, kind: str, samples: list) -> list[str]:
        if kind not in ("poll_attribute", "push_attribute"):
            raise ValueError(f"unknown attribute kind: {kind}")
        if not samples:
            return []
        return self._append("data_recorded", kind, alias, attribute_id, samples)

    def _append(self, section: str, kind: str, alias: str, attribute_id: str, samples: list) -> list[str]:
        root = self._require_root()
        existing = self._array(f"{section}/{alias}", "data")
        target_shape = None if existing is None else existing.shape[1:]
        target_dtype = None if existing is None else existing.dtype
        prepared = []
        errors = []
        for value, timestamp in samples:
            try:
                array = normalize(value)
            except (TypeError, ValueError) as err:
                errors.append(f"{alias}: {err}")
                continue
            if array.size == 0 or any(dim == 0 for dim in array.shape):
                errors.append(f"{alias}: empty sample")
                continue
            if target_dtype is not None and not _compatible(array.dtype, target_dtype):
                errors.append(f"{alias}: dtype {array.dtype} does not match {target_dtype}")
                continue
            if target_shape is None:
                target_shape = array.shape
                target_dtype = array.dtype
            elif array.shape != target_shape:
                errors.append(f"{alias}: shape {array.shape} does not match {target_shape}")
                continue
            prepared.append((array, float(timestamp)))
        if not prepared:
            return errors
        group = _descend(root, f"{section}/{alias}")
        if existing is None:
            sample = prepared[0][0]
            chunks, shards = _chunking(sample, self.chunk_bytes, self.shard_bytes)
            shape = (0, *sample.shape)
            dtype = _STRING if _is_string(sample.dtype) else sample.dtype
            group.create_array("timestamp", shape=(0,), chunks=(chunks[0],), shards=(shards[0],), dtype="f8")
            group.create_array("data", shape=shape, chunks=chunks, shards=shards, dtype=dtype)
            group.attrs["attribute_id"] = attribute_id
            group.attrs["attribute_type"] = kind
        data = group["data"]
        times = group["timestamp"]
        stacked = np.stack([array for array, _ in prepared], axis=0)
        if _is_string(data.dtype):
            stacked = stacked.astype(_STRING)
        elif stacked.dtype != data.dtype:
            stacked = stacked.astype(data.dtype, copy=False)
        times.append(np.asarray([stamp for _, stamp in prepared], dtype=np.float64))
        data.append(stacked)
        return errors

    def _require_root(self) -> zarr.Group:
        if self._root is None:
            raise RuntimeError("store is not open")
        return self._root

    def _array(self, group_path: str, name: str):
        node = self._root
        if node is None:
            return None
        for part in group_path.split("/"):
            if part not in node:
                return None
            node = node[part]
        if name not in node:
            return None
        return node[name]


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


def _is_string(dtype) -> bool:
    return np.dtype(dtype).kind in ("U", "S", "T")


def _compatible(sample_dtype, stored_dtype) -> bool:
    if _is_string(sample_dtype) or _is_string(stored_dtype):
        return _is_string(sample_dtype) and _is_string(stored_dtype)
    return np.can_cast(sample_dtype, stored_dtype, casting="safe")


def _chunking(sample: np.ndarray, chunk_bytes: int, shard_bytes: int) -> tuple[tuple[int, ...], tuple[int, ...]]:
    if _is_string(sample.dtype):
        nbytes = 64 * max(1, int(sample.size))
    else:
        nbytes = max(1, int(sample.nbytes))
    chunk_n = max(1, int(chunk_bytes) // nbytes)
    shard_n = max(chunk_n, int(shard_bytes) // nbytes)
    shard_n -= shard_n % chunk_n
    if shard_n < chunk_n:
        shard_n = chunk_n
    return (chunk_n, *sample.shape), (shard_n, *sample.shape)


def _descend(root: zarr.Group, path: str) -> zarr.Group:
    node = root
    for part in path.split("/"):
        if part not in node:
            node = node.create_group(part)
        else:
            node = node[part]
    return node
