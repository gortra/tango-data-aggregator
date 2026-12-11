import numpy as np
import pytest
import zarr

from tangods_data_aggregator.store import FORMAT_VERSION, RunStore


def _store(tmp_path, name="sys_aggregator_1.zarr"):
    path = tmp_path / name
    store = RunStore(
        str(path),
        experiment="demo",
        run_number=1,
        poll_period=1.0,
        buffer_size=10,
        chunk_bytes=64,
    )
    store.open()
    return store


def test_scalar_poll_appends_along_time(tmp_path):
    store = _store(tmp_path)
    errors = store.append_recorded(
        "current",
        "lab-c/power_supply/1/current",
        "poll_attribute",
        [(1.5, 10.0), (2.5, 11.0), (3.5, 12.0)],
    )
    assert errors == []
    store.close(99.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    data = root["data_recorded/current/data"][:]
    stamps = root["data_recorded/current/timestamp"][:]
    assert data.tolist() == [1.5, 2.5, 3.5]
    assert stamps.tolist() == [10.0, 11.0, 12.0]
    assert root["data_recorded/current"].attrs["attribute_id"] == "lab-c/power_supply/1/current"
    assert root["data_recorded/current"].attrs["attribute_type"] == "poll_attribute"
    assert root.attrs["name_experiment"] == "demo"
    assert root.attrs["run_number"] == 1
    assert root.attrs["time_stop"] == 99.0
    assert "time_start" in root.attrs


def test_string_run_attribute_is_written_once(tmp_path):
    store = _store(tmp_path)
    assert store.write_run("label", "sys/tg_test/1/string_scalar", "pump-7", 5.0) is None
    assert store.write_run("label", "sys/tg_test/1/string_scalar", "other", 6.0) is None
    store.close(8.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_run/label/data"][:].tolist() == ["pump-7"]
    assert root["data_run/label/timestamp"][:].tolist() == [5.0]
    assert root["data_run/label"].attrs["attribute_type"] == "run_attribute"


def test_spectrum_and_image_keep_their_shape(tmp_path):
    store = _store(tmp_path)
    spectrum = np.arange(4, dtype=np.int16)
    image = np.arange(6, dtype=np.uint16).reshape(2, 3)
    assert store.append_recorded(
        "spectrum", "sys/tg_test/1/short_spectrum_ro", "push_attribute",
        [(spectrum, 1.0), (spectrum + 1, 2.0)],
    ) == []
    assert store.append_recorded(
        "image", "sys/tg_test/1/ushort_image_ro", "push_attribute",
        [(image, 1.0)],
    ) == []
    store.close(3.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_recorded/spectrum/data"].shape == (2, 4)
    assert root["data_recorded/image/data"].shape == (1, 2, 3)
    assert root["data_recorded/image/data"][0].tolist() == image.tolist()


def test_shape_mismatch_is_skipped(tmp_path):
    store = _store(tmp_path)
    errors = store.append_recorded(
        "spectrum", "sys/tg_test/1/short_spectrum_ro", "poll_attribute",
        [(np.arange(4), 1.0), (np.arange(5), 2.0), (np.arange(4) + 3, 3.0)],
    )
    assert len(errors) == 1
    assert "does not match" in errors[0]
    store.close(4.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_recorded/spectrum/data"].shape == (2, 4)
    assert root["data_recorded/spectrum/timestamp"][:].tolist() == [1.0, 3.0]


def test_reopen_appends_and_keeps_time_start(tmp_path):
    store = _store(tmp_path)
    store.append_recorded(
        "current", "lab-c/power_supply/1/current", "poll_attribute", [(1.0, 10.0)],
    )
    store.close(20.0)
    started = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r").attrs["time_start"]

    again = _store(tmp_path)
    assert again._root.attrs.get("time_stop", None) is None or "time_stop" not in again._root.attrs
    again.append_recorded(
        "current", "lab-c/power_supply/1/current", "poll_attribute", [(4.0, 30.0)],
    )
    again.close(40.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root.attrs["time_start"] == started
    assert root.attrs["time_stop"] == 40.0
    assert root["data_recorded/current/data"][:].tolist() == [1.0, 4.0]


def test_store_records_its_format_version(tmp_path):
    _store(tmp_path).close(1.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root.attrs["format_version"] == FORMAT_VERSION
    _store(tmp_path).close(2.0)
    assert zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r").attrs["format_version"] == FORMAT_VERSION


@pytest.mark.parametrize("found", [None, FORMAT_VERSION + 1])
def test_reopen_refuses_another_format_version(tmp_path, found):
    _store(tmp_path).close(1.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="a")
    if found is None:
        del root.attrs["format_version"]
    else:
        root.attrs["format_version"] = found
    with pytest.raises(ValueError, match="format version"):
        _store(tmp_path)


def test_empty_batch_writes_nothing(tmp_path):
    store = _store(tmp_path)
    assert store.append_recorded("current", "dev/attr", "poll_attribute", []) == []
    store.close(1.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert "data_recorded" not in root


def _recorded(tmp_path, alias="current"):
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    return root[f"data_recorded/{alias}/data"][:], root[f"data_recorded/{alias}/timestamp"][:]


def _scalars(start, count):
    return [(float(i), float(i)) for i in range(start, start + count)]


def test_samples_stay_in_memory_until_flush(tmp_path):
    store = _store(tmp_path)
    assert store.append_recorded("current", "dev/attr", "poll_attribute", _scalars(0, 3)) == []
    assert store.pending_bytes() == 3 * 8
    data, stamps = _recorded(tmp_path)
    assert data.shape == (0,) and stamps.shape == (0,)
    assert store.flush() == []
    assert store.pending_bytes() == 0
    data, stamps = _recorded(tmp_path)
    assert data.tolist() == [0.0, 1.0, 2.0]
    assert stamps.tolist() == [0.0, 1.0, 2.0]
    store.close(9.0)


def test_write_full_writes_only_complete_chunks(tmp_path):
    store = _store(tmp_path)
    store.append_recorded("current", "dev/attr", "poll_attribute", _scalars(0, 19))
    assert store.has_full_chunk()
    data, _ = _recorded(tmp_path)
    assert data.shape == (0,)
    assert store.write_full() == []
    assert not store.has_full_chunk()
    data, _ = _recorded(tmp_path)
    assert data.tolist() == [float(i) for i in range(16)]
    assert store.pending_bytes() == 3 * 8
    store.close(9.0)
    data, stamps = _recorded(tmp_path)
    assert data.tolist() == [float(i) for i in range(19)]
    assert stamps.tolist() == data.tolist()


def test_flush_then_fill_completes_the_partial_chunk(tmp_path):
    store = _store(tmp_path)
    store.append_recorded("current", "dev/attr", "poll_attribute", _scalars(0, 3))
    store.flush()
    store.append_recorded("current", "dev/attr", "poll_attribute", _scalars(3, 5))
    store.write_full()
    assert store.pending_bytes() == 0
    data, _ = _recorded(tmp_path)
    assert data.tolist() == [float(i) for i in range(8)]
    store.close(9.0)


def test_chunk_is_one_file_of_about_chunk_bytes(tmp_path):
    store = _store(tmp_path)
    store.append_recorded("current", "dev/attr", "poll_attribute", _scalars(0, 24))
    store.close(9.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_recorded/current/data"].chunks == (8,)
    assert root["data_recorded/current/data"].shards is None
    chunk_files = list((tmp_path / "sys_aggregator_1.zarr" / "data_recorded" / "current" / "data" / "c").iterdir())
    assert len(chunk_files) == 3


def test_reopen_keeps_chunk_rows_of_existing_series(tmp_path):
    store = _store(tmp_path)
    store.append_recorded("current", "dev/attr", "poll_attribute", _scalars(0, 3))
    store.close(9.0)
    again = RunStore(
        str(tmp_path / "sys_aggregator_1.zarr"),
        experiment="demo", run_number=1, poll_period=1.0, buffer_size=10, chunk_bytes=1024,
    )
    again.open()
    again.append_recorded("current", "dev/attr", "poll_attribute", _scalars(3, 5))
    again.write_full()
    assert again.pending_bytes() == 0
    again.close(10.0)
    data, _ = _recorded(tmp_path)
    assert data.tolist() == [float(i) for i in range(8)]


def test_reopen_trims_data_longer_than_timestamp(tmp_path):
    store = _store(tmp_path)
    store.append_recorded("current", "dev/attr", "poll_attribute", _scalars(0, 3))
    store.close(9.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="a")
    root["data_recorded/current/data"].append(np.asarray([99.0]))
    root["data_recorded/current/quality"].append(np.asarray([0], dtype=np.uint8))

    again = _store(tmp_path)
    again.append_recorded("current", "dev/attr", "poll_attribute", _scalars(3, 1))
    again.close(10.0)
    data, stamps = _recorded(tmp_path)
    assert data.tolist() == [0.0, 1.0, 2.0, 3.0]
    assert stamps.tolist() == data.tolist()


def test_reopened_partial_chunk_is_completed_in_order(tmp_path):
    store = _store(tmp_path)
    store.append_recorded("spec", "dev/spec", "poll_attribute", [(np.full(2, float(i)), float(i), i % 2) for i in range(3)])
    store.close(9.0)
    again = _store(tmp_path)
    again.append_recorded("spec", "dev/spec", "poll_attribute", [(np.full(2, float(i)), float(i), i % 2) for i in range(3, 9)])
    again.flush()
    again.close(10.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_recorded/spec/data"][:, 0].tolist() == [float(i) for i in range(9)]
    assert root["data_recorded/spec/timestamp"][:].tolist() == [float(i) for i in range(9)]
    assert root["data_recorded/spec/quality"][:].tolist() == [i % 2 for i in range(9)]


@pytest.mark.parametrize("dtype", ["int16", "uint16", "int32", "float32", "bool"])
def test_python_scalars_take_the_attribute_dtype(tmp_path, dtype):
    store = _store(tmp_path)
    value = True if dtype == "bool" else 3
    assert store.append_recorded("x", "dev/x", "push_attribute", [(value, 1.0)], dtype=np.dtype(dtype)) == []
    assert store.write_run("r", "dev/r", value, 1.0, dtype=np.dtype(dtype)) is None
    store.close(2.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_recorded/x/data"].dtype == np.dtype(dtype)
    assert root["data_run/r/data"].dtype == np.dtype(dtype)


def test_quality_is_stored_next_to_timestamp(tmp_path):
    store = _store(tmp_path)
    store.append_recorded(
        "current", "dev/attr", "poll_attribute", [(1.0, 1.0), (2.0, 2.0, 2), (3.0, 3.0, 4)],
    )
    store.write_run("label", "dev/label", "x", 1.0, 4)
    store.close(9.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_recorded/current/quality"][:].tolist() == [0, 2, 4]
    assert root["data_run/label/quality"][:].tolist() == [4]


def test_enum_labels_are_group_attributes(tmp_path):
    store = _store(tmp_path)
    store.append_recorded("mode", "dev/mode", "push_attribute", [(1, 1.0)], ["off", "on"])
    store.write_run("start_mode", "dev/mode", 0, 1.0, labels=("off", "on"))
    store.close(9.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_recorded/mode"].attrs["enum_labels"] == ["off", "on"]
    assert root["data_run/start_mode"].attrs["enum_labels"] == ["off", "on"]


def test_unknown_kind_is_refused(tmp_path):
    store = _store(tmp_path)
    with pytest.raises(ValueError):
        store.append_recorded("x", "dev/x", "run_attribute", [(1.0, 1.0)])
    store.close(1.0)


def test_bytes_are_stored_as_unsigned_bytes(tmp_path):
    store = _store(tmp_path)
    assert store.write_run("blob", "dev/blob", b"abc", 1.0) is None
    store.close(2.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_run/blob/data"][0].tolist() == [ord("a"), ord("b"), ord("c")]
