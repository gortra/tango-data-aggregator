import numpy as np
import zarr

from tangods_data_aggregator.store import RunStore


def _store(tmp_path, name="sys_aggregator_1.zarr"):
    path = tmp_path / name
    store = RunStore(
        str(path),
        experiment="demo",
        run_number=1,
        poll_period=1.0,
        buffer_size=10,
        chunk_bytes=64,
        shard_bytes=128,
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


def test_empty_batch_writes_nothing(tmp_path):
    store = _store(tmp_path)
    assert store.append_recorded("current", "dev/attr", "poll_attribute", []) == []
    store.close(1.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert "data_recorded" not in root


def test_bytes_are_stored_as_unsigned_bytes(tmp_path):
    store = _store(tmp_path)
    assert store.write_run("blob", "dev/blob", b"abc", 1.0) is None
    store.close(2.0)
    root = zarr.open_group(tmp_path / "sys_aggregator_1.zarr", mode="r")
    assert root["data_run/blob/data"][0].tolist() == [ord("a"), ord("b"), ord("c")]
