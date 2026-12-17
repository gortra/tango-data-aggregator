import datetime as dt

import numpy as np
import pytest
import zarr

import tangods_data_aggregator as tda
from tangods_data_aggregator.reader import FORMAT_VERSIONS
from tangods_data_aggregator.store import FORMAT_VERSION, RunStore

IMAGE = np.arange(6, dtype=np.uint16).reshape(2, 3)
# Sample 5 of "current" was an invalid reading: a gap in the store.
CURRENT_TIMES = [100.0, 101.0, 102.0, 103.0, 104.0, 106.0, 107.0]


def _write(path, name, run_number=4, experiment="demo"):
    store = RunStore(
        str(path / f"{name}.zarr"),
        experiment=experiment,
        run_number=run_number,
        poll_period=1.0,
        buffer_size=10,
        chunk_bytes=64,
    )
    store.open()
    return store


@pytest.fixture
def run_dir(tmp_path):
    directory = tmp_path / "demo" / "run_4"
    directory.mkdir(parents=True)

    first = _write(directory, "sys_aggregator_1")
    assert first.write_run("label", "sys/tg_test/1/string_scalar", "pump-7", 99.0) is None
    assert first.write_run("start_mode", "sys/tg_test/1/mode", 1, 99.0, labels=("off", "on")) is None
    assert first.write_run("offsets", "sys/tg_test/1/double_spectrum", np.array([0.5, 1.5]), 99.0) is None
    assert first.append_recorded(
        "current", "lab/ps/1/current", "poll_attribute",
        [(float(i), t, 4 if i == 2 else 0) for i, t in enumerate(CURRENT_TIMES)],
    ) == []
    assert first.append_recorded(
        "spectrum", "sys/tg_test/1/short_spectrum_ro", "push_attribute",
        [(np.arange(4, dtype=np.int16) + i, 100.5 + i) for i in range(3)],
    ) == []
    first.close(110.0)

    second = _write(directory, "sys_aggregator_2")
    assert second.append_recorded(
        "pressure", "lab/gauge/1/pressure", "poll_attribute",
        [(np.float32(i / 10), 100.25 + i) for i in range(5)],
    ) == []
    assert second.append_recorded(
        "image", "sys/tg_test/1/ushort_image_ro", "push_attribute",
        [(IMAGE + i, 101.0 + 2 * i) for i in range(4)],
    ) == []
    assert second.append_recorded(
        "message", "sys/tg_test/1/string_scalar", "push_attribute",
        [("start", 100.0), ("running", 103.0, 2)],
    ) == []
    assert second.append_recorded(
        "mode", "sys/tg_test/1/mode", "push_attribute", [(0, 100.0), (1, 104.0)], labels=("off", "on"),
    ) == []
    second.close(111.0)
    return directory


def test_run_path_and_list_runs(tmp_path, run_dir):
    assert tda.run_path(tmp_path, "demo", 4) == str(run_dir)
    (tmp_path / "demo" / "run_12").mkdir()
    (tmp_path / "demo" / "run_x").mkdir()
    (tmp_path / "demo" / "notes.txt").write_text("")
    assert tda.list_runs(tmp_path, "demo") == [4, 12]
    with pytest.raises(ValueError):
        tda.run_path(tmp_path, "demo", 0)
    with pytest.raises(ValueError):
        tda.run_path(tmp_path, "../demo", 1)
    with pytest.raises(FileNotFoundError):
        tda.list_runs(tmp_path, "other")


def test_open_run_combines_the_stores(run_dir):
    run = tda.open_run(run_dir)
    assert run.stores == ["sys_aggregator_1", "sys_aggregator_2"]
    assert run.experiment == "demo"
    assert run.run_number == 4
    assert run.poll_period == 1.0
    assert run.time_stop == 111.0
    assert run.run_aliases == ["label", "offsets", "start_mode"]
    assert run.polled_aliases == ["current", "pressure"]
    assert run.pushed_aliases == ["image", "message", "mode", "spectrum"]
    assert run.aliases == run.run_aliases + run.polled_aliases + run.pushed_aliases
    assert run.attribute_id("current") == "lab/ps/1/current"


def test_include_limits_the_stores(run_dir):
    assert tda.open_run(run_dir, include="sys_aggregator_2").stores == ["sys_aggregator_2"]
    assert tda.open_run(run_dir, include="sys/aggregator/1").stores == ["sys_aggregator_1"]
    assert tda.open_run(run_dir, include="*_1.zarr").stores == ["sys_aggregator_1"]
    with pytest.raises(FileNotFoundError):
        tda.open_run(run_dir, include="nothing*")


def test_open_run_refuses_missing_directory(tmp_path):
    with pytest.raises(FileNotFoundError):
        tda.open_run(tmp_path / "run_1")


def test_writer_version_is_one_the_reader_knows():
    assert FORMAT_VERSION in FORMAT_VERSIONS


@pytest.mark.parametrize("version, message", [(None, "no format_version"), (99, "Update")])
def test_unknown_format_version_is_refused(run_dir, version, message):
    root = zarr.open_group(run_dir / "sys_aggregator_2.zarr", mode="a")
    if version is None:
        del root.attrs["format_version"]
    else:
        root.attrs["format_version"] = version
    with pytest.raises(ValueError, match=message):
        tda.open_run(run_dir)
    assert tda.open_run(run_dir, include="sys_aggregator_1").stores == ["sys_aggregator_1"]


def test_alias_in_two_stores_is_refused(run_dir):
    third = _write(run_dir, "sys_aggregator_3")
    third.append_recorded("current", "other/ps/1/current", "poll_attribute", [(1.0, 1.0)])
    third.close(2.0)
    with pytest.raises(ValueError, match="current"):
        tda.open_run(run_dir)


def test_stores_of_another_run_are_refused(run_dir):
    _write(run_dir, "sys_aggregator_3", run_number=5).close(2.0)
    with pytest.raises(ValueError, match="run_number"):
        tda.open_run(run_dir)


def test_time_stop_is_none_while_recording(run_dir):
    _write(run_dir, "sys_aggregator_3")
    assert tda.open_run(run_dir).time_stop is None


def test_get_numpy_scalar_with_gap_and_quality(run_dir):
    data, times, quality = tda.open_run(run_dir).get_numpy("current")
    assert data.tolist() == [0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    assert times.tolist() == CURRENT_TIMES
    assert quality.tolist() == [0, 0, 4, 0, 0, 0, 0]
    assert times.dtype == np.float64 and quality.dtype == np.uint8


def test_get_numpy_keeps_types_and_shapes(run_dir):
    run = tda.open_run(run_dir)
    assert run.get_numpy("pressure")[0].dtype == np.float32
    spectrum = run.get_numpy("spectrum")[0]
    assert spectrum.dtype == np.int16 and spectrum.shape == (3, 4)
    image = run.get_numpy("image")[0]
    assert image.shape == (4, 2, 3)
    assert image[3].tolist() == (IMAGE + 3).tolist()
    assert run.get_numpy("message")[0].tolist() == ["start", "running"]
    assert run.get_numpy("mode")[0].tolist() == [0, 1]


def test_unknown_alias(run_dir):
    with pytest.raises(KeyError, match="nope"):
        tda.open_run(run_dir).get_numpy("nope")


def test_run_values(run_dir):
    values = tda.open_run(run_dir).run_values()
    assert values["label"] == "pump-7"
    assert values["start_mode"] == 1 and isinstance(values["start_mode"], int)
    assert values["offsets"].tolist() == [0.5, 1.5]


def test_select_and_deselect_return_new_runs(run_dir):
    run = tda.open_run(run_dir)
    assert run.select("sys/tg_test/1/*").aliases == [
        "label", "offsets", "start_mode", "image", "message", "mode", "spectrum",
    ]
    assert run.select(["current", "press*"]).aliases == ["current", "pressure"]
    assert run.deselect("sys/tg_test/*").aliases == ["current", "pressure"]
    assert len(run.aliases) == 9
    with pytest.raises(ValueError, match="no series"):
        run.select("typo")
    with pytest.raises(KeyError):
        run.select("current").get_numpy("pressure")


def test_select_time_keeps_start_and_drops_stop(run_dir):
    run = tda.open_run(run_dir).select_time(102.0, 106.0)
    data, times, quality = run.get_numpy("current")
    assert times.tolist() == [102.0, 103.0, 104.0]
    assert data.tolist() == [2.0, 3.0, 4.0]
    assert quality.tolist() == [4, 0, 0]
    assert run.get_numpy("image")[1].tolist() == [103.0, 105.0]
    assert run.get_numpy("label")[0].tolist() == ["pump-7"]


def test_select_time_narrows_and_accepts_datetimes(run_dir):
    run = tda.open_run(run_dir)
    start = dt.datetime.fromtimestamp(101.0, dt.timezone.utc)
    narrowed = run.select_time(start, None).select_time(np.datetime64(0, "s") + np.timedelta64(104, "s"))
    assert narrowed.window == (104.0, None)
    naive = run.select_time(stop=dt.datetime(1970, 1, 1, 0, 1, 43))
    assert naive.get_numpy("current")[1].tolist() == [100.0, 101.0, 102.0]
    iso = run.select_time("1970-01-01T00:01:43", 110)
    assert iso.get_numpy("current")[1].tolist() == [103.0, 104.0, 106.0, 107.0]
    assert run.select_time(200).get_numpy("current")[0].shape == (0,)


def test_select_time_with_unsorted_samples(tmp_path):
    directory = tmp_path / "run_1"
    directory.mkdir()
    store = _write(directory, "agg", run_number=1)
    store.append_recorded("x", "d/x", "push_attribute", [(1, 3.0), (2, 1.0), (3, 2.0), (4, 5.0)])
    store.close(9.0)
    data, times, _ = tda.open_run(directory).select_time(2.0, 4.0).get_numpy("x")
    assert data.tolist() == [1, 3]
    assert times.tolist() == [3.0, 2.0]


def test_read_while_recording(tmp_path):
    directory = tmp_path / "run_1"
    directory.mkdir()
    store = _write(directory, "agg", run_number=1)
    store.append_recorded("x", "d/x", "poll_attribute", [(float(i), float(i)) for i in range(11)])
    store.write_full()
    assert tda.open_run(directory).get_numpy("x")[0].tolist() == [float(i) for i in range(8)]
    store.flush()
    run = tda.open_run(directory)
    assert run.time_stop is None
    assert run.get_numpy("x")[0].tolist() == [float(i) for i in range(11)]
    store.append_recorded("x", "d/x", "poll_attribute", [(11.0, 11.0)])
    store.close(20.0)
    assert run.get_numpy("x")[0].tolist() == [float(i) for i in range(12)]


def test_reader_stops_at_the_shortest_array(run_dir):
    root = zarr.open_group(run_dir / "sys_aggregator_1.zarr", mode="a")
    root["data_recorded/current/data"].append(np.asarray([99.0]))
    data, times, quality = tda.open_run(run_dir).get_numpy("current")
    assert len(data) == len(times) == len(quality) == len(CURRENT_TIMES)


def _datetimes(seconds):
    return (np.asarray(seconds) * 1e9).astype("int64").astype("datetime64[ns]")


def test_get_array_scalar_has_time_and_quality(run_dir):
    array = tda.open_run(run_dir).get_array("current")
    assert array.name == "current"
    assert array.dims == ("time",)
    assert array.time.values.tolist() == _datetimes(CURRENT_TIMES).tolist()
    assert array.quality.dims == ("time",)
    assert array[array.quality == 0].values.tolist() == [0.0, 1.0, 3.0, 4.0, 5.0, 6.0]
    assert array.attrs["attribute_id"] == "lab/ps/1/current"
    assert array.attrs["attribute_type"] == "poll_attribute"
    assert array.attrs["store"] == "sys_aggregator_1"
    sorted_back = array.sortby("time", ascending=False)
    assert sorted_back.quality.values.tolist()[-3] == 4
    assert (array.time.values.astype("int64") / 1e9).tolist() == CURRENT_TIMES


def test_get_array_without_quality(run_dir):
    assert "quality" not in tda.open_run(run_dir).get_array("current", quality=False).coords


def test_get_array_keeps_spectrum_and_image_axes(run_dir):
    run = tda.open_run(run_dir)
    spectrum = run.get_array("spectrum")
    assert spectrum.dims == ("time", "x") and spectrum.dtype == np.int16
    image = run.get_array("image")
    assert image.dims == ("time", "y", "x") and image.shape == (4, 2, 3)
    assert image.isel(time=2).values.tolist() == (IMAGE + 2).tolist()


def test_get_array_enum_and_strings(run_dir):
    run = tda.open_run(run_dir)
    mode = run.get_array("mode")
    assert mode.values.tolist() == [0, 1]
    assert mode.attrs["enum_labels"] == ["off", "on"]
    message = run.get_array("message")
    assert message.values.tolist() == ["start", "running"]
    assert message.quality.values.tolist() == [0, 2]


def test_get_array_lazy_and_time_window(run_dir):
    run = tda.open_run(run_dir).select_time(102.0, 106.0)
    lazy = run.get_array("image", lazy=True)
    assert type(lazy.data).__module__.startswith("dask")
    assert lazy.compute().values.tolist() == [(IMAGE + 1).tolist(), (IMAGE + 2).tolist()]
    assert run.get_array("current").values.tolist() == [2.0, 3.0, 4.0]


def test_get_series(run_dir):
    run = tda.open_run(run_dir)
    series = run.get_series("pressure")
    assert series.name == "pressure"
    assert series.index.name == "time"
    assert series.dtype == np.float32
    assert series.index.values.tolist() == _datetimes([100.25, 101.25, 102.25, 103.25, 104.25]).tolist()
    assert run.get_series("message").tolist() == ["start", "running"]
    with pytest.raises(ValueError, match="get_array"):
        run.get_series("image")


def test_get_dataframe_joins_on_time(run_dir):
    run = tda.open_run(run_dir)
    frame = run.get_dataframe(["current", "pressure", "mode"])
    assert list(frame.columns) == ["current", "pressure", "mode"]
    assert frame.index.is_monotonic_increasing
    assert len(frame) == len(set(CURRENT_TIMES) | {100.25, 101.25, 102.25, 103.25, 104.25})
    assert np.isnan(frame.loc[_datetimes([100.25])[0], "current"])
    assert frame["current"].count() == len(CURRENT_TIMES)
    assert frame.loc[_datetimes([104.0])[0], "mode"] == 1


def test_get_dataframe_defaults_to_scalar_recorded_series(run_dir):
    frame = tda.open_run(run_dir).select_time(None, 103.0).get_dataframe()
    assert sorted(frame.columns) == ["current", "message", "mode", "pressure"]
    assert frame.index.max() < _datetimes([103.0])[0]


def test_get_dataframe_keeps_last_of_equal_times(tmp_path):
    directory = tmp_path / "run_1"
    directory.mkdir()
    store = _write(directory, "agg", run_number=1)
    store.append_recorded("x", "d/x", "poll_attribute", [(1.0, 1.0), (2.0, 1.0), (3.0, 2.0)])
    store.append_recorded("y", "d/y", "poll_attribute", [(5.0, 2.0)])
    store.close(9.0)
    frame = tda.open_run(directory).get_dataframe()
    assert frame["x"].tolist() == [2.0, 3.0]
    assert tda.open_run(directory).select("y").deselect("y").get_dataframe().empty


def test_get_dask_array_reads_lazily(run_dir):
    run = tda.open_run(run_dir)
    lazy = run.get_dask_array("image")
    assert lazy.shape == (4, 2, 3)
    assert lazy[1].compute().tolist() == (IMAGE + 1).tolist()
    windowed = run.select_time(103.0, 106.0).get_dask_array("image")
    assert windowed.compute().tolist() == [(IMAGE + 1).tolist(), (IMAGE + 2).tolist()]


def test_get_dask_array_with_unsorted_window(tmp_path):
    directory = tmp_path / "run_1"
    directory.mkdir()
    store = _write(directory, "agg", run_number=1)
    store.append_recorded("x", "d/x", "push_attribute", [(np.full(3, i), t) for i, t in enumerate([3.0, 1.0, 2.0, 5.0])])
    store.close(9.0)
    lazy = tda.open_run(directory).select_time(2.0, 4.0).get_dask_array("x")
    assert lazy.compute()[:, 0].tolist() == [0, 2]


def test_missing_extra_names_it(run_dir, monkeypatch):
    import builtins

    real_import = builtins.__import__

    def no_xarray(name, *args, **kwargs):
        if name == "xarray":
            raise ImportError("no xarray")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_xarray)
    monkeypatch.delitem(__import__("sys").modules, "xarray", raising=False)
    with pytest.raises(ImportError, match=r"tangods-data-aggregator\[analysis\]"):
        tda.open_run(run_dir).get_array("current")


def test_write_hdf5_keeps_the_layout(run_dir, tmp_path):
    h5py = pytest.importorskip("h5py")
    target = tmp_path / "run_4.h5"
    tda.open_run(run_dir).write_hdf5(target)
    with h5py.File(target, "r") as handle:
        assert handle.attrs["name_experiment"] == "demo"
        assert handle.attrs["run_number"] == 4
        assert handle.attrs["time_stop"] == 111.0
        assert list(handle.attrs["stores"]) == ["sys_aggregator_1", "sys_aggregator_2"]
        assert "window_start" not in handle.attrs
        assert sorted(handle["data_run"]) == ["label", "offsets", "start_mode"]
        assert sorted(handle["data_recorded"]) == ["current", "image", "message", "mode", "pressure", "spectrum"]
        current = handle["data_recorded/current"]
        assert current["data"][:].tolist() == [float(i) for i in range(7)]
        assert current["timestamp"][:].tolist() == CURRENT_TIMES
        assert current["quality"][:].tolist() == [0, 0, 4, 0, 0, 0, 0]
        assert current.attrs["attribute_id"] == "lab/ps/1/current"
        assert current.attrs["attribute_type"] == "poll_attribute"
        assert current.attrs["store"] == "sys_aggregator_1"
        assert handle["data_recorded/image/data"].shape == (4, 2, 3)
        assert handle["data_recorded/image/data"].dtype == np.uint16
        assert handle["data_recorded/image/data"][3].tolist() == (IMAGE + 3).tolist()
        assert handle["data_recorded/pressure/data"].dtype == np.float32
        assert [s.decode() for s in handle["data_recorded/message/data"][:]] == ["start", "running"]
        assert list(handle["data_recorded/mode"].attrs["enum_labels"]) == ["off", "on"]
        assert handle["data_run/label/data"][0].decode() == "pump-7"


def test_write_hdf5_selection_and_window(run_dir, tmp_path):
    h5py = pytest.importorskip("h5py")
    target = tmp_path / "part.h5"
    tda.open_run(run_dir).select(["current", "spectrum", "label"]).select_time(102.0, 106.0).write_hdf5(target)
    with h5py.File(target, "r") as handle:
        assert handle.attrs["window_start"] == 102.0
        assert handle.attrs["window_stop"] == 106.0
        assert sorted(handle["data_recorded"]) == ["current", "spectrum"]
        assert handle["data_recorded/current/timestamp"][:].tolist() == [102.0, 103.0, 104.0]
        assert handle["data_recorded/spectrum/data"][:, 0].tolist() == [2]
        assert handle["data_run/label/timestamp"][:].tolist() == [99.0]
        assert handle["data_recorded/current/data"].chunks is not None


def test_write_hdf5_spans_chunks_and_unsorted_rows(tmp_path):
    h5py = pytest.importorskip("h5py")
    directory = tmp_path / "run_1"
    directory.mkdir()
    store = _write(directory, "agg", run_number=1)
    times = [float(t) for t in range(50)]
    times[10], times[11] = 30.5, 0.5
    store.append_recorded("x", "d/x", "poll_attribute", [(float(i), t) for i, t in enumerate(times)])
    store.close(99.0)
    run = tda.open_run(directory)
    assert run._series["x"].group["data"].chunks[0] < 30
    target = tmp_path / "x.h5"
    run.select_time(5.0, 40.0).write_hdf5(target)
    expected = [i for i, t in enumerate(times) if 5.0 <= t < 40.0]
    with h5py.File(target, "r") as handle:
        assert handle["data_recorded/x/data"][:].tolist() == [float(i) for i in expected]


def test_write_hdf5_does_not_overwrite_by_default(run_dir, tmp_path):
    pytest.importorskip("h5py")
    target = tmp_path / "run_4.h5"
    run = tda.open_run(run_dir).select("current")
    run.write_hdf5(target)
    with pytest.raises(OSError):
        run.write_hdf5(target)
    run.write_hdf5(target, overwrite=True, compression=None)


def _same(first, second):
    """Both runs give the same series, values, types, and settings."""
    assert first.aliases == second.aliases
    for alias in first.aliases:
        assert first.attribute_id(alias) == second.attribute_id(alias)
        for a, b in zip(first.get_numpy(alias), second.get_numpy(alias)):
            assert a.dtype == b.dtype
            np.testing.assert_array_equal(a, b)
    for name in ("stores", "experiment", "run_number", "poll_period", "time_start", "time_stop", "window",
                 "run_aliases", "polled_aliases", "pushed_aliases"):
        assert getattr(first, name) == getattr(second, name), name


@pytest.fixture
def exported(run_dir, tmp_path):
    """The run as an HDF5 file on another host, where the stores are not."""
    pytest.importorskip("h5py")
    target = tmp_path / "elsewhere" / "demo" / "run_4.h5"
    target.parent.mkdir(parents=True)
    tda.open_run(run_dir).write_hdf5(target)
    return target


def test_hdf5_reads_like_the_stores(run_dir, exported, capsys):
    stores, file = tda.open_run(run_dir), tda.open_run(exported)
    _same(stores, file)
    assert str(file.run_values()) == str(stores.run_values())
    stores.info()
    expected = capsys.readouterr().out.replace(str(run_dir), str(exported))
    file.info()
    assert capsys.readouterr().out == expected


def test_hdf5_selections(run_dir, exported):
    def narrow(run):
        return run.select(["current", "message", "image"]).deselect("image").select_time(101.0, 105.0)

    _same(narrow(tda.open_run(run_dir)), narrow(tda.open_run(exported)))
    part = tda.open_run(exported, include="sys/aggregator/2")
    assert part.aliases == tda.open_run(run_dir, include="sys/aggregator/2").aliases
    assert part.stores == ["sys_aggregator_2"]
    with pytest.raises(FileNotFoundError):
        tda.open_run(exported, include="other")


def test_hdf5_is_listed_like_a_run(run_dir, exported, tmp_path):
    root = tmp_path / "elsewhere"
    assert tda.list_runs(root, "demo") == [4]
    assert tda.run_path(root, "demo", 4) == str(exported)
    # With both present, the stores are the original.
    (root / "demo" / "run_4").mkdir()
    assert tda.list_runs(root, "demo") == [4]
    assert tda.run_path(root, "demo", 4) == str(root / "demo" / "run_4")


def test_hdf5_keeps_the_time_window(run_dir, tmp_path):
    pytest.importorskip("h5py")
    part = tda.open_run(run_dir).select_time(102.0, 106.0)
    part.write_hdf5(tmp_path / "part.h5")
    _same(part, tda.open_run(tmp_path / "part.h5"))
    # A file can be narrowed and exported again.
    smaller = tda.open_run(tmp_path / "part.h5").select_time(None, 104.0)
    smaller.write_hdf5(tmp_path / "smaller.h5")
    _same(smaller, tda.open_run(tmp_path / "smaller.h5"))


def test_hdf5_without_samples_in_the_window(run_dir, tmp_path):
    pytest.importorskip("h5py")
    tda.open_run(run_dir).select_time(500.0).write_hdf5(tmp_path / "empty.h5")
    run = tda.open_run(tmp_path / "empty.h5")
    assert len(run.get_numpy("message")[0]) == 0
    assert run.get_numpy("image")[0].shape == (0, 2, 3)


def test_hdf5_unsorted_rows(tmp_path):
    pytest.importorskip("h5py")
    directory = tmp_path / "run_1"
    directory.mkdir()
    store = _write(directory, "agg", run_number=1)
    store.append_recorded("x", "d/x", "poll_attribute", [(i, t) for i, t in enumerate([1.0, 9.0, 2.0, 3.0])])
    store.append_recorded("s", "d/s", "poll_attribute", [(str(i), t) for i, t in enumerate([1.0, 9.0, 2.0, 3.0])])
    store.close(99.0)
    run = tda.open_run(directory)
    run.write_hdf5(tmp_path / "run_1.h5")
    file = tda.open_run(tmp_path / "run_1.h5").select_time(0.0, 5.0)
    assert file.get_numpy("x")[0].tolist() == [0, 2, 3]
    _same(run.select_time(0.0, 5.0), file)


def test_hdf5_refuses_foreign_and_unfinished_files(run_dir, tmp_path, monkeypatch):
    h5py = pytest.importorskip("h5py")
    with h5py.File(tmp_path / "foreign.h5", "w") as handle:
        handle["x"] = [1, 2]
    with pytest.raises(ValueError, match="no format_version"):
        tda.open_run(tmp_path / "foreign.h5")

    def broken(*args):
        raise OSError("disk full")

    monkeypatch.setattr("tangods_data_aggregator.reader._copy_hdf5", broken)
    with pytest.raises(OSError):
        tda.open_run(run_dir).write_hdf5(tmp_path / "unfinished.h5")
    with pytest.raises(ValueError, match="did not finish"):
        tda.open_run(tmp_path / "unfinished.h5")


def test_hdf5_has_no_dask_arrays(exported):
    with pytest.raises(ValueError, match="get_numpy"):
        tda.open_run(exported).get_dask_array("image")


def test_info_lists_the_run(run_dir, capsys):
    tda.open_run(run_dir).select_time(101.0).info()
    text = capsys.readouterr().out
    assert "Run 4 of experiment demo" in text
    assert "sys_aggregator_1, sys_aggregator_2" in text
    assert "polled attributes (2)" in text
    assert "2x3 uint16, 4 samples" in text
    assert "scalar string" in text
    assert "1970-01-01 00:01:41.000 UTC to end" in text
