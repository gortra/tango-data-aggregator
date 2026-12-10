import os

import pytest

from tangods_data_aggregator.runs import (
    RunCounter,
    directory_nbytes,
    ensure_run_directory,
    next_deadline,
    store_name,
)


def test_counter_only_moves_forward():
    counter = RunCounter(0)
    assert counter.allocate() == 1
    assert counter.allocate() == 2
    assert RunCounter(4).allocate() == 5


def test_counter_rejects_a_negative_start():
    with pytest.raises(ValueError):
        RunCounter(-1)


def test_run_directory_requires_the_experiment_directory(tmp_path):
    root = tmp_path / "data"
    root.mkdir()
    with pytest.raises(FileNotFoundError, match="experiment directory"):
        ensure_run_directory(str(root), "demo", 1)
    assert not (root / "demo").exists()


def test_run_directory_is_created_inside_the_experiment(tmp_path):
    experiment = tmp_path / "data" / "demo"
    experiment.mkdir(parents=True)
    first = ensure_run_directory(str(tmp_path / "data"), "demo", 2)
    second = ensure_run_directory(str(tmp_path / "data"), "demo", 2)
    assert first == second
    assert os.path.isdir(first)
    assert first.endswith(os.path.join("demo", "run_2"))
    assert sorted(os.listdir(experiment)) == ["run_2"]


def test_store_name_uses_the_full_device_name():
    assert store_name("sys/aggregator/1") == "sys_aggregator_1.zarr"
    assert store_name("lab/aggregator/1") == "lab_aggregator_1.zarr"


def test_deadline_keeps_the_period_until_an_overrun():
    assert next_deadline(10.0, 1.0, 10.2) == 11.0
    assert next_deadline(10.0, 1.0, 12.5) == 12.5


def test_directory_nbytes_walks_nested_files(tmp_path):
    nested = tmp_path / "run_1" / "store.zarr"
    nested.mkdir(parents=True)
    (nested / "chunk").write_bytes(b"abcd")
    assert directory_nbytes(str(tmp_path / "run_1")) == 4
    assert directory_nbytes(str(tmp_path / "missing")) == 0
