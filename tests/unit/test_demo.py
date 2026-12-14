"""Synthetic laser demo runs written with RunStore."""

import json
from pathlib import Path

import pytest

import tangods_data_aggregator as tda
from tangods_data_aggregator.config import load_config
from tangods_data_aggregator.demo import LASER_CONFIG, write_laser_experiment, write_laser_run

START = 1_765_000_000.0


def test_write_laser_run_refuses_an_existing_directory(tmp_path):
    write_laser_run(tmp_path, experiment="laser", run=1, duration=5.0)
    with pytest.raises(FileExistsError):
        write_laser_run(tmp_path, experiment="laser", run=1, duration=5.0)


def test_write_laser_run_rejects_bad_arguments(tmp_path):
    with pytest.raises(ValueError, match="run number"):
        write_laser_run(tmp_path, run=0, duration=5.0)
    with pytest.raises(ValueError, match="duration"):
        write_laser_run(tmp_path, run=1, duration=0.0)


def test_laser_experiment_has_two_runs_and_a_full_catalogue(tmp_path):
    paths = write_laser_experiment(tmp_path, experiment="laser", runs=(1, 2), duration=12.0)
    assert tda.list_runs(tmp_path, "laser") == [1, 2]
    assert len(paths) == 2

    config_path = tmp_path / "laser.json"
    written = json.loads(config_path.read_text())
    assert written == LASER_CONFIG
    package_example = Path(__file__).resolve().parents[2] / "examples" / "laser.json"
    assert json.loads(package_example.read_text()) == LASER_CONFIG

    loaded = load_config(config_path)
    assert set(loaded) == {"sys/aggregator/1", "sys/aggregator/2"}
    for aggregator, kinds in loaded.items():
        for section, refs in kinds.items():
            for ref in refs:
                assert (ref.alias, ref.device, ref.attribute, aggregator) in [
                    tuple(row) for row in LASER_CONFIG[section]
                ]

    run = tda.open_run(paths[0])
    assert run.run_aliases == ["mode", "operator", "sample", "setpoint"]
    assert run.polled_aliases == ["power", "pressure", "shutter", "temperature"]
    assert run.pushed_aliases == ["delay", "diode", "image", "spectrum"]
    values = run.run_values()
    assert values["sample"] == "quartz"
    assert values["mode"] == 1
    assert abs(run.time_start - START) < 1e-6
    assert abs(run.time_stop - (START + 12.0)) < 1e-6

    shutter = run.get_array("shutter")
    assert shutter.attrs["enum_labels"] == ["closed", "open"]
    assert run.get_array("image").ndim == 3
    assert run.get_array("spectrum").sizes["x"] == 16
    assert (run.get_array("power").quality == 4).any()

    for section, rows in LASER_CONFIG.items():
        for alias, device, attribute, aggregator in rows:
            assert alias in run.aliases
            assert run.attribute_id(alias) == f"{device}/{attribute}"
            store = "sys_aggregator_1" if aggregator.endswith("/1") else "sys_aggregator_2"
            assert run.get_array(alias).attrs["store"] == store

    other = tda.open_run(paths[1])
    assert other.run_values()["sample"] == "sapphire"
    assert other.run_values()["mode"] == 0
