import json

import pytest

from tangods_data_aggregator.config import (
    Assignment,
    check_aggregators,
    configuration_document,
    configuration_summary,
    load_config,
    make_assignment,
    parse_config,
)


def _config():
    return {
        "attributes_run": [
            ["voltage", "lab-c/power_supply/1", "voltage", "sys/aggregator/1"],
            ["state", "sys/tg_test/1", "State", "sys/aggregator/2"],
        ],
        "attributes_poll": [
            ["current", "lab-c/power_supply/1", "current", "sys/aggregator/1"],
        ],
        "attributes_push": [
            ["short_scalar_ro", "sys/tg_test/1", "short_scalar_ro", "sys/aggregator/1"],
            ["double_scalar", "sys/tg_test/2", "double_scalar", "sys/aggregator/2"],
        ],
    }


def test_fan_out_keeps_each_aggregators_rows():
    grouped = parse_config(_config())
    assert set(grouped) == {"sys/aggregator/1", "sys/aggregator/2"}
    first = grouped["sys/aggregator/1"]
    assert [item.alias for item in first["attributes_run"]] == ["voltage"]
    assert first["attributes_run"][0].full_name == "lab-c/power_supply/1/voltage"
    assert first["attributes_poll"][0].as_row() == [
        "current", "lab-c/power_supply/1", "current",
    ]
    assert [item.alias for item in first["attributes_push"]] == ["short_scalar_ro"]
    second = grouped["sys/aggregator/2"]
    assert second["attributes_poll"] == ()
    assert [item.alias for item in second["attributes_run"]] == ["state"]


def test_config_aggregators_must_be_on_the_allowed_list():
    grouped = parse_config(_config())
    check_aggregators(grouped, ("sys/aggregator/1", "sys/aggregator/2"))
    with pytest.raises(ValueError, match="rejected aggregator sys/aggregator/2"):
        check_aggregators(grouped, ("sys/aggregator/1",))


def test_every_rejected_aggregator_is_named():
    grouped = parse_config(_config())
    with pytest.raises(ValueError, match="sys/aggregator/1") as caught:
        check_aggregators(grouped, ())
    assert "sys/aggregator/2" in str(caught.value)


def test_configuration_document_lists_each_aggregators_rows():
    document = json.loads(configuration_document(parse_config(_config())))
    assert document["sys/aggregator/1"]["attributes_run"] == [
        ["voltage", "lab-c/power_supply/1", "voltage"],
    ]
    assert document["sys/aggregator/1"]["attributes_poll"] == [
        ["current", "lab-c/power_supply/1", "current"],
    ]
    assert document["sys/aggregator/2"]["attributes_poll"] == []
    assert document["sys/aggregator/2"]["attributes_push"] == [
        ["double_scalar", "sys/tg_test/2", "double_scalar"],
    ]


def test_configuration_summary_counts_each_section():
    summary = configuration_summary(parse_config(_config()))
    assert summary == (
        "loaded sys/aggregator/1 (run 1, poll 1, push 1)"
        "; sys/aggregator/2 (run 1, poll 0, push 1)"
    )


def test_load_config_reads_the_operator_file(tmp_path):
    path = tmp_path / "run.json"
    path.write_text(json.dumps(_config()), encoding="utf-8")
    grouped = load_config(path)
    assert "sys/aggregator/1" in grouped


def test_assignment_round_trip():
    sections = parse_config(_config())["sys/aggregator/1"]
    assignment = make_assignment("demo", 3, 1.5, sections)
    restored = Assignment.from_json(assignment.to_json())
    assert restored == assignment
    assert restored.run_number == 3
    assert restored.polling_period == 1.5


def test_missing_section_is_rejected():
    data = _config()
    del data["attributes_push"]
    with pytest.raises(ValueError, match="attributes_push"):
        parse_config(data)


def test_duplicate_alias_is_rejected():
    data = _config()
    data["attributes_poll"].append(
        ["current", "sys/tg_test/1", "double_scalar", "sys/aggregator/1"]
    )
    with pytest.raises(ValueError, match="duplicate alias"):
        parse_config(data)


def test_alias_is_unique_across_lists_and_aggregators():
    data = _config()
    data["attributes_push"].append(
        ["voltage", "sys/tg_test/1", "double_scalar", "sys/aggregator/2"]
    )
    with pytest.raises(ValueError, match="duplicate alias 'voltage'"):
        parse_config(data)
    sections = parse_config(_config())["sys/aggregator/1"]
    sections["attributes_poll"] = sections["attributes_run"]
    with pytest.raises(ValueError, match="duplicate alias 'voltage'"):
        make_assignment("demo", 1, 1.0, sections)


def test_empty_configuration_is_rejected():
    with pytest.raises(ValueError, match="no attributes"):
        parse_config({name: [] for name in (
            "attributes_run", "attributes_poll", "attributes_push",
        )})


def test_run_number_does_not_reuse_or_start_at_zero():
    sections = parse_config(_config())["sys/aggregator/1"]
    with pytest.raises(ValueError):
        make_assignment("demo", 0, 1.0, sections)


def test_experiment_name_is_a_single_directory():
    sections = parse_config(_config())["sys/aggregator/1"]
    with pytest.raises(ValueError):
        make_assignment("demo/run", 1, 1.0, sections)


def test_slash_in_an_alias_is_rejected():
    data = _config()
    data["attributes_run"][0][0] = "vol/tage"
    with pytest.raises(ValueError, match="alias"):
        parse_config(data)
