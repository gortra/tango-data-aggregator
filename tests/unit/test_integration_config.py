from pathlib import Path

from tangods_data_aggregator.config import load_config


def test_integration_config_uses_one_tango_test_device():
    path = Path(__file__).resolve().parents[1] / "integration" / "run.json"
    grouped = load_config(path)
    assert list(grouped) == ["sys/aggregator/1"]
    sections = grouped["sys/aggregator/1"]
    assert [item.full_name for item in sections["attributes_run"]] == [
        "sys/tg_test/1/string_scalar",
    ]
    assert [item.full_name for item in sections["attributes_poll"]] == [
        "sys/tg_test/1/double_scalar",
    ]
    assert [item.full_name for item in sections["attributes_push"]] == [
        "sys/tg_test/1/short_scalar_ro",
    ]
