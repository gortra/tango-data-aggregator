from pathlib import Path

from tangods_data_aggregator.config import load_config


def test_integration_config_splits_one_tango_test_device_over_two_aggregators():
    path = Path(__file__).resolve().parents[1] / "integration" / "run.json"
    grouped = load_config(path)
    names = {
        aggregator: {section: [item.full_name for item in rows] for section, rows in sections.items()}
        for aggregator, sections in grouped.items()
    }
    assert names == {
        "sys/aggregator/1": {
            "attributes_run": ["sys/tg_test/1/string_scalar"],
            "attributes_poll": ["sys/tg_test/1/double_scalar"],
            "attributes_push": [],
        },
        "sys/aggregator/2": {
            "attributes_run": [],
            "attributes_poll": ["sys/tg_test/1/double_spectrum_ro"],
            "attributes_push": ["sys/tg_test/1/short_scalar_ro"],
        },
    }
