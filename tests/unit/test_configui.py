import json
import threading
from types import SimpleNamespace
from urllib import error, request

import pytest

from tango_da.config import SECTIONS, load_config, parse_config
from tango_da.configui import (
    Catalog,
    CatalogError,
    bind,
    load_document,
    save_document,
)


class FakeDatabase:
    def __init__(self):
        self.calls = []
        self.exported = {
            "sys/tg_test/1": 1,
            "sys/tg_test/2": 0,
            "sys/aggregator/1": 1,
            "sys/aggregator/2": 0,
        }

    def get_device_domain(self, wildcard):
        self.calls.append(("get_device_domain", wildcard))
        return ["sys", "lab-c"]

    def get_device_family(self, wildcard):
        self.calls.append(("get_device_family", wildcard))
        return {"sys": ["tg_test", "aggregator"], "lab-c": ["power_supply"]}[wildcard.split("/")[0]]

    def get_device_member(self, wildcard):
        self.calls.append(("get_device_member", wildcard))
        prefix = wildcard.removesuffix("/*")
        return {
            "sys/tg_test": ["1", "2"],
            "sys/aggregator": ["1", "2"],
            "lab-c/power_supply": ["1"],
        }[prefix]

    def get_device_info(self, name):
        self.calls.append(("get_device_info", name))
        return SimpleNamespace(exported=self.exported[name])

    def get_device_name(self, server_name, class_name):
        self.calls.append(("get_device_name", server_name, class_name))
        return ["sys/aggregator/2", "sys/aggregator/1"]

    def command_inout(self, command, argin=None):
        self.calls.append((command, argin))
        return ["sys/tg_test/2", "sys/tg_test/1"]


class Kind:
    def __init__(self, name):
        self.name = name


class Proxy:
    def __init__(self, recorder, name):
        self.recorder = recorder
        self.name = name

    def get_attribute_list(self):
        self.recorder.listed.append(self.name)
        return ["State", "double_scalar", ""]

    def get_attribute_config(self, attribute):
        self.recorder.configured.append((self.name, attribute))
        return SimpleNamespace(
            data_type=Kind("DevDouble"),
            data_format=Kind("SCALAR"),
            unit="V",
            events=SimpleNamespace(
                ch_event=SimpleNamespace(abs_change="Not specified", rel_change="Not specified")
            ),
        )


class Recorder:
    def __init__(self):
        self.opened = []
        self.listed = []
        self.configured = []

    def __call__(self, name):
        self.opened.append(name)
        return Proxy(self, name)


def catalog():
    database = FakeDatabase()
    recorder = Recorder()
    return Catalog(database, recorder), database, recorder


def test_tree_and_search_do_not_open_a_device_until_it_is_expanded():
    page, database, recorder = catalog()
    assert [item["name"] for item in page.children("")["children"]] == ["lab-c", "sys"]
    assert [item["name"] for item in page.children("sys")["children"]] == ["aggregator", "tg_test"]
    devices = page.children("sys/tg_test")
    assert [item["path"] for item in devices["children"]] == ["sys/tg_test/1", "sys/tg_test/2"]
    assert page.search("tg_test") == ["sys/tg_test/1", "sys/tg_test/2"]
    assert page.search("sys/*") == ["sys/tg_test/1", "sys/tg_test/2"]
    assert page.search("  ") == []
    assert database.calls == [
        ("get_device_domain", "*"),
        ("get_device_family", "sys/*"),
        ("get_device_member", "sys/tg_test/*"),
        ("DbGetDeviceWideList", "*tg_test*"),
        ("DbGetDeviceWideList", "sys/*"),
    ]
    assert recorder.opened == []

    opened = page.children("sys/tg_test/1")
    assert opened["exported"] is True
    assert [item["name"] for item in opened["children"]] == ["State", "double_scalar"]
    assert recorder.opened == ["sys/tg_test/1"]
    assert recorder.listed == ["sys/tg_test/1"]
    assert recorder.configured == []

    closed = page.children("sys/tg_test/2")
    assert closed == {
        "node": "sys/tg_test/2",
        "kind": "device",
        "exported": False,
        "children": [],
    }
    assert recorder.opened == ["sys/tg_test/1"]
    with pytest.raises(CatalogError, match="not exported"):
        page.attribute_config("sys/tg_test/2", "double_scalar")
    assert recorder.opened == ["sys/tg_test/1"]


def test_aggregators_are_the_class_list_and_exported_ones_are_marked():
    page, database, recorder = catalog()
    assert page.aggregators() == [
        {"name": "sys/aggregator/1", "exported": True},
        {"name": "sys/aggregator/2", "exported": False},
    ]
    assert ("get_device_name", "*", "DataAggregator") in database.calls
    assert recorder.opened == []


def test_change_event_flag_requires_a_real_threshold():
    specs = {
        "absent": ("Not specified", "Not specified", False),
        "empty": ("", "   ", False),
        "nan": ("NaN", "nan", False),
        "float_nan": (float("nan"), None, False),
        "words": ("Not specified\nNot specified", "", False),
        "abs": ("0.2", "Not specified", True),
        "rel": ("Not specified", "10", True),
        "zero": ("0", "Not specified", True),
        "mixed": ("NaN, 1.5", "Not specified", True),
    }

    class ConfigProxy:
        def get_attribute_config_ex(self, name):
            abs_change, rel_change, _expected = specs[name]
            return [SimpleNamespace(
                data_type=Kind("DevShort"),
                data_format=Kind("SPECTRUM"),
                unit="A",
                events=SimpleNamespace(
                    ch_event=SimpleNamespace(abs_change=abs_change, rel_change=rel_change)
                ),
            )]

    class Database:
        def get_device_info(self, name):
            return SimpleNamespace(exported=1)

    page = Catalog(Database(), lambda name: ConfigProxy())
    for name, (abs_change, rel_change, expected) in specs.items():
        got = page.attribute_config("sys/tg_test/1", name)
        assert got["change_event"] is expected
        assert got["type"] == "DevShort"
        assert got["format"] == "SPECTRUM"
        assert got["unit"] == "A"
        assert got["abs_change"] == ("" if abs_change is None else str(abs_change).strip())
        assert got["rel_change"] == ("" if rel_change is None else str(rel_change).strip())


def _good_document():
    return {
        "attributes_run": [
            ["voltage", "lab-c/power_supply/1", "voltage", "sys/aggregator/1"],
        ],
        "attributes_poll": [
            ["voltage", "sys/tg_test/1", "double_scalar", "sys/aggregator/1"],
        ],
        "attributes_push": [
            ["short_scalar_ro", "sys/tg_test/1", "short_scalar_ro", "sys/aggregator/1"],
        ],
    }


def test_save_round_trips_through_load_config(tmp_path):
    path = tmp_path / "run.json"
    document = _good_document()
    save_document(path, document)
    written = json.loads(path.read_text(encoding="utf-8"))
    assert list(written) == list(SECTIONS)
    assert load_config(path) == parse_config(document)
    assert load_document(path) == written


@pytest.mark.parametrize(
    "document",
    [
        {"attributes_run": [], "attributes_poll": []},
        {
            "attributes_run": [
                ["voltage", "lab-c/power_supply/1", "voltage", "sys/aggregator/1"],
                ["voltage", "sys/tg_test/1", "State", "sys/aggregator/1"],
            ],
            "attributes_poll": [],
            "attributes_push": [],
        },
        {
            "attributes_run": [
                ["vol/tage", "lab-c/power_supply/1", "voltage", "sys/aggregator/1"],
            ],
            "attributes_poll": [],
            "attributes_push": [],
        },
        {
            "attributes_run": [
                ["", "lab-c/power_supply/1", "voltage", "sys/aggregator/1"],
            ],
            "attributes_poll": [],
            "attributes_push": [],
        },
    ],
)
def test_save_rejects_what_parse_config_rejects(tmp_path, document):
    path = tmp_path / "run.json"
    path.write_text("keep\n", encoding="utf-8")
    with pytest.raises(ValueError):
        save_document(path, document)
    assert path.read_text(encoding="utf-8") == "keep\n"
    assert not (tmp_path / ".run.json.tmp").exists()


def test_page_serves_the_lists_and_save_validation(tmp_path):
    page, _database, recorder = catalog()
    server = bind(page, "127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    base = f"http://{host}:{port}"
    try:
        with request.urlopen(base + "/") as response:
            html = response.read().decode()
        assert "polling_period" in html
        assert "Add to push" in html

        with request.urlopen(base + "/api/tree?node=sys/tg_test") as response:
            listing = json.load(response)
        assert recorder.opened == []
        assert [item["name"] for item in listing["children"]] == ["1", "2"]

        path = tmp_path / "run.json"
        bad = _post(base + "/api/save", {"path": str(path), "document": {"attributes_run": []}})
        assert bad[0] == 400
        assert not path.exists()

        good = _good_document()
        status, payload = _post(base + "/api/save", {"path": str(path), "document": good})
        assert status == 200
        assert payload["saved"] == str(path)
        assert load_config(path) == parse_config(good)

        status, loaded = _post(base + "/api/load", {"path": str(path)})
        assert status == 200
        assert loaded["attributes_push"][0][0] == "short_scalar_ro"
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def _post(url, payload):
    body = json.dumps(payload).encode()
    req = request.Request(url, data=body, headers={"Content-Type": "application/json"})
    try:
        with request.urlopen(req) as response:
            return response.status, json.load(response)
    except error.HTTPError as err:
        return err.code, json.load(err)
