import asyncio
import json
from types import SimpleNamespace

import pytest

from tangods_data_aggregator.config import SECTIONS, load_config, parse_config
from tangods_data_aggregator.configui import (
    Catalog,
    CatalogError,
    addition_errors,
    alias_from_pattern,
    document_from_rows,
    load_document,
    rows_from_document,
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
        if class_name == "RunConfigurator":
            return ["sys/configurator/1"]
        return ["sys/aggregator/2", "sys/aggregator/1"]

    def get_device_property(self, name, prop):
        self.calls.append(("get_device_property", name, prop))
        return {"allowed_aggregators": ["sys/aggregator/1"]}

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
        {"name": "sys/aggregator/1", "exported": True, "allowed": True},
        {"name": "sys/aggregator/2", "exported": False, "allowed": False},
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
        assert got["abs_change"] == _kept_threshold(abs_change)
        assert got["rel_change"] == _kept_threshold(rel_change)


def _kept_threshold(value) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    if text.lower() in {"", "not specified", "nan", "none"}:
        return ""
    if text.lower().replace("not specified", "").strip(" \n,;") in {"", "nan"}:
        return ""
    return text


def test_attribute_config_reads_a_pytango_info_list():
    tango = pytest.importorskip("tango")
    other = tango.AttributeInfoEx()
    other.name = "double_scalar"
    other.data_type = int(tango.CmdArgType.DevDouble)
    other.data_format = tango.AttrDataFormat.SCALAR
    info = tango.AttributeInfoEx()
    info.name = "short_scalar_ro"
    info.data_type = int(tango.CmdArgType.DevShort)
    info.data_format = tango.AttrDataFormat.SCALAR
    info.unit = "Not specified"
    info.events.ch_event.abs_change = "1"
    info.events.ch_event.rel_change = "Not specified"
    found = tango.AttributeInfoListEx()
    found.append(other)
    found.append(info)

    class Proxy:
        def get_attribute_config_ex(self, name):
            assert name == "short_scalar_ro"
            return found

    class Database:
        def get_device_info(self, name):
            return SimpleNamespace(exported=1)

    got = Catalog(Database(), lambda name: Proxy()).attribute_config(
        "sys/tg_test/1", "short_scalar_ro"
    )
    assert not isinstance(found, (list, tuple))
    assert got["type"] == "DevShort"
    assert got["format"] == "SCALAR"
    assert got["unit"] == ""
    assert got["abs_change"] == "1"
    assert got["rel_change"] == ""
    assert got["change_event"] is True


def _good_document():
    return {
        "attributes_run": [
            ["voltage", "lab-c/power_supply/1", "voltage", "sys/aggregator/1"],
        ],
        "attributes_poll": [
            ["double_scalar", "sys/tg_test/1", "double_scalar", "sys/aggregator/1"],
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


def test_alias_pattern_uses_the_device_parts():
    device = "sys/tg_test/1"
    assert alias_from_pattern(device, "double_scalar", "{attribute}") == "double_scalar"
    assert alias_from_pattern(device, "double_scalar", "{member}_{attribute}") == "1_double_scalar"
    assert alias_from_pattern(
        device, "double_scalar", "{family}_{member}_{attribute}",
    ) == "tg_test_1_double_scalar"


def test_adding_rows_rejects_a_repeated_alias():
    existing = rows_from_document(_good_document())
    incoming = {
        "alias": "voltage",
        "device": "sys/tg_test/1",
        "attribute": "State",
        "aggregator": "sys/aggregator/1",
        "section": "attributes_run",
    }
    assert any("duplicate alias 'voltage'" in item for item in addition_errors(existing, [incoming]))
    incoming["section"] = "attributes_push"
    assert any("duplicate alias 'voltage'" in item for item in addition_errors(existing, [incoming]))
    incoming["alias"] = "state"
    assert addition_errors(existing, [incoming]) == []
    incoming["alias"] = "vol/tage"
    assert addition_errors([], [incoming])


def test_push_problem_subscribes_to_change_events_and_releases_them():
    import tango

    class PushProxy:
        def __init__(self):
            self.calls = []

        def subscribe_event(self, name, event, size):
            self.calls.append(("subscribe", name, event, size))
            if name == "double_scalar":
                raise RuntimeError("Event properties not set for double_scalar")
            if name == "State":
                raise RuntimeError(SimpleNamespace(desc="The polling is not started\nextra"))
            return 4

        def unsubscribe_event(self, event_id):
            self.calls.append(("unsubscribe", event_id))

    proxy = PushProxy()

    class Database:
        def get_device_info(self, name):
            return SimpleNamespace(exported=1 if name == "sys/tg_test/1" else 0)

    page = Catalog(Database(), lambda name: proxy)
    assert page.push_problem("sys/tg_test/1", "short_scalar_ro") == ""
    assert proxy.calls == [
        ("subscribe", "short_scalar_ro", tango.EventType.CHANGE_EVENT, 1),
        ("unsubscribe", 4),
    ]
    refused = page.push_problem("sys/tg_test/1", "double_scalar")
    assert refused == "cannot subscribe to change events: Event properties not set for double_scalar"
    refused = page.push_problem("sys/tg_test/1", "State")
    assert refused == "cannot subscribe to change events: The polling is not started"
    assert page.push_problem("sys/tg_test/2", "short_scalar_ro") == "sys/tg_test/2 is not exported"
    assert [item[0] for item in proxy.calls].count("subscribe") == 3


def test_the_page_opens_levels_without_reading_attributes_until_a_device_is_opened():
    pytest.importorskip("nicegui")
    asyncio.run(_open_the_tree())


async def _open_the_tree():
    from nicegui.testing import user_simulation

    from tangods_data_aggregator.configui_page import Page

    catalog_page, _database, recorder = catalog()
    holder: dict = {}

    def root():
        holder["page"] = Page(catalog_page)
        holder["page"].mount()

    async with user_simulation(root) as user:
        await user.open("/")
        await user.should_see("Run configuration", retries=20)
        await user.should_see("sys", retries=20)
        await user.should_see("polling_period")
        assert recorder.opened == []
        await holder["page"]._fill(holder["page"].opened, "sys")
        await user.should_see("tg_test")
        await holder["page"]._fill(holder["page"].opened, "sys/tg_test")
        await user.should_see("1")
        assert recorder.opened == []
        await holder["page"]._fill(holder["page"].opened, "sys/tg_test/1")
        await user.should_see("Select all")
        await user.should_see("double_scalar")
        assert recorder.opened == ["sys/tg_test/1"]
        user.find("double_scalar").click()
        await user.should_see("sys/tg_test/1/double_scalar", retries=20)
        await user.should_see("Add 1 to the file", retries=20)


def test_a_refused_push_is_shown_under_the_attribute_and_clears_with_the_list():
    pytest.importorskip("nicegui")
    asyncio.run(_push_note())


async def _push_note():
    from nicegui.testing import user_simulation

    from tangods_data_aggregator.configui_page import Page

    catalog_page, _database, _recorder = catalog()
    catalog_page.push_problem = lambda device, attribute: (
        "cannot subscribe to change events: The polling is not started"
    )
    holder: dict = {}

    def root():
        holder["page"] = Page(catalog_page)
        holder["page"].mount()

    async with user_simulation(root) as user:
        await user.open("/")
        await user.should_see("Run configuration", retries=20)
        page = holder["page"]
        key = "sys/tg_test/1/short_scalar"
        page.selection[key] = {
            "device": "sys/tg_test/1",
            "attribute": "short_scalar",
            "alias": "short_scalar",
            "aggregator": "sys/aggregator/1",
            "section": "attributes_run",
            "type": "DevShort",
            "format": "SCALAR",
            "unit": "",
            "abs_change": "",
            "rel_change": "",
            "change_event": False,
            "error": "",
            "push_problem": "",
        }
        page._rebuild_selection()
        page.set_status(
            "sys/tg_test/1/short_scalar: cannot subscribe to change events: The polling is not started",
            True,
        )

        class Sender:
            def __init__(self):
                self.value = "attributes_push"

            def set_value(self, value):
                self.value = value

        await page._use_push(page.selection[key], Sender())
        assert page.selection[key]["section"] == "attributes_run"
        assert page.selection[key]["push_problem"]
        await user.should_see("The polling is not started")
        assert "cannot subscribe" not in (page.status.text or "")
        page.selection[key]["section"] = "attributes_poll"
        page._forget_push(page.selection[key])
        assert page.selection[key]["push_problem"] == ""
        await user.should_not_see("The polling is not started", retries=5)


def test_rows_round_trip_into_a_file_load_config_accepts(tmp_path):
    document = _good_document()
    rows = rows_from_document(document)
    assert document_from_rows(rows) == {section: document[section] for section in SECTIONS}
    path = tmp_path / "from_rows.json"
    save_document(path, document_from_rows(rows))
    assert load_config(path) == parse_config(document)


def test_files_stay_in_the_config_dir(tmp_path):
    from tangods_data_aggregator.configui import list_documents, resolve_document

    assert resolve_document(tmp_path, "run") == tmp_path.resolve() / "run.json"
    assert resolve_document(tmp_path, " demo.json ") == tmp_path.resolve() / "demo.json"
    assert resolve_document(tmp_path, str(tmp_path / "abs.json")) == tmp_path.resolve() / "abs.json"
    for bad in ("../run.json", "sub/run.json", "/etc/run.json", "..", ""):
        with pytest.raises(ValueError):
            resolve_document(tmp_path, bad)
    assert resolve_document(None, "/somewhere/run.json").as_posix() == "/somewhere/run.json"

    (tmp_path / "b.json").write_text("{}")
    (tmp_path / "A.JSON").write_text("{}")
    (tmp_path / "notes.txt").write_text("")
    (tmp_path / "dir.json").mkdir()
    assert list_documents(tmp_path) == ["A.JSON", "b.json"]
    assert list_documents(None) == []


def test_save_marks_clean_and_checks_a_push_row_once(tmp_path):
    pytest.importorskip("nicegui")
    asyncio.run(_save_flow(tmp_path))


async def _save_flow(tmp_path):
    from nicegui.testing import user_simulation

    from tangods_data_aggregator.configui_page import Page

    catalog_page, _database, _recorder = catalog()
    checked = []

    def push_problem(device, attribute):
        checked.append((device, attribute))
        return ""

    catalog_page.push_problem = push_problem
    holder: dict = {}

    def root():
        holder["page"] = Page(catalog_page, str(tmp_path))
        holder["page"].mount()

    async with user_simulation(root) as user:
        await user.open("/")
        await user.should_see("Run configuration", retries=20)
        page = holder["page"]
        page.selection["sys/tg_test/1/double_scalar"] = {
            "device": "sys/tg_test/1",
            "attribute": "double_scalar",
            "alias": "volts",
            "aggregator": "sys/aggregator/1",
            "section": "attributes_push",
            "push_problem": "",
        }
        await page._add()
        assert page.dirty
        await user.should_see("Unsaved changes")
        page.path.value = "first"
        await page._save()
        assert not page.dirty
        saved = json.loads((tmp_path / "first.json").read_text())
        assert saved["attributes_push"] == [["volts", "sys/tg_test/1", "double_scalar", "sys/aggregator/1"]]
        assert checked == [("sys/tg_test/1", "double_scalar")]
        page.path.value = "../escape"
        await page._save()
        assert "without a directory" in page.status.text
        assert not (tmp_path.parent / "escape.json").exists()


def test_sample_size_and_summaries():
    from tangods_data_aggregator.configui import file_summary, repeated_attributes, sample_bytes, size_text

    assert sample_bytes("DevDouble", "SCALAR", 1, 0) == 8
    assert sample_bytes("DevShort", "SPECTRUM", 256, 0) == 512
    assert sample_bytes("DevUShort", "IMAGE", 1024, 1024) == 2 << 20
    assert sample_bytes("DevString", "SCALAR", 1, 0) is None
    assert size_text(512) == "512 B"
    assert size_text(2 << 20) == "2.0 MB"
    rows = [
        {"alias": "a", "device": "d/e/1", "attribute": "x", "aggregator": "agg/1", "section": "attributes_poll"},
        {"alias": "b", "device": "d/e/1", "attribute": "y", "aggregator": "agg/1", "section": "attributes_push"},
        {"alias": "c", "device": "d/e/1", "attribute": "z", "aggregator": "agg/2", "section": "attributes_poll"},
    ]
    assert file_summary(rows) == "3 rows. agg/1: poll 1, push 1; agg/2: poll 1"
    assert file_summary([]) == "No rows yet"
    again = [dict(rows[0], alias="a2", section="attributes_push")]
    assert repeated_attributes(rows, again) == ["d/e/1/x is already in the file as 'a'"]
    assert repeated_attributes(rows[:1], rows[1:]) == []


def test_file_table_filters_by_aggregator_and_sorts():
    pytest.importorskip("nicegui")
    asyncio.run(_filter_flow())


async def _filter_flow():
    from nicegui.testing import user_simulation

    from tangods_data_aggregator.configui_page import Page

    catalog_page, _database, _recorder = catalog()
    holder: dict = {}

    def root():
        holder["page"] = Page(catalog_page)
        holder["page"].mount()

    async with user_simulation(root) as user:
        await user.open("/")
        await user.should_see("Run configuration", retries=20)
        page = holder["page"]
        page.file[:] = [
            {"alias": "zeta", "device": "d/e/1", "attribute": "a", "aggregator": "agg/1", "section": "attributes_poll"},
            {"alias": "alpha", "device": "d/e/1", "attribute": "b", "aggregator": "agg/2", "section": "attributes_poll"},
            {"alias": "mid", "device": "d/e/1", "attribute": "c", "aggregator": "agg/1", "section": "attributes_push"},
        ]
        page._rebuild_file()
        assert set(page.file_aggregator.options) == {"", "agg/1", "agg/2"}
        page.file_aggregator.value = "agg/1"
        assert [row["alias"] for _, row in page._filtered_file()] == ["zeta", "mid"]
        page.file_sort.value = "alias"
        assert [row["alias"] for _, row in page._filtered_file()] == ["mid", "zeta"]
        page.file[:] = page.file[1:2]
        page._rebuild_file()
        assert page.file_aggregator.value == ""
        assert len(page.file_box.default_slot.children) == 1
        await user.should_see("1 rows. agg/2: poll 1")
