"""NiceGUI page for the run-configuration builder.

Imported only when the gui extra is installed. The catalog and the file
rules live in :mod:`tangods_data_aggregator.configui` and do not import NiceGUI.
"""

from __future__ import annotations

import asyncio

from nicegui import run, ui

from tangods_data_aggregator.config import parse_config
from tangods_data_aggregator.configui import (
    SECTION_LABELS,
    ALIAS_PATTERNS,
    LARGE_SAMPLE_BYTES,
    Catalog,
    CatalogError,
    addition_errors,
    alias_from_pattern,
    document_from_rows,
    file_summary,
    repeated_attributes,
    size_text,
    list_documents,
    load_document,
    resolve_document,
    rows_from_document,
    save_document,
)

_LIST_OPTIONS = {key: label for key, label in SECTION_LABELS.items()}
_FILTERS = ("All", "Run", "Poll", "Push")
_SORTS = {"file": "File order", "alias": "Alias", "attribute": "Attribute", "aggregator": "Aggregator"}


def run_page(catalog: Catalog, host: str, port: int, config_dir: str | None = None) -> None:
    @ui.page("/")
    def index() -> None:
        Page(catalog, config_dir).mount()

    ui.run(
        host=host,
        port=port,
        title="Run configuration",
        reload=False,
        show=False,
        show_welcome_message=True,
    )


class Page:
    def __init__(self, catalog: Catalog, config_dir: str | None = None):
        self.catalog = catalog
        self.config_dir = config_dir
        self.dirty = False
        self.loaded = None
        self.push_ok: set[tuple[str, str]] = set()
        self._lock = asyncio.Lock()
        self._bulk = False
        self.selection: dict[str, dict] = {}
        self.file: list[dict] = []
        self.checks: dict[str, list] = {}
        self.select_all: list = []
        self.fact_labels: dict[str, ui.label] = {}
        self.push_labels: dict[str, ui.label] = {}
        self.aggregator_options: dict[str, str] = {}
        self.allowed: dict[str, bool | None] = {}
        self._rebuilding = False

    def mount(self) -> None:
        with ui.column().classes("w-full p-4 gap-3"):
            ui.label("Run configuration").classes("text-h5")
            with ui.row().classes("w-full items-end"):
                if self.config_dir is None:
                    self.path = ui.input("File on this host", placeholder="/config/run.json")
                else:
                    self.path = ui.input(
                        f"File in {self.config_dir}",
                        placeholder="run.json",
                        autocomplete=list_documents(self.config_dir),
                    )
                self.path.props("outlined dense").classes("w-96")
                ui.button("Load", on_click=self._load).props("outline")
                ui.button("Save", on_click=self._save)
                self.dirty_label = ui.label("").classes("text-warning")
            if self.config_dir is None:
                hint = "The path is on the machine running this process, the path the configurator will be given."
            else:
                hint = (
                    f"Files are kept in {self.config_dir} on the machine running this process. "
                    "Type a name to start a new one."
                )
            ui.label(hint).classes("text-caption text-grey-8")
            self.status = ui.label("")

            with ui.row().classes("w-full items-start no-wrap gap-4"):
                with ui.card().classes("w-96 shrink-0"):
                    ui.label("Devices").classes("text-h6")
                    ui.label("A triangle opens the next level. Attributes are the rows with a checkbox.").classes(
                        "text-caption text-grey-8"
                    )
                    with ui.row().classes("items-end"):
                        self.query = ui.input("Search device names").props("outlined dense").classes("w-44")
                        self.query.on("keydown.enter", self._search)
                        ui.button("Search", on_click=self._search).props("outline")
                    self.results = ui.column().classes("w-full gap-0")
                    self.opened = ui.column().classes("w-full gap-0")
                    with ui.scroll_area().classes("w-full").style("height: 65vh"):
                        self.tree_box = ui.column().classes("w-full gap-0")

                with ui.column().classes("flex-grow min-w-0 gap-3"):
                    with ui.card().classes("w-full"):
                        with ui.row().classes("w-full items-center justify-between"):
                            ui.label("Selection").classes("text-h6")
                            self.add_button = ui.button("Add to the file", on_click=self._add)
                            self.add_button.disable()
                        ui.label(
                            "Tick attributes, edit this table, then add every row at once. "
                            "Each alias is used once in the file. "
                            "Push is kept when a change-event subscription succeeds."
                        ).classes("text-caption text-grey-8")
                        with ui.row().classes("w-full items-end gap-2"):
                            self.pattern = ui.select(
                                list(ALIAS_PATTERNS),
                                value=ALIAS_PATTERNS[0],
                                label="Alias pattern",
                            ).props("outlined dense").classes("w-64")
                            ui.button("Apply pattern", on_click=self._apply_pattern).props("outline")
                            self.agg_all = ui.select(
                                {},
                                label="Aggregator",
                            ).props("outlined dense").classes("w-64")
                            ui.button("Apply aggregator", on_click=self._apply_aggregator).props("outline")
                            self.list_all = ui.select(
                                _LIST_OPTIONS,
                                value="attributes_run",
                                label="List",
                            ).props("outlined dense").classes("w-36")
                            ui.button("Apply list", on_click=self._apply_list).props("outline")
                        self.selection_box = ui.column().classes("w-full")

                    with ui.card().classes("w-full"):
                        ui.label("File").classes("text-h6")
                        ui.label(
                            "Poll rows are read every polling_period on the configurator. "
                            "That period is a memorized attribute and is not stored in this file."
                        ).classes("text-caption text-grey-8")
                        with ui.row().classes("items-center gap-2"):
                            self.file_filter = ui.toggle(list(_FILTERS), value="All", on_change=self._rebuild_file)
                            self.file_aggregator = ui.select(
                                {"": "All aggregators"}, value="", on_change=self._rebuild_file,
                            ).props("outlined dense").classes("w-64")
                            self.file_sort = ui.select(
                                _SORTS, value="file", label="Order", on_change=self._rebuild_file,
                            ).props("outlined dense").classes("w-40")
                        self.file_count = ui.label("").classes("text-caption")
                        with ui.scroll_area().classes("w-full").style("height: 40vh"):
                            self.file_box = ui.column().classes("w-full")

        self._rebuild_selection()
        self._rebuild_file()
        asyncio.create_task(self._start())

    async def _start(self) -> None:
        await self._load_aggregators()
        await self._fill(self.tree_box, "")

    async def call(self, fn, *args):
        async with self._lock:
            return await run.io_bound(fn, *args)

    def set_status(self, text: str, bad: bool = False, warn: bool = False) -> None:
        self.status.set_text(text)
        self.status.classes(remove="text-negative text-positive text-warning")
        if text:
            self.status.classes("text-negative" if bad else "text-warning" if warn else "text-positive")

    def _set_dirty(self, dirty: bool = True) -> None:
        self.dirty = dirty
        self.dirty_label.set_text("Unsaved changes" if dirty else "")

    async def _confirm(self, text: str, action: str) -> bool:
        with ui.dialog() as dialog, ui.card():
            ui.label(text)
            with ui.row().classes("w-full justify-end"):
                ui.button("Cancel", on_click=lambda: dialog.submit(False)).props("flat")
                ui.button(action, on_click=lambda: dialog.submit(True)).props("color=negative")
        try:
            return bool(await dialog)
        finally:
            dialog.delete()

    def _refresh_documents(self) -> None:
        if self.config_dir is not None:
            self.path.set_autocomplete(list_documents(self.config_dir))

    async def _load_aggregators(self) -> None:
        try:
            found = await self.call(self.catalog.aggregators)
        except CatalogError as err:
            self.set_status(str(err), True)
            return
        self.allowed = {item["name"]: item.get("allowed") for item in found}
        self.aggregator_options = {}
        for item in found:
            notes = ["exported" if item["exported"] else "not exported"]
            if item.get("allowed") is False:
                notes.append("not in any allowed_aggregators")
            self.aggregator_options[item["name"]] = f"{item['name']} ({', '.join(notes)})"
        first = next(iter(self.aggregator_options), None)
        self.agg_all.set_options(self.aggregator_options, value=first)
        for row in self.selection.values():
            if not row["aggregator"] and first:
                row["aggregator"] = first
        self._rebuild_selection()
        self._rebuild_file()

    async def _fill(self, box, node: str) -> bool:
        box.clear()
        try:
            data = await self.call(self.catalog.children, node)
        except CatalogError as err:
            with box:
                ui.label(str(err)).classes("text-negative")
            return False
        with box:
            if data.get("kind") == "device" and not data.get("exported", True):
                with ui.row().classes("items-center text-grey-7"):
                    ui.icon("cloud_off")
                    ui.label("Not exported")
                return True
            children = data["children"]
            if not children:
                ui.label("None").classes("text-grey-7")
                return True
            if children[0]["kind"] == "attribute":
                self._render_attributes(children)
            else:
                for child in children:
                    self._render_branch(child["path"], child["name"])
        return True

    def _render_branch(self, path: str, name: str) -> None:
        state = {"open": False, "filled": False}
        with ui.row().classes("items-center gap-0"):
            button = ui.button(icon="chevron_right").props("flat round dense size=sm color=grey-8")
            label = ui.label(name).classes("cursor-pointer")
        body = ui.column().classes("pl-4 gap-0 w-full")
        body.set_visibility(False)

        def toggle() -> None:
            state["open"] = not state["open"]
            button.set_icon("expand_more" if state["open"] else "chevron_right")
            body.set_visibility(state["open"])
            if state["open"] and not state["filled"]:
                state["filled"] = True
                asyncio.create_task(self._load_branch(body, path, state))

        button.on_click(toggle)
        label.on("click", toggle)

    async def _load_branch(self, body, path: str, state: dict) -> None:
        if not await self._fill(body, path):
            state["filled"] = False

    def _render_attributes(self, children: list[dict]) -> None:
        def select_all(event) -> None:
            if self._bulk:
                return
            self._bulk = True
            try:
                for child in children:
                    key = f"{child['path']}/{child['name']}"
                    if event.value:
                        self._ensure(child["path"], child["name"])
                        for box in self.checks.get(key, []):
                            box.value = True
                    else:
                        self.selection.pop(key, None)
                        for box in self.checks.get(key, []):
                            box.value = False
            finally:
                self._bulk = False
            self._rebuild_selection()

        box = ui.checkbox("Select all", on_change=select_all)
        self.select_all.append(box)
        for child in children:
            self._render_attribute(child["path"], child["name"])

    def _render_attribute(self, device: str, attribute: str) -> None:
        key = f"{device}/{attribute}"

        def on_change(event, device=device, attribute=attribute, key=key) -> None:
            if self._bulk:
                return
            self._bulk = True
            try:
                for box in self.checks.get(key, []):
                    if box is not event.sender and box.value != event.value:
                        box.value = event.value
            finally:
                self._bulk = False
            if event.value:
                self._ensure(device, attribute)
            else:
                self.selection.pop(key, None)
            self._rebuild_selection()

        box = ui.checkbox(attribute, value=key in self.selection, on_change=on_change)
        self.checks.setdefault(key, []).append(box)

    def _ensure(self, device: str, attribute: str) -> None:
        key = f"{device}/{attribute}"
        if key in self.selection:
            return
        self.selection[key] = {
            "device": device,
            "attribute": attribute,
            "alias": alias_from_pattern(device, attribute, self.pattern.value or "{attribute}"),
            "aggregator": self.agg_all.value or "",
            "section": self.list_all.value or "attributes_run",
            "type": "",
            "format": "",
            "unit": "",
            "abs_change": "",
            "rel_change": "",
            "change_event": None,
            "error": "",
            "push_problem": "",
        }
        asyncio.create_task(self._load_facts(key))

    async def _load_facts(self, key: str) -> None:
        row = self.selection.get(key)
        if row is None:
            return
        try:
            facts = await self.call(self.catalog.attribute_config, row["device"], row["attribute"])
        except CatalogError as err:
            if key not in self.selection:
                return
            self.selection[key]["error"] = str(err)
            self.selection[key]["change_event"] = False
        else:
            if key not in self.selection:
                return
            self.selection[key].update(
                type=facts["type"],
                format=facts["format"],
                unit=facts["unit"],
                abs_change=facts["abs_change"],
                rel_change=facts["rel_change"],
                change_event=facts["change_event"],
                sample_bytes=facts.get("sample_bytes"),
                error="",
            )
        label = self.fact_labels.get(key)
        if label is not None:
            self._paint_facts(label, self.selection[key])

    def _fact_text(self, row: dict) -> str:
        if row.get("error"):
            return row["error"]
        if row.get("change_event") is None:
            return "reading configuration…"
        event = "change events configured" if row["change_event"] else "no change-event threshold"
        unit = row.get("unit") or "no unit"
        abs_change = row.get("abs_change") or "unset"
        rel_change = row.get("rel_change") or "unset"
        size = f"up to {size_text(row.get('sample_bytes'))} per sample"
        if self._large(row):
            size += ", larger than this recorder is meant for"
        return (
            f"{row.get('type') or 'type ?'} · {row.get('format') or 'format ?'} · {unit} · {size}"
            f" · abs_change {abs_change} · rel_change {rel_change} · {event}"
        )

    @staticmethod
    def _large(row: dict) -> bool:
        return (row.get("sample_bytes") or 0) >= LARGE_SAMPLE_BYTES

    def _paint_facts(self, label, row: dict) -> None:
        label.set_text(self._fact_text(row))
        label.classes(remove="text-warning text-negative text-grey-8")
        if row.get("error"):
            label.classes("text-negative")
        elif row.get("change_event") is False or self._large(row):
            label.classes("text-warning")
        else:
            label.classes("text-grey-8")

    def _sync_add(self) -> None:
        count = len(self.selection)
        self.add_button.set_text(f"Add {count} to the file" if count else "Add to the file")
        self.add_button.set_enabled(count > 0)

    def _paint_push(self, label, row: dict) -> None:
        text = row.get("push_problem") or ""
        label.set_text(text)
        label.set_visibility(bool(text))

    def _paint_push_row(self, row: dict) -> None:
        label = self.push_labels.get(f"{row['device']}/{row['attribute']}")
        if label is not None:
            self._paint_push(label, row)

    def _clear_subscribe_status(self) -> None:
        if "cannot subscribe to change events" in (self.status.text or ""):
            self.set_status("")

    def _forget_push(self, row: dict) -> None:
        row["push_problem"] = ""
        self._paint_push_row(row)
        self._clear_subscribe_status()

    def _rebuild_selection(self) -> None:
        self.fact_labels.clear()
        self.push_labels.clear()
        self.selection_box.clear()
        self._sync_add()
        if not self.selection:
            with self.selection_box:
                ui.label("Nothing selected.").classes("text-grey-7")
            return
        with self.selection_box:
            with ui.grid(columns="11rem minmax(12rem, 1.2fr) minmax(16rem, 2fr) 16rem 8rem").classes(
                "w-full items-center gap-2"
            ):
                for title in ("Alias", "Attribute", "Configuration", "Aggregator", "List"):
                    ui.label(title).classes("text-caption text-weight-medium")
                for key, row in self.selection.items():
                    alias = ui.input(value=row["alias"]).props("dense outlined").classes("w-full")

                    def store_alias(event, key=key):
                        if key in self.selection:
                            self.selection[key]["alias"] = event.value

                    alias.on_value_change(store_alias)
                    ui.label(f"{row['device']}/{row['attribute']}").classes("text-caption")
                    with ui.column().classes("gap-0"):
                        fact = ui.label("").classes("text-caption")
                        self.fact_labels[key] = fact
                        self._paint_facts(fact, row)
                        note = ui.label("").classes("text-caption text-negative")
                        self.push_labels[key] = note
                        self._paint_push(note, row)
                    aggregator = ui.select(
                        self._options_for(row["aggregator"]),
                        value=row["aggregator"] or None,
                    ).props("dense outlined").classes("w-full")

                    def store_aggregator(event, key=key):
                        if key in self.selection:
                            self.selection[key]["aggregator"] = event.value or ""

                    aggregator.on_value_change(store_aggregator)
                    section = ui.select(
                        _LIST_OPTIONS,
                        value=row["section"],
                    ).props("dense outlined").classes("w-full")

                    def store_section(event, key=key):
                        row = self.selection.get(key)
                        if row is None or event.value == row["section"]:
                            return
                        if event.value == "attributes_push":
                            asyncio.create_task(self._use_push(row, event.sender))
                            return
                        row["section"] = event.value
                        self._forget_push(row)

                    section.on_value_change(store_section)

    def _options_for(self, current: str) -> dict[str, str]:
        options = dict(self.aggregator_options)
        if current and current not in options:
            options[current] = current
        return options

    def _apply_pattern(self) -> None:
        pattern = self.pattern.value or "{attribute}"
        try:
            for row in self.selection.values():
                row["alias"] = alias_from_pattern(row["device"], row["attribute"], pattern)
        except ValueError as err:
            self.set_status(str(err), True)
            return
        self._rebuild_selection()

    def _apply_aggregator(self) -> None:
        value = self.agg_all.value
        if not value:
            self.set_status("Choose an aggregator to apply.", True)
            return
        for row in self.selection.values():
            row["aggregator"] = value
        self._rebuild_selection()

    async def _apply_list(self) -> None:
        value = self.list_all.value
        if value not in _LIST_OPTIONS:
            return
        if value == "attributes_push":
            for row in self.selection.values():
                problem = await self._one_push(row)
                row["push_problem"] = problem
                if not problem:
                    row["section"] = value
        else:
            for row in self.selection.values():
                row["section"] = value
                row["push_problem"] = ""
            self._clear_subscribe_status()
        self._rebuild_selection()

    async def _add(self) -> None:
        incoming = list(self.selection.values())
        problems = addition_errors(self.file, incoming)
        push_refused = False
        for row in incoming:
            if row.get("section") != "attributes_push":
                continue
            row["push_problem"] = await self._one_push(row)
            if row["push_problem"]:
                push_refused = True
        if push_refused:
            self._rebuild_selection()
            self._clear_subscribe_status()
        if problems:
            self.set_status("; ".join(problems), True)
        if problems or push_refused:
            return
        notes = repeated_attributes(self.file, incoming)
        refused_by = sorted({
            row["aggregator"] for row in incoming if self.allowed.get(row["aggregator"]) is False
        })
        notes.extend(f"{name} is not in any configurator's allowed_aggregators" for name in refused_by)
        for row in incoming:
            self.file.append({
                "alias": row["alias"].strip(),
                "device": row["device"],
                "attribute": row["attribute"],
                "aggregator": row["aggregator"],
                "section": row["section"],
            })
        self._clear_ticks()
        self.selection.clear()
        self._rebuild_selection()
        self._rebuild_file()
        self._set_dirty()
        if notes:
            self.set_status(f"Added {len(incoming)}. Note: " + "; ".join(notes), warn=True)
        else:
            self.set_status(f"Added {len(incoming)}.", False)

    async def _one_push(self, row: dict) -> str:
        """Empty when the row can be a push row. A success is remembered for
        this page, so Save does not subscribe to every push row again."""
        key = (row["device"], row["attribute"])
        if key in self.push_ok:
            return ""
        try:
            problem = await self.call(self.catalog.push_problem, row["device"], row["attribute"])
        except CatalogError as err:
            return str(err)
        if not problem:
            self.push_ok.add(key)
        return problem

    async def _try_push(self, row: dict, sender) -> bool | None:
        """Move ``row`` to push if its subscription succeeds.

        ``None`` when the operator chose another list meanwhile.
        """
        problem = await self._one_push(row)
        try:
            still_push = sender.value == "attributes_push"
        except Exception:
            return None
        if not still_push:
            return None
        row["push_problem"] = problem
        if problem:
            self._clear_subscribe_status()
            return False
        row["section"] = "attributes_push"
        return True

    async def _use_push(self, row: dict, sender) -> None:
        moved = await self._try_push(row, sender)
        if moved is None:
            return
        self._paint_push_row(row)
        if not moved:
            sender.set_value(row["section"])

    def _clear_ticks(self) -> None:
        self._bulk = True
        try:
            for boxes in self.checks.values():
                for box in boxes:
                    box.value = False
            for box in self.select_all:
                box.value = False
        finally:
            self._bulk = False

    def _filtered_file(self) -> list[tuple[int, dict]]:
        chosen = self.file_filter.value
        aggregator = self.file_aggregator.value or ""
        rows = []
        for index, row in enumerate(self.file):
            if chosen != "All" and SECTION_LABELS.get(row["section"]) != chosen:
                continue
            if aggregator and row["aggregator"] != aggregator:
                continue
            rows.append((index, row))
        order = self.file_sort.value
        if order == "alias":
            rows.sort(key=lambda item: item[1]["alias"].casefold())
        elif order == "attribute":
            rows.sort(key=lambda item: f"{item[1]['device']}/{item[1]['attribute']}".casefold())
        elif order == "aggregator":
            rows.sort(key=lambda item: (item[1]["aggregator"].casefold(), item[1]["alias"].casefold()))
        return rows

    def _sync_file_aggregators(self) -> None:
        names = sorted({row["aggregator"] for row in self.file if row["aggregator"]}, key=str.casefold)
        options = {"": "All aggregators", **{name: name for name in names}}
        value = self.file_aggregator.value if self.file_aggregator.value in options else ""
        self.file_aggregator.set_options(options, value=value)

    def _rebuild_file(self, _event=None) -> None:
        if self._rebuilding:
            return
        self._rebuilding = True
        try:
            self._sync_file_aggregators()
        finally:
            self._rebuilding = False
        self.file_box.clear()
        visible = self._filtered_file()
        self.file_count.set_text(file_summary(self.file))
        with self.file_box:
            if not visible:
                ui.label("None").classes("text-grey-7")
                return
            with ui.grid(columns="11rem minmax(12rem, 1.4fr) 16rem 8rem auto").classes(
                "w-full items-center gap-2"
            ):
                for title in ("Alias", "Attribute", "Aggregator", "List", ""):
                    ui.label(title).classes("text-caption text-weight-medium")
                for index, row in visible:
                    alias = ui.input(value=row["alias"]).props("dense outlined").classes("w-full")

                    def store_alias(event, index=index):
                        self.file[index]["alias"] = event.value
                        self._set_dirty()

                    alias.on_value_change(store_alias)
                    with ui.column().classes("gap-0"):
                        ui.label(f"{row['device']}/{row['attribute']}").classes("text-caption")
                        if row.get("push_problem"):
                            ui.label(row["push_problem"]).classes("text-caption text-negative")
                    aggregator = ui.select(
                        self._options_for(row["aggregator"]),
                        value=row["aggregator"] or None,
                    ).props("dense outlined").classes("w-full")

                    def store_aggregator(event, index=index):
                        self.file[index]["aggregator"] = event.value or ""
                        self._set_dirty()

                    aggregator.on_value_change(store_aggregator)
                    section = ui.select(
                        _LIST_OPTIONS,
                        value=row["section"],
                    ).props("dense outlined").classes("w-full")

                    def store_section(event, index=index):
                        if event.value == self.file[index]["section"]:
                            return
                        if event.value == "attributes_push":
                            asyncio.create_task(self._use_push_file(index, event.sender))
                            return
                        self.file[index]["section"] = event.value
                        self.file[index]["push_problem"] = ""
                        self._set_dirty()
                        self._clear_subscribe_status()
                        ui.timer(0.01, self._rebuild_file, once=True)

                    section.on_value_change(store_section)
                    ui.button("Remove", on_click=lambda index=index: self._remove(index)).props(
                        "flat dense color=negative"
                    )

    async def _use_push_file(self, index: int, sender) -> None:
        if not 0 <= index < len(self.file):
            return
        moved = await self._try_push(self.file[index], sender)
        if moved is None:
            return
        if moved:
            self._set_dirty()
        self._rebuild_file()

    def _remove(self, index: int) -> None:
        if 0 <= index < len(self.file):
            del self.file[index]
            self._set_dirty()
        self._rebuild_file()

    async def _search(self, _event=None) -> None:
        self.results.clear()
        self.opened.clear()
        try:
            names = await self.call(self.catalog.search, self.query.value or "")
        except CatalogError as err:
            self.set_status(str(err), True)
            return
        with self.results:
            if not names:
                ui.label("No devices").classes("text-grey-7")
                return
            for name in names:
                ui.button(
                    name,
                    on_click=lambda name=name: self._open_device(name),
                ).props("flat dense no-caps align=left").classes("w-full")

    async def _open_device(self, name: str) -> None:
        self.opened.clear()
        with self.opened:
            ui.label(name).classes("text-caption text-weight-medium")
            box = ui.column().classes("w-full gap-0")
        await self._fill(box, name)

    async def _load(self) -> None:
        try:
            path = resolve_document(self.config_dir, self.path.value or "")
        except ValueError as err:
            self.set_status(str(err), True)
            return
        if self.dirty and not await self._confirm(
            f"The file table has unsaved changes. Load {path} and discard them?", "Discard"
        ):
            return
        try:
            document = await run.io_bound(load_document, path)
        except (OSError, ValueError) as err:
            self.set_status(str(err), True)
            return
        self.file[:] = rows_from_document(document)
        self.loaded = path
        self._set_dirty(False)
        self._rebuild_file()
        self.set_status(f"Loaded {len(self.file)} rows from {path}.", False)

    async def _save(self) -> None:
        try:
            path = resolve_document(self.config_dir, self.path.value or "")
        except ValueError as err:
            self.set_status(str(err), True)
            return
        document = document_from_rows(self.file)
        try:
            parse_config(document)
        except ValueError as err:
            self.set_status(str(err), True)
            return
        for row in self.file:
            if row["section"] != "attributes_push":
                row["push_problem"] = ""
                continue
            row["push_problem"] = await self._one_push(row)
        if any(row.get("push_problem") for row in self.file):
            self._clear_subscribe_status()
            self._rebuild_file()
            return
        exists = await run.io_bound(path.exists)
        if exists and path != self.loaded and not await self._confirm(
            f"{path} exists and is not the file you loaded. Overwrite it?", "Overwrite"
        ):
            return
        try:
            await run.io_bound(save_document, path, document)
        except (OSError, ValueError) as err:
            self.set_status(str(err), True)
            return
        self.loaded = path
        self._set_dirty(False)
        self._refresh_documents()
        self.set_status(f"Saved {path}.", False)
