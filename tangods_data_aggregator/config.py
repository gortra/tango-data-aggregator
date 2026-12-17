"""Operator JSON file, and the assignment sent to one aggregator."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

SECTIONS = ("attributes_run", "attributes_poll", "attributes_push")
KINDS = {
    "attributes_run": "run_attribute",
    "attributes_poll": "poll_attribute",
    "attributes_push": "push_attribute",
}


@dataclass(frozen=True)
class AttributeRef:
    alias: str
    device: str
    attribute: str

    @property
    def full_name(self) -> str:
        return f"{self.device}/{self.attribute}"

    def as_row(self) -> list[str]:
        return [self.alias, self.device, self.attribute]


@dataclass(frozen=True)
class Assignment:
    experiment: str
    run_number: int
    polling_period: float
    attributes_run: tuple[AttributeRef, ...]
    attributes_poll: tuple[AttributeRef, ...]
    attributes_push: tuple[AttributeRef, ...]
    # Device name of the configurator that sent it, so it recognises its own runs.
    configurator: str = ""

    def section(self, name: str) -> tuple[AttributeRef, ...]:
        return getattr(self, name)

    def to_json(self) -> str:
        payload = {
            "experiment": self.experiment,
            "run_number": self.run_number,
            "polling_period": self.polling_period,
            "configurator": self.configurator,
        }
        for name in SECTIONS:
            payload[name] = [item.as_row() for item in self.section(name)]
        return json.dumps(payload)

    @classmethod
    def from_json(cls, text: str) -> Assignment:
        try:
            data = json.loads(text)
        except json.JSONDecodeError as err:
            raise ValueError(f"assignment is not JSON: {err}") from err
        if not isinstance(data, dict):
            raise ValueError("assignment must be a JSON object")
        return assignment_from_mapping(data)


def load_config(path: str | Path) -> dict[str, dict[str, tuple[AttributeRef, ...]]]:
    with open(path, encoding="utf-8") as handle:
        data = json.load(handle)
    return parse_config(data)


def configuration_document(groups: dict) -> str:
    """JSON of the rows a successful load will hand to each aggregator."""
    payload = {}
    for name, sections in groups.items():
        payload[name] = {
            section: [item.as_row() for item in sections[section]]
            for section in SECTIONS
        }
    return json.dumps(payload)


def configuration_summary(groups: dict) -> str:
    """One status line: each aggregator and its run, poll, and push counts."""
    words = {
        "attributes_run": "run",
        "attributes_poll": "poll",
        "attributes_push": "push",
    }
    parts = []
    for name, sections in groups.items():
        counts = ", ".join(f"{words[section]} {len(sections[section])}" for section in SECTIONS)
        parts.append(f"{name} ({counts})")
    return "loaded " + "; ".join(parts)


def check_aggregators(groups: dict, allowed) -> None:
    """Refuse a configuration that names an aggregator outside ``allowed``.

    ``groups`` is the mapping returned by :func:`parse_config`. The error
    names every rejected device, in the order the file introduced them.
    """
    permitted = set(allowed)
    rejected = [name for name in groups if name not in permitted]
    if not rejected:
        return
    if len(rejected) == 1:
        raise ValueError(f"rejected aggregator {rejected[0]}")
    raise ValueError("rejected aggregators " + ", ".join(rejected))


def parse_config(data: dict) -> dict[str, dict[str, tuple[AttributeRef, ...]]]:
    """Split the operator file by aggregator name.

    Each row is ``[alias, device, attribute, aggregator]``. The result maps
    an aggregator device name to the three lists, without that fourth field.
    """
    if not isinstance(data, dict):
        raise ValueError("configuration must be a JSON object")
    grouped: dict[str, dict[str, list[AttributeRef]]] = {}
    seen_alias: set[str] = set()
    for section in SECTIONS:
        if section not in data:
            raise ValueError(f"configuration is missing {section}")
        rows = data[section]
        if not isinstance(rows, list):
            raise ValueError(f"{section} must be a list")
        for index, row in enumerate(rows):
            alias, device, attribute, aggregator = _row(row, 4, f"{section}[{index}]")
            if alias in seen_alias:
                raise ValueError(f"duplicate alias {alias!r}")
            seen_alias.add(alias)
            bucket = grouped.setdefault(aggregator, {name: [] for name in SECTIONS})
            bucket[section].append(AttributeRef(alias, device, attribute))
    if not grouped:
        raise ValueError("configuration has no attributes")
    return {
        name: {section: tuple(items[section]) for section in SECTIONS}
        for name, items in grouped.items()
    }


def make_assignment(
    experiment: str,
    run_number: int,
    polling_period: float,
    sections: dict[str, tuple[AttributeRef, ...]],
    configurator: str = "",
) -> Assignment:
    check_experiment_name(experiment)
    _check_run_number(run_number)
    _check_period(polling_period)
    values = {}
    for name in SECTIONS:
        rows = sections.get(name, ())
        if not isinstance(rows, tuple):
            rows = tuple(rows)
        values[name] = rows
    seen_alias: set[str] = set()
    for name in SECTIONS:
        for item in values[name]:
            if item.alias in seen_alias:
                raise ValueError(f"duplicate alias {item.alias!r}")
            seen_alias.add(item.alias)
    return Assignment(
        experiment=experiment,
        run_number=run_number,
        polling_period=float(polling_period),
        configurator=configurator,
        **values,
    )


def assignment_from_mapping(data: dict) -> Assignment:
    missing = [key for key in ("experiment", "run_number", "polling_period", *SECTIONS) if key not in data]
    if missing:
        raise ValueError(f"assignment is missing {', '.join(missing)}")
    sections = {}
    for name in SECTIONS:
        rows = data[name]
        if not isinstance(rows, list):
            raise ValueError(f"{name} must be a list")
        refs = []
        seen = set()
        for index, row in enumerate(rows):
            alias, device, attribute = _row(row, 3, f"{name}[{index}]")
            if alias in seen:
                raise ValueError(f"duplicate alias {alias!r} in {name}")
            seen.add(alias)
            refs.append(AttributeRef(alias, device, attribute))
        sections[name] = tuple(refs)
    return make_assignment(
        data["experiment"],
        data["run_number"],
        data["polling_period"],
        sections,
        str(data.get("configurator", "")),
    )


def check_experiment_name(name: str) -> str:
    if not isinstance(name, str) or not name or name in (".", ".."):
        raise ValueError(f"invalid experiment name: {name!r}")
    if "/" in name or "\\" in name:
        raise ValueError(f"experiment name must be a single directory name: {name!r}")
    return name


def _check_run_number(run_number: int) -> None:
    if isinstance(run_number, bool) or not isinstance(run_number, int) or run_number < 1:
        raise ValueError(f"run number must be an integer >= 1, got {run_number!r}")


def _check_period(polling_period: float) -> None:
    if isinstance(polling_period, bool) or not isinstance(polling_period, (int, float)):
        raise ValueError(f"polling period must be a number of seconds, got {polling_period!r}")
    if polling_period <= 0:
        raise ValueError("polling period must be positive")


def _row(row, width: int, where: str) -> tuple[str, ...]:
    if not isinstance(row, (list, tuple)) or len(row) != width:
        raise ValueError(f"{where} must have {width} fields")
    fields = []
    for item in row:
        if not isinstance(item, str) or not item or item in (".", ".."):
            raise ValueError(f"{where} has an empty or non-text field: {item!r}")
        fields.append(item)
    alias = fields[0]
    attribute = fields[2]
    if "/" in alias or "\\" in alias:
        raise ValueError(f"{where} alias must not contain a slash: {alias!r}")
    if "/" in attribute or "\\" in attribute:
        raise ValueError(f"{where} attribute must not contain a slash: {attribute!r}")
    return tuple(fields)
