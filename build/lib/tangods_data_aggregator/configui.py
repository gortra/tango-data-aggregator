"""Browser page that writes the RunConfigurator operator file.

The process binds to 127.0.0.1 unless ``--host`` is set. Load and save paths
are on this host. ``TANGO_HOST`` is the process environment.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
from pathlib import Path

from tangods_data_aggregator.config import SECTIONS, parse_config

_MAX_BODY = 1_000_000
_UNSET_TEXT = {"", "not specified", "nan", "none"}
_NOT_SPECIFIED = re.compile(r"not\s+specified", re.IGNORECASE)


_ITEM_BYTES = {
    "DevBoolean": 1, "DevUChar": 1, "DevShort": 2, "DevUShort": 2, "DevEnum": 2,
    "DevLong": 4, "DevULong": 4, "DevFloat": 4, "DevState": 4,
    "DevLong64": 8, "DevULong64": 8, "DevDouble": 8,
}
LARGE_SAMPLE_BYTES = 1 << 20


class CatalogError(Exception):
    """The database or a device could not answer the page."""


def change_events_configured(abs_change, rel_change) -> bool:
    """True when either threshold is a real number.

    Tango leaves an unset threshold as ``Not specified``, an empty string,
    or ``NaN``. A configured ``0`` still counts: it asks for an event on any
    change.
    """
    return _threshold_set(abs_change) or _threshold_set(rel_change)


def _threshold_set(value) -> bool:
    if isinstance(value, (list, tuple)):
        return any(_threshold_set(item) for item in value)
    if value is None or isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return not (isinstance(value, float) and math.isnan(value))
    text = str(value).strip()
    if text.lower() in _UNSET_TEXT:
        return False
    cleaned = _NOT_SPECIFIED.sub(" ", text)
    found = False
    for part in re.split(r"[\s,;]+", cleaned):
        if not part or part.lower() in {"nan", "none"}:
            continue
        try:
            number = float(part)
        except ValueError:
            continue
        if not math.isnan(number):
            found = True
    return found


def _db_strings(result) -> list[str]:
    if result is None or isinstance(result, str):
        return [result] if result else []
    values = getattr(result, "value_string", None)
    if values is None:
        values = result
    return [item for item in values if isinstance(item, str) and item]


def _is_exported(info) -> bool:
    flag = info.exported
    if isinstance(flag, str):
        return flag.strip() not in {"", "0"}
    return bool(flag)


def _label(value) -> str:
    if value is None:
        return ""
    name = getattr(value, "name", None)
    if isinstance(name, str) and not isinstance(value, (str, bytes, int, float, bool)):
        return name
    return str(value)


def _type_name(value) -> str:
    """Attribute type as ``DevShort``, including PyTango's integer code."""
    if isinstance(value, int) and not isinstance(value, bool):
        try:
            from tango import CmdArgType

            return CmdArgType(int(value)).name
        except Exception:
            return str(value)
    return _label(value)


def _text(value) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _optional_text(value) -> str:
    """Blank Tango's placeholder strings such as ``Not specified``."""
    text = _text(value)
    if text.lower() in _UNSET_TEXT:
        return ""
    if not _NOT_SPECIFIED.sub(" ", text).strip():
        return ""
    return text


def _threshold_text(value) -> str:
    if not _threshold_set(value):
        return ""
    return _text(value)


def _parts(node: str) -> list[str]:
    text = (node or "").strip().strip("/")
    if not text:
        return []
    parts = text.split("/")
    if any(not part for part in parts) or len(parts) > 3:
        raise CatalogError(f"unknown tree node: {node}")
    return parts


def _device_name(device: str) -> str:
    parts = _parts(device)
    if len(parts) != 3:
        raise CatalogError(f"not a device name: {device}")
    return "/".join(parts)


def _component(name: str) -> str:
    return name.strip().split("/")[-1]


class Catalog:
    """Device tree and attribute facts for one Tango database.

    ``database`` is a PyTango ``Database``. ``device_proxy`` is called with a
    device name and returns a proxy. Tests pass fakes, so nothing here opens
    ``TANGO_HOST`` on its own.
    """

    def __init__(self, database, device_proxy):
        self._db = database
        self._device_proxy = device_proxy

    def children(self, node: str = "") -> dict:
        parts = _parts(node)
        if not parts:
            names = _db_strings(self._db.get_device_domain("*"))
            return _branch("", "domains", names, "domain", "")
        if len(parts) == 1:
            domain = parts[0]
            names = _db_strings(self._db.get_device_family(f"{domain}/*"))
            return _branch(domain, "families", names, "family", domain)
        if len(parts) == 2:
            prefix = "/".join(parts)
            names = _db_strings(self._db.get_device_member(f"{prefix}/*"))
            return _branch(prefix, "devices", names, "device", prefix)
        return self._device_children("/".join(parts))

    def search(self, query: str) -> list[str]:
        """Device names from the database. Does not open a device."""
        text = (query or "").strip()
        if not text:
            return []
        pattern = text if ("*" in text or "?" in text) else f"*{text}*"
        names = _db_strings(self._db.command_inout("DbGetDeviceWideList", pattern))
        return sorted(set(names), key=str.casefold)

    def attribute_config(self, device: str, attribute: str) -> dict:
        device = _device_name(device)
        if not isinstance(attribute, str) or not attribute:
            raise CatalogError("attribute name is required")
        proxy = self._exported_proxy(device)
        if proxy is None:
            raise CatalogError(f"{device} is not exported")
        try:
            info = _attribute_info(proxy, attribute)
        except CatalogError:
            raise
        except Exception as err:
            raise CatalogError(
                f"could not read {device}/{attribute}: {err}"
            ) from err
        abs_change, rel_change = _change_values(info)
        return {
            "device": device,
            "attribute": attribute,
            "type": _type_name(getattr(info, "data_type", "")),
            "format": _label(getattr(info, "data_format", "")),
            "unit": _optional_text(getattr(info, "unit", "")),
            "abs_change": _threshold_text(abs_change),
            "rel_change": _threshold_text(rel_change),
            "change_event": change_events_configured(abs_change, rel_change),
            "sample_bytes": sample_bytes(
                _type_name(getattr(info, "data_type", "")),
                _label(getattr(info, "data_format", "")),
                getattr(info, "max_dim_x", 0),
                getattr(info, "max_dim_y", 0),
            ),
        }

    def push_problem(self, device: str, attribute: str) -> str:
        """Empty when this attribute can be stored as a push row.

        The check opens the same change-event subscription the aggregator
        opens, with a one-event buffer, and closes it again. Tango rejects
        the subscription when the attribute has no change threshold and does
        not push the events itself.
        """
        device = _device_name(device)
        if not isinstance(attribute, str) or not attribute:
            return "attribute name is required"
        proxy = self._exported_proxy(device)
        if proxy is None:
            return f"{device} is not exported"
        try:
            import tango

            event_id = proxy.subscribe_event(attribute, tango.EventType.CHANGE_EVENT, 1)
        except Exception as err:
            return f"cannot subscribe to change events: {_failure_text(err)}"
        try:
            proxy.unsubscribe_event(event_id)
        except Exception:
            pass
        return ""

    def aggregators(self) -> list[dict]:
        """Devices of class ``DataAggregator``. Exported ones are marked.

        ``allowed`` is whether any ``RunConfigurator`` lists the device in
        ``allowed_aggregators``, or ``None`` when no configurator is
        registered.
        """
        names = _db_strings(self._db.get_device_name("*", "DataAggregator"))
        permitted = self._permitted_aggregators()
        rows = []
        for name in sorted(set(names), key=str.casefold):
            try:
                info = self._db.get_device_info(name)
            except Exception as err:
                raise CatalogError(f"could not read {name} from the database: {err}") from err
            allowed = None if permitted is None else name.casefold() in permitted
            rows.append({"name": name, "exported": _is_exported(info), "allowed": allowed})
        return rows

    def _permitted_aggregators(self) -> set[str] | None:
        try:
            configurators = _db_strings(self._db.get_device_name("*", "RunConfigurator"))
        except Exception as err:
            raise CatalogError(f"could not list configurators: {err}") from err
        if not configurators:
            return None
        permitted = set()
        for name in configurators:
            try:
                found = self._db.get_device_property(name, "allowed_aggregators")
            except Exception as err:
                raise CatalogError(f"could not read allowed_aggregators of {name}: {err}") from err
            values = found.get("allowed_aggregators", []) if isinstance(found, dict) else found
            permitted.update(item.casefold() for item in _db_strings(values))
        return permitted

    def _device_children(self, device: str) -> dict:
        proxy = self._exported_proxy(device)
        if proxy is None:
            return {
                "node": device,
                "kind": "device",
                "exported": False,
                "children": [],
            }
        try:
            names = list(proxy.get_attribute_list())
        except Exception as err:
            raise CatalogError(f"could not read attributes from {device}: {err}") from err
        children = []
        seen = set()
        for name in names:
            if not isinstance(name, str) or not name or name in seen:
                continue
            seen.add(name)
            children.append({"name": name, "path": device, "kind": "attribute"})
        return {
            "node": device,
            "kind": "device",
            "exported": True,
            "children": children,
        }

    def _exported_proxy(self, device: str):
        try:
            info = self._db.get_device_info(device)
        except Exception as err:
            raise CatalogError(f"could not read {device} from the database: {err}") from err
        if not _is_exported(info):
            return None
        return self._device_proxy(device)


def _branch(node: str, kind: str, names: list[str], child_kind: str, prefix: str) -> dict:
    children = []
    seen = set()
    for name in names:
        component = _component(name)
        if not component or component in seen:
            continue
        seen.add(component)
        path = f"{prefix}/{component}" if prefix else component
        children.append({"name": component, "path": path, "kind": child_kind})
    children.sort(key=lambda item: item["name"].casefold())
    return {"node": node, "kind": kind, "children": children}


def _attribute_info(proxy, attribute):
    reader = getattr(proxy, "get_attribute_config_ex", None)
    if reader is not None:
        found = reader(attribute)
    else:
        found = proxy.get_attribute_config(attribute)
    return _single_config(found, attribute)


def _single_config(found, attribute: str):
    """One attribute record from a config object or from PyTango's list.

    ``AttributeInfoListEx`` is indexable and has a length, and it is not a
    ``list`` or a ``tuple``. Treating that object as the attribute record
    leaves type, format, unit, and the change thresholds empty.
    """
    items = _config_items(found)
    if items is None:
        return found
    if not items:
        raise CatalogError(f"no configuration for {attribute}")
    wanted = attribute.casefold()
    for item in items:
        name = getattr(item, "name", None)
        if isinstance(name, str) and name.casefold() == wanted:
            return item
    return items[0]


def _config_items(found):
    if found is None or isinstance(found, (str, bytes)):
        return None
    if isinstance(found, (list, tuple)):
        return list(found)
    # A single AttributeInfoEx has data_type. The list type does not.
    if hasattr(found, "data_type"):
        return None
    try:
        length = len(found)
    except TypeError:
        return None
    try:
        return [found[index] for index in range(length)]
    except (TypeError, IndexError, KeyError):
        return None


def _change_values(info) -> tuple[object, object]:
    events = getattr(info, "events", None)
    change = getattr(events, "ch_event", None) if events is not None else None
    if change is None:
        return "", ""
    return getattr(change, "abs_change", ""), getattr(change, "rel_change", "")


def sample_bytes(type_name: str, data_format: str, dim_x, dim_y) -> int | None:
    """Largest size of one sample, from the type and the maximum dimensions.

    ``None`` for strings and unknown types.
    """
    item = _ITEM_BYTES.get(type_name)
    if item is None:
        return None
    try:
        x, y = max(int(dim_x or 0), 1), max(int(dim_y or 0), 1)
    except (TypeError, ValueError):
        return None
    form = (data_format or "").upper()
    if form == "SPECTRUM":
        return item * x
    if form == "IMAGE":
        return item * x * y
    return item


def size_text(nbytes: int | None) -> str:
    if nbytes is None:
        return "size unknown"
    for unit, scale in (("MB", 1 << 20), ("kB", 1 << 10)):
        if nbytes >= scale:
            return f"{nbytes / scale:.1f} {unit}"
    return f"{nbytes} B"


def file_summary(rows: list[dict]) -> str:
    """Row count per aggregator and list, for the file table."""
    if not rows:
        return "No rows yet"
    counts: dict[str, dict[str, int]] = {}
    for row in rows:
        per = counts.setdefault(row.get("aggregator") or "no aggregator", {})
        per[row["section"]] = per.get(row["section"], 0) + 1
    parts = []
    for name in sorted(counts, key=str.casefold):
        per = counts[name]
        lists = ", ".join(
            f"{SECTION_LABELS[section].lower()} {per[section]}" for section in SECTIONS if section in per
        )
        parts.append(f"{name}: {lists}")
    return f"{len(rows)} rows. " + "; ".join(parts)


def repeated_attributes(existing: list[dict], incoming: list[dict]) -> list[str]:
    """Notes for attributes that would be in the file more than once.

    Allowed, for example the same attribute as poll and as push, but most
    often a mistake.
    """
    seen: dict[str, str] = {}
    for row in existing:
        seen.setdefault(f"{row['device']}/{row['attribute']}", str(row.get("alias", "")))
    notes = []
    for row in incoming:
        name = f"{row['device']}/{row['attribute']}"
        if name in seen:
            notes.append(f"{name} is already in the file as {seen[name]!r}")
        else:
            seen[name] = str(row.get("alias", ""))
    return notes


def save_document(path: str | Path, document: dict) -> None:
    """Write ``document`` only if :func:`parse_config` accepts it."""
    if not isinstance(document, dict):
        raise ValueError("configuration must be a JSON object")
    parse_config(document)
    target = Path(path)
    payload = {section: document[section] for section in SECTIONS}
    text = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    try:
        temporary.write_text(text, encoding="utf-8")
        os.replace(temporary, target)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def resolve_document(config_dir: str | Path | None, name: str) -> Path:
    """The file a load or save refers to.

    Without ``config_dir`` the name is used as given. With it, the name is a
    file in that directory: no other directory, ``.json`` added if missing.
    """
    text = (name or "").strip()
    if not text:
        raise ValueError("enter a file name")
    if config_dir is None:
        return Path(text)
    root = Path(config_dir).resolve()
    candidate = Path(text)
    if candidate.is_absolute():
        candidate = candidate.resolve()
        if candidate.parent != root:
            raise ValueError(f"files are kept in {root}")
    else:
        if len(candidate.parts) != 1 or text in (".", ".."):
            raise ValueError(f"give a file name in {root}, without a directory")
        candidate = root / candidate
    if candidate.suffix.lower() != ".json":
        candidate = candidate.with_name(candidate.name + ".json")
    return candidate


def list_documents(config_dir: str | Path | None) -> list[str]:
    """Names of the JSON files in ``config_dir``."""
    if config_dir is None:
        return []
    root = Path(config_dir)
    if not root.is_dir():
        return []
    return sorted(
        (item.name for item in root.iterdir() if item.is_file() and item.suffix.lower() == ".json"),
        key=str.casefold,
    )


def load_document(path: str | Path) -> dict:
    """Read an operator file and refuse one :func:`parse_config` refuses."""
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except json.JSONDecodeError as err:
        raise ValueError(f"configuration is not JSON: {err}") from err
    parse_config(data)
    return data


SECTION_LABELS = {
    "attributes_run": "Run",
    "attributes_poll": "Poll",
    "attributes_push": "Push",
}

ALIAS_PATTERNS = (
    "{attribute}",
    "{member}_{attribute}",
    "{family}_{member}_{attribute}",
)


def alias_from_pattern(device: str, attribute: str, pattern: str) -> str:
    """Fill an alias pattern from a device name and an attribute name.

    The tokens are ``{domain}``, ``{family}``, ``{member}``, and ``{attribute}``.
    """
    domain, family, member = _device_name(device).split("/")
    try:
        return pattern.format(
            domain=domain,
            family=family,
            member=member,
            attribute=attribute,
        )
    except (IndexError, KeyError, ValueError) as err:
        raise ValueError(f"alias pattern {pattern!r} cannot be applied: {err}") from err


def field_problem(alias: str, attribute: str) -> str:
    """Empty string when this alias and attribute would pass :func:`parse_config`."""
    if not isinstance(alias, str) or not alias.strip() or alias.strip() in {".", ".."}:
        return "The alias is empty."
    text = alias.strip()
    if "/" in text or "\\" in text:
        return f"The alias must not contain a slash: {text!r}"
    if (
        not isinstance(attribute, str)
        or not attribute
        or attribute in {".", ".."}
        or "/" in attribute
        or "\\" in attribute
    ):
        return "The attribute name must not contain a slash."
    return ""


def duplicate_messages(rows: list[dict], relevant: set[str] | None = None) -> list[str]:
    """Aliases used more than once in the file.

    An alias names one series. ``relevant`` limits the messages to those
    aliases. ``None`` reports every repeat.
    """
    counts: dict[str, int] = {}
    for row in rows:
        alias = str(row.get("alias", "")).strip()
        if not alias:
            continue
        counts[alias] = counts.get(alias, 0) + 1
    messages = []
    for alias, count in counts.items():
        if count < 2:
            continue
        if relevant is not None and alias not in relevant:
            continue
        messages.append(f"duplicate alias {alias!r}")
    return messages


def addition_errors(existing: list[dict], incoming: list[dict]) -> list[str]:
    """Problems that would make ``existing + incoming`` fail :func:`parse_config`."""
    problems = []
    for row in incoming:
        where = f"{row.get('device', '')}/{row.get('attribute', '')}"
        problem = field_problem(str(row.get("alias", "")), str(row.get("attribute", "")))
        if problem:
            problems.append(f"{where}: {problem}")
        if not row.get("aggregator"):
            problems.append(f"{where}: choose an aggregator")
        if row.get("section") not in SECTIONS:
            problems.append(f"{where}: choose run, poll, or push")
    relevant = {
        str(row.get("alias", "")).strip()
        for row in incoming
        if str(row.get("alias", "")).strip()
    }
    problems.extend(duplicate_messages(existing + incoming, relevant))
    return problems


def _failure_text(err: BaseException) -> str:
    for item in getattr(err, "args", ()):
        desc = getattr(item, "desc", None)
        if isinstance(desc, str) and desc.strip():
            return desc.strip().splitlines()[0]
    lines = [line.strip() for line in str(err).splitlines() if line.strip()]
    return lines[0] if lines else err.__class__.__name__


def document_from_rows(rows: list[dict]) -> dict:
    document = {section: [] for section in SECTIONS}
    for row in rows:
        document[row["section"]].append([
            str(row["alias"]).strip(),
            row["device"],
            row["attribute"],
            row["aggregator"],
        ])
    return document


def rows_from_document(document: dict) -> list[dict]:
    rows = []
    for section in SECTIONS:
        for alias, device, attribute, aggregator in document[section]:
            rows.append({
                "alias": alias,
                "device": device,
                "attribute": attribute,
                "aggregator": aggregator,
                "section": section,
            })
    return rows


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Serve a page that builds the RunConfigurator JSON file. "
            "Load and save paths are on this machine. "
            "TANGO_HOST is read from the environment."
        )
    )
    parser.add_argument("--host", default="127.0.0.1", help="bind address (default 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8765, help="bind port (default 8765)")
    parser.add_argument(
        "--config-dir",
        help="keep the files in this directory: the page lists them and saves only there",
    )
    args = parser.parse_args(argv)
    if args.config_dir is not None and not os.path.isdir(args.config_dir):
        sys.exit(f"--config-dir {args.config_dir} is not a directory")
    if args.config_dir is None and args.host not in ("127.0.0.1", "localhost", "::1"):
        print(
            f"Warning: bound to {args.host} without --config-dir. "
            "Anyone who reaches the page can save a file anywhere this process may write.",
            file=sys.stderr,
        )
    try:
        import nicegui  # noqa: F401
    except ImportError:
        sys.exit(
            "The config page needs the gui extra.\n"
            "  pip install 'tangods-data-aggregator[gui]'\n"
        )
    import tango
    from tangods_data_aggregator.configui_page import run_page

    run_page(Catalog(tango.Database(), tango.DeviceProxy), args.host, args.port, args.config_dir)


if __name__ == "__main__":
    main()
