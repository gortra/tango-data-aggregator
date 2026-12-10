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
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from tango_da.config import SECTIONS, parse_config

_MAX_BODY = 1_000_000
_UNSET_TEXT = {"", "not specified", "nan", "none"}
_NOT_SPECIFIED = re.compile(r"not\s+specified", re.IGNORECASE)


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
    if isinstance(name, str) and not isinstance(value, (str, bytes)):
        return name
    return str(value)


def _text(value) -> str:
    if value is None:
        return ""
    return str(value).strip()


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
            "type": _label(getattr(info, "data_type", "")),
            "format": _label(getattr(info, "data_format", "")),
            "unit": _text(getattr(info, "unit", "")),
            "abs_change": _text(abs_change),
            "rel_change": _text(rel_change),
            "change_event": change_events_configured(abs_change, rel_change),
        }

    def aggregators(self) -> list[dict]:
        """Devices of class ``DataAggregator``. Exported ones are marked."""
        names = _db_strings(self._db.get_device_name("*", "DataAggregator"))
        rows = []
        for name in sorted(set(names), key=str.casefold):
            try:
                info = self._db.get_device_info(name)
            except Exception as err:
                raise CatalogError(f"could not read {name} from the database: {err}") from err
            rows.append({"name": name, "exported": _is_exported(info)})
        return rows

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
        if isinstance(found, (list, tuple)):
            if not found:
                raise CatalogError(f"no configuration for {attribute}")
            return found[0]
        return found
    return proxy.get_attribute_config(attribute)


def _change_values(info) -> tuple[object, object]:
    events = getattr(info, "events", None)
    change = getattr(events, "ch_event", None) if events is not None else None
    if change is None:
        return "", ""
    return getattr(change, "abs_change", ""), getattr(change, "rel_change", "")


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


def load_document(path: str | Path) -> dict:
    """Read an operator file and refuse one :func:`parse_config` refuses."""
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except json.JSONDecodeError as err:
        raise ValueError(f"configuration is not JSON: {err}") from err
    parse_config(data)
    return data


class ConfigApp:
    def __init__(self, catalog: Catalog):
        self.catalog = catalog
        self._lock = threading.Lock()
        self._page = files("tango_da").joinpath("configui.html").read_bytes()

    def handler(self):
        app = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                app.respond(self, "GET")

            def do_POST(self):
                app.respond(self, "POST")

            def log_message(self, fmt, *args):
                sys.stderr.write("%s - %s\n" % (self.log_date_time_string(), fmt % args))

        return Handler

    def respond(self, request: BaseHTTPRequestHandler, method: str) -> None:
        try:
            with self._lock:
                status, content_type, body = self._handle(request, method)
        except (CatalogError, ValueError, OSError) as err:
            status = 400
            content_type = "application/json; charset=utf-8"
            body = _json_bytes({"error": str(err)})
        except Exception as err:
            status = 500
            content_type = "application/json; charset=utf-8"
            body = _json_bytes({"error": str(err)})
        request.send_response(status)
        request.send_header("Content-Type", content_type)
        request.send_header("Content-Length", str(len(body)))
        request.send_header("Cache-Control", "no-store")
        request.end_headers()
        request.wfile.write(body)

    def _handle(self, request: BaseHTTPRequestHandler, method: str):
        parsed = urlsplit(request.path)
        query = parse_qs(parsed.query)
        if method == "GET" and parsed.path == "/":
            return 200, "text/html; charset=utf-8", self._page
        if method == "GET" and parsed.path == "/api/tree":
            node = query.get("node", [""])[0]
            return 200, "application/json; charset=utf-8", _json_bytes(self.catalog.children(node))
        if method == "GET" and parsed.path == "/api/search":
            found = self.catalog.search(query.get("q", [""])[0])
            return 200, "application/json; charset=utf-8", _json_bytes({"devices": found})
        if method == "GET" and parsed.path == "/api/attribute":
            device = query.get("device", [""])[0]
            attribute = query.get("attribute", [""])[0]
            if not device or not attribute:
                raise CatalogError("device and attribute are required")
            payload = self.catalog.attribute_config(device, attribute)
            return 200, "application/json; charset=utf-8", _json_bytes(payload)
        if method == "GET" and parsed.path == "/api/aggregators":
            payload = {"aggregators": self.catalog.aggregators()}
            return 200, "application/json; charset=utf-8", _json_bytes(payload)
        if method == "POST" and parsed.path in {"/api/load", "/api/save"}:
            body = _read_body(request)
            path = _request_path(body)
            if parsed.path == "/api/load":
                return 200, "application/json; charset=utf-8", _json_bytes(load_document(path))
            document = body.get("document")
            save_document(path, document)
            return 200, "application/json; charset=utf-8", _json_bytes({"saved": path})
        return 404, "application/json; charset=utf-8", _json_bytes({"error": "not found"})


def _json_bytes(payload) -> bytes:
    return json.dumps(payload).encode("utf-8")


def _read_body(request: BaseHTTPRequestHandler) -> dict:
    length_text = request.headers.get("Content-Length", "0")
    try:
        length = int(length_text)
    except ValueError as err:
        raise ValueError("Content-Length must be an integer") from err
    if length < 0 or length > _MAX_BODY:
        raise ValueError("request body is too large")
    raw = request.rfile.read(length) if length else b""
    if not raw:
        raise ValueError("request body is required")
    try:
        body = json.loads(raw.decode("utf-8"))
    except json.JSONDecodeError as err:
        raise ValueError(f"request is not JSON: {err}") from err
    if not isinstance(body, dict):
        raise ValueError("request must be a JSON object")
    return body


def _request_path(body: dict) -> str:
    path = body.get("path")
    if not isinstance(path, str) or not path.strip():
        raise ValueError("path is required")
    return path


def bind(catalog: Catalog, host: str = "127.0.0.1", port: int = 8765) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer((host, port), ConfigApp(catalog).handler())
    server.daemon_threads = True
    return server


def serve(catalog: Catalog, host: str = "127.0.0.1", port: int = 8765) -> None:
    server = bind(catalog, host, port)
    bound_host, bound_port = server.server_address[:2]
    print(f"Config builder at http://{bound_host}:{bound_port}/", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print(flush=True)
    finally:
        server.server_close()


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
    args = parser.parse_args(argv)
    import tango

    serve(Catalog(tango.Database(), tango.DeviceProxy), args.host, args.port)


if __name__ == "__main__":
    main()
