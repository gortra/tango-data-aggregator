# 2026-12-09 — A UI for building the run config

Notes on a configurator that would replace hand-written JSON. No code was written.

## What it edits

`RunConfigurator` already loads one JSON file. Each row is an alias, a device, an attribute, and the aggregator that records it, placed in one of three lists:

- `attributes_run`, written once when the run starts
- `attributes_poll`, read every poll period
- `attributes_push`, recorded from change events

The UI is that row, filled in by clicking.

- On the left, the Tango database as a tree: domain, family, device, then attributes. A branch is loaded when it is expanded. A search box matters, because a real control system has far more devices than one run will record.
- Selecting an attribute shows its type, format, unit, and whether change events are configured (`abs_change` / `rel_change` on the attribute config). Push is offered when that is set. Devices that call `push_change_event` themselves do not advertise it, so the choice stays available with a warning rather than being hidden.
- Adding the attribute asks for an alias, defaulting to the attribute name, and for a target aggregator, chosen from the `DataAggregator` devices exported in the database.
- On the right, the three lists. Polled rows also carry the poll period already set for the run. Load and save read and write the same JSON as today.

## Taurus or a browser page

Taurus is the right base if the panel should live inside a Taurus GUI that is already running. `TaurusDbTreeWidget` is a database tree backed by the real `TANGO_HOST`, and the three lists are an ordinary Qt widget that writes the file. That brings PyQt and a desktop session on a machine that can reach the control system.

A browser page fits a tool that is opened, used to build a run, and closed. One Python process uses PyTango to walk the database and serve the tree. The page is the three lists plus alias and aggregator. It can run on the same host as the device servers and be opened from anywhere.

Taranta already shows a Tango device tree in a browser, and it is built for operator dashboards. Using it here means running its GraphQL stack to produce a JSON file. A single-purpose page is less of that.

The database walk is the part worth getting right in either version. Ask the Tango database for the device names, and read attribute configuration only for the device that was expanded. Reading every attribute of every device up front is what makes these browsers feel broken.
