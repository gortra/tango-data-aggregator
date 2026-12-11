# 2026-12-11 — Run reader, step 7: README

Step 7 of the plan in `2026-12-11-run-reader.md`, the last one.

- "Reading a recording" is now its own top-level section: opening a run, finding series (catalogue, `select`, `deselect`, `select_time`, `include`), a table of the output methods with the extra each needs, a short example (quality filter, joined frame, lazy image mean), details on time, quality, enums, and duplicate times, HDF5 export, and the format version.
- The hand-written Zarr example is gone. "What gets recorded" still describes the store layout, including `format_version`.
- The overview mentions the reader; "How storage works" points to `write_hdf5` for conversion.
- The examples were run against a generated run in the test environment.

State of the work: all seven steps are done on branch `cursor/run-reader-e436`. Open points:

- The Docker integration test has not been run since the change (no Docker access in the agent's shell). CI (unit tests, Python 3.11 and 3.13) passed on the branch.
- `tango_docker/setup_develop/README.md` has an uncommitted one-line edit in that repository (which extras the image gets).

Released as version 4.0 (tag `v4.0`): a plain `pip install` no longer brings PyTango, so it is a new major version.
