# 2026-12-11 — Run reader, step 2: format version

Step 2 of the plan in `2026-12-11-run-reader.md`.

- `store.FORMAT_VERSION = 1`. `RunStore.open()` writes the root attribute `format_version` when it creates a store (the same moment it writes `time_start`).
- Reopening a store (stop and start within one run) whose `format_version` is missing or different raises `ValueError`. The device reports it as "Previous run failed: ...". The writer never mixes two layouts in one store, which matches "no backwards compatibility".
- The `store.py` docstring says to bump the version with any layout change a reader must know about, and to update the reader in the same commit.
- Tests: the version is written and kept on reopen; a missing or other version is refused.
- README: one line on `format_version` under "What gets recorded".

Next: step 3, `tangods_data_aggregator/reader.py` with opening, catalogue, selection, `info()`, and NumPy access.
