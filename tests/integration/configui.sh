#!/bin/sh
# Config builder on tango-da-test. The integration stack has to be up,
# built from a tree that contains tangods_data_aggregator/configui.py.
# The page is http://127.0.0.1:${PORT:-8765}/ on the host.
# TANGO_HOST is the Docker database, not whatever the shell exports.
# This directory is mounted at /config, so /config/run.json is run.json here.
set -eu

port=${PORT:-8765}
here=$(CDPATH= cd -- "$(dirname "$0")" && pwd)

if ! docker image inspect tango-da-test:latest >/dev/null 2>&1; then
    echo "Image tango-da-test:latest is not present." >&2
    echo "From this directory:" >&2
    echo "  docker compose up -d --build --wait" >&2
    exit 1
fi

echo "Config builder at http://127.0.0.1:${port}/"
echo "In the page, run.json is ${here}/run.json"

exec docker run --rm \
    --network tango-da-test \
    -p "127.0.0.1:${port}:8765" \
    -e TANGO_HOST=tango-db:12000 \
    -v "${here}:/config" \
    tango-da-test:latest \
    python -m tangods_data_aggregator.configui --host 0.0.0.0 --port 8765 --config-dir /config
