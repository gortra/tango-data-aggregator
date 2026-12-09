#!/bin/sh
# Device check on the tango-da-test bridge. Unit tests stay on pytest.
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
cd "$root"

file=tests/integration/compose.yaml

compose() {
    docker compose -f "$file" "$@"
}

compose down -v --remove-orphans
compose up -d --build --wait

if compose exec -T configurator sh -c 'test -d /data'; then
    echo "configurator can see /data; the run directory has to stay on the aggregator" >&2
    exit 1
fi
if ! compose exec -T aggregator sh -c 'test -d /data/demo'; then
    echo "aggregator is missing /data/demo" >&2
    exit 1
fi

set +e
compose --profile check run --rm --no-deps client
status=$?
set -e

if [ "$status" -eq 0 ]; then
    compose down -v --remove-orphans
else
    echo "Check failed. The stack is still up. Logs: docker compose -f $file logs" >&2
fi
exit "$status"
