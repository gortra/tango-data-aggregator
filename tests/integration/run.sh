#!/bin/sh
# Device check on the tango-da-test bridge. Unit tests stay on pytest.
# Run from this directory: ./run.sh
set -eu

cd "$(CDPATH= cd -- "$(dirname "$0")" && pwd)"

compose() {
    docker compose "$@"
}

compose down -v --remove-orphans
compose up -d --build --wait

if compose exec -T configurator sh -c 'test -d /data'; then
    echo "configurator can see /data; the run directory has to stay on the aggregator" >&2
    exit 1
fi
for service in aggregator aggregator2; do
    if ! compose exec -T "$service" sh -c 'test -d /data/demo'; then
        echo "$service is missing /data/demo" >&2
        exit 1
    fi
done

set +e
compose --profile check run --rm --no-deps client
status=$?
set -e

if [ "$status" -eq 0 ]; then
    compose down -v --remove-orphans
else
    echo "Check failed. The stack is still up. Logs: docker compose logs" >&2
fi
exit "$status"
