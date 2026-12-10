#!/bin/sh
# Jive on tango-da-test, drawn on this desktop's X11/XWayland display.
# The integration stack has to be up. TANGO_HOST is the Docker database,
# not whatever the shell exports.
set -eu

if [ -n "${SUDO_UID:-}" ]; then
    uid=$SUDO_UID
    gid=$SUDO_GID
    home=$(getent passwd "$SUDO_UID" | cut -d: -f6)
else
    uid=$(id -u)
    gid=$(id -g)
    home=$HOME
fi

display=${DISPLAY:-:0}
xauth=${XAUTHORITY:-$home/.Xauthority}

if [ ! -f "$xauth" ]; then
    echo "No X authority file at $xauth" >&2
    exit 1
fi

exec docker run --rm \
    --network tango-da-test \
    --user "${uid}:${gid}" \
    -e TANGO_HOST=tango-db:12000 \
    -e DISPLAY="$display" \
    -e XAUTHORITY=/Xauthority \
    -v /tmp/.X11-unix:/tmp/.X11-unix \
    -v "${xauth}:/Xauthority:ro" \
    artefact.skao.int/ska-tango-images-tango-jive:8.1.0
