#!/bin/sh
# json2tango exits 0 when the database already matched and 2 when it wrote.
set -eu

status=0
json2tango --update --write /mnt/tango.json || status=$?
if [ "$status" -eq 0 ] || [ "$status" -eq 2 ]; then
    exit 0
fi
echo "json2tango exited $status" >&2
exit "$status"
