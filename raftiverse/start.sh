#!/bin/sh
set -eu
ROLE="${RAFTIVERSE_ROLE:-switch}"
mkdir -p /var/lib/raftiverse
if [ "$ROLE" = "switch" ]; then
  exec python3 -u /opt/raftiverse/switch.py --tcp "0.0.0.0:${RAFTIVERSE_TCP_PORT:-8001}" --http "0.0.0.0:${RAFTIVERSE_HTTP_PORT:-8000}"
else
  exec /usr/local/bin/raft-node \
    --id "$ROLE" \
    --peers "${RAFTIVERSE_PEERS:-node-1,node-2,node-3}" \
    --mode "${RAFTIVERSE_MODE:-safe}" \
    --data "/var/lib/raftiverse/$ROLE" \
    --http "0.0.0.0:${RAFTIVERSE_HTTP_PORT:-8100}"
fi
