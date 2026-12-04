#!/bin/bash
# Keeps this machine's outbound fleet-node running from cron; control hosts need none.
set -euo pipefail
. "${FLEET_ENV:-/etc/zkm-fleet/watchdog.env}"
mkdir -p "$FLEET_LOG"
exec 8>"$FLEET_WORKDIR/watchdog.lock"
flock -n 8 || exit 0
# node-start's lock prevents duplicates, including a separately supervised agent.
if [ "${FLEET_NODE_SUPERVISED:-0}" != 1 ]; then
nohup env FLEET_ENV="${FLEET_ENV:-/etc/zkm-fleet/watchdog.env}" "$FLEET_HOME/deploy/node-start.sh" \
  8>&- >> "$FLEET_LOG/node.log" 2>&1 < /dev/null &
fi
