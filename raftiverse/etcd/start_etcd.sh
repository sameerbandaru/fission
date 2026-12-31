#!/bin/sh
set -eu
mkdir -p /var/lib/etcd
# Keep guest alive; live_etcd.mjs launches unmodified etcd with the exact
# runtime Virtax private network IPs so forks get clean per-cluster identity.
exec sleep infinity
