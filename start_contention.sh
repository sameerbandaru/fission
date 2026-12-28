#!/bin/sh
set -eu
if [ "$ROLE" = db ]; then
    export PATH="/usr/lib/postgresql/15/bin:$PATH"
    install -d -o postgres -g postgres /var/lib/fission
    runuser -u postgres -- initdb -D /var/lib/fission --auth=trust --no-locale -E UTF8
    # Allow enough connections for app-a, app-b, observer, and safety headroom.
    printf "\nmax_connections = 32\n" >> /var/lib/fission/postgresql.conf
    runuser -u postgres -- pg_ctl -D /var/lib/fission -l /var/lib/fission/log -o "-h 127.0.0.1 -k /var/lib/fission" -w start
fi
exec python3 /opt/fission/contention_guest.py "$ROLE"