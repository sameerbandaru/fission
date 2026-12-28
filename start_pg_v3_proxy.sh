#!/bin/sh
set -eu
if [ "$ROLE" = db ]; then
    export PATH="/usr/lib/postgresql/15/bin:$PATH"
    install -d -o postgres -g postgres /var/lib/fission
    runuser -u postgres -- initdb -D /var/lib/fission --auth=trust --no-locale -E UTF8
    runuser -u postgres -- pg_ctl -D /var/lib/fission -l /var/lib/fission/log -o "-h 127.0.0.1 -k /var/lib/fission" -w start
    runuser -u postgres -- psql -h 127.0.0.1 -d postgres -c "CREATE TABLE account(id int primary key, balance int not null); INSERT INTO account VALUES (1, 1000);"
fi
exec python3 /opt/fission/pg_v3_proxy.py "$ROLE"