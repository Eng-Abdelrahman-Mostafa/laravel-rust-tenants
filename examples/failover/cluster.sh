#!/usr/bin/env bash
# A local PostgreSQL primary and two streaming replicas for the failover example, as plain
# processes under target/failover-demo (nothing is installed, no system service is touched).
#
#   examples/failover/cluster.sh up       # start them and print the environment to export
#   examples/failover/cluster.sh kill 0   # stop a server hard (0 = db-1, 1 = db-2, 2 = db-3)
#   examples/failover/cluster.sh start 0  # start it again
#   examples/failover/cluster.sh down     # stop everything and delete the data
#
# Needs initdb, pg_ctl and pg_basebackup on PATH or in PG_BINDIR. Trust authentication on
# 127.0.0.1 only: for trying things out, never for production.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)/target/failover-demo"
bindir="${PG_BINDIR:-$(pg_config --bindir 2>/dev/null || dirname "$(command -v initdb)")}"
ports=(55431 55432 55433)

pg() { "$bindir/$1" "${@:2}"; }
data() { echo "$root/db-$(($1 + 1))"; }

settings() {
    cat <<CONF

port = $1
listen_addresses = '127.0.0.1'
unix_socket_directories = ''      # TCP only: a socket under a deep path can exceed 103 bytes
wal_level = replica
max_wal_senders = 10
hot_standby = on
wal_log_hints = on
wal_keep_size = '1GB'
wal_receiver_timeout = '5s'
wal_sender_timeout = '5s'
CONF
}

start() { pg pg_ctl -D "$(data "$1")" -l "$(data "$1").log" -w start >/dev/null; }

case "${1:-}" in
up)
    if [ -d "$root" ]; then
        echo "already set up in $root (run down first)" >&2
        exit 1
    fi
    mkdir -p "$root"
    pg initdb -D "$(data 0)" -U postgres --auth=trust --encoding=UTF8 --locale=C >/dev/null
    settings "${ports[0]}" >>"$(data 0)/postgresql.conf"
    start 0
    for node in 1 2; do
        pg pg_basebackup -h 127.0.0.1 -p "${ports[0]}" -U postgres -D "$(data "$node")" -R -X stream
        settings "${ports[$node]}" >>"$(data "$node")/postgresql.conf"
        start "$node"
    done
    "$bindir/psql" -h 127.0.0.1 -p "${ports[0]}" -U postgres -qc "CREATE DATABASE failover_demo"
    cat <<ENV
# A primary on ${ports[0]} and replicas on ${ports[1]} and ${ports[2]}. Export:
export DATABASE_URL=postgres://postgres@127.0.0.1:${ports[0]}/failover_demo
export TENANCY_READ_HOSTS=127.0.0.1:${ports[1]},127.0.0.1:${ports[2]}
export TENANCY_FAILOVER=auto
export TENANCY_FAILOVER_AFTER=2
export TENANCY_CENTRAL_DOMAINS=localhost
# Promotion takes a lock every process shares: Redis (the database would be on the dead primary).
export TENANCY_CENTRAL_CACHE_STORE=redis
export REDIS_URL=\${REDIS_URL:-redis://127.0.0.1:6379}
ENV
    ;;
kill) pg pg_ctl -D "$(data "$2")" -m immediate stop >/dev/null && echo "db-$(($2 + 1)) stopped" ;;
start) start "$2" && echo "db-$(($2 + 1)) started" ;;
down)
    for node in 0 1 2; do
        [ -d "$(data "$node")" ] && pg pg_ctl -D "$(data "$node")" -m immediate stop >/dev/null 2>&1 || true
    done
    rm -rf "$root"
    ;;
*)
    sed -n '2,11p' "$0"
    exit 1
    ;;
esac
