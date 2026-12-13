#!/usr/bin/env bash
# Start or stop throwaway MySQL, Redis and MinIO servers for the integration tests.
#
#   scripts/test-services.sh up     # prints `export ...` lines; eval them, or source target/lrt-services.env
#   scripts/test-services.sh down   # stops the servers and deletes their data
#
# Every server is a plain user process on a free port with its data in a temp directory, started
# with --no-defaults (MySQL) so it never reads or touches another installation's configuration or
# data. Nothing is installed and no system service is started. Uses the `mysqld`, `redis-server` and
# `minio` binaries on PATH and skips any that are missing.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
STATE="$ROOT/target/lrt-services.env"

free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'; }

up() {
    if [[ -f "$STATE" ]]; then echo "already up: $STATE" >&2; cat "$STATE"; return; fi
    mkdir -p "$ROOT/target"
    local dir; dir="$(mktemp -d /tmp/lrt-services.XXXXXX)"
    {
        echo "export LRT_SERVICES_DIR=$dir"
    } > "$STATE"

    if command -v mysqld >/dev/null; then
        local port; port="$(free_port)"
        mkdir -p "$dir/mysql"
        mysqld --no-defaults --initialize-insecure --datadir="$dir/mysql/data" --log-error="$dir/mysql/init.log"
        mysqld --no-defaults --datadir="$dir/mysql/data" --port="$port" --bind-address=127.0.0.1 \
            --socket="$dir/mysql/s" --mysqlx=OFF --pid-file="$dir/mysql/pid" \
            --log-error="$dir/mysql/error.log" >/dev/null 2>&1 &
        for _ in $(seq 1 60); do
            mysql --no-defaults -h 127.0.0.1 -P "$port" -u root -e 'SELECT 1' >/dev/null 2>&1 && break
            sleep 0.5
        done
        echo "export TENANCY_TEST_MYSQL_URL=mysql://root@127.0.0.1:$port" >> "$STATE"
    fi

    if command -v redis-server >/dev/null; then
        local port; port="$(free_port)"
        mkdir -p "$dir/redis"
        redis-server --port "$port" --bind 127.0.0.1 --save '' --appendonly no --daemonize yes \
            --dir "$dir/redis" --pidfile "$dir/redis/pid" --logfile "$dir/redis/log" >/dev/null
        echo "export TENANCY_TEST_REDIS_URL=redis://127.0.0.1:$port" >> "$STATE"
    fi

    if command -v minio >/dev/null; then
        local port console secret; port="$(free_port)"; console="$(free_port)"
        secret="lrt-$(head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n')"
        mkdir -p "$dir/minio/data"
        MINIO_ROOT_USER=lrt-minio MINIO_ROOT_PASSWORD="$secret" MINIO_BROWSER=off \
            minio server "$dir/minio/data" --address "127.0.0.1:$port" --console-address "127.0.0.1:$console" \
            >"$dir/minio/log" 2>&1 &
        echo $! > "$dir/minio/pid"
        for _ in $(seq 1 60); do
            curl -sf "http://127.0.0.1:$port/minio/health/live" >/dev/null && break
            sleep 0.5
        done
        {
            echo "export TENANCY_TEST_S3_ENDPOINT=http://127.0.0.1:$port"
            echo "export TENANCY_TEST_S3_KEY=lrt-minio"
            echo "export TENANCY_TEST_S3_SECRET=$secret"
        } >> "$STATE"
    fi
    cat "$STATE"
}

down() {
    [[ -f "$STATE" ]] || return 0
    # shellcheck disable=SC1090
    source "$STATE"
    local dir="${LRT_SERVICES_DIR:-}"
    if [[ -n "$dir" && "$dir" == /tmp/lrt-services.* ]]; then
        for pidfile in "$dir/mysql/pid" "$dir/redis/pid" "$dir/minio/pid"; do
            [[ -f "$pidfile" ]] && kill "$(cat "$pidfile")" 2>/dev/null || true
        done
        sleep 2
        for pidfile in "$dir/mysql/pid" "$dir/redis/pid" "$dir/minio/pid"; do
            [[ -f "$pidfile" ]] && kill -9 "$(cat "$pidfile")" 2>/dev/null || true
        done
        rm -rf "$dir"
    fi
    rm -f "$STATE"
}

case "${1:-}" in
    up) up ;;
    down) down ;;
    *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
