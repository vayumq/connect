#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
#
# Switching from the broker's built-in CDC (docs/DESIGN.md section 7): the broker snapshots and
# streams a table; its connector is stopped without dropping the slot (a tombstone in
# __vayu_cdc_connectors, as a broker without CDC would leave it); rows are inserted while nothing
# runs; vayu-connect imports the broker's position and continues. Every row must arrive once, no
# new snapshot. VAYU must be a broker that still has CDC (`vayu cdc`). Ports 50500, 50434.
set -u
T=$(cd "$(dirname "$0")" && pwd)
TARGET=${CARGO_TARGET_DIR:-$T/../target}
VAYU=${VAYU:-$TARGET/broker/debug/vayu}
CONNECT=${CONNECT:-$TARGET/debug/vayu-connect}
PG=vayu-connect-test-migrate-$$ PGPORT=50434 B=127.0.0.1:50500
PY_IMAGE=python:3.12.16-slim CONFLUENT_KAFKA=2.16.2
WORK=$(mktemp -d /var/tmp/vayu-connect-migrate.XXXXXX)
BPID= CPID=
cleanup() {
  for p in $BPID $CPID; do kill -9 "$p" 2>/dev/null; done
  docker rm -f "$PG" >/dev/null 2>&1
  [ -z "${KEEP:-}" ] && rm -rf "$WORK"
}
trap cleanup EXIT
fail() { echo "FAIL: $*"; tail -n 20 "$WORK"/*.log; exit 1; }
psql() { docker exec -i "$PG" psql -X -q -v ON_ERROR_STOP=1 -U cdc -d app "$@"; }
py() {
  docker run --rm --network host -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" -e PYTHONPATH=/deps "$PY_IMAGE" python -c "$1"
}

docker run -d --name "$PG" -e POSTGRES_PASSWORD=cdcpw -e POSTGRES_USER=cdc -e POSTGRES_DB=app -p "127.0.0.1:$PGPORT:5432" \
  postgres:17.12-alpine -c wal_level=logical >/dev/null || fail "docker run"
for _ in $(seq 120); do psql -c 'select 1' >/dev/null 2>&1 && break; sleep 0.5; done
psql -c "CREATE TABLE t(id int PRIMARY KEY, note text); INSERT INTO t SELECT i, 'snap' FROM generate_series(1, 1000) i;"
PGPASSWORD=cdcpw VAYU_NO_ANIMATION=1 "$VAYU" start --listen "$B" --advertised-host 127.0.0.1 --data-dir "$WORK/data" > "$WORK/broker.log" 2>&1 &
BPID=$!
sleep 2
"$VAYU" -b "$B" cdc add mig "postgres://cdc@127.0.0.1:$PGPORT/app" --tables public.t > /dev/null || fail "cdc add"
for _ in $(seq 100); do grep -q "streaming from" "$WORK/broker.log" && break; sleep 0.2; done
psql -c "INSERT INTO t SELECT i, 'broker' FROM generate_series(1001, 1500) i;"
sleep 3
echo "1. broker CDC: $(psql -At -c "select confirmed_flush_lsn from pg_replication_slots") confirmed"
py "from confluent_kafka import Producer
p = Producer({'bootstrap.servers': '$B'}); p.produce('__vayu_cdc_connectors', key=b'mig', value=None); p.flush(10)"
for _ in $(seq 100); do [ "$(psql -At -c "select active from pg_replication_slots")" = f ] && break; sleep 0.2; done
[ "$(psql -At -c "select active from pg_replication_slots")" = f ] || fail "broker CDC did not stop"
echo "2. broker connector stopped, slot kept"
psql -c "INSERT INTO t SELECT i, 'gap' FROM generate_series(1501, 2000) i; UPDATE t SET note = 'upd' WHERE id <= 10;"
cat > "$WORK/c.toml" <<EOF2
[kafka]
bootstrap = "$B"
[[connector]]
name = "mig"
url = "postgres://cdc@127.0.0.1:$PGPORT/app"
tables = ["t"]
EOF2
PGPASSWORD=cdcpw "$CONNECT" run -c "$WORK/c.toml" > "$WORK/connect.log" 2>&1 &
CPID=$!
psql -c "INSERT INTO t SELECT i, 'connect' FROM generate_series(2001, 2500) i;"
for _ in $(seq 100); do grep -q "streaming from" "$WORK/connect.log" && break; sleep 0.2; done
sleep 3
grep -q "imported the broker CDC's state" "$WORK/connect.log" || fail "no import"
grep -q "snapshot of" "$WORK/connect.log" && fail "vayu-connect took a new snapshot"
echo "3. $(sed 's/\x1b\[[0-9;]*m//g' "$WORK/connect.log" | grep -o "imported.*")"
py "
from confluent_kafka import Consumer, TopicPartition
import json
c = Consumer({'bootstrap.servers': '$B', 'group.id': 'm', 'isolation.level': 'read_committed'})
lo, hi = c.get_watermark_offsets(TopicPartition('mig.public.t', 0), timeout=10)
c.assign([TopicPartition('mig.public.t', 0, lo)])
ev = []
while c.position([TopicPartition('mig.public.t', 0)])[0].offset < hi:
    for m in c.consume(1000, timeout=1):
        if not m.error(): ev.append(json.loads(m.value()))
made = sorted(e['after']['id'] for e in ev if e['op'] in 'rc')
upd = sorted(e['after']['id'] for e in ev if e['op'] == 'u')
assert made == list(range(1, 2501)), ('rows', len(made), len(set(made)))
assert upd == list(range(1, 11)), ('updates', upd)
print('PASS:', len(ev), 'events: rows 1..2500 once each, 10 updates once each')
" || fail "check"
