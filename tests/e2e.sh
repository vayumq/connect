#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
#
# End-to-end exactly-once test on a 3-node VayuMQ cluster and Postgres 17 in Docker, with two
# vayu-connect processes running the same config while a load generator commits multi-row
# transactions (inserts, updates, deletes, primary-key changes, rollbacks):
#   - kill -9 of the owning vayu-connect during the snapshot and KILLS times while streaming,
#   - kill -9 of the broker leading an output partition, restarted later,
#   - Postgres killed and restarted,
#   - zombie: the owner is paused (SIGSTOP), its Postgres sessions are terminated so the other
#     process takes over, then it is resumed and must be fenced,
# then a confluent-kafka read_committed consumer checks every key (tests/check.py).
# Env: VAYU (broker binary), CONNECT (vayu-connect binary), KILLS (6), CHUNKS (30), OPS (500),
# SEED, KEEP=1 keeps the work dir. Ports 50100-50301 (brokers) and 50433 (Postgres).
set -u
T=$(cd "$(dirname "$0")" && pwd)
TARGET=${CARGO_TARGET_DIR:-$T/../target}
VAYU=${VAYU:-$TARGET/broker/debug/vayu}
CONNECT=${CONNECT:-$TARGET/debug/vayu-connect}
KILLS=${KILLS:-6} CHUNKS=${CHUNKS:-80} OPS=${OPS:-500} SEED=${SEED:-$RANDOM}
PGPORT=50433 PG=vayu-connect-test-e2e-$$
PG_IMAGE=postgres:17.12-alpine PY_IMAGE=python:3.12.16-slim CONFLUENT_KAFKA=2.16.2
PEERS=1@127.0.0.1:50101,2@127.0.0.1:50201,3@127.0.0.1:50301
B=127.0.0.1:50100,127.0.0.1:50200,127.0.0.1:50300
WORK=$(mktemp -d /var/tmp/vayu-connect-e2e.XXXXXX); chmod 777 "$WORK"
declare -A NODE CONN
cleanup() {
  for p in "${NODE[@]}" "${CONN[@]}"; do [ -n "$p" ] && kill -CONT "$p" 2>/dev/null && kill -9 "$p" 2>/dev/null; done
  [ -n "${LOAD:-}" ] && kill "$LOAD" 2>/dev/null
  docker rm -f "$PG" >/dev/null 2>&1
  [ -z "${KEEP:-}" ] && rm -rf "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; for f in "$WORK"/*.log; do echo "== $f"; tail -15 "$f"; done; exit 1; }
RANDOM=$SEED
[ -x "$VAYU" ] && [ -x "$CONNECT" ] || fail "build first: $VAYU and $CONNECT"

psql() { docker exec -i "$PG" psql -X -q -v ON_ERROR_STOP=1 -U cdc -d app "$@"; }
wait_pg() { for _ in $(seq 120); do psql -c 'select 1' >/dev/null 2>&1 && return 0; sleep 0.5; done; fail "postgres did not start"; }
wait_port() { for _ in $(seq 150); do (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0; sleep 0.2; done; return 1; }

node_start() {
  "$VAYU" start --listen "0.0.0.0:$((50000 + 100 * $1))" --advertised-host 127.0.0.1 --data-dir "$WORK/n$1" \
    --node-id "$1" --peers "$PEERS" >> "$WORK/n$1.log" 2>&1 &
  NODE[$1]=$!
}
node_kill() { kill -9 "${NODE[$1]}"; wait "${NODE[$1]}" 2>/dev/null; NODE[$1]=; }
leader_of() { # topic -> node id leading partition 0
  local i
  for i in 1 2 3; do
    [ -n "${NODE[$i]:-}" ] || continue
    "$VAYU" topic describe "$1" -b "127.0.0.1:$((50000 + 100 * i))" 2>/dev/null |
      awk -F'\t' '$3 == "Partition: 0" { sub("Leader: ", "", $4); if ($4 >= 0) { print $4; f=1; exit } } END { exit !f }' && return 0
  done
  return 1
}

conn_start() { # a or b
  PGPASSWORD=cdcpw RUST_LOG=info "$CONNECT" run --config "$WORK/connect.toml" >> "$WORK/connect-$1.log" 2>&1 &
  CONN[$1]=$!
}
conn_kill() { kill -9 "${CONN[$1]}"; wait "${CONN[$1]}" 2>/dev/null; CONN[$1]=; }
# Which process holds the connector's advisory lock: a, b or nothing.
owner() {
  local pid
  pid=$(psql -At -c "SELECT a.application_name FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE l.locktype = 'advisory' AND l.granted" 2>/dev/null | sed -n 's/^vayu-connect-//p' | head -1)
  for x in a b; do [ -n "$pid" ] && [ "${CONN[$x]:-}" = "$pid" ] && { echo "$x"; return 0; }; done
  return 1
}
wait_owner() { for _ in $(seq 300); do owner >/dev/null && return 0; sleep 0.2; done; fail "no vayu-connect took the connector"; }

echo "e2e: seed $SEED, $KILLS kills, $((CHUNKS * OPS)) load statements, work dir $WORK"
docker run -d --name "$PG" -e POSTGRES_PASSWORD=pw -e POSTGRES_USER=cdc -e POSTGRES_DB=app -p "127.0.0.1:$PGPORT:5432" \
  "$PG_IMAGE" -c wal_level=logical -c wal_sender_timeout=10s >/dev/null || fail "docker run"
wait_pg
psql -c "ALTER ROLE cdc PASSWORD 'cdcpw'"
psql <<'SQL'
CREATE SEQUENCE ids START 60001;
CREATE TABLE items(id bigint PRIMARY KEY, v int NOT NULL, balance bigint NOT NULL, note text, created timestamptz DEFAULT now());
CREATE TABLE accounts(id bigint PRIMARY KEY, v int NOT NULL, balance bigint NOT NULL, note text, doc jsonb, tags text[]);
CREATE TABLE oplog(id bigserial PRIMARY KEY, t text, kind text);
INSERT INTO items(id, v, balance, note) SELECT i, 1, i, 'snap' FROM generate_series(10001, 60000) i;
INSERT INTO accounts(id, v, balance, note, doc, tags) SELECT i, 1, i * 10, 'snap', '{"tier": "gold"}', ARRAY['a', 'b'] FROM generate_series(1, 10000) i;
SQL
python3 -I "$T/check.py" gen "$WORK" "$CHUNKS" "$OPS" "$SEED"

for i in 1 2 3; do node_start "$i"; done
for i in 1 2 3; do wait_port $((50000 + 100 * i)) || fail "broker $i did not start"; done
cat > "$WORK/connect.toml" <<EOF2
[kafka]
bootstrap = "$B"

[[connector]]
name = "proof"
url = "postgres://cdc@127.0.0.1:$PGPORT/app"
tables = ["items", "accounts", "oplog"]
EOF2

load() { # each chunk is retried until it runs to the end (Postgres is killed once)
  for c in $(seq 0 $((CHUNKS - 1))); do
    until docker exec -i "$PG" psql -X -q -U cdc -d app < "$WORK/load-$c.sql" > /dev/null 2>> "$WORK/load.err"; do sleep 1; done
    echo "$c" > "$WORK/load.progress"
  done
}
load & LOAD=$!
conn_start a; conn_start b

kill_owner() { # restarted after a random pause, so either process may take over
  local o; o=$(owner) || { echo "   (no owner right now)"; return; }
  conn_kill "$o"; echo "   kill -9 vayu-connect $o"; sleep "$((RANDOM % 3))"; conn_start "$o"
}
for _ in $(seq 600); do grep -q "snapshot of [0-9]* tables" "$WORK"/connect-*.log && break; sleep 0.05; done
sleep 0.5
echo "1. during the snapshot:"; kill_owner

for k in $(seq "$KILLS"); do
  sleep "$((2 + RANDOM % 4)).$((RANDOM % 10))"
  echo "2.$k load chunk $(cat "$WORK/load.progress" 2>/dev/null || echo 0)/$CHUNKS:"; kill_owner
  if [ "$k" -eq 2 ]; then
    l=$(leader_of proof.public.accounts) || fail "no leader for proof.public.accounts"
    node_kill "$l"; echo "   broker failover: killed broker $l (leader of proof.public.accounts-0)"
    sleep 5; node_start "$l"; echo "   restarted broker $l"
  fi
  if [ "$k" -eq 4 ]; then
    docker kill -s KILL "$PG" >/dev/null; sleep 1; docker start "$PG" >/dev/null; wait_pg
    echo "   killed and restarted Postgres"
  fi
  if [ "$k" -eq 1 ]; then # while the load runs, so the paused owner likely holds an open transaction
    wait_owner; z=$(owner); y=$([ "$z" = a ] && echo b || echo a); kill -STOP "${CONN[$z]}"
    psql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'vayu-connect-${CONN[$z]}'" >/dev/null
    for _ in $(seq 300); do [ "$(owner)" = "$y" ] && break; sleep 0.2; done
    [ "$(owner)" = "$y" ] || fail "$y did not take over from the paused owner $z"
    lines=$(wc -l < "$WORK/connect-$z.log")
    sleep 3; kill -CONT "${CONN[$z]}"; sleep 3
    after=$(tail -n +$((lines + 1)) "$WORK/connect-$z.log" | sed 's/\x1b\[[0-9;]*m//g' | grep -E "ERROR|standing by" | head -2 | cut -c29-)
    [ -n "$after" ] || fail "the resumed owner $z logged nothing: still running?"
    [ "$(owner)" = "$y" ] || fail "the resumed owner $z took the connector back"
    echo "   zombie: paused owner $z, cut its Postgres sessions, $y took over; $z resumed and stopped: $after"
  fi
done
wait "$LOAD"; LOAD=
psql -c "BEGIN; INSERT INTO accounts(id, v, balance) VALUES (-1, 1, 0); INSERT INTO oplog(t, kind) VALUES ('accounts', 'c'); COMMIT;"
psql -At -F $'\t' -c "SELECT t, kind, count(*) FROM oplog GROUP BY 1, 2" > "$WORK/oplog.tsv"
for t in items accounts; do psql -At -F $'\t' -c "SELECT id, v, balance FROM $t" > "$WORK/$t.tsv"; done

resumed=$(cat "$WORK"/connect-*.log | grep -c "resuming snapshot")
echo "3. snapshot resumed $resumed time(s); verifying with confluent-kafka $CONFLUENT_KAFKA (read_committed)"
docker run --rm --network host -v "$T:/t:ro" -v "$WORK:/work" -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" -e PYTHONPATH=/deps "$PY_IMAGE" \
  sh -c "[ -d /deps/confluent_kafka ] || pip install -q --root-user-action=ignore --target /deps confluent-kafka==$CONFLUENT_KAFKA; python /t/check.py verify $B proof /work $resumed" || fail "check"
echo "   fencing seen in the logs: $(cat "$WORK"/connect-*.log | grep -ciE "fenced") line(s)"
echo "PASS"
