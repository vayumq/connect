#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
#
# vayu-flow against a real VayuMQ broker, checked by record counts:
#   a) generate N records -> topic, read back with the broker's own CLI: every id present once
#   b) HTTP server input (bento/examples/http-to-vayu.yaml) -> topic, HTTP_N POSTs
#   c) topic -> file (bento/examples/vayu-to-file.yaml): N lines, every id once
#   d) topic -> Postgres in Docker (bento/examples/vayu-to-postgres.yaml): N rows, every id once
#   e) with no http section, vayu-flow's metrics/health endpoint listens on 127.0.0.1:4195 only
# Env: VAYU (broker binary; default: the v0.5.0 release, downloaded and sha256-checked once into
# /var/tmp/vayu-connect-broker-0.5.0), FLOW (vayu-flow; default: bento/vayu-flow, built with `go`
# if missing), N (100000), HTTP_N (1000), KEEP=1 keeps the work dir.
# Ports 59300 (broker), 59310-59314 (vayu-flow HTTP), 59320 (Postgres), 4195 (check e).
set -u
T=$(cd "$(dirname "$0")" && pwd)
VAYU_VERSION=0.5.0
N=${N:-100000} HTTP_N=${HTTP_N:-1000}
B=127.0.0.1:59300 PGPORT=59320 PG=vayu-connect-test-flow-$$ PG_IMAGE=postgres:17.12-alpine
EX=$T/../bento/examples
WORK=$(mktemp -d /var/tmp/vayu-connect-flow.XXXXXX)
PIDS=()
cleanup() {
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
  wait 2>/dev/null
  docker rm -f "$PG" >/dev/null 2>&1
  [ -z "${KEEP:-}" ] && rm -rf "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; for f in "$WORK"/*.log; do echo "== $f"; tail -15 "$f"; done; exit 1; }

if [ -z "${VAYU:-}" ]; then
  d=/var/tmp/vayu-connect-broker-$VAYU_VERSION a=vayu-x86_64-unknown-linux-gnu
  VAYU=$d/$a/vayu
  if [ ! -x "$VAYU" ]; then
    echo "downloading the VayuMQ $VAYU_VERSION broker"
    mkdir -p "$d" && cd "$d" || fail "mkdir $d"
    for f in $a.tar.gz $a.tar.gz.sha256; do
      curl -fsSLO "https://github.com/vayumq/vayumq/releases/download/v$VAYU_VERSION/$f" || fail "download $f"
    done
    sha256sum -c $a.tar.gz.sha256 && tar xzf $a.tar.gz || fail "broker archive"
    cd - >/dev/null
  fi
fi
if [ -z "${FLOW:-}" ]; then
  FLOW=$T/../bento/vayu-flow
  if [ ! -x "$FLOW" ]; then
    echo "building vayu-flow (a few minutes the first time)"
    (cd "$T/../bento" && CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o vayu-flow ./cmd/vayu-flow) || fail "go build"
  fi
fi
"$VAYU" --version >/dev/null && [ -x "$FLOW" ] || fail "need VAYU=$VAYU and FLOW=$FLOW"
# Stops when cmd prints want, or after secs seconds.
wait_for() { local want=$1 secs=$2 got=; shift 2
  for _ in $(seq $((secs * 5))); do got=$("$@" 2>/dev/null); [ "$got" = "$want" ] && return 0; sleep 0.2; done
  echo "got '$got', want '$want'"; return 1; }
flow() { local name=$1 port=$2; shift 2
  "$FLOW" -s "http.address=127.0.0.1:$port" "$@" >> "$WORK/$name.log" 2>&1 & PIDS+=($!); }
consume() { "$VAYU" consume "$1" -b "$B" --from-beginning --max-messages "$2" --timeout-ms 15000; }
ids_ok() { # stdin: JSON lines; each id 0..$1-1 exactly once
  python3 -Ic 'import json,sys
n=int(sys.argv[1]); ids=sorted(json.loads(l)["id"] for l in sys.stdin if l.strip())
sys.exit(0 if ids == list(range(n)) else print(f"{len(ids)} ids, {len(set(ids))} distinct, want 0..{n-1}") or 1)' "$1"; }

"$VAYU" start --listen "$B" --advertised-host 127.0.0.1 --data-dir "$WORK/broker" >> "$WORK/broker.log" 2>&1 &
PIDS+=($!)
wait_for ok 30 sh -c "'$VAYU' topic list -b $B >/dev/null && echo ok" || fail "broker did not start"
"$VAYU" topic create gen -b "$B" -p 3 && "$VAYU" topic create http -b "$B" -p 1 || fail "topic create"

echo "a) generate $N -> gen"
cat > "$WORK/gen.yaml" <<EOF
input:
  generate:
    count: $N
    interval: ""
    mapping: 'root = {"id": counter() - 1, "name": "user-" + counter().string()}'
output:
  kafka_franz:
    seed_brokers: [ "$B" ]
    topic: gen
    max_in_flight: 64
    batching: { count: 1000, period: 100ms }
EOF
start=$(date +%s.%N)
"$FLOW" -s http.address=127.0.0.1:59310 -c "$WORK/gen.yaml" >> "$WORK/gen.log" 2>&1 || fail "generate run"
echo "   wrote $N in $(python3 -Ic "print(round($(date +%s.%N) - $start, 1))") s"
# Asks for one more than N: the consumer waits out its timeout, so extra records would show.
consume gen $((N + 1)) > "$WORK/gen.out"
ids_ok "$N" < "$WORK/gen.out" || fail "gen read back"
echo "   read back $(wc -l < "$WORK/gen.out"), ids 0..$((N - 1)) each once: ok"

echo "b) HTTP -> http ($HTTP_N POSTs)"
HTTP_ADDRESS=127.0.0.1:59312 VAYU_BROKERS=$B TOPIC=http flow http 59311 -c "$EX/http-to-vayu.yaml"
wait_for 200 30 curl -s -o /dev/null -w '%{http_code}' -X POST --data '{"id":-1}' http://127.0.0.1:59312/post || fail "http input"
seq 0 $((HTTP_N - 1)) | xargs -P 8 -I{} curl -sf -o /dev/null -X POST --data '{"id":{}}' http://127.0.0.1:59312/post || fail "POST"
consume http $((HTTP_N + 100)) | grep -v '"id":-1' > "$WORK/http.out"
ids_ok "$HTTP_N" < "$WORK/http.out" || fail "http records"
echo "   $HTTP_N POSTs -> $(wc -l < "$WORK/http.out") records, ids each once: ok"

echo "c) gen -> file"
VAYU_BROKERS=$B TOPIC=gen GROUP=flow-file OUT_FILE=$WORK/file.out flow file 59313 -c "$EX/vayu-to-file.yaml"
wait_for "$N" 120 sh -c "wc -l < '$WORK/file.out'" || fail "file lines"
sleep 2; ids_ok "$N" < "$WORK/file.out" || fail "file records"
echo "   $(wc -l < "$WORK/file.out") lines, ids each once: ok"

echo "d) gen -> Postgres"
docker run -d --name "$PG" -p "127.0.0.1:$PGPORT:5432" -e POSTGRES_USER=u -e POSTGRES_PASSWORD=pw \
  -e POSTGRES_DB=app "$PG_IMAGE" >/dev/null || fail "docker run"
psql() { docker exec -i "$PG" psql -X -q -At -v ON_ERROR_STOP=1 -U u -d app -c "$1"; }
wait_for 1 60 psql 'select 1' || fail "postgres did not start"
psql 'CREATE TABLE events (id bigint, body jsonb)' || fail "create table"
VAYU_BROKERS=$B TOPIC=gen GROUP=flow-pg POSTGRES_DSN="postgres://u:pw@127.0.0.1:$PGPORT/app?sslmode=disable" \
  flow pg 59314 -c "$EX/vayu-to-postgres.yaml"
wait_for "$N" 180 psql 'select count(*) from events' || fail "postgres rows"
sleep 2
got=$(psql "select count(*), count(distinct id), min(id), max(id), count(*) filter (where body->>'name' = 'user-' || (id + 1)) from events")
[ "$got" = "$N|$N|0|$((N - 1))|$N" ] || fail "postgres: count|distinct|min|max|body ok = $got"
echo "   $N rows, ids 0..$((N - 1)) each once, bodies match: ok"
echo "e) default HTTP endpoint on loopback only"
ss -ltn | grep -q ':4195 ' && fail "port 4195 is already in use; free it for this check"
printf 'input:\n  generate: { interval: 1s, mapping: root = "x" }\noutput:\n  drop: {}\n' > "$WORK/nohttp.yaml"
"$FLOW" -c "$WORK/nohttp.yaml" >> "$WORK/nohttp.log" 2>&1 & p=$!; PIDS+=($p)
wait_for 1 10 sh -c "ss -ltnp | grep -c 'pid=$p,'" || fail "vayu-flow did not listen"
got=$(ss -ltnp | grep "pid=$p," | awk '{print $4}')
[ "$got" = "127.0.0.1:4195" ] || fail "listens on $got, want only 127.0.0.1:4195"
echo "   listens on $got: ok"
echo PASS
