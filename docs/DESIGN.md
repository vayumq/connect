# VayuMQ Connect: design

`vayu-connect` streams Postgres changes (logical replication, `pgoutput`) into topics of any
Kafka-compatible cluster, exactly once, using only the Kafka protocol. It replaces the CDC that
runs inside the VayuMQ broker (`src/cdc/` in the broker repo) and keeps its record format, so
consumers do not change.

The design follows Kafka Connect's exactly-once source support (KIP-618,
`connect/runtime/.../ExactlyOnceWorkerSourceTask.java`): one transactional producer per
connector, and each transaction holds the change records **and** the source position. The
Postgres side (slot, snapshot, decoding, the resumed-snapshot rule) is ported unchanged from the
broker's `src/cdc/postgres.rs`, which follows Debezium's PostgreSQL connector.

## 1. Guarantees

- **Exactly once, for `read_committed` consumers.** Every committed Postgres change appears once
  in its topic, none is lost, none is duplicated, across `kill -9` of `vayu-connect` at any
  point, broker crashes and leader failover, Postgres restarts, and a second `vayu-connect`
  taking over. Consumers must read with `isolation.level=read_committed` (as with Kafka
  Connect EOS and Debezium EOS): a `read_uncommitted` consumer also sees records of aborted
  transactions, which a restart writes again.
- **Order:** transactions in Postgres commit order; per table (topic, one partition) the total
  order of changes, so per key the order Postgres applied them. Rolled back Postgres
  transactions never appear.
- **WAL retention:** the slot's `confirmed_flush_lsn` advances only after the Kafka transaction
  holding those changes has committed. Idle, it follows the server's keepalive position so WAL
  of unrelated tables can be recycled.
- **Durability of acknowledged writes:** a topic is refused when `flush.messages` was *set*
  above 1 (VayuMQ's ack-before-fsync mode): a broker crash could lose an acknowledged
  transaction after Postgres was told to forget it. Section 2a has the rule.

## 2. Names and storage

Config (`vayu-connect run --config FILE`; `-b` and the `vayu` CLI's `--tls`, `--ca`, `--cert`,
`--key`, `--sasl-mechanism`, `--username` flags and `VAYU_*` environment variables override
`[kafka]`; the SASL password only comes from `VAYU_PASSWORD`):

```toml
[kafka]
bootstrap = "broker1:9092,broker2:9092"
# allow_ack_before_fsync = true   # see 2a

[[connector]]
name = "shop"
url = "postgres://cdc@db.internal:5432/app"   # password: PGPASSWORD, password_env or password_file
tables = ["public.orders", "payments"]
# topic_prefix = "shop"   snapshot = "initial" | "never"
```


| What | Value |
|---|---|
| transactional.id | `vayu-connect-<name>` (one producer per connector) |
| offsets topic | `__vayu_connect_offsets`: 1 partition, `cleanup.policy=compact`, replication factor min(3, brokers), `min.insync.replicas` = min(2, RF), `flush.messages=1` (if the cluster rejects that config, e.g. Redpanda, it is created without it); key = connector name, value = JSON below |
| output topics | `<topic_prefix>.<schema>.<table>`, 1 partition, `max.message.bytes=16777216`, cluster default replication factor (same as in-broker CDC) |
| Postgres slot and publication | `vayu_<name>` (same as in-broker CDC) |
| ownership lock | `pg_try_advisory_lock(1986090357, hashtext('vayu_<name>'))` on the replication connection (same key as in-broker CDC, so the two can never run the same connector at once) |

The offsets value is the broker's CDC `State` JSON (run, slot, publication,
created_publication, setup_pending, start_lsn, snapshot_done, tables_done, regions) plus:

- `lsn`, `idx`: position of the last change written, in commit order (commit LSN, record index
  in the Postgres transaction). Snapshot rows do not move it.
- `snap_pk`: primary key (text values) of the last snapshot row written for table
  `tables_done`; where a resumed snapshot continues.
- `tables`, `topic_prefix`: as configured when the connector was created. A different value
  at start is refused (record indexes in a transaction depend on the table list).

## 2a. The `flush.messages` check

At start, and after creating a topic, `vayu-connect` calls DescribeConfigs for every topic it
writes (the output topics and the offsets topic). For `flush.messages` it uses both the value
and its **source**:

| Source | Value | Result |
|---|---|---|
| missing (e.g. Redpanda, which has no such config) | - | accepted |
| any | 1 | accepted |
| `DEFAULT_CONFIG` (the broker's built-in default) | > 1 | accepted: this is Apache Kafka's default (Long.MAX_VALUE). It relies on replication for durability, the same model Kafka Connect and Debezium run on. On VayuMQ the built-in default is 1. |
| `DYNAMIC_TOPIC_CONFIG`, `DYNAMIC_BROKER_CONFIG`, `DYNAMIC_DEFAULT_BROKER_CONFIG`, `STATIC_BROKER_CONFIG` (set by someone) | > 1 | refused with the fix (set `flush.messages=1` on the topic, e.g. `kafka-configs --alter --add-config flush.messages=1`, or remove the override), unless `allow_ack_before_fsync = true` is set in `[kafka]`: the explicit opt-out |

## 3. Ownership and failover

Several `vayu-connect` processes may run with the same config. For each connector, exactly one
runs it: the one whose **replication connection holds the Postgres advisory lock**. The others
retry the lock every 2 s. Why not a Kafka consumer group: the replication slot is already
exclusive in Postgres (one walsender at a time), so ownership is decided there anyway; a second
election in Kafka could disagree with it, and it would need the group protocol in the client.
The lock is released when the owner's Postgres session ends: process exit, `kill -9` (the
kernel closes the socket), or a dead host after `wal_sender_timeout` (streaming) or TCP
keepalive (snapshot) on the Postgres side.

The lock decides who reads Postgres; the **producer epoch** decides who may write Kafka. A new
owner calls InitProducerId with the connector's transactional.id before it reads the offsets
topic. That bumps the epoch: the old owner's open transaction is aborted and every later
produce or commit from it fails with `PRODUCER_FENCED` / `INVALID_PRODUCER_EPOCH`. A zombie
(paused process, partitioned host) can therefore commit only *before* the new owner's
InitProducerId, and then the new owner reads that commit's offset.

**Partition case, step by step.** Owner A is cut off from Postgres but not from Kafka. Its
replication connection drops (or Postgres ends it after `wal_sender_timeout`), so the lock is
released while A may still be producing a transaction T to Kafka.

1. B takes the lock.
2. B calls InitProducerId(`vayu-connect-<name>`). The transaction coordinator bumps the
   producer epoch from e to e+1, and if T is still open, it aborts T (with abort markers) before
   it answers. If A is just then committing T (PrepareCommit is written), the coordinator
   completes that commit first and B's call is retried until it is done.
3. Only now does B read the offsets topic. It sees either T committed (A committed before step
   2), or no T at all (aborted).
4. Anything A sends after step 2 carries epoch e: Produce, AddPartitionsToTxn and EndTxn are
   rejected (`PRODUCER_FENCED` / `INVALID_PRODUCER_EPOCH`), so A can't add anything after the
   offset B read. A can't confirm an LSN to Postgres either, because its session is gone. A
   stops its worker and goes back to waiting for the lock.

So for the whole time A and B overlap, only one epoch can commit, and B starts at the offset
that epoch committed last. The end-to-end test covers it: it pauses the owner with SIGSTOP,
cuts its Postgres session (`pg_terminate_backend`) so B takes over, then resumes A while B
streams. Afterwards there must be no gap and no duplicate.

## 4. Transaction flow

Per connector, crash-only: any error drops every connection and producer, waits (1 s .. 30 s
backoff) and starts again at step 1. All progress is in the offsets topic and the slot.

1. SQL connection to Postgres; check `wal_level=logical` and look up the tables and their
   primary keys.
2. Replication connection; take the advisory lock. Not free: stand by and retry.
3. InitProducerId(`vayu-connect-<name>`): fences the previous owner, completes or aborts its
   last transaction.
4. Ensure topics: create missing ones (offsets topic, output topics); refuse a topic with more
   than one partition; DescribeConfigs every topic and apply the `flush.messages` rule (section 2a).
5. Read the offsets topic `read_committed`: note the high watermark first, then read until the
   consumed position reaches it (a transaction of another connector on the same partition holds
   the last stable offset back until it ends; stopping at the LSO could miss our own latest
   commit). The last value for the key is the committed state. None: import from in-broker CDC
   (section 7) or start new.
6. Setup, as in the broker: no `run` yet: create or check the publication, new `run` id,
   `setup_pending=true`, commit (a transaction with only the offset record). Create the slot
   (`SNAPSHOT 'export'` for `snapshot = "initial"`), or adopt an existing slot if
   `setup_pending` survived a crash; commit `setup_pending=false`.
7. Snapshot, if not done: rows in primary key order through a cursor. Every flush is one
   transaction: the rows (op `r`) + the offset with `snap_pk` / `tables_done`. A resumed
   snapshot continues after `snap_pk` from a new snapshot and records a `Region` first
   (unchanged rule, section 5).
8. Stream: `START_REPLICATION` from the slot's `confirmed_flush_lsn`. A record whose position
   `(commit LSN, index)` is at or below the committed `(lsn, idx)` is dropped (replay after a
   restart). Records are buffered; when the socket has nothing more ready or the buffer is full
   (5000 records / 4 MiB): `BeginTxn; produce records; produce offset {lsn, idx}; Commit`.
9. After the commit returns success: `confirmed` = end LSN of the last Postgres transaction
   whose records are all committed; sent in the next standby status update (at least every
   second). A flush in the middle of a large Postgres transaction commits its records with
   their index, but does not move `confirmed`.

## 5. Failure cases

| Case | What happens | Why it is exactly once |
|---|---|---|
| Crash before commit | The open transaction is aborted (next InitProducerId, or the transaction timeout). `confirmed_flush_lsn` was not advanced. | Restart reads the previous offset; Postgres replays from the slot; records above the offset are written again, in a new transaction. Aborted records are invisible to `read_committed`. |
| Crash after commit, before the standby status | Offset is ahead of the slot. | Postgres replays from the older slot position; every record at or below the offset is dropped. |
| Crash during commit (outcome unknown) | InitProducerId of the next run completes the commit if it was prepared, else aborts. | The offset read after InitProducerId says which one happened. |
| Postgres restart | Replication stream ends; worker restarts; lock re-taken (by any process). | Same as crash before commit. |
| Broker leader failover | The client retries produce with the same producer id and sequence (idempotence) and finds the new coordinator. An error it cannot retry fails the worker. | Same as crash before commit. |
| Zombie owner | Lock lost (its session ended) and a new owner bumped the epoch. | Its produce and commit are rejected; its Postgres session is gone, so it cannot confirm either. |
| Second process taking over | It waits for the lock, then runs steps 3 .. 9. | Section 3. |
| Slot lag (vayu-connect or cluster down) | Postgres keeps WAL; the log shows `lag_bytes`. If `max_slot_wal_keep_size` invalidates the slot, the connector stops with an error instead of skipping changes. | No silent loss. |
| Slot dropped in Postgres | Error, connector stops (remove it and create it again, a new snapshot). | No silent loss. |
| Schema change | Postgres resends the Relation message before the next change; columns follow it. | Positions do not depend on columns. |
| Crash during the snapshot | Rows and `snap_pk` commit together, so the resume point is exact; the resumed snapshot's region rule skips changes it already contains. | As in the broker (`postgres.rs` module docs). A table without a primary key restarts its snapshot (at-least-once for that table's snapshot, as in the broker). |
| Topic with `flush.messages` set above 1 | Refused at start and after creation, with the fix. | Acked but unsynced data could be lost after Postgres moved on. |
| Offsets topic lost | No offset: as for a new connector, an existing slot without a run is dropped and a new snapshot written (logged). | Not exactly once; do not delete the offsets topic. |

## 6. Differences from in-broker CDC

Same: event JSON, keys, tombstones, `vayu-cdc-pos` and `vayu-cdc-snap` headers (same format,
`<run> <lsn> <index>`), topic names, slot and publication names, snapshot modes, the connector
config keys (`name`, `url`, `tables`, `topic_prefix`, `snapshot`, `password_env`,
`password_file`), Postgres requirements and error messages.

Not avoidable, or deliberately changed:

1. Consumers must use `read_committed`; `read_uncommitted` consumers can see aborted records.
2. Data topics contain transaction markers: offsets are not contiguous. Records become visible
   to `read_committed` consumers at commit, after each flush.
3. One extra record per transaction in `__vayu_connect_offsets`. Progress is no longer in
   `__vayu_cdc_state`.
4. Config is a TOML file (`[[connector]]` entries) instead of `vayu cdc add` storing it in a
   topic; `vayu-connect remove NAME` replaces `vayu cdc remove`. Changing `tables` or
   `topic_prefix` of an existing connector is refused (it was impossible before: remove + add).
5. No `vayu cdc list` and no WAL-lag metric in the broker's admin API; status is logged.
6. `source.version` is `vayumq-<vayu-connect version>`.
7. Topics with `flush.messages` set above 1 are refused (section 2a).
8. Ownership is the Postgres advisory lock, not the leader of `__vayu_cdc_state-0`.
9. Postgres sessions are named `vayu-connect-<pid>` (application_name), not `vayumq-cdc`.
10. Relaxed: an output topic no longer has to be written only by its connector (positions are
   not read from the topic's tail).

## 7. Switching from in-broker CDC

Stop the broker's connector **without** `vayu cdc remove` (that drops the slot): run a broker
version without CDC. Then start `vayu-connect` with the same `name`, `url`, `tables`,
`topic_prefix`. When the offsets topic has no record for the name, it imports the broker's
state: the `<name>` value of `__vayu_cdc_state`, the position = the highest `vayu-cdc-pos` of
the run among the last records of the output topics, and the snapshot cursor from the last
`vayu-cdc-snap` header. It commits that as its first offset and continues without a new
snapshot. The shared advisory lock key keeps a still-running broker connector and
`vayu-connect` from both streaming. `tests/migrate.sh` runs this switch.

## 8. Limits

- **Needs a VayuMQ broker with the late-abort-marker fix (T1, not merged yet).** Without it, an
  abort marker that arrives late can wipe the next transaction's offset commit. The restart then
  resumes from an older offset and writes changes twice. On older VayuMQ versions exactly-once
  does not hold.
- Postgres only; Postgres 10+; no TLS to Postgres yet; SCRAM, cleartext or trust auth.
- One partition per topic (per-table total order).
- Connector names are unique per Kafka cluster (transactional.id and offsets key).
- A row larger than 16 MiB cannot be written.
- On Apache Kafka with the default `flush.messages`, durability comes from replication
  (`acks=all`, `min.insync.replicas`), as for every Kafka producer.
