// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Everything that talks to the Kafka cluster (docs/DESIGN.md section 4, steps 3 to 5 and 8):
//! the connector's transactional producer, topic checks, the offsets topic. `Sink` buffers
//! records and commits them with the connector's `Offset` in one transaction.

use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use kafka_protocol::protocol::StrBytes;
use vayumq_client::txn::TxnProducer;
use vayumq_client::{Conn, Headers, Security};

use crate::config;
use crate::offset::{self, H_POS, H_SNAP, Offset};

pub const OFFSETS_TOPIC: &str = "__vayu_connect_offsets";
/// Where the broker's CDC kept its state (docs/DESIGN.md section 7).
const BROKER_STATE: &str = "__vayu_cdc_state";
/// Records held in memory before a flush is forced (all topics together).
const MAX_PENDING_RECORDS: usize = 5000;
const MAX_PENDING_BYTES: usize = 4 << 20;
/// Per-batch bound: under the default max.message.bytes (1 MiB) of a consumer's fetch.
const BATCH_BYTES: usize = 512 << 10;
/// Output topics accept one row up to this size (a single huge row is its own batch).
const TOPIC_MAX_MESSAGE_BYTES: &str = "16777216";
/// Kafka transaction.timeout.ms; one transaction is one flush, which takes far less.
const TXN_TIMEOUT_MS: i32 = 60_000;
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const TOPIC_ALREADY_EXISTS: i16 = 36;
const INVALID_CONFIG: i16 = 40;

/// (key, value, headers) of one record.
type KeyValue = (Option<Bytes>, Option<Bytes>, Headers);

/// One record for `topic` (partition 0).
pub struct Rec {
    pub topic: String,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Headers,
}

pub fn header(k: &'static str, v: String) -> (StrBytes, Option<Bytes>) {
    (StrBytes::from_static_str(k), Some(Bytes::from(v)))
}

/// The connector's transactional producer and its view of the cluster.
pub struct Kafka {
    bootstrap: Vec<String>,
    sec: Security,
    allow_ack_before_fsync: bool,
    p: TxnProducer,
}

impl Kafka {
    /// Connects and runs InitProducerId for `transactional_id`: fences any earlier owner and
    /// completes or aborts its last transaction.
    pub async fn open(cfg: &config::Kafka, transactional_id: &str) -> Result<Kafka> {
        let sec = cfg.security()?;
        let bootstrap: Vec<String> = cfg.bootstrap().split(',').map(|s| s.trim().to_string()).collect();
        let mut last = None;
        for b in &bootstrap {
            match TxnProducer::init(b, &sec, transactional_id, TXN_TIMEOUT_MS).await {
                Ok(p) => return Ok(Kafka { bootstrap, sec, allow_ack_before_fsync: cfg.allow_ack_before_fsync, p }),
                Err(e) => last = Some(e.context(format!("transactional producer {transactional_id} via {b}"))),
            }
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("no bootstrap server")))
    }

    async fn any_conn(&mut self) -> Result<Conn> {
        let mut last = None;
        for b in &self.bootstrap {
            match tokio::time::timeout(Duration::from_secs(10), Conn::connect_with(b, &self.sec)).await {
                Ok(Ok(c)) => return Ok(c),
                Ok(Err(e)) => last = Some(e),
                Err(_) => last = Some(anyhow::anyhow!("connect to {b}: timed out")),
            }
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("no bootstrap server")))
    }

    async fn leader_conn(&mut self, topic: &str) -> Result<Conn> {
        let mut c = self.any_conn().await?;
        let (code, _, addr, _) = describe(&mut c, topic).await?;
        vayumq_client::check(code, &format!("topic {topic}"))?;
        let addr = addr.with_context(|| format!("{topic}-0 has no leader"))?;
        Conn::connect_with(&addr, &self.sec).await
    }

    /// Creates the topic if missing (output topics: 1 partition, max.message.bytes 16 MiB;
    /// the offsets topic: docs/DESIGN.md section 2), then checks it: one partition and the
    /// `flush.messages` rule.
    pub async fn ensure_topic(&mut self, topic: &str) -> Result<()> {
        let mut c = self.any_conn().await?;
        let (code, _, _, brokers) = describe(&mut c, topic).await?;
        if code == UNKNOWN_TOPIC_OR_PARTITION {
            let (rf, mut configs) = if topic == OFFSETS_TOPIC {
                let rf = brokers.clamp(1, 3) as i16;
                let configs = vec![
                    ("cleanup.policy".to_string(), "compact".to_string()),
                    ("min.insync.replicas".into(), rf.min(2).to_string()),
                    ("flush.messages".into(), "1".into()),
                ];
                (rf, configs)
            } else {
                (-1, vec![("max.message.bytes".to_string(), TOPIC_MAX_MESSAGE_BYTES.to_string())])
            };
            let (mut code, mut msg) = c.create_topic(topic, 1, rf, &configs).await?;
            if code == INVALID_CONFIG && topic == OFFSETS_TOPIC {
                // A cluster without flush.messages (Redpanda): it is durable without it.
                configs.retain(|(k, _)| k != "flush.messages");
                (code, msg) = c.create_topic(topic, 1, rf, &configs).await?;
            }
            if code != 0 && code != TOPIC_ALREADY_EXISTS {
                bail!("create topic {topic}: error {code} {}", msg.unwrap_or_default());
            }
            tracing::info!("created topic {topic}");
        } else {
            vayumq_client::check(code, &format!("topic {topic}"))?;
        }
        // A new topic may take a moment to show up with a leader.
        let deadline = Instant::now() + Duration::from_secs(30);
        let partitions = loop {
            match describe(&mut c, topic).await? {
                (0, n, Some(_), _) => break n,
                (code, ..) if Instant::now() > deadline => bail!("topic {topic}: no leader (error {code})"),
                _ => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        };
        if partitions != 1 {
            bail!("topic {topic} has {partitions} partitions; vayu-connect needs one (per-table order)");
        }
        let configs = c.describe_topic_configs(topic).await?.unwrap_or_default();
        let flush = configs.iter().find(|(k, ..)| k == "flush.messages");
        check_flush_messages(
            topic,
            flush.and_then(|f| f.1.as_deref()),
            flush.map_or(DEFAULT_CONFIG, |f| f.2),
            self.allow_ack_before_fsync,
        )
    }

    /// The last committed offset of connector `name`: read_committed from the start until the
    /// high watermark noted first (docs/DESIGN.md section 4, step 5).
    pub async fn read_offset(&mut self, name: &str) -> Result<Option<Offset>> {
        let mut c = self.leader_conn(OFFSETS_TOPIC).await?;
        let hw = c.list_offsets(OFFSETS_TOPIC, &[0], -1).await?[0];
        let mut at = c.list_offsets(OFFSETS_TOPIC, &[0], -2).await?[0];
        let mut latest = None;
        let deadline = Instant::now() + Duration::from_millis(2 * TXN_TIMEOUT_MS as u64);
        while at < hw {
            let got = c.fetch_committed(OFFSETS_TOPIC, &[(0, at)], 500).await?;
            let (_, lso, recs) = got.into_iter().next().context("empty fetch response")?;
            if let Some(last) = recs.last() {
                at = last.offset + 1;
                for r in recs {
                    if r.key.as_deref() == Some(name.as_bytes()) {
                        latest = Some(r.value);
                    }
                }
            } else if at < lso {
                // ponytail: only control or aborted records at `at`; step one offset at a time
                // (few per transaction here). Use the fetch's next offset once the client returns it.
                at += 1;
            } else if Instant::now() > deadline {
                bail!("{OFFSETS_TOPIC}-0: an open transaction keeps the last stable offset at {lso}, below {hw}");
            } else {
                tokio::time::sleep(Duration::from_millis(100)).await; // another connector's open transaction
            }
        }
        latest.flatten().map(|v| serde_json::from_slice(&v).context("corrupt offset record")).transpose()
    }

    /// docs/DESIGN.md section 7: the state the broker's CDC left for connector `name`, if any.
    /// `topics` are the output topics in table order.
    pub async fn import_broker_state(&mut self, name: &str, topics: &[String]) -> Result<Option<Offset>> {
        let mut c = self.any_conn().await?;
        if describe(&mut c, BROKER_STATE).await?.0 == UNKNOWN_TOPIC_OR_PARTITION {
            return Ok(None);
        }
        let mut c = self.leader_conn(BROKER_STATE).await?;
        let end = c.list_offsets(BROKER_STATE, &[0], -1).await?[0];
        let mut at = c.list_offsets(BROKER_STATE, &[0], -2).await?[0];
        let mut state = None;
        while at < end {
            let recs =
                c.fetch(BROKER_STATE, &[(0, at)], 500).await?.into_iter().next().map(|r| r.2).unwrap_or_default();
            let Some(last) = recs.last() else { bail!("{BROKER_STATE}-0: no records at {at} below {end}") };
            at = last.offset + 1;
            for r in recs.into_iter().filter(|r| r.offset < end && r.key.as_deref() == Some(name.as_bytes())) {
                state = Some(r.value);
            }
        }
        let Some(state) = state.flatten() else { return Ok(None) };
        let mut lasts = vec![];
        for t in topics {
            let mut c = self.leader_conn(t).await?;
            let end = c.list_offsets(t, &[0], -1).await?[0];
            let start = c.list_offsets(t, &[0], -2).await?[0];
            let rec = if end > start {
                let got = c.fetch(t, &[(0, end - 1)], 500).await?;
                got.into_iter().next().and_then(|r| r.2.into_iter().find(|r| r.offset == end - 1))
            } else {
                None
            };
            let h = |k: &str| {
                rec.as_ref().and_then(|r| r.headers.iter().find(|(hk, _)| **hk == *k).and_then(|h| h.1.clone()))
            };
            lasts.push((h(H_POS), h(H_SNAP)));
        }
        let lasts: Vec<_> = lasts.iter().map(|(p, s)| (p.as_deref(), s.as_deref())).collect();
        let o = offset::from_broker(&state, &lasts).context("state of the broker's CDC")?;
        tracing::info!(
            "{name}: imported the broker CDC's state: run {}, position {} {}, snapshot done {}",
            o.run,
            o.lsn,
            o.idx,
            o.snapshot_done
        );
        Ok(Some(o))
    }

    /// One transaction: the records and the offset record (key `name`; None writes a
    /// tombstone), then commit.
    pub async fn commit(&mut self, records: Vec<Rec>, name: &str, offset: Option<&Offset>) -> Result<()> {
        self.send(records, name, offset).await?;
        self.p.commit().await
    }

    /// `commit` without the commit: begin, write the records and the offset record.
    async fn send(&mut self, records: Vec<Rec>, name: &str, offset: Option<&Offset>) -> Result<()> {
        self.p.begin()?;
        let mut by_topic: Vec<(String, Vec<KeyValue>)> = vec![];
        for r in records {
            match by_topic.iter_mut().find(|(t, _)| *t == r.topic) {
                Some((_, v)) => v.push((r.key, r.value, r.headers)),
                None => by_topic.push((r.topic, vec![(r.key, r.value, r.headers)])),
            }
        }
        for (topic, recs) in by_topic {
            let mut batch = vec![];
            let mut size = 0;
            for r in recs {
                let n = r.0.as_ref().map_or(0, Bytes::len) + r.1.as_ref().map_or(0, Bytes::len) + 64;
                if !batch.is_empty() && size + n > BATCH_BYTES {
                    self.p.send(&topic, 0, std::mem::take(&mut batch)).await?;
                    size = 0;
                }
                size += n;
                batch.push(r);
            }
            self.p.send(&topic, 0, batch).await?;
        }
        let value = offset.map(serde_json::to_vec).transpose()?.map(Bytes::from);
        self.p.send(OFFSETS_TOPIC, 0, [(Some(Bytes::from(name.to_string())), value, Headers::new())]).await?;
        Ok(())
    }
}

/// (error code, partition count, leader of partition 0 as host:port, brokers) of `topic`.
async fn describe(c: &mut Conn, topic: &str) -> Result<(i16, usize, Option<String>, usize)> {
    let md = c.metadata(Some(&[topic])).await?;
    let t = md.topics.first().with_context(|| format!("no metadata for {topic}"))?;
    let leader = t.partitions.iter().find(|p| p.partition_index == 0).map(|p| p.leader_id.0);
    let addr = md.brokers.iter().find(|b| Some(b.node_id.0) == leader).map(|b| format!("{}:{}", b.host, b.port));
    Ok((t.error_code, t.partitions.len(), addr, md.brokers.len()))
}

/// DescribeConfigs config_source values (KIP-226).
const DEFAULT_CONFIG: i8 = 5;

/// docs/DESIGN.md section 2a: refuse a `flush.messages` above 1 that someone set (it makes
/// VayuMQ ack before fsync); the built-in default of Apache Kafka is its normal replication
/// durability. `value` None: the cluster has no such config (Redpanda).
pub fn check_flush_messages(topic: &str, value: Option<&str>, source: i8, allow: bool) -> Result<()> {
    let Some(v) = value else { return Ok(()) };
    let n: i64 = v.trim().parse().unwrap_or(i64::MAX);
    if n <= 1 || source == DEFAULT_CONFIG || allow {
        return Ok(());
    }
    bail!(
        "topic {topic} has flush.messages={v}: the broker acknowledges writes before they are on disk, so a broker crash could lose changes Postgres has already discarded. Set flush.messages=1 on the topic (or remove the override), or set allow_ack_before_fsync = true in [kafka] to accept that risk"
    )
}

/// Buffers records; `flush` commits them together with `off` in one transaction.
pub struct Sink {
    kafka: Kafka,
    pub name: String,
    /// The offset the next flush commits; the source moves it as it pushes.
    pub off: Offset,
    committed: Offset,
    pending: Vec<Rec>,
    bytes: usize,
}

impl Sink {
    pub fn new(kafka: Kafka, name: &str, off: Offset) -> Sink {
        Sink { kafka, name: name.into(), committed: off.clone(), off, pending: vec![], bytes: 0 }
    }

    pub fn push(&mut self, topic: &str, key: Option<String>, value: Option<String>, headers: Headers) {
        self.bytes += key.as_ref().map_or(0, String::len) + value.as_ref().map_or(0, String::len) + 64;
        self.pending.push(Rec {
            topic: topic.into(),
            key: key.map(Bytes::from),
            value: value.map(Bytes::from),
            headers,
        });
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn full(&self) -> bool {
        self.pending.len() >= MAX_PENDING_RECORDS || self.bytes >= MAX_PENDING_BYTES
    }

    /// Commits the pending records and `off`; nothing to do if neither changed. Returns once
    /// the transaction committed.
    pub async fn flush(&mut self) -> Result<()> {
        if self.pending.is_empty() && self.off == self.committed {
            return Ok(());
        }
        self.bytes = 0;
        self.kafka.commit(std::mem::take(&mut self.pending), &self.name, Some(&self.off)).await?;
        self.committed = self.off.clone();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// docs/DESIGN.md section 2a against a real broker (VAYU_CONNECT_TEST_KAFKA as below): a topic
    /// with flush.messages set above 1 is refused unless allowed; the defaults pass; a topic with
    /// two partitions is refused.
    #[tokio::test]
    #[ignore]
    async fn topic_checks() {
        let bootstrap = std::env::var("VAYU_CONNECT_TEST_KAFKA").expect("VAYU_CONNECT_TEST_KAFKA=host:port");
        let mut cfg = config::Kafka { bootstrap: Some(bootstrap), ..Default::default() };
        let name = format!("checks{}", std::process::id());
        let mut k = Kafka::open(&cfg, &offset::transactional_id(&name)).await.unwrap();
        k.ensure_topic(&format!("{name}.ok")).await.unwrap();
        let mut c = k.any_conn().await.unwrap();
        let unsafe_topic = format!("{name}.unsynced");
        let flush = [("flush.messages".to_string(), "100".to_string())];
        assert_eq!(c.create_topic(&unsafe_topic, 1, -1, &flush).await.unwrap().0, 0);
        let e = k.ensure_topic(&unsafe_topic).await.unwrap_err().to_string();
        assert!(e.contains("flush.messages=100"), "{e}");
        cfg.allow_ack_before_fsync = true;
        let mut k = Kafka::open(&cfg, &offset::transactional_id(&name)).await.unwrap();
        k.ensure_topic(&unsafe_topic).await.unwrap();
        let wide = format!("{name}.wide");
        assert_eq!(c.create_topic(&wide, 2, -1, &[]).await.unwrap().0, 0);
        assert!(k.ensure_topic(&wide).await.unwrap_err().to_string().contains("2 partitions"));
    }

    /// docs/DESIGN.md section 3, the partition case, against a real broker:
    /// VAYU_CONNECT_TEST_KAFKA=127.0.0.1:50092 cargo test -- --ignored
    /// A has an open transaction (records + offset sent, not committed) when B initializes the
    /// same transactional.id. B's offset is what read_offset sees, A's records never become
    /// visible, and A can neither commit nor write again.
    #[tokio::test]
    #[ignore]
    async fn zombie_is_fenced_by_the_new_owner() {
        let bootstrap = std::env::var("VAYU_CONNECT_TEST_KAFKA").expect("VAYU_CONNECT_TEST_KAFKA=host:port");
        let cfg = config::Kafka { bootstrap: Some(bootstrap), ..Default::default() };
        let name = format!("zombie{}", std::process::id());
        let topic = format!("{name}.public.t");
        let rec = |v: &str| Rec {
            topic: topic.clone(),
            key: Some(Bytes::from_static(b"k")),
            value: Some(Bytes::from(v.to_string())),
            headers: Headers::new(),
        };
        let tid = offset::transactional_id(&name);
        let mut a = Kafka::open(&cfg, &tid).await.unwrap();
        a.ensure_topic(OFFSETS_TOPIC).await.unwrap();
        a.ensure_topic(&topic).await.unwrap();
        let first = Offset { run: "r".into(), lsn: 1, ..Offset::default() };
        a.commit(vec![rec("a1")], &name, Some(&first)).await.unwrap();
        // A sends its next transaction, then stalls before the commit.
        let zombie = Offset { lsn: 2, ..first.clone() };
        a.send(vec![rec("a2-zombie")], &name, Some(&zombie)).await.unwrap();
        // B takes over: InitProducerId aborts A's open transaction before B reads the offset.
        let mut b = Kafka::open(&cfg, &tid).await.unwrap();
        assert_eq!(b.read_offset(&name).await.unwrap(), Some(first.clone()));
        let next = Offset { lsn: 3, ..first.clone() };
        b.commit(vec![rec("b3")], &name, Some(&next)).await.unwrap();
        // A wakes up: its commit and any later transaction are refused.
        let e = a.p.commit().await.unwrap_err();
        assert_eq!(vayumq_client::error_code(&e), Some(90), "{e:#}");
        let e = a.commit(vec![rec("a4-zombie")], &name, Some(&zombie)).await.unwrap_err();
        assert_eq!(vayumq_client::error_code(&e), Some(90), "{e:#}");
        assert_eq!(b.read_offset(&name).await.unwrap(), Some(next));
        // read_committed sees a1 and b3 only.
        let mut c = b.leader_conn(&topic).await.unwrap();
        let got = c.fetch_committed(&topic, &[(0, 0)], 500).await.unwrap().remove(0).2;
        let values: Vec<_> =
            got.iter().map(|r| String::from_utf8_lossy(r.value.as_deref().unwrap()).to_string()).collect();
        assert_eq!(values, ["a1", "b3"]);
    }

    #[test]
    fn flush_messages_rule() {
        let ok = |v, src, allow| check_flush_messages("t", v, src, allow).is_ok();
        assert!(ok(None, 1, false)); // Redpanda: no such config
        assert!(ok(Some("1"), 1, false));
        assert!(ok(Some("9223372036854775807"), DEFAULT_CONFIG, false)); // Apache Kafka default
        for src in [0, 1, 2, 3, 4] {
            assert!(!ok(Some("1000"), src, false), "source {src}");
            assert!(ok(Some("1000"), src, true));
        }
        assert!(!ok(Some("junk"), 1, false));
        assert!(check_flush_messages("t", Some("5"), 1, false).unwrap_err().to_string().contains("flush.messages=1"));
    }
}
