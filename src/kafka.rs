// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Everything that talks to the Kafka cluster (docs/DESIGN.md section 4, steps 3 to 5 and 8):
//! the connector's transactional producer, topic checks, the offsets topic. `Sink` buffers
//! records and commits them with the connector's `Offset` in one transaction.

use anyhow::{Result, bail};
use bytes::Bytes;
use kafka_protocol::protocol::StrBytes;
use vayumq_client::Headers;

use crate::config;
use crate::offset::Offset;

pub const OFFSETS_TOPIC: &str = "__vayu_connect_offsets";
/// Records held in memory before a flush is forced (all topics together).
const MAX_PENDING_RECORDS: usize = 5000;
const MAX_PENDING_BYTES: usize = 4 << 20;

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

/// The connector's producer and its view of the cluster.
pub struct Kafka {}

impl Kafka {
    /// Connects and runs InitProducerId for `transactional_id`: fences any earlier owner and
    /// completes or aborts its last transaction.
    pub async fn open(_cfg: &config::Kafka, _transactional_id: &str) -> Result<Kafka> {
        bail!("Kafka side not wired yet: needs the transactional producer of vayumq-client")
    }

    /// Creates the topic if missing (output topics: 1 partition, max.message.bytes 16 MiB;
    /// the offsets topic: compacted, docs/DESIGN.md section 2), then checks it: one partition
    /// and the `flush.messages` rule.
    pub async fn ensure_topic(&mut self, _topic: &str) -> Result<()> {
        bail!("Kafka side not wired yet")
    }

    /// The last committed offset of connector `name` (read_committed, up to the high
    /// watermark noted first).
    pub async fn read_offset(&mut self, _name: &str) -> Result<Option<Offset>> {
        bail!("Kafka side not wired yet")
    }

    /// One transaction: the records and the offset record (key `name`; None writes a
    /// tombstone), then commit.
    pub async fn commit(&mut self, _records: Vec<Rec>, _name: &str, _offset: Option<&Offset>) -> Result<()> {
        bail!("Kafka side not wired yet")
    }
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
