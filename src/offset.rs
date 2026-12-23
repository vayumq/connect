// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The source position committed with every transaction (docs/DESIGN.md section 2): the
//! broker CDC's `State` JSON plus the position of the last change written. Pure code.

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

/// Header on every record: "<run> <commit lsn> <index in the transaction>" (snapshot rows: 0 0).
pub const H_POS: &str = "vayu-cdc-pos";
/// Header on snapshot rows: {"t": table index, "pk": primary key as text}.
pub const H_SNAP: &str = "vayu-cdc-snap";

/// Value of the connector's key in the offsets topic.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Offset {
    /// One per slot incarnation; stamped into every position.
    pub run: String,
    pub slot: String,
    pub publication: String,
    pub created_publication: bool,
    /// Committed before slot creation, so a successor can adopt the slot after a crash.
    #[serde(default)]
    pub setup_pending: bool,
    /// Consistent point of the slot.
    pub start_lsn: u64,
    pub snapshot_done: bool,
    /// Tables (in config order) whose snapshot is complete.
    pub tables_done: usize,
    pub regions: Vec<Region>,
    /// Position of the last change written: (commit LSN, record index in the transaction).
    #[serde(default)]
    pub lsn: u64,
    #[serde(default)]
    pub idx: u64,
    /// Primary key of the last snapshot row written in table `tables_done`.
    #[serde(default)]
    pub snap_pk: Option<Vec<String>>,
    /// As configured when the connector was created (empty in state imported from the broker).
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default)]
    pub topic_prefix: String,
}

impl Offset {
    /// Was the change at `pos` already committed (a replay after a restart)?
    pub fn written(&self, pos: (u64, u64)) -> bool {
        pos <= (self.lsn, self.idx)
    }

    /// Record indexes inside a transaction count only configured tables, so the table list
    /// must not change under a running position; the prefix would silently move the topics.
    pub fn check_config(&mut self, tables: &[String], prefix: &str) -> Result<()> {
        if self.tables.is_empty() {
            (self.tables, self.topic_prefix) = (tables.to_vec(), prefix.to_string());
        }
        if self.tables != tables || self.topic_prefix != prefix {
            bail!(
                "this connector was created with tables {:?} and topic_prefix {:?}; changing them needs a new connector (vayu-connect remove, then start it again for a new snapshot)",
                self.tables,
                self.topic_prefix
            );
        }
        Ok(())
    }
}

/// A part of the snapshot read from a resumed snapshot (see postgres.rs module docs).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Region {
    /// The region starts at this table, after this primary key (None: at the table's start).
    pub table: usize,
    pub after_pk: Option<Vec<String>>,
    pub xmin: u64,
    pub xmax: u64,
    pub xip: Vec<u64>,
    /// WAL insert position inside the snapshot: every transaction it sees committed before.
    pub lsn: u64,
}

impl Region {
    /// pg_current_snapshot() text "xmin:xmax:xip,xip".
    pub fn parse_snapshot(s: &str) -> Option<(u64, u64, Vec<u64>)> {
        let mut p = s.split(':');
        let (xmin, xmax) = (p.next()?.parse().ok()?, p.next()?.parse().ok()?);
        let xip = p
            .next()
            .unwrap_or("")
            .split(',')
            .filter(|x| !x.is_empty())
            .map(|x| x.parse().ok())
            .collect::<Option<_>>()?;
        Some((xmin, xmax, xip))
    }

    /// Did this region's snapshot see transaction `xid` (32-bit, from the stream) committed?
    pub fn sees(&self, xid: u32) -> bool {
        // Widen to 64 bits: the full xid nearest to xmax (a live xid is within 2^31 of it).
        let diff = xid.wrapping_sub(self.xmax as u32) as i32;
        let x = self.xmax.wrapping_add_signed(diff as i64);
        x < self.xmin || (x < self.xmax && !self.xip.contains(&x))
    }
}

pub fn pos_value(run: &str, lsn: u64, idx: u64) -> String {
    format!("{run} {lsn} {idx}")
}

/// (lsn, idx) of a `vayu-cdc-pos` header value written by run `run`.
pub fn parse_pos(v: &[u8], run: &str) -> Option<(u64, u64)> {
    let mut p = std::str::from_utf8(v).ok()?.split(' ');
    (p.next()? == run).then_some(())?;
    Some((p.next()?.parse().ok()?, p.next()?.parse().ok()?))
}

/// transactional.id of a connector's producer.
pub fn transactional_id(name: &str) -> String {
    format!("vayu-connect-{name}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_and_dedup() {
        assert_eq!(parse_pos(pos_value("run1", 22437920, 3).as_bytes(), "run1"), Some((22437920, 3)));
        assert_eq!(parse_pos(b"run1 22437920 3", "run2"), None);
        assert_eq!(parse_pos(b"run1 x 3", "run1"), None);
        let o = Offset { lsn: 100, idx: 2, ..Offset::default() };
        // Same transaction: up to idx 2 written; a later transaction never.
        assert!(o.written((100, 0)) && o.written((100, 2)) && o.written((99, 9)));
        assert!(!o.written((100, 3)) && !o.written((101, 0)));
        assert!(!Offset::default().written((1, 0)));
        assert_eq!(transactional_id("shop"), "vayu-connect-shop");
    }

    #[test]
    fn reads_the_broker_state_json() {
        // What the broker's CDC stores in __vayu_cdc_state (no position fields).
        let broker = r#"{"run":"a","slot":"vayu_shop","publication":"vayu_shop","created_publication":true,
            "start_lsn":5,"snapshot_done":false,"tables_done":1,"regions":[]}"#;
        let o: Offset = serde_json::from_str(broker).unwrap();
        assert_eq!((o.run.as_str(), o.tables_done, o.lsn, o.snap_pk.clone()), ("a", 1, 0, None));
        let back: Offset = serde_json::from_value(serde_json::to_value(&o).unwrap()).unwrap();
        assert_eq!(back, o);
    }

    #[test]
    fn config_is_pinned_at_creation() {
        let t = vec!["public.a".to_string()];
        let mut o = Offset::default();
        o.check_config(&t, "p").unwrap();
        assert_eq!((o.tables.clone(), o.topic_prefix.as_str()), (t.clone(), "p"));
        o.check_config(&t, "p").unwrap();
        assert!(o.check_config(&t, "q").is_err());
        assert!(o.check_config(&["public.a".into(), "public.b".into()], "p").is_err());
    }

    #[test]
    fn snapshot_visibility() {
        let (xmin, xmax, xip) = Region::parse_snapshot("100:105:101,103").unwrap();
        let r = Region { table: 0, after_pk: None, xmin, xmax, xip, lsn: 0 };
        assert!(r.sees(99) && r.sees(102) && r.sees(104));
        assert!(!r.sees(101) && !r.sees(103) && !r.sees(105) && !r.sees(200));
        assert_eq!(Region::parse_snapshot("5:5:"), Some((5, 5, vec![])));
        // epoch 1: xmax = 2^32 + 10; a streamed xid 0xFFFFFFF0 belongs to epoch 0 (visible)
        let r = Region { table: 0, after_pk: None, xmin: (1 << 32) + 5, xmax: (1 << 32) + 10, xip: vec![], lsn: 0 };
        assert!(r.sees(0xFFFF_FFF0) && r.sees(7) && !r.sees(12));
    }
}
