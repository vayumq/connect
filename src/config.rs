// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! The TOML config: `[kafka]` (cluster and security, overridable by the same flags and
//! environment variables as the `vayu` CLI) and one `[[connector]]` per source. Connector keys
//! are those of the broker's `vayu cdc add` (`name`, `url`, `tables`, `topic_prefix`,
//! `snapshot`, `password_env`, `password_file`).
//!
//! ```toml
//! [kafka]
//! bootstrap = "localhost:9092"
//!
//! [[connector]]
//! name = "shop"
//! url = "postgres://cdc@db.internal:5432/app"
//! tables = ["public.orders", "payments"]
//! ```

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use vayumq_client::SecurityArgs;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct File {
    #[serde(default)]
    pub kafka: Kafka,
    #[serde(rename = "connector", default)]
    pub connectors: Vec<Connector>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kafka {
    /// host:port[,host:port...] (default localhost:9092)
    pub bootstrap: Option<String>,
    #[serde(default)]
    pub tls: bool,
    pub ca: Option<String>,
    pub cert: Option<String>,
    pub key: Option<String>,
    pub sasl_mechanism: Option<String>,
    pub username: Option<String>,
    /// Accept output topics whose `flush.messages` was set above 1 (acks before fsync).
    #[serde(default)]
    pub allow_ack_before_fsync: bool,
    /// From --password / VAYU_PASSWORD only.
    #[serde(skip)]
    pub password: Option<String>,
}

impl Kafka {
    /// Flags and environment variables (`a`) win over the file. The SASL password only comes
    /// from VAYU_PASSWORD or --password, never from the file.
    pub fn merge(&mut self, bootstrap: Option<String>, a: &SecurityArgs) {
        self.bootstrap = bootstrap.or(self.bootstrap.take());
        self.password = a.password.clone();
        self.tls |= a.tls;
        for (mine, flag) in [
            (&mut self.ca, &a.ca),
            (&mut self.cert, &a.cert),
            (&mut self.key, &a.key),
            (&mut self.sasl_mechanism, &a.sasl_mechanism),
            (&mut self.username, &a.username),
        ] {
            if flag.is_some() {
                *mine = flag.clone();
            }
        }
    }

    pub fn security(&self) -> Result<vayumq_client::Security> {
        vayumq_client::security_from(&SecurityArgs {
            tls: self.tls,
            ca: self.ca.clone(),
            cert: self.cert.clone(),
            key: self.key.clone(),
            sasl_mechanism: self.sasl_mechanism.clone(),
            username: self.username.clone(),
            password: self.password.clone(),
        })
    }

    pub fn bootstrap(&self) -> &str {
        self.bootstrap.as_deref().unwrap_or("localhost:9092")
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotMode {
    /// Copy the current rows first (op "r"), then stream changes (Debezium snapshot.mode=initial)
    #[default]
    Initial,
    /// Only stream changes made after the connector was created (Debezium no_data)
    Never,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Connector {
    pub name: String,
    /// postgres://user@host:port/db, never with a password.
    pub url: String,
    /// schema.table (`orders` means `public.orders`)
    pub tables: Vec<String>,
    /// Default: the connector name.
    #[serde(default)]
    pub topic_prefix: String,
    #[serde(default)]
    pub snapshot: SnapshotMode,
    /// Environment variable holding the Postgres password (default PGPASSWORD).
    pub password_env: Option<String>,
    /// File holding the Postgres password (trailing newline ignored).
    pub password_file: Option<String>,
}

impl Connector {
    /// The password, read when connecting; never logged.
    pub fn password(&self) -> Result<Option<String>> {
        if let Some(f) = &self.password_file {
            let s = std::fs::read_to_string(f).with_context(|| format!("read password file {f}"))?;
            return Ok(Some(s.trim_end_matches(['\n', '\r']).to_string()));
        }
        let var = self.password_env.as_deref().unwrap_or("PGPASSWORD");
        match std::env::var(var) {
            Ok(p) => Ok(Some(p)),
            Err(_) if self.password_env.is_some() => bail!("environment variable {var} (password_env) is not set"),
            Err(_) => Ok(None),
        }
    }
}

pub fn valid_name(n: &str) -> bool {
    !n.is_empty() && n.len() <= 50 && n.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

/// Err if the URL holds a password (it belongs in password_env or password_file).
pub fn check_url(url: &str) -> Result<()> {
    let rest = url.split_once("://").map(|(_, r)| r).context("URL must look like postgres://user@host:5432/db")?;
    let auth = rest.split(['/', '?']).next().unwrap_or_default();
    if let Some((userinfo, _)) = auth.rsplit_once('@')
        && userinfo.contains(':')
    {
        bail!(
            "don't put the password in the URL: give it with password_env = \"VAR\" (an environment variable) or password_file = \"PATH\"; without either PGPASSWORD is used"
        );
    }
    if !(url.starts_with("postgres://") || url.starts_with("postgresql://")) {
        bail!("unsupported database URL scheme (expected postgres:// or postgresql://)");
    }
    Ok(())
}

/// Parses and checks the file; fills in defaults (topic prefix, `public.` schema).
pub fn parse(text: &str) -> Result<File> {
    let mut f: File = toml::from_str(text)?;
    if f.connectors.is_empty() {
        bail!("no [[connector]] in the config");
    }
    let mut names = std::collections::HashSet::new();
    for c in &mut f.connectors {
        if !valid_name(&c.name) {
            bail!("connector name {:?}: use lowercase letters, digits and _ (at most 50)", c.name);
        }
        if !names.insert(c.name.clone()) {
            bail!("connector {} appears twice", c.name);
        }
        check_url(&c.url).with_context(|| format!("connector {}", c.name))?;
        c.tables = c
            .tables
            .iter()
            .map(|t| t.trim())
            .filter(|t| !t.is_empty())
            .map(|t| if t.contains('.') { t.to_string() } else { format!("public.{t}") })
            .collect();
        if c.tables.is_empty() {
            bail!("connector {}: tables is empty", c.name);
        }
        if c.topic_prefix.is_empty() {
            c.topic_prefix = c.name.clone();
        }
        if c.password_env.is_some() && c.password_file.is_some() {
            bail!("connector {}: give password_env or password_file, not both", c.name);
        }
    }
    Ok(f)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_urls() {
        assert!(valid_name("shop_1") && !valid_name("Shop") && !valid_name("a-b") && !valid_name(""));
        assert!(valid_name(&"a".repeat(50)) && !valid_name(&"a".repeat(51)));
        assert!(check_url("postgres://cdc@db:5432/app").is_ok());
        assert!(check_url("postgresql://cdc@db/app").is_ok());
        assert!(check_url("postgres://cdc:secret@db/app").is_err());
        assert!(check_url("postgres://db/app?x=a:b@c").is_ok());
        assert!(check_url("mysql://u@db/app").is_err());
    }

    #[test]
    fn file_defaults_and_errors() {
        let f = parse(
            r#"
            [kafka]
            bootstrap = "b:9092"
            [[connector]]
            name = "shop"
            url = "postgres://cdc@db/app"
            tables = ["orders", " s.t ", ""]
            "#,
        )
        .unwrap();
        let c = &f.connectors[0];
        assert_eq!(c.tables, ["public.orders", "s.t"]);
        assert_eq!((c.topic_prefix.as_str(), c.snapshot), ("shop", SnapshotMode::Initial));
        assert_eq!(f.kafka.bootstrap(), "b:9092");
        let one = r#"[[connector]]
            name = "a"
            url = "postgres://u@h/d"
            tables = ["t"]
            snapshot = "never"
            "#;
        assert_eq!(parse(one).unwrap().connectors[0].snapshot, SnapshotMode::Never);
        assert!(parse(&format!("{one}{one}")).unwrap_err().to_string().contains("twice"));
        assert!(parse("").is_err());
        assert!(parse(&one.replace("tables = [\"t\"]", "tables = []")).is_err());
        assert!(parse(&one.replace("snapshot", "snapshoot")).is_err()); // unknown key
        assert!(parse(&one.replace("u@h", "u:p@h")).is_err());
    }

    #[test]
    fn flags_override_the_file() {
        let mut k = Kafka { bootstrap: Some("file:1".into()), ca: Some("file.pem".into()), ..Kafka::default() };
        let a = SecurityArgs { ca: Some("flag.pem".into()), username: Some("u".into()), ..SecurityArgs::default() };
        k.merge(None, &a);
        assert_eq!((k.bootstrap(), k.ca.as_deref(), k.username.as_deref()), ("file:1", Some("flag.pem"), Some("u")));
        k.merge(Some("flag:2".into()), &SecurityArgs::default());
        assert_eq!((k.bootstrap(), k.ca.as_deref()), ("flag:2", Some("flag.pem")));
    }
}
