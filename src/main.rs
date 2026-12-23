// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! `vayu-connect`: Postgres changes into Kafka-compatible topics, exactly once.
//! Design: docs/DESIGN.md.

mod config;
mod convert;
mod kafka;
mod offset;
mod pg;
mod pgoutput;
mod postgres;

use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};

use postgres::{PgSource, Standby};

#[derive(Parser)]
#[command(name = "vayu-connect", version, about = "Postgres changes into Kafka-compatible topics, exactly once")]
struct Cli {
    /// Config file (TOML)
    #[arg(short, long, global = true, env = "VAYU_CONNECT_CONFIG", default_value = "vayu-connect.toml")]
    config: String,
    /// Kafka cluster, host:port[,host:port...] (overrides [kafka] bootstrap)
    #[arg(short, long, global = true, visible_alias = "bootstrap-server", env = "VAYU_BOOTSTRAP")]
    bootstrap: Option<String>,
    #[command(flatten)]
    security: vayumq_client::SecurityArgs,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run every connector of the config (several processes may run the same config: one runs each connector)
    Run,
    /// Stop using a connector: drop its replication slot and publication and forget its offset (topics are kept)
    Remove { name: String },
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let cli = Cli::parse();
    let text = std::fs::read_to_string(&cli.config).with_context(|| format!("read config {}", cli.config))?;
    let mut file = config::parse(&text).with_context(|| format!("config {}", cli.config))?;
    file.kafka.merge(cli.bootstrap, &cli.security);
    file.kafka.security()?; // check the flags before starting
    let rt = tokio::runtime::Runtime::new()?;
    match cli.cmd {
        Cmd::Run => rt.block_on(run(file)),
        Cmd::Remove { name } => {
            let Some(c) = file.connectors.into_iter().find(|c| c.name == name) else {
                bail!("no connector {name} in {}", cli.config)
            };
            rt.block_on(remove(&file.kafka, c))
        }
    }
}

async fn run(file: config::File) -> Result<()> {
    let mut tasks = tokio::task::JoinSet::new();
    for c in file.connectors {
        tasks.spawn(supervise(file.kafka.clone(), c));
    }
    tokio::select! {
        _ = tasks.join_next() => bail!("a connector task ended"),
        r = tokio::signal::ctrl_c() => r.context("waiting for Ctrl-C"),
    }
}

/// Runs one connector forever: crash-only, every error restarts it from its committed offset.
async fn supervise(k: config::Kafka, c: config::Connector) {
    let mut backoff = 1;
    let mut standby = false;
    loop {
        let started = Instant::now();
        let err = match PgSource::new(c.clone()) {
            Ok(src) => src.run(&k).await.err().unwrap_or_else(|| anyhow::anyhow!("source stopped")),
            Err(e) => e,
        };
        if err.downcast_ref::<Standby>().is_some() {
            if !standby {
                tracing::info!("{}: standing by: {err}", c.name);
            }
            standby = true;
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        standby = false;
        if started.elapsed() > Duration::from_secs(60) {
            backoff = 1; // it ran fine for a while: this is a new failure, retry fast
        }
        tracing::error!("{}: {err:#}; retrying in {backoff}s", c.name);
        tokio::time::sleep(Duration::from_secs(backoff)).await;
        backoff = (backoff * 2).min(30);
    }
}

async fn remove(k: &config::Kafka, c: config::Connector) -> Result<()> {
    let src = PgSource::new(c.clone())?;
    let mut kafka = kafka::Kafka::open(k, &offset::transactional_id(&c.name)).await?;
    let Some(st) = kafka.read_offset(&c.name).await? else {
        bail!("connector {} has no offset: nothing to remove", c.name)
    };
    src.remove(&st).await.map_err(|e| match e.downcast_ref::<Standby>() {
        Some(_) => anyhow::anyhow!("connector {} is running: stop every vayu-connect that runs it first", c.name),
        None => e,
    })?;
    kafka.commit(vec![], &c.name, None).await?;
    println!("removed {}: dropped slot and publication, forgot its offset (topics are kept)", c.name);
    Ok(())
}
