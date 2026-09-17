// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Publish an app into a disposable hostname-routing development store.
//! This harness uses celld dev's internal local backend, not fleet credentials.
//! Usage: publish_hostname_demo STORE.sqlite3 WRANGLER_CONFIG [HOSTNAME...]
//! Only pass public configs; this never loads .dev.vars or credential files.

use anyhow::{ensure, Context};
use celld::{deploy, dev, wake_format};
use std::path::Path;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let database = args.next().context("expected development store path")?;
    let config = args.next().context("expected public Wrangler config")?;
    let hosts = args
        .map(|host| celld::ingress::normalize_host(&host))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let path = Path::new(&database);
    ensure!(
        path.extension().is_some_and(|ext| ext == "sqlite3"),
        "use a .sqlite3 development store"
    );
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let options = deploy::options_from_arguments([config])?.context("missing config")?;
    let built = deploy::build(&options)?;
    let bucket = dev::open_local_bucket(path)?;
    wake_format::ensure_ready(&bucket).await?;
    deploy::write_routed(&bucket, &built, false, &hosts).await?;
    println!("{} {}", built.script_name, built.version);
    Ok(())
}
