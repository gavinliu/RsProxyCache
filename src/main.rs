use std::{path::PathBuf, sync::Arc};

use anyhow::{Context, Result, bail, ensure};
use rs_proxy_cache::{cache, origin, playback};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    let level = setting("RPC_LOG_LEVEL", "info")
        .parse::<tracing::level_filters::LevelFilter>()
        .context("invalid RPC_LOG_LEVEL")?;
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(level)
        .with_target(false)
        .init();
    let mut args = std::env::args().skip(1);
    let command = args.next();
    if command
        .as_deref()
        .is_some_and(|command| !matches!(command, "serve" | "clear" | "clear-all"))
    {
        bail!("usage: rs-proxy-cache [serve | clear SOURCE_URL | clear-all]");
    }
    let dir = PathBuf::from(setting("RPC_CACHE_DIR", "./cache"));
    let scope = setting("RPC_CACHE_SCOPE", "");
    if command.as_deref() == Some("clear-all") {
        ensure!(args.next().is_none(), "unexpected argument");
        return cache::Cache::clear_all(&dir, &scope);
    }
    if command.as_deref() == Some("clear") {
        let source = args
            .next()
            .context("clear requires a complete source URL")?;
        ensure!(args.next().is_none(), "unexpected argument");
        let cache = cache::Cache::open(dir, u64::MAX, &scope)?;
        cache.clear(&cache::key(&source));
        return Ok(());
    }
    ensure!(args.next().is_none(), "unexpected argument");
    let capacity = setting("RPC_CACHE_BYTES", "10737418240")
        .parse::<u64>()
        .context("invalid RPC_CACHE_BYTES")?;

    let hosts = origin::Origin::parse_hosts(&setting("RPC_ORIGIN_HOSTS", ""))
        .context("invalid RPC_ORIGIN_HOSTS")?;
    ensure!(
        !hosts.is_empty(),
        "RPC_ORIGIN_HOSTS must contain at least one host"
    );
    let allow_private = setting("RPC_ALLOW_PRIVATE_ORIGINS", "false")
        .parse::<bool>()
        .context("invalid RPC_ALLOW_PRIVATE_ORIGINS")?;
    // Standalone entries carry no instance signature: allowing every host
    // AND private addresses would turn a limited private authorization into
    // an open proxy for every network destination. Private origins keep
    // exact or wildcard rules.
    ensure!(
        !(hosts.is_any() && allow_private),
        "RPC_ORIGIN_HOSTS=* cannot be combined with RPC_ALLOW_PRIVATE_ORIGINS=true; \
         keep exact or wildcard host rules for private origins"
    );
    let header_config = setting("RPC_ORIGIN_HEADERS", "");
    let bindings = if header_config.trim().is_empty() {
        Vec::new()
    } else {
        origin::Origin::parse_headers(&header_config).context("invalid RPC_ORIGIN_HEADERS")?
    };
    ensure!(
        bindings.is_empty() || !scope.is_empty(),
        "RPC_CACHE_SCOPE is required when RPC_ORIGIN_HEADERS is configured"
    );
    let redirect_assets_config = setting("RPC_REDIRECT_ASSET_RULES", "");
    let redirect_assets = if redirect_assets_config.trim().is_empty() {
        Vec::new()
    } else {
        origin::Origin::parse_redirect_asset_rules(&redirect_assets_config)
            .context("invalid RPC_REDIRECT_ASSET_RULES")?
    };
    let origin_header_origins = bindings.len();
    let origin_hosts = hosts.len();
    let origin = origin::Origin::new(hosts, allow_private)?
        .with_headers(bindings)
        .with_redirect_asset_rules(redirect_assets);

    let parallelism = setting("RPC_DOWNLOAD_PARALLELISM", "2")
        .parse()
        .context("invalid RPC_DOWNLOAD_PARALLELISM")?;
    let queue_capacity = setting("RPC_DOWNLOAD_QUEUE_CAPACITY", "16")
        .parse()
        .context("invalid RPC_DOWNLOAD_QUEUE_CAPACITY")?;
    let cache_dir = dir.clone();
    let playback = Arc::new(
        playback::Playback::new(cache::Cache::open(dir, capacity, &scope)?, origin)
            .with_download_limits(parallelism, queue_capacity)?,
    );
    let listener = TcpListener::bind(setting("RPC_LISTEN", "127.0.0.1:8080")).await?;
    tracing::info!(listen = %listener.local_addr()?, cache_dir = %cache_dir.display(), capacity_bytes = capacity, origin_hosts, origin_header_origins, allow_private, "listening on configured address");
    Ok(rs_proxy_cache::serve(listener, playback).await?)
}

fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}
