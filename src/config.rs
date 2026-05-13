use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub grpc: GrpcCfg,
    pub rpc: RpcCfg,
    #[serde(default)]
    pub tracker: TrackerCfg,
    #[serde(default)]
    pub display: DisplayCfg,
    #[serde(default)]
    pub logging: LoggingCfg,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrpcCfg {
    pub endpoint: String,
    #[serde(default)]
    pub x_token: Option<String>,
    #[serde(default = "default_commitment")]
    pub commitment: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcCfg {
    pub endpoint: String,
    #[serde(default = "default_rpc_timeout_ms")]
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackerCfg {
    #[serde(default = "default_lru_capacity")]
    pub lru_capacity: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisplayCfg {
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
    #[serde(default = "default_refresh_ms")]
    pub refresh_ms: u64,
    #[serde(default = "default_flash_ms")]
    pub flash_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingCfg {
    #[serde(default = "default_log_file")]
    pub file: String,
    #[serde(default = "default_log_level")]
    pub level: String,
}

impl Default for TrackerCfg {
    fn default() -> Self {
        Self { lru_capacity: default_lru_capacity() }
    }
}

impl Default for DisplayCfg {
    fn default() -> Self {
        Self {
            max_rows: default_max_rows(),
            refresh_ms: default_refresh_ms(),
            flash_ms: default_flash_ms(),
        }
    }
}

impl Default for LoggingCfg {
    fn default() -> Self {
        Self { file: default_log_file(), level: default_log_level() }
    }
}

fn default_commitment() -> String { "processed".into() }
fn default_rpc_timeout_ms() -> u64 { 8000 }
fn default_lru_capacity() -> usize { 200 }
fn default_max_rows() -> usize { 40 }
fn default_refresh_ms() -> u64 { 250 }
fn default_flash_ms() -> u64 { 300 }
fn default_log_file() -> String { "tracker.log".into() }
fn default_log_level() -> String { "info".into() }

pub fn load(path: &Path) -> Result<Config> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("read config {}", path.display()))?;
    let cfg: Config = toml::from_str(&raw)
        .with_context(|| format!("parse config {}", path.display()))?;
    validate(&cfg)?;
    Ok(cfg)
}

fn validate(cfg: &Config) -> Result<()> {
    if cfg.grpc.endpoint.trim().is_empty() {
        bail!("[grpc] endpoint must not be empty");
    }
    if cfg.rpc.endpoint.trim().is_empty() {
        bail!("[rpc] endpoint must not be empty");
    }
    if cfg.display.max_rows == 0 {
        bail!("[display] max_rows must be >= 1");
    }
    if cfg.tracker.lru_capacity < cfg.display.max_rows {
        bail!(
            "[tracker] lru_capacity ({}) must be >= [display] max_rows ({})",
            cfg.tracker.lru_capacity, cfg.display.max_rows
        );
    }
    match cfg.grpc.commitment.as_str() {
        "processed" | "confirmed" | "finalized" => {}
        other => bail!("[grpc] commitment must be processed|confirmed|finalized, got {other:?}"),
    }
    Ok(())
}
