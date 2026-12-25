//! Settings, all from environment variables (see `.env.example`).

use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use url::Url;

#[derive(Debug, Clone)]
pub struct Config {
    /// `Bot.…`, from Settings → Developers in Synvora.
    pub token: String,
    /// Origin of the Synvora instance, e.g. `https://synvora.xyz`.
    pub origin: Url,
    /// REST base: `{origin}/api/v1`.
    pub api: Url,
    /// Realtime gateway: `wss://{host}/ws/v1`.
    pub ws: Url,
    /// Where files are kept.
    pub dir: PathBuf,
    /// Stop keeping the oldest files above this size (None: no limit).
    pub max_bytes: Option<u64>,
    /// Skip files bigger than this (None: no limit).
    pub max_file_bytes: Option<u64>,
    /// Only these servers (empty: every server the bot is in).
    pub servers: HashSet<String>,
    /// How often every channel is listed again, to catch missed files.
    pub scan_every: Duration,
    /// Files downloaded or sent back at once.
    pub parallel: usize,
}

fn env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn env_number(name: &str, default: u64) -> Result<u64> {
    match env(name) {
        Some(value) => value
            .parse::<u64>()
            .with_context(|| format!("{name} must be a whole number")),
        None => Ok(default),
    }
}

const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u64 = 1024 * 1024;

impl Config {
    pub fn from_env() -> Result<Self> {
        let token = env("SYNVORA_BOT_TOKEN").context("SYNVORA_BOT_TOKEN is not set")?;
        if !token.starts_with("Bot.") {
            bail!("SYNVORA_BOT_TOKEN must start with \"Bot.\" (Settings → Developers → Issue New Token)");
        }
        let origin =
            parse_origin(&env("SYNVORA_URL").unwrap_or_else(|| "https://synvora.xyz".into()))?;
        let api = origin.join("api/v1/")?;
        let ws = match env("SYNVORA_WS_URL") {
            Some(value) => Url::parse(&value).context("SYNVORA_WS_URL is not a URL")?,
            None => default_ws(&origin)?,
        };
        let max_gb = env_number("ARCHIVE_MAX_GB", 0)?;
        let max_file_mb = env_number("ARCHIVE_MAX_FILE_MB", 0)?;
        let servers = env("ARCHIVE_SERVERS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
            .collect();
        Ok(Self {
            token,
            origin,
            api,
            ws,
            dir: PathBuf::from(env("ARCHIVE_DIR").unwrap_or_else(|| "./archive".into())),
            max_bytes: (max_gb > 0).then(|| max_gb.saturating_mul(GIB)),
            max_file_bytes: (max_file_mb > 0).then(|| max_file_mb.saturating_mul(MIB)),
            servers,
            scan_every: Duration::from_secs(env_number("ARCHIVE_SCAN_MINUTES", 360)?.max(10) * 60),
            parallel: env_number("ARCHIVE_PARALLEL", 4)?.clamp(1, 16) as usize,
        })
    }

    /// Whether `server_id` is archived.
    pub fn wants_server(&self, server_id: &str) -> bool {
        self.servers.is_empty() || self.servers.contains(server_id)
    }

    /// Whether the token leaves this machine without TLS.
    pub fn sends_token_in_clear(&self) -> bool {
        let plain = self.origin.scheme() == "http" || self.ws.scheme() == "ws";
        plain
            && !matches!(
                self.origin.host_str(),
                Some("localhost" | "127.0.0.1" | "[::1]")
            )
    }

    /// The absolute address of a file URL from the API, only when it is on
    /// this Synvora instance: the token is never sent anywhere else.
    pub fn file_url(&self, raw: &str) -> Option<Url> {
        let url = self.origin.join(raw).ok()?;
        (url.origin() == self.origin.origin()).then_some(url)
    }
}

fn parse_origin(raw: &str) -> Result<Url> {
    let mut url = Url::parse(raw).with_context(|| format!("SYNVORA_URL is not a URL: {raw}"))?;
    if !matches!(url.scheme(), "https" | "http") {
        bail!("SYNVORA_URL must start with https://");
    }
    url.set_path("/");
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
}

fn default_ws(origin: &Url) -> Result<Url> {
    let scheme = if origin.scheme() == "http" {
        "ws"
    } else {
        "wss"
    };
    let host = origin.host_str().context("SYNVORA_URL has no host")?;
    let port = origin
        .port()
        .map(|port| format!(":{port}"))
        .unwrap_or_default();
    Ok(Url::parse(&format!("{scheme}://{host}{port}/ws/v1"))?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(origin: &str) -> Config {
        let origin = parse_origin(origin).unwrap();
        Config {
            token: "Bot.x".into(),
            api: origin.join("api/v1/").unwrap(),
            ws: default_ws(&origin).unwrap(),
            origin,
            dir: PathBuf::from("/tmp/x"),
            max_bytes: None,
            max_file_bytes: None,
            servers: HashSet::new(),
            scan_every: Duration::from_secs(600),
            parallel: 1,
        }
    }

    #[test]
    fn urls_come_from_the_origin() {
        let config = config("https://synvora.xyz/some/path?x=1");
        assert_eq!(config.api.as_str(), "https://synvora.xyz/api/v1/");
        assert_eq!(config.ws.as_str(), "wss://synvora.xyz/ws/v1");
        let local = self::config("http://localhost:3000");
        assert_eq!(local.ws.as_str(), "ws://localhost:3000/ws/v1");
    }

    #[test]
    fn the_token_only_goes_to_the_instance() {
        let config = config("https://synvora.xyz");
        assert_eq!(
            config
                .file_url("/api/v1/cdn/files/attachments/a.bin")
                .unwrap()
                .as_str(),
            "https://synvora.xyz/api/v1/cdn/files/attachments/a.bin"
        );
        assert!(config.file_url("https://evil.example/a.bin").is_none());
        assert!(config.file_url("//evil.example/a.bin").is_none());
        assert!(config.file_url("http://synvora.xyz/a.bin").is_none());
    }

    #[test]
    fn notices_a_token_sent_in_clear() {
        assert!(config("http://chat.example").sends_token_in_clear());
        assert!(!config("https://chat.example").sends_token_in_clear());
        assert!(!config("http://localhost:3000").sends_token_in_clear());
        assert!(!config("http://[::1]:3000").sends_token_in_clear());
    }

    #[test]
    fn server_filter() {
        let mut config = config("https://synvora.xyz");
        assert!(config.wants_server("1"));
        config.servers.insert("2".into());
        assert!(!config.wants_server("1"));
        assert!(config.wants_server("2"));
    }
}
