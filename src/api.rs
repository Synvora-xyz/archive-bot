//! The Synvora REST API, as far as the archive needs it.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use futures_util::StreamExt;
use reqwest::{RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::config::Config;

/// Synvora sends ids as strings; accept numbers too.
pub fn id<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<String, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Text(String),
        Number(u64),
    }
    Ok(match Raw::deserialize(deserializer)? {
        Raw::Text(text) => text,
        Raw::Number(number) => number.to_string(),
    })
}

#[derive(Debug, Clone, Deserialize)]
pub struct Me {
    #[serde(deserialize_with = "id")]
    pub id: String,
    #[serde(default)]
    pub username: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Server {
    #[serde(deserialize_with = "id")]
    pub id: String,
    #[serde(default)]
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Channel {
    #[serde(deserialize_with = "id")]
    pub id: String,
    #[serde(rename = "type", default)]
    pub kind: i64,
}

/// Voice channels and categories hold no files.
pub fn holds_files(channel: &Channel) -> bool {
    !matches!(channel.kind, 2 | 4)
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Attachment {
    #[serde(deserialize_with = "id")]
    pub id: String,
    #[serde(deserialize_with = "id")]
    pub message_id: String,
    #[serde(default)]
    pub filename: String,
    #[serde(default)]
    pub content_type: Option<String>,
    #[serde(default)]
    pub size: i64,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub e2ee_encrypted: bool,
    #[serde(default)]
    pub expired: bool,
}

#[derive(Debug, Deserialize)]
pub struct AttachmentEntry {
    #[serde(flatten)]
    pub attachment: Attachment,
    #[serde(deserialize_with = "id")]
    pub channel_id: String,
}

#[derive(Debug, Deserialize)]
pub struct AttachmentPage {
    pub items: Vec<AttachmentEntry>,
    pub next_before: Option<String>,
}

/// Someone asked for an expired file (event `ARCHIVE_RESTORE_REQUEST`).
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct RestoreRequest {
    #[serde(deserialize_with = "id")]
    pub attachment_id: String,
    pub size: i64,
    pub sha256: String,
}

#[derive(Debug, Deserialize)]
struct RestoreRequests {
    requests: Vec<RestoreRequest>,
}

#[derive(Debug, Serialize)]
struct Copy<'a> {
    attachment_id: &'a str,
    sha256: &'a str,
}

#[derive(Debug, Deserialize)]
pub struct Rejected {
    #[serde(deserialize_with = "id")]
    pub attachment_id: String,
    pub reason: String,
}

#[derive(Debug, Deserialize)]
pub struct Registered {
    pub accepted: Vec<String>,
    pub rejected: Vec<Rejected>,
}

/// What came of a download.
#[derive(Debug, PartialEq)]
pub enum Fetched {
    Saved {
        len: u64,
        sha256: String,
    },
    /// The server copy already expired.
    Gone,
    /// No access (any more), or the file was deleted.
    Unavailable,
}

/// What came of sending a file back.
#[derive(Debug, PartialEq)]
pub enum SentBack {
    Restored,
    /// Someone else sent it back, or it never left.
    AlreadyThere,
    /// Nobody is waiting for it any more.
    NotAsked,
    /// The server says this copy is not the original.
    Mismatch,
}

/// How long one file may take, either way.
const TRANSFER_LIMIT: Duration = Duration::from_secs(60 * 30);

#[derive(Clone)]
pub struct Api {
    http: reqwest::Client,
    config: Arc<Config>,
}

impl Api {
    pub fn new(config: Arc<Config>) -> Result<Self> {
        let http = reqwest::Client::builder()
            .user_agent(concat!("synvora-archive-bot/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(15))
            .build()?;
        Ok(Self { http, config })
    }

    fn url(&self, path: &str) -> reqwest::Url {
        self.config
            .api
            .join(path.trim_start_matches('/'))
            .expect("API paths are valid")
    }

    fn auth(&self, request: RequestBuilder) -> RequestBuilder {
        request.bearer_auth(&self.config.token)
    }

    /// Send, waiting and retrying on rate limits and server hiccups.
    async fn send(&self, build: impl Fn() -> RequestBuilder) -> Result<Response> {
        self.send_within(Duration::from_secs(60), build).await
    }

    /// [`Self::send`] with its own time limit, which covers reading the
    /// answer's body too.
    async fn send_within(
        &self,
        limit: Duration,
        build: impl Fn() -> RequestBuilder,
    ) -> Result<Response> {
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let result = build().timeout(limit).send().await;
            let retry_in = match &result {
                Ok(response) if response.status() == StatusCode::TOO_MANY_REQUESTS => {
                    Some(retry_after(response).unwrap_or(Duration::from_secs(5)))
                }
                Ok(response) if response.status().is_server_error() => {
                    Some(Duration::from_secs(2u64.pow(attempt.min(5))))
                }
                Err(_) => Some(Duration::from_secs(2u64.pow(attempt.min(5)))),
                Ok(_) => None,
            };
            match retry_in {
                Some(wait) if attempt < 5 => tokio::time::sleep(wait).await,
                _ => return Ok(result?),
            }
        }
    }

    async fn json<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let url = self.url(path);
        let response = self.send(|| self.auth(self.http.get(url.clone()))).await?;
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED {
            bail!("the bot token was refused (revoked or wrong instance?)");
        }
        if !status.is_success() {
            bail!("GET {path} answered {status}");
        }
        Ok(response.json::<T>().await?)
    }

    pub async fn me(&self) -> Result<Me> {
        self.json("users/@me").await
    }

    pub async fn servers(&self) -> Result<Vec<Server>> {
        self.json("users/@me/servers").await
    }

    pub async fn channels(&self, server_id: &str) -> Result<Vec<Channel>> {
        self.json(&format!("servers/{server_id}/channels")).await
    }

    /// One page of a channel's files, newest first. None: the bot may not
    /// read this channel's history.
    pub async fn attachments(
        &self,
        channel_id: &str,
        before: Option<&str>,
    ) -> Result<Option<AttachmentPage>> {
        let mut url = self.url(&format!("channels/{channel_id}/attachments"));
        url.query_pairs_mut().append_pair("limit", "100");
        if let Some(before) = before {
            url.query_pairs_mut().append_pair("before", before);
        }
        let response = self.send(|| self.auth(self.http.get(url.clone()))).await?;
        match response.status() {
            status if status.is_success() => Ok(Some(response.json().await?)),
            StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => Ok(None),
            status => bail!("listing files of channel {channel_id} answered {status}"),
        }
    }

    /// Download a file to `to`, hashing it on the way.
    pub async fn download(&self, raw_url: &str, to: &Path, max_len: u64) -> Result<Fetched> {
        let Some(url) = self.config.file_url(raw_url) else {
            bail!("file URL is not on this Synvora instance: {raw_url}");
        };
        let response = self
            .send_within(TRANSFER_LIMIT, || self.auth(self.http.get(url.clone())))
            .await?;
        match response.status() {
            StatusCode::GONE => return Ok(Fetched::Gone),
            StatusCode::NOT_FOUND | StatusCode::FORBIDDEN => return Ok(Fetched::Unavailable),
            status if !status.is_success() => bail!("download answered {status}"),
            _ => {}
        }
        let mut file = tokio::fs::File::create(to)
            .await
            .with_context(|| format!("cannot write {}", to.display()))?;
        let mut hasher = Sha256::new();
        let mut len = 0u64;
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk?;
            len += chunk.len() as u64;
            if len > max_len {
                bail!("the file is bigger than announced");
            }
            hasher.update(&chunk);
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        file.sync_all().await?;
        Ok(Fetched::Saved {
            len,
            sha256: hex::encode(hasher.finalize()),
        })
    }

    /// Tell Synvora which files we hold.
    pub async fn register(&self, copies: &[(String, String)]) -> Result<Registered> {
        let body = serde_json::json!({
            "copies": copies
                .iter()
                .map(|(id, sha256)| Copy { attachment_id: id, sha256 })
                .collect::<Vec<_>>(),
        });
        let url = self.url("archive/copies");
        let response = self
            .send(|| self.auth(self.http.post(url.clone())).json(&body))
            .await?;
        let status = response.status();
        if status == StatusCode::FORBIDDEN {
            bail!("Synvora refused the archive: is this token a bot's?");
        }
        if !status.is_success() {
            bail!("registering files answered {status}");
        }
        Ok(response.json().await?)
    }

    /// Tell Synvora we no longer hold these files.
    pub async fn unregister(&self, ids: &[String]) -> Result<()> {
        for chunk in ids.chunks(1000) {
            let body = serde_json::json!({ "attachment_ids": chunk });
            let url = self.url("archive/copies/remove");
            let response = self
                .send(|| self.auth(self.http.post(url.clone())).json(&body))
                .await?;
            if !response.status().is_success() {
                bail!("unregistering files answered {}", response.status());
            }
        }
        Ok(())
    }

    /// Requests waiting for files we hold.
    pub async fn requests(&self) -> Result<Vec<RestoreRequest>> {
        Ok(self
            .json::<RestoreRequests>("archive/requests")
            .await?
            .requests)
    }

    /// Send a file back to Synvora.
    pub async fn send_back(&self, attachment_id: &str, path: &Path, len: u64) -> Result<SentBack> {
        let url = self.url(&format!("archive/attachments/{attachment_id}/content"));
        // Not retried by `send`: a body stream can be read once. The caller
        // tries again on the next request or poll.
        let file = tokio::fs::File::open(path).await?;
        let body = reqwest::Body::wrap_stream(tokio_util::io::ReaderStream::new(file));
        let response = self
            .auth(self.http.put(url))
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .header(reqwest::header::CONTENT_LENGTH, len)
            .timeout(TRANSFER_LIMIT)
            .body(body)
            .send()
            .await?;
        let status = response.status();
        match status {
            // Nobody waiting, or we no longer count as holding it (a scan
            // registers it again).
            StatusCode::CONFLICT | StatusCode::NOT_FOUND | StatusCode::FORBIDDEN => {
                return Ok(SentBack::NotAsked)
            }
            StatusCode::UNPROCESSABLE_ENTITY => return Ok(SentBack::Mismatch),
            _ => {}
        }
        if !status.is_success() {
            bail!("sending file {attachment_id} back answered {status}");
        }
        let body: serde_json::Value = response.json().await.unwrap_or_default();
        Ok(match body.get("status").and_then(|s| s.as_str()) {
            Some("restored") => SentBack::Restored,
            _ => SentBack::AlreadyThere,
        })
    }
}

fn retry_after(response: &Response) -> Option<Duration> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(|secs| Duration::from_secs(secs.clamp(1, 300)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_gallery_page() {
        let page: AttachmentPage = serde_json::from_str(
            r#"{
                "items": [{
                    "id": "11", "message_id": "10", "filename": "a.png",
                    "content_type": "image/png", "size": 5,
                    "url": "/api/v1/cdn/files/attachments/x.png",
                    "e2ee_encrypted": false, "expired": false, "archived": true,
                    "channel_id": "7", "author_id": "3",
                    "message_created_at": "2026-11-10T10:00:00Z"
                }],
                "next_before": null
            }"#,
        )
        .unwrap();
        assert_eq!(page.items[0].attachment.id, "11");
        assert_eq!(page.items[0].channel_id, "7");
        assert!(page.next_before.is_none());
    }

    #[test]
    fn reads_ids_as_numbers_or_strings() {
        let server: Server = serde_json::from_str(r#"{"id": 42, "name": "x"}"#).unwrap();
        assert_eq!(server.id, "42");
        let request: RestoreRequest = serde_json::from_str(
            r#"{"attachment_id":"9","message_id":"8","channel_id":"7","server_id":"6","size":3,"sha256":"ab"}"#,
        )
        .unwrap();
        assert_eq!(request.attachment_id, "9");
    }
}
