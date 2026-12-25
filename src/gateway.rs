//! The realtime connection: new files as they are sent, deletions, and
//! requests for expired files. Reconnects on its own.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as Frame;

use crate::api::{Attachment, RestoreRequest};
use crate::config::Config;

const OP_DISPATCH: u64 = 0;
const OP_HEARTBEAT: u64 = 1;
const OP_IDENTIFY: u64 = 2;
const OP_RECONNECT: u64 = 6;
const OP_INVALID_SESSION: u64 = 8;
const OP_HELLO: u64 = 9;
const OP_SUBSCRIBE: u64 = 12;

/// What the archive cares about.
#[derive(Debug, PartialEq)]
pub enum Event {
    /// Connected: the servers and channel ids the bot can see.
    Ready(Vec<(String, Vec<String>)>),
    /// A message with files was sent (or got its files later).
    Files {
        channel_id: String,
        attachments: Vec<Attachment>,
    },
    /// Messages deleted: their files go too.
    Deleted(Vec<String>),
    /// Someone asked for an expired file.
    Restore(RestoreRequest),
    /// Servers or channels changed: list them again.
    Changed,
}

/// What the archive asks of the connection.
#[derive(Debug)]
pub enum Command {
    Subscribe(Vec<String>),
}

pub fn parse_dispatch(kind: &str, data: &Value) -> Option<Event> {
    let text = |value: &Value| match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    };
    match kind {
        "READY" => {
            let servers = data
                .get("servers")?
                .as_array()?
                .iter()
                .filter_map(|server| {
                    let id = text(server.get("id")?)?;
                    let channels = server
                        .get("channels")
                        .and_then(Value::as_array)
                        .map(|list| list.iter().filter_map(text).collect())
                        .unwrap_or_default();
                    Some((id, channels))
                })
                .collect();
            Some(Event::Ready(servers))
        }
        "MESSAGE_CREATE" | "MESSAGE_UPDATE" => {
            let channel_id = text(data.get("channel_id")?)?;
            let attachments: Vec<Attachment> = data
                .get("attachments")
                .and_then(|list| serde_json::from_value(list.clone()).ok())
                .unwrap_or_default();
            if attachments.is_empty() {
                return None;
            }
            Some(Event::Files {
                channel_id,
                attachments,
            })
        }
        "MESSAGE_DELETE" => Some(Event::Deleted(vec![text(data.get("id")?)?])),
        "MESSAGE_DELETE_BULK" => Some(Event::Deleted(
            data.get("ids")?
                .as_array()?
                .iter()
                .filter_map(text)
                .collect(),
        )),
        "ARCHIVE_RESTORE_REQUEST" => serde_json::from_value(data.clone())
            .ok()
            .map(Event::Restore),
        "USER_SERVER_ADD"
        | "USER_SERVER_REMOVE"
        | "CHANNEL_CREATE"
        | "CHANNEL_UPDATE"
        | "CHANNEL_DELETE"
        | "SERVER_ROLE_UPDATE"
        | "SERVER_MEMBER_UPDATE" => Some(Event::Changed),
        _ => None,
    }
}

/// Keep a connection open for as long as the bot runs.
pub async fn run(
    config: Arc<Config>,
    events: mpsc::UnboundedSender<Event>,
    mut commands: mpsc::UnboundedReceiver<Command>,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let started = std::time::Instant::now();
        match session(&config, &events, &mut commands).await {
            Ok(()) => tracing::info!("Gateway asked to reconnect"),
            Err(error) => tracing::warn!(%error, "Gateway connection lost"),
        }
        if started.elapsed() > Duration::from_secs(120) {
            backoff = Duration::from_secs(1);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

async fn session(
    config: &Config,
    events: &mpsc::UnboundedSender<Event>,
    commands: &mut mpsc::UnboundedReceiver<Command>,
) -> Result<()> {
    let (socket, _) = tokio_tungstenite::connect_async(config.ws.as_str())
        .await
        .with_context(|| format!("cannot connect to {}", config.ws))?;
    let (mut sink, mut stream) = socket.split();

    // HELLO first, with the heartbeat interval.
    let interval = loop {
        let frame = tokio::time::timeout(Duration::from_secs(20), stream.next())
            .await
            .context("no HELLO from the gateway")?
            .context("gateway closed")??;
        if let Frame::Text(text) = frame {
            let value: Value = serde_json::from_str(&text)?;
            if value.get("op").and_then(Value::as_u64) == Some(OP_HELLO) {
                let ms = value
                    .pointer("/d/heartbeat_interval")
                    .and_then(Value::as_u64)
                    .unwrap_or(30_000);
                break Duration::from_millis(ms.clamp(5_000, 120_000));
            }
        }
    };
    let identify = json!({
        "op": OP_IDENTIFY,
        "d": {
            "token": config.token,
            "properties": { "os": std::env::consts::OS, "browser": "synvora-archive-bot", "device": "server" },
        },
    });
    sink.send(Frame::Text(identify.to_string())).await?;

    let mut heartbeat = tokio::time::interval(interval);
    heartbeat.tick().await;
    // The gateway answers every heartbeat. A connection that died without a
    // word (a router restarted, the machine slept) only shows as silence.
    let mut last_frame = tokio::time::Instant::now();
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                if last_frame.elapsed() > interval * 2 + Duration::from_secs(5) {
                    bail!("the gateway stopped answering");
                }
                sink.send(Frame::Text(json!({ "op": OP_HEARTBEAT }).to_string())).await?;
            }
            command = commands.recv() => {
                match command {
                    Some(Command::Subscribe(channels)) => {
                        for chunk in channels.chunks(200) {
                            let frame = json!({ "op": OP_SUBSCRIBE, "d": { "channels": chunk } });
                            sink.send(Frame::Text(frame.to_string())).await?;
                        }
                    }
                    None => return Ok(()),
                }
            }
            frame = stream.next() => {
                let frame = match frame {
                    Some(frame) => frame?,
                    None => bail!("gateway closed the connection"),
                };
                last_frame = tokio::time::Instant::now();
                let text = match frame {
                    Frame::Text(text) => text,
                    Frame::Ping(payload) => {
                        sink.send(Frame::Pong(payload)).await?;
                        continue;
                    }
                    Frame::Close(reason) => bail!("gateway closed the connection: {reason:?}"),
                    _ => continue,
                };
                let Ok(value) = serde_json::from_str::<Value>(&text) else { continue };
                match value.get("op").and_then(Value::as_u64) {
                    Some(OP_DISPATCH) => {
                        let kind = value.get("t").and_then(Value::as_str).unwrap_or_default();
                        let data = value.get("d").cloned().unwrap_or(Value::Null);
                        if let Some(event) = parse_dispatch(kind, &data) {
                            if events.send(event).is_err() {
                                return Ok(());
                            }
                        }
                    }
                    Some(OP_RECONNECT) => return Ok(()),
                    Some(OP_INVALID_SESSION) => {
                        bail!("the gateway refused the bot token (revoked? wrong SYNVORA_URL?)")
                    }
                    _ => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_ready_and_files() {
        let ready = parse_dispatch(
            "READY",
            &json!({ "servers": [{ "id": "1", "name": "x", "channels": ["2", "3"] }] }),
        );
        assert_eq!(
            ready,
            Some(Event::Ready(vec![(
                "1".into(),
                vec!["2".into(), "3".into()]
            )]))
        );

        let files = parse_dispatch(
            "MESSAGE_CREATE",
            &json!({
                "id": "10", "channel_id": "2",
                "attachments": [{ "id": "11", "message_id": "10", "filename": "a.png",
                                  "size": 5, "url": "/api/v1/cdn/files/attachments/a.png" }]
            }),
        );
        match files {
            Some(Event::Files {
                channel_id,
                attachments,
            }) => {
                assert_eq!(channel_id, "2");
                assert_eq!(attachments[0].id, "11");
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(
            parse_dispatch(
                "MESSAGE_CREATE",
                &json!({ "id": "10", "channel_id": "2", "attachments": [] })
            ),
            None
        );
    }

    #[test]
    fn reads_deletions_and_requests() {
        assert_eq!(
            parse_dispatch("MESSAGE_DELETE", &json!({ "id": "10", "channel_id": "2" })),
            Some(Event::Deleted(vec!["10".into()]))
        );
        assert_eq!(
            parse_dispatch(
                "MESSAGE_DELETE_BULK",
                &json!({ "ids": ["10", "12"], "channel_id": "2" })
            ),
            Some(Event::Deleted(vec!["10".into(), "12".into()]))
        );
        let request = parse_dispatch(
            "ARCHIVE_RESTORE_REQUEST",
            &json!({ "attachment_id": "11", "message_id": "10", "channel_id": "2",
                     "server_id": "1", "size": 5, "sha256": "ab" }),
        );
        assert!(matches!(request, Some(Event::Restore(r)) if r.attachment_id == "11"));
        assert_eq!(parse_dispatch("TYPING_START", &json!({})), None);
    }
}
