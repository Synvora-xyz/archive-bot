//! What the archive does: save every file of the server's channels, keep
//! Synvora told which ones it holds, and send one back when asked.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use futures_util::StreamExt;
use tokio::sync::{mpsc, Notify, Semaphore};

use crate::api::{self, Api, Attachment, Fetched, Registered, RestoreRequest, SentBack};
use crate::config::Config;
use crate::gateway::{Command, Event};
use crate::store::{now_secs, valid_id, Meta, Store};

pub struct Archiver {
    config: Arc<Config>,
    api: Api,
    store: Arc<Store>,
    commands: mpsc::UnboundedSender<Command>,
    /// Channel id → server id, for the servers archived.
    channels: Mutex<HashMap<String, String>>,
    /// Files being downloaded or sent back right now.
    busy: Mutex<HashSet<String>>,
    transfers: Semaphore,
    /// Wakes the scan loop early (connected again, channels changed).
    pub rescan: Notify,
    /// The first READY comes with the start-up scan already running.
    connected_before: AtomicBool,
}

/// Removes an id from `busy` when the work ends, however it ends.
struct Busy<'a> {
    set: &'a Mutex<HashSet<String>>,
    key: String,
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        if let Ok(mut set) = self.set.lock() {
            set.remove(&self.key);
        }
    }
}

impl Archiver {
    pub fn new(
        config: Arc<Config>,
        api: Api,
        store: Arc<Store>,
        commands: mpsc::UnboundedSender<Command>,
    ) -> Self {
        let parallel = config.parallel;
        Self {
            config,
            api,
            store,
            commands,
            channels: Mutex::new(HashMap::new()),
            busy: Mutex::new(HashSet::new()),
            transfers: Semaphore::new(parallel),
            rescan: Notify::new(),
            connected_before: AtomicBool::new(false),
        }
    }

    fn claim(&self, key: String) -> Option<Busy<'_>> {
        let mut set = self.busy.lock().unwrap_or_else(|e| e.into_inner());
        set.insert(key.clone()).then(|| Busy {
            set: &self.busy,
            key,
        })
    }

    /// Whether files of this channel are archived. Before the first scan,
    /// with no server filter, every channel is.
    fn wants_channel(&self, channel_id: &str) -> bool {
        let channels = self.channels.lock().unwrap_or_else(|e| e.into_inner());
        match channels.get(channel_id) {
            Some(server_id) => self.config.wants_server(server_id),
            None => self.config.servers.is_empty(),
        }
    }

    pub async fn handle(self: &Arc<Self>, event: Event) {
        match event {
            Event::Ready(servers) => {
                let mut subscribe = Vec::new();
                {
                    let mut channels = self.channels.lock().unwrap_or_else(|e| e.into_inner());
                    for (server_id, ids) in servers {
                        if !self.config.wants_server(&server_id) {
                            continue;
                        }
                        for id in ids {
                            channels.insert(id.clone(), server_id.clone());
                            subscribe.push(id);
                        }
                    }
                }
                tracing::info!(channels = subscribe.len(), "Connected to the gateway");
                let _ = self.commands.send(Command::Subscribe(subscribe));
                // Files sent while disconnected.
                if self.connected_before.swap(true, Ordering::SeqCst) {
                    self.rescan.notify_one();
                }
            }
            Event::Changed => self.rescan.notify_one(),
            Event::Files {
                channel_id,
                attachments,
            } => {
                if !self.wants_channel(&channel_id) {
                    return;
                }
                for attachment in attachments {
                    let this = self.clone();
                    let channel_id = channel_id.clone();
                    tokio::spawn(async move { this.archive(&channel_id, &attachment).await });
                }
            }
            Event::Deleted(message_ids) => {
                let mut removed = Vec::new();
                for message_id in message_ids {
                    removed.extend(self.store.remove_message(&message_id));
                }
                if !removed.is_empty() {
                    tracing::info!(
                        files = removed.len(),
                        "Deleted the files of deleted messages"
                    );
                    if let Err(error) = self.api.unregister(&removed).await {
                        tracing::warn!(%error, "Could not tell Synvora about deleted files");
                    }
                }
            }
            Event::Restore(request) => {
                let this = self.clone();
                tokio::spawn(async move { this.restore(request).await });
            }
        }
    }

    /// Save one file, if it is not saved yet and still on the server.
    async fn archive(&self, channel_id: &str, attachment: &Attachment) {
        let id = attachment.id.clone();
        if attachment.expired || !valid_id(&id) || self.store.contains(&id) {
            return;
        }
        let Some(url) = attachment.url.as_deref() else {
            return;
        };
        let size = attachment.size.max(0) as u64;
        if let Some(max) = self.config.max_file_bytes {
            if size > max {
                tracing::debug!(attachment = %id, size, "Skipping a file over ARCHIVE_MAX_FILE_MB");
                return;
            }
        }
        let Some(_busy) = self.claim(format!("a{id}")) else {
            return;
        };
        let Ok(_permit) = self.transfers.acquire().await else {
            return;
        };
        if self.store.contains(&id) {
            return;
        }
        let tmp = self.store.tmp_path(&id);
        let max_len = if size > 0 { size } else { u64::MAX };
        let fetched = self.api.download(url, &tmp, max_len).await;
        let (len, sha256) = match fetched {
            Ok(Fetched::Saved { len, sha256 }) if size == 0 || len == size => (len, sha256),
            Ok(Fetched::Saved { len, .. }) => {
                tracing::warn!(attachment = %id, len, size, "Downloaded size does not match; skipped");
                let _ = tokio::fs::remove_file(&tmp).await;
                return;
            }
            Ok(Fetched::Gone) | Ok(Fetched::Unavailable) => {
                let _ = tokio::fs::remove_file(&tmp).await;
                return;
            }
            Err(error) => {
                tracing::warn!(attachment = %id, %error, "Download failed; the next scan tries again");
                let _ = tokio::fs::remove_file(&tmp).await;
                return;
            }
        };
        let meta = Meta {
            attachment_id: id.clone(),
            message_id: attachment.message_id.clone(),
            channel_id: channel_id.to_string(),
            filename: attachment.filename.clone(),
            content_type: attachment.content_type.clone(),
            size: len,
            sha256: sha256.clone(),
            encrypted: attachment.e2ee_encrypted,
            archived_at: now_secs(),
        };
        if let Err(error) = self.store.commit(meta, &tmp) {
            tracing::warn!(attachment = %id, %error, "Could not save a file");
            let _ = tokio::fs::remove_file(&tmp).await;
            return;
        }
        tracing::debug!(attachment = %id, len, "Saved");
        match self.api.register(&[(id.clone(), sha256)]).await {
            Ok(result) => self.apply(result),
            Err(error) => {
                tracing::warn!(attachment = %id, %error, "Could not register a file; retrying later")
            }
        }
        self.enforce_limit().await;
    }

    /// Act on Synvora's answer to a registration.
    fn apply(&self, result: Registered) {
        self.store.set_registered(&result.accepted, true);
        for rejected in result.rejected {
            match rejected.reason.as_str() {
                // Not the original, deleted, or never verifiable: useless here.
                "hash_mismatch" | "not_found" | "not_in_server" | "unverifiable" => {
                    tracing::info!(attachment = %rejected.attachment_id, reason = %rejected.reason, "Dropping a file Synvora will not take back");
                    self.store.remove(&rejected.attachment_id);
                }
                // The bot lost access: keep it, try again after the next scan.
                "no_access" => self
                    .store
                    .set_registered(std::slice::from_ref(&rejected.attachment_id), true),
                // `retry_later` and anything new: next round.
                _ => {}
            }
        }
    }

    /// Tell Synvora about every file it does not know we hold.
    pub async fn register_pending(&self) {
        loop {
            let batch = self.store.unregistered(100);
            if batch.is_empty() {
                return;
            }
            match self.api.register(&batch).await {
                Ok(result) => {
                    let progress = result.accepted.len()
                        + result
                            .rejected
                            .iter()
                            .filter(|r| r.reason != "retry_later")
                            .count();
                    self.apply(result);
                    if progress == 0 {
                        return;
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "Could not register files; retrying later");
                    return;
                }
            }
        }
    }

    /// Send a file back to Synvora for someone who asked.
    async fn restore(&self, request: RestoreRequest) {
        let id = request.attachment_id.clone();
        let Some(meta) = self.store.get(&id) else {
            // Not ours (any more): stop being asked.
            let _ = self.api.unregister(std::slice::from_ref(&id)).await;
            return;
        };
        let Some(_busy) = self.claim(format!("r{id}")) else {
            return;
        };
        let Ok(_permit) = self.transfers.acquire().await else {
            return;
        };
        if !meta.sha256.eq_ignore_ascii_case(&request.sha256) || meta.size as i64 != request.size {
            // Another file than the one we saved. Ours may be fine: stop being
            // asked, and leave it to the next registration.
            tracing::warn!(attachment = %id, "Asked for a file that is not the saved one");
            let _ = self.api.unregister(std::slice::from_ref(&id)).await;
            return;
        }
        match self.store.verify(&id).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(attachment = %id, "The saved copy is damaged; dropping it");
                self.store.remove(&id);
                let _ = self.api.unregister(std::slice::from_ref(&id)).await;
                return;
            }
            // A disk that does not answer now says nothing about the copy.
            Err(error) => {
                tracing::warn!(attachment = %id, %error, "Could not read a saved file; retrying on the next poll");
                return;
            }
        }
        match self
            .api
            .send_back(&id, &self.store.data_path(&id), meta.size)
            .await
        {
            Ok(SentBack::Restored) => {
                tracing::info!(attachment = %id, file = %meta.filename, "Sent a file back")
            }
            Ok(SentBack::AlreadyThere) | Ok(SentBack::NotAsked) => {}
            Ok(SentBack::Mismatch) => {
                tracing::warn!(attachment = %id, "Synvora says this copy is not the original; dropping it");
                self.store.remove(&id);
            }
            Err(error) => {
                tracing::warn!(attachment = %id, %error, "Could not send a file back; retrying on the next poll")
            }
        }
    }

    /// Requests missed while disconnected.
    pub async fn poll_requests(self: &Arc<Self>) {
        match self.api.requests().await {
            Ok(requests) => {
                for request in requests {
                    let this = self.clone();
                    tokio::spawn(async move { this.restore(request).await });
                }
            }
            Err(error) => tracing::debug!(%error, "Could not poll restore requests"),
        }
    }

    /// Delete the oldest files above ARCHIVE_MAX_GB.
    async fn enforce_limit(&self) {
        let Some(max) = self.config.max_bytes else {
            return;
        };
        let drop = self.store.over_limit(max);
        if drop.is_empty() {
            return;
        }
        for id in &drop {
            self.store.remove(id);
        }
        tracing::info!(files = drop.len(), "Archive full: deleted the oldest files");
        if let Err(error) = self.api.unregister(&drop).await {
            tracing::warn!(%error, "Could not tell Synvora about deleted files");
        }
    }

    /// List every channel of the archived servers, save what is missing and
    /// register everything again.
    pub async fn scan(self: &Arc<Self>) -> Result<()> {
        let servers = self.api.servers().await?;
        let mut channel_map = HashMap::new();
        let mut missing: Vec<(String, Attachment)> = Vec::new();
        let mut seen = 0usize;
        for server in servers {
            if !self.config.wants_server(&server.id) {
                continue;
            }
            tracing::debug!(server = %server.id, name = %server.name, "Scanning");
            let channels = match self.api.channels(&server.id).await {
                Ok(channels) => channels,
                Err(error) => {
                    tracing::warn!(server = %server.id, %error, "Could not list channels");
                    continue;
                }
            };
            for channel in channels.iter().filter(|c| api::holds_files(c)) {
                channel_map.insert(channel.id.clone(), server.id.clone());
                let mut before: Option<String> = None;
                loop {
                    let page = match self.api.attachments(&channel.id, before.as_deref()).await {
                        Ok(Some(page)) => page,
                        // No history access: nothing to keep here.
                        Ok(None) => break,
                        Err(error) => {
                            tracing::warn!(channel = %channel.id, %error, "Could not list files");
                            break;
                        }
                    };
                    for entry in page.items {
                        seen += 1;
                        let attachment = entry.attachment;
                        if !attachment.expired && !self.store.contains(&attachment.id) {
                            missing.push((entry.channel_id, attachment));
                        }
                    }
                    match page.next_before {
                        Some(next) => before = Some(next),
                        None => break,
                    }
                }
            }
        }
        let subscribe: Vec<String> = channel_map.keys().cloned().collect();
        *self.channels.lock().unwrap_or_else(|e| e.into_inner()) = channel_map;
        let _ = self.commands.send(Command::Subscribe(subscribe));

        let to_save = missing.len();
        futures_util::stream::iter(missing)
            .for_each_concurrent(
                self.config.parallel,
                |(channel_id, attachment)| async move {
                    self.archive(&channel_id, &attachment).await;
                },
            )
            .await;
        self.store.forget_registrations();
        self.register_pending().await;
        self.enforce_limit().await;
        // Requests made while we were away, for files just registered again.
        self.poll_requests().await;
        tracing::info!(
            files_on_server = seen,
            downloaded = to_save,
            archived = self.store.len(),
            gb = format!("{:.2}", self.store.total_bytes() as f64 / 1e9),
            "Scan finished"
        );
        Ok(())
    }
}
