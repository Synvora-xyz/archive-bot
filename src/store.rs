//! The files on disk.
//!
//! ```text
//! files/<last two digits>/<attachment id>        the bytes, exactly as Synvora stored them
//! files/<last two digits>/<attachment id>.json   what they are (Meta)
//! tmp/                                           downloads in progress
//! ```
//!
//! Files of encrypted channels are kept encrypted: the key is in the message,
//! which the bot cannot read.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Meta {
    pub attachment_id: String,
    pub message_id: String,
    pub channel_id: String,
    pub filename: String,
    pub content_type: Option<String>,
    pub size: u64,
    pub sha256: String,
    pub encrypted: bool,
    /// Seconds since 1970 when it was saved.
    pub archived_at: u64,
}

struct Entry {
    meta: Meta,
    /// Synvora knows we hold it (since this start).
    registered: bool,
}

pub struct Store {
    dir: PathBuf,
    entries: Mutex<HashMap<String, Entry>>,
}

/// Attachment ids are numbers; anything else never reaches a path.
pub fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 20 && id.bytes().all(|b| b.is_ascii_digit())
}

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

impl Store {
    /// Open (or create) the archive and load what it holds. Entries that are
    /// incomplete (no data, unreadable description, another size) are dropped;
    /// one that cannot be read right now is left out and stays on disk.
    pub fn open(dir: &Path) -> Result<Self> {
        let files = dir.join("files");
        let tmp = dir.join("tmp");
        std::fs::create_dir_all(&files)
            .with_context(|| format!("cannot create {}", files.display()))?;
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp)?;

        let mut entries = HashMap::new();
        for bucket in std::fs::read_dir(&files)? {
            let bucket = bucket?.path();
            if !bucket.is_dir() {
                continue;
            }
            for item in std::fs::read_dir(&bucket)? {
                let path = item?.path();
                if path.extension().and_then(|e| e.to_str()) != Some("json") {
                    continue;
                }
                let data = path.with_extension("");
                let meta =
                    std::fs::read(&path).map(|bytes| serde_json::from_slice::<Meta>(&bytes).ok());
                let size = match std::fs::metadata(&data) {
                    Ok(found) => Ok(Some(found.len())),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(error) => Err(error),
                };
                let (meta, size) = match (meta, size) {
                    (Ok(meta), Ok(size)) => (meta, size),
                    (Err(error), _) | (_, Err(error)) => {
                        tracing::warn!(path = %path.display(), %error, "Could not read an archive entry; leaving it on disk");
                        continue;
                    }
                };
                match meta {
                    Some(meta) if valid_id(&meta.attachment_id) && size == Some(meta.size) => {
                        entries.insert(
                            meta.attachment_id.clone(),
                            Entry {
                                meta,
                                registered: false,
                            },
                        );
                    }
                    _ => {
                        tracing::warn!(path = %path.display(), "Dropping an incomplete archive entry");
                        let _ = std::fs::remove_file(&path);
                        let _ = std::fs::remove_file(&data);
                    }
                }
            }
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            entries: Mutex::new(entries),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Entry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn data_path(&self, id: &str) -> PathBuf {
        let bucket = &id[id.len().saturating_sub(2)..];
        self.dir.join("files").join(bucket).join(id)
    }

    pub fn tmp_path(&self, id: &str) -> PathBuf {
        self.dir.join("tmp").join(format!("{id}.part"))
    }

    pub fn contains(&self, id: &str) -> bool {
        self.lock().contains_key(id)
    }

    pub fn get(&self, id: &str) -> Option<Meta> {
        self.lock().get(id).map(|entry| entry.meta.clone())
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn total_bytes(&self) -> u64 {
        self.lock().values().map(|entry| entry.meta.size).sum()
    }

    /// Move a finished download into the archive.
    pub fn commit(&self, meta: Meta, downloaded: &Path) -> Result<()> {
        if !valid_id(&meta.attachment_id) {
            bail!("invalid attachment id");
        }
        let data = self.data_path(&meta.attachment_id);
        if let Some(parent) = data.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::rename(downloaded, &data)?;
        let json = data.with_extension("json");
        let part = data.with_extension("json.part");
        std::fs::write(&part, serde_json::to_vec_pretty(&meta)?)?;
        std::fs::rename(&part, &json)?;
        self.lock().insert(
            meta.attachment_id.clone(),
            Entry {
                meta,
                registered: false,
            },
        );
        Ok(())
    }

    /// Forget a file and delete it. Returns whether it was there.
    pub fn remove(&self, id: &str) -> bool {
        if !valid_id(id) {
            return false;
        }
        let existed = self.lock().remove(id).is_some();
        let data = self.data_path(id);
        let _ = std::fs::remove_file(data.with_extension("json"));
        let _ = std::fs::remove_file(&data);
        existed
    }

    /// Delete the files of a deleted message. Returns their ids.
    pub fn remove_message(&self, message_id: &str) -> Vec<String> {
        let ids: Vec<String> = self
            .lock()
            .values()
            .filter(|entry| entry.meta.message_id == message_id)
            .map(|entry| entry.meta.attachment_id.clone())
            .collect();
        for id in &ids {
            self.remove(id);
        }
        ids
    }

    /// Files Synvora does not know we hold yet: (id, sha256).
    pub fn unregistered(&self, limit: usize) -> Vec<(String, String)> {
        let mut list: Vec<(String, String)> = self
            .lock()
            .values()
            .filter(|entry| !entry.registered)
            .map(|entry| (entry.meta.attachment_id.clone(), entry.meta.sha256.clone()))
            .collect();
        list.sort();
        list.truncate(limit);
        list
    }

    pub fn set_registered(&self, ids: &[String], registered: bool) {
        let mut entries = self.lock();
        for id in ids {
            if let Some(entry) = entries.get_mut(id) {
                entry.registered = registered;
            }
        }
    }

    /// Register everything again (a bot removed and added back, a server
    /// restored from backup…).
    pub fn forget_registrations(&self) {
        for entry in self.lock().values_mut() {
            entry.registered = false;
        }
    }

    /// The oldest files to delete so the archive fits in `max_bytes`.
    pub fn over_limit(&self, max_bytes: u64) -> Vec<String> {
        let entries = self.lock();
        let mut total: u64 = entries.values().map(|entry| entry.meta.size).sum();
        if total <= max_bytes {
            return Vec::new();
        }
        let mut by_age: Vec<&Meta> = entries.values().map(|entry| &entry.meta).collect();
        by_age.sort_by(|a, b| {
            a.archived_at
                .cmp(&b.archived_at)
                .then_with(|| a.attachment_id.cmp(&b.attachment_id))
        });
        let mut drop = Vec::new();
        for meta in by_age {
            if total <= max_bytes {
                break;
            }
            total -= meta.size;
            drop.push(meta.attachment_id.clone());
        }
        drop
    }

    /// Whether the file on disk still hashes to what was saved.
    pub async fn verify(&self, id: &str) -> Result<bool> {
        let Some(meta) = self.get(id) else {
            return Ok(false);
        };
        let mut file = tokio::fs::File::open(self.data_path(id)).await?;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0u8; 256 * 1024];
        let mut len = 0u64;
        loop {
            let read = file.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            len += read as u64;
            hasher.update(&buffer[..read]);
        }
        Ok(len == meta.size && hex::encode(hasher.finalize()) == meta.sha256)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "synvora-archive-test-{name}-{}-{}",
            std::process::id(),
            now_secs()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn put(store: &Store, id: &str, message: &str, bytes: &[u8], at: u64) -> Meta {
        let tmp = store.tmp_path(id);
        std::fs::write(&tmp, bytes).unwrap();
        let meta = Meta {
            attachment_id: id.into(),
            message_id: message.into(),
            channel_id: "7".into(),
            filename: "a.png".into(),
            content_type: Some("image/png".into()),
            size: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            encrypted: false,
            archived_at: at,
        };
        store.commit(meta.clone(), &tmp).unwrap();
        meta
    }

    #[tokio::test]
    async fn keeps_files_across_restarts() {
        let dir = temp_dir("restart");
        let store = Store::open(&dir).unwrap();
        let meta = put(&store, "123", "9", b"hello", 1);
        assert!(store.verify("123").await.unwrap());
        drop(store);

        let store = Store::open(&dir).unwrap();
        assert_eq!(store.get("123"), Some(meta));
        assert_eq!(store.unregistered(10).len(), 1);
        store.set_registered(&["123".into()], true);
        assert!(store.unregistered(10).is_empty());
        store.forget_registrations();
        assert_eq!(store.unregistered(10).len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn drops_damaged_files() {
        let dir = temp_dir("damaged");
        let store = Store::open(&dir).unwrap();
        put(&store, "5", "9", b"hello", 1);
        put(&store, "6", "9", b"world", 1);
        std::fs::write(store.data_path("5"), b"hel").unwrap();
        std::fs::write(store.data_path("6"), b"WORLD").unwrap();
        drop(store);

        let store = Store::open(&dir).unwrap();
        assert!(!store.contains("5"), "a short file is dropped on start");
        assert!(store.contains("6"));
        assert!(
            !store.verify("6").await.unwrap(),
            "changed bytes do not verify"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn keeps_what_it_cannot_read_now() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_dir("unreadable");
        let store = Store::open(&dir).unwrap();
        put(&store, "5", "9", b"hello", 1);
        put(&store, "6", "9", b"world", 1);
        let (data, json) = (
            store.data_path("5"),
            store.data_path("5").with_extension("json"),
        );
        let orphan = store.data_path("6").with_extension("json");
        std::fs::remove_file(store.data_path("6")).unwrap();
        std::fs::set_permissions(&json, std::fs::Permissions::from_mode(0o000)).unwrap();
        drop(store);

        let store = Store::open(&dir).unwrap();
        assert!(data.exists() && json.exists(), "not deleted");
        assert!(!store.contains("6") && !orphan.exists(), "no data: dropped");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn deletes_with_the_message_and_oldest_first() {
        let dir = temp_dir("limits");
        let store = Store::open(&dir).unwrap();
        put(&store, "1", "100", &[0; 10], 3);
        put(&store, "2", "100", &[0; 10], 1);
        put(&store, "3", "200", &[0; 10], 2);
        assert_eq!(store.total_bytes(), 30);
        assert_eq!(store.over_limit(30), Vec::<String>::new());
        assert_eq!(store.over_limit(15), vec!["2".to_string(), "3".to_string()]);

        let mut gone = store.remove_message("100");
        gone.sort();
        assert_eq!(gone, vec!["1".to_string(), "2".to_string()]);
        assert!(!store.data_path("1").exists());
        assert_eq!(store.len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ids_never_escape_the_folder() {
        assert!(valid_id("1234567890"));
        assert!(!valid_id("../etc"));
        assert!(!valid_id(""));
        assert!(!valid_id("12a"));
    }
}
