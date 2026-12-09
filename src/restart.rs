//! The consumer restart signal, sent by the `kafka:restart-consumers` command.
//!
//! Consumers check the signal every second, and stop once it changes. A signal is sent either
//! to every consumer, or to the consumers with a given name. The PHP package stores the signal
//! in the Laravel cache, and so does [`CacheRestartSignalStore`](crate::CacheRestartSignalStore)
//! inside a Laravel application.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;

use async_trait::async_trait;
use sha1::{Digest, Sha1};

use crate::error::Result;

/// The cache key used by the PHP package.
pub const RESTART_CACHE_KEY: &str = "laravel-kafka:consumer:restart";

/// The key of the restart signal of every consumer, or of the consumers with the given name,
/// like the PHP package: `laravel-kafka:consumer:restart:{sha1 of the name}`.
pub fn restart_cache_key(consumer: Option<&str>) -> String {
    match consumer {
        None => RESTART_CACHE_KEY.to_owned(),
        Some(name) => format!("{RESTART_CACHE_KEY}:{}", sha1_hex(name)),
    }
}

fn sha1_hex(value: &str) -> String {
    Sha1::digest(value.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Stores the time of the last restart signal, sent to every consumer or to the consumers
/// with a given name.
#[async_trait]
pub trait RestartSignalStore: Send + Sync + 'static {
    /// The time of the last restart signal sent to every consumer (`None`), or to the consumers
    /// with the given name, or 0 when no signal was sent.
    async fn last_restart(&self, consumer: Option<&str>) -> Result<i64>;

    /// Store the time of a restart signal, for every consumer (`None`) or for the consumers with
    /// the given name.
    async fn signal_restart(&self, consumer: Option<&str>, time: i64) -> Result<()>;

    /// Check that a signal stored here reaches consumers running in other processes. An error
    /// means no consumer would ever see it, and a warning that only consumers in this process
    /// would, so `kafka:restart-consumers` fails or warns instead of reporting a signal nobody
    /// receives.
    fn reaches_other_processes(&self) -> Result<Option<String>> {
        Ok(None)
    }

    /// The time of the last restart signal a consumer with the given name receives: the latest
    /// of the signal sent to every consumer and the one sent to its name.
    async fn last_restart_of(&self, consumer: &str) -> Result<i64> {
        let all = self.last_restart(None).await?;
        let named = self.last_restart(Some(consumer)).await?;

        Ok(all.max(named))
    }
}

/// Stores the restart signal in a file. This is the default store outside a Laravel
/// application; inside one, it is [`CacheRestartSignalStore`](crate::CacheRestartSignalStore).
#[derive(Clone, Debug)]
pub struct FileRestartSignalStore {
    path: PathBuf,
}

impl FileRestartSignalStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// The file of the signal sent to every consumer, or to the consumers with the given name,
    /// next to it.
    fn path_of(&self, consumer: Option<&str>) -> PathBuf {
        match consumer {
            None => self.path.clone(),
            Some(name) => {
                let mut file = self.path.file_name().unwrap_or_default().to_os_string();
                file.push(format!("-{}", sha1_hex(name)));
                self.path.with_file_name(file)
            }
        }
    }
}

#[async_trait]
impl RestartSignalStore for FileRestartSignalStore {
    async fn last_restart(&self, consumer: Option<&str>) -> Result<i64> {
        match tokio::fs::read_to_string(self.path_of(consumer)).await {
            Ok(contents) => Ok(contents.trim().parse().unwrap_or(0)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(error) => Err(error.into()),
        }
    }

    async fn signal_restart(&self, consumer: Option<&str>, time: i64) -> Result<()> {
        if let Some(parent) = self.path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            tokio::fs::create_dir_all(parent).await?;
        }

        tokio::fs::write(self.path_of(consumer), time.to_string()).await?;

        Ok(())
    }
}

/// Stores the restart signal in memory. Only consumers in the same process receive it.
#[derive(Debug, Default)]
pub struct MemoryRestartSignalStore {
    restarts: Mutex<HashMap<String, i64>>,
}

#[async_trait]
impl RestartSignalStore for MemoryRestartSignalStore {
    async fn last_restart(&self, consumer: Option<&str>) -> Result<i64> {
        let restarts = self.restarts.lock().unwrap_or_else(std::sync::PoisonError::into_inner);

        Ok(restarts.get(&restart_cache_key(consumer)).copied().unwrap_or(0))
    }

    async fn signal_restart(&self, consumer: Option<&str>, time: i64) -> Result<()> {
        self.restarts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(restart_cache_key(consumer), time);
        Ok(())
    }

    fn reaches_other_processes(&self) -> Result<Option<String>> {
        Ok(Some(
            "The restart signal is kept in memory, so it only reaches consumers in this process.".to_owned(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_restart_keys_use_the_sha1_of_the_name_like_the_php_package() {
        assert_eq!(restart_cache_key(None), "laravel-kafka:consumer:restart");
        assert_eq!(
            restart_cache_key(Some("orders")),
            "laravel-kafka:consumer:restart:9658403816409e66eba2175f8eff8b53a9681573"
        );
    }

    #[tokio::test]
    async fn the_file_store_persists_the_signal() {
        let path = std::env::temp_dir()
            .join(format!("laravel-kafka-restart-{}", uuid::Uuid::new_v4()))
            .join("signal");
        let store = FileRestartSignalStore::new(&path);

        assert_eq!(store.last_restart(None).await.unwrap(), 0);

        store.signal_restart(None, 1234).await.unwrap();
        store.signal_restart(Some("orders"), 2000).await.unwrap();

        assert_eq!(store.last_restart(None).await.unwrap(), 1234);
        assert_eq!(store.last_restart(Some("orders")).await.unwrap(), 2000);
        assert_eq!(store.last_restart_of("orders").await.unwrap(), 2000);
        assert_eq!(store.last_restart_of("payments").await.unwrap(), 1234);

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
