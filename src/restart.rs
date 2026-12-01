//! The consumer restart signal, sent by the `kafka:restart-consumers` command.
//!
//! Consumers check the signal every second, and stop once it changes. The PHP package stores
//! the signal in the Laravel cache. Implement [`RestartSignalStore`] to store it in the cache
//! of your framework, so every server running consumers receives it.

use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};

use async_trait::async_trait;

use crate::error::Result;

/// The cache key used by the PHP package.
pub const RESTART_CACHE_KEY: &str = "laravel-kafka:consumer:restart";

/// Stores the time of the last restart signal.
#[async_trait]
pub trait RestartSignalStore: Send + Sync + 'static {
    /// The time of the last restart signal, or 0 when no signal was sent.
    async fn last_restart(&self) -> Result<i64>;

    /// Store the time of a restart signal.
    async fn signal_restart(&self, time: i64) -> Result<()>;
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
}

#[async_trait]
impl RestartSignalStore for FileRestartSignalStore {
    async fn last_restart(&self) -> Result<i64> {
        match tokio::fs::read_to_string(&self.path).await {
            Ok(contents) => Ok(contents.trim().parse().unwrap_or(0)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(error) => Err(error.into()),
        }
    }

    async fn signal_restart(&self, time: i64) -> Result<()> {
        if let Some(parent) = self.path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            tokio::fs::create_dir_all(parent).await?;
        }

        tokio::fs::write(&self.path, time.to_string()).await?;

        Ok(())
    }
}

/// Stores the restart signal in memory. Only consumers in the same process receive it.
#[derive(Debug, Default)]
pub struct MemoryRestartSignalStore {
    last_restart: AtomicI64,
}

#[async_trait]
impl RestartSignalStore for MemoryRestartSignalStore {
    async fn last_restart(&self) -> Result<i64> {
        Ok(self.last_restart.load(Ordering::SeqCst))
    }

    async fn signal_restart(&self, time: i64) -> Result<()> {
        self.last_restart.store(time, Ordering::SeqCst);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_file_store_persists_the_signal() {
        let path = std::env::temp_dir()
            .join(format!("laravel-kafka-restart-{}", uuid::Uuid::new_v4()))
            .join("signal");
        let store = FileRestartSignalStore::new(&path);

        assert_eq!(store.last_restart().await.unwrap(), 0);

        store.signal_restart(1234).await.unwrap();

        assert_eq!(store.last_restart().await.unwrap(), 1234);

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
