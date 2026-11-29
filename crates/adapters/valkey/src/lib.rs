//! Live state in Valkey: the tables being played.

use anyhow::Context;
use redis::{AsyncCommands, Client, aio::ConnectionManager};
use tables::TableId;
use thiserror::Error;
use url::Url;

/// A connection to Valkey, shared by every call and reconnecting on its own.
#[derive(Clone)]
pub struct Store {
    connection: ConnectionManager,
}

impl Store {
    /// Connects to the Valkey server at `url`.
    ///
    /// # Errors
    ///
    /// Returns the error that kept the connection from opening.
    pub async fn connect(url: &Url) -> anyhow::Result<Self> {
        let client = Client::open(url.as_str()).with_context(|| format!("reading {url}"))?;
        let connection = ConnectionManager::new(client)
            .await
            .with_context(|| format!("connecting to {url}"))?;
        Ok(Self { connection })
    }

    /// Loads the table `id`.
    ///
    /// # Errors
    ///
    /// Returns [`LoadError::NotFound`] when no such table exists, and [`LoadError::Internal`] when
    /// Valkey fails.
    pub async fn load_table(&self, id: TableId) -> Result<(), LoadError> {
        let mut connection = self.connection.clone();
        let exists: bool = connection
            .exists(config_key(id))
            .await
            .with_context(|| format!("checking whether table {id} exists"))
            .map_err(LoadError::Internal)?;
        if exists {
            Ok(())
        } else {
            Err(LoadError::NotFound)
        }
    }
}

/// The key holding the config of the table `id`.
fn config_key(id: TableId) -> String {
    format!("table:{id}:config")
}

/// Why a table could not be loaded: one variant per thing the caller must do. Each carries the
/// chain of causes.
#[derive(Debug, Error)]
pub enum LoadError {
    /// No table has the requested id.
    #[error("no such table")]
    NotFound,
    /// Valkey failed or holds data the server cannot read.
    #[error("internal error")]
    Internal(#[source] anyhow::Error),
}
