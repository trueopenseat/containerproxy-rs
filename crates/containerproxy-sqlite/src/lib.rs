//! A state store in SQLite, so that a server finds its instances again after
//! a restart.
//!
//! Two tables, one row per instance and one per shared container, each holding
//! the JSON the engine already uses for its model. SQLite is compiled in, so
//! nothing has to be installed on the host.
//!
//! As with every store of this crate, this makes one server restartable; it
//! does not make several servers safe to run against one file.

use containerproxy::error::{Error, Result};
use containerproxy::model::{Proxy, SharedContainer};
use containerproxy::store::StateStore;
use rusqlite::{Connection, params};
use std::path::Path;
use std::sync::Mutex;

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS proxies (
        id   TEXT PRIMARY KEY,
        json TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS shared (
        id   TEXT PRIMARY KEY,
        json TEXT NOT NULL
    );
";

/// A state store backed by one SQLite database.
pub struct SqliteStore {
    connection: Mutex<Connection>,
}

impl SqliteStore {
    /// Open the database at `path`, creating it when it does not exist.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let connection = Connection::open(path).map_err(failed)?;
        Self::prepare(connection)
    }

    /// A store that lives only as long as the process.
    pub fn in_memory() -> Result<Self> {
        let connection = Connection::open_in_memory().map_err(failed)?;
        Self::prepare(connection)
    }

    fn prepare(connection: Connection) -> Result<Self> {
        connection.execute_batch(SCHEMA).map_err(failed)?;
        Ok(Self {
            connection: Mutex::new(connection),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn put(&self, table: &str, id: &str, json: &str) -> Result<()> {
        let statement = format!(
            "INSERT INTO {table} (id, json) VALUES (?1, ?2)
             ON CONFLICT(id) DO UPDATE SET json = excluded.json"
        );
        self.lock()
            .execute(&statement, params![id, json])
            .map(|_| ())
            .map_err(failed)
    }

    fn delete(&self, table: &str, id: &str) -> Result<()> {
        let statement = format!("DELETE FROM {table} WHERE id = ?1");
        self.lock()
            .execute(&statement, params![id])
            .map(|_| ())
            .map_err(failed)
    }

    fn all<T: serde::de::DeserializeOwned>(&self, table: &str) -> Result<Vec<T>> {
        let connection = self.lock();
        let statement = format!("SELECT json FROM {table} ORDER BY id");
        let mut rows = connection.prepare(&statement).map_err(failed)?;
        let found = rows
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(failed)?;
        let mut values = Vec::new();
        for row in found {
            let json = row.map_err(failed)?;
            // A row that cannot be read is a row that no longer describes
            // anything; skipping it is better than refusing to start.
            if let Ok(value) = serde_json::from_str::<T>(&json) {
                values.push(value);
            }
        }
        Ok(values)
    }
}

fn failed(error: rusqlite::Error) -> Error {
    Error::Backend(format!("the state store failed: {error}"))
}

fn unreadable(error: serde_json::Error) -> Error {
    Error::Backend(format!(
        "an instance could not be written to the store: {error}"
    ))
}

impl StateStore for SqliteStore {
    fn save(&self, proxy: &Proxy) -> Result<()> {
        let json = serde_json::to_string(proxy).map_err(unreadable)?;
        self.put("proxies", &proxy.id, &json)
    }

    fn remove(&self, proxy_id: &str) -> Result<()> {
        self.delete("proxies", proxy_id)
    }

    fn load(&self) -> Result<Vec<Proxy>> {
        self.all("proxies")
    }

    fn save_shared(&self, container: &SharedContainer) -> Result<()> {
        let json = serde_json::to_string(container).map_err(unreadable)?;
        self.put("shared", &container.id, &json)
    }

    fn remove_shared(&self, container_id: &str) -> Result<()> {
        self.delete("shared", container_id)
    }

    fn load_shared(&self) -> Result<Vec<SharedContainer>> {
        self.all("shared")
    }

    fn clear(&self) -> Result<()> {
        let connection = self.lock();
        connection
            .execute_batch("DELETE FROM proxies; DELETE FROM shared;")
            .map_err(failed)
    }
}
