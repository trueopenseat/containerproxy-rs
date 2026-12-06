use serde::Serialize;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

/// One line of the audit log: who did what to which instance, and when.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AuditEntry {
    /// Seconds since the Unix epoch.
    pub at: u64,
    pub version: String,
    pub action: String,
    pub proxy_id: String,
    pub detail: String,
}

impl AuditEntry {
    pub fn new(action: &str, proxy_id: &str, detail: &str) -> Self {
        Self {
            at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|elapsed| elapsed.as_secs())
                .unwrap_or(0),
            version: env!("CARGO_PKG_VERSION").to_string(),
            action: action.to_string(),
            proxy_id: proxy_id.to_string(),
            detail: detail.to_string(),
        }
    }
}

/// Where the audit log goes.
pub trait AuditSink: Send + Sync {
    fn record(&self, entry: AuditEntry);
}

/// Keeps the audit log nowhere.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoAudit;

impl AuditSink for NoAudit {
    fn record(&self, _entry: AuditEntry) {}
}

/// An audit log in a file, one JSON object per line, appended to.
#[derive(Debug)]
pub struct AuditLog {
    file: Mutex<std::fs::File>,
    path: PathBuf,
}

impl AuditLog {
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        Ok(Self {
            file: Mutex::new(file),
            path,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl AuditSink for AuditLog {
    fn record(&self, entry: AuditEntry) {
        let Ok(line) = serde_json::to_string(&entry) else {
            return;
        };
        let mut file = self
            .file
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let _ = writeln!(file, "{line}");
        let _ = file.flush();
    }
}
