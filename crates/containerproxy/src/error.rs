use std::fmt;

/// What can go wrong in the engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// An app definition is not usable as written.
    InvalidSpec(String),
    /// The backend refused or failed.
    Backend(String),
    /// No app instance with that id.
    UnknownProxy(String),
    /// A container did not answer within the wait budget.
    NotReady(String),
    /// The backend does not offer this capability.
    Unsupported(&'static str),
    /// The id is not a container of a definition that is gone, so it cannot be
    /// stopped as one.
    NotOrphan(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSpec(what) => write!(f, "invalid app definition: {what}"),
            Self::Backend(what) => write!(f, "backend failed: {what}"),
            Self::UnknownProxy(id) => write!(f, "no app instance with id {id}"),
            Self::NotReady(what) => write!(f, "container did not become ready: {what}"),
            Self::Unsupported(what) => write!(f, "the backend does not support {what}"),
            Self::NotOrphan(id) => {
                write!(f, "{id} is not a container of a removed definition")
            }
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;
