pub mod acl;
pub mod crypto;
pub mod delegation;
pub mod gov;
pub mod identity;
pub mod proofs;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    BadRequest(String),
    Forbidden(String),
    Internal(String),
}

impl Error {
    fn bad(message: impl Into<String>) -> Self {
        Self::BadRequest(message.into())
    }

    fn forbidden(message: impl Into<String>) -> Self {
        Self::Forbidden(message.into())
    }

    fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadRequest(msg) | Self::Forbidden(msg) | Self::Internal(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for Error {}
