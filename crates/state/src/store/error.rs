use ::http::StatusCode;
use std::fmt;

pub type Result<T> = std::result::Result<T, Error>;
#[derive(Clone, Debug)]
pub struct Error(
    pub StatusCode,
    pub String,
    pub Option<Box<serde_json::Map<String, serde_json::Value>>>,
    Option<ErrorKind>,
);
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ErrorKind {
    MembershipChanged,
    InputChanged,
}
impl Error {
    pub(crate) fn input_changed(what: &str) -> Self {
        Self(
            StatusCode::CONFLICT,
            format!("input changed during compilation: {what}"),
            None,
            Some(ErrorKind::InputChanged),
        )
    }
    pub(crate) fn is_input_changed(&self) -> bool {
        self.3 == Some(ErrorKind::InputChanged)
    }
    pub(crate) fn membership_changed() -> Self {
        Self(
            StatusCode::CONFLICT,
            "cluster membership changed while starting branch".into(),
            None,
            Some(ErrorKind::MembershipChanged),
        )
    }
    pub(crate) fn is_not_found(&self) -> bool {
        self.0 == StatusCode::NOT_FOUND
    }
    pub(crate) fn is_forbidden(&self) -> bool {
        self.0 == StatusCode::FORBIDDEN
    }
    pub fn is_membership_changed(&self) -> bool {
        self.3 == Some(ErrorKind::MembershipChanged)
    }
    pub fn new(status: StatusCode, message: String) -> Self {
        Self(status, message, None, None)
    }
    pub fn conflict_details(
        message: &str,
        details: serde_json::Map<String, serde_json::Value>,
    ) -> Self {
        Self(
            StatusCode::CONFLICT,
            message.to_owned(),
            Some(Box::new(details)),
            None,
        )
    }
    pub fn bad(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message.into())
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message.into())
    }
    pub(crate) fn payload_too_large(message: impl Into<String>) -> Self {
        Self::new(StatusCode::PAYLOAD_TOO_LARGE, message.into())
    }
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, message.into())
    }
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message.into())
    }
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, message.into())
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message.into())
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.1)
    }
}
impl std::error::Error for Error {}
impl From<mygo_model::Error> for Error {
    fn from(err: mygo_model::Error) -> Self {
        match err {
            mygo_model::Error::BadInput(message) => Self::bad(message),
            mygo_model::Error::Conflict(message) => Self::conflict(message),
            mygo_model::Error::Internal(message) => Self::internal(message),
        }
    }
}
impl From<mygo_trust::Error> for Error {
    fn from(err: mygo_trust::Error) -> Self {
        match err {
            mygo_trust::Error::BadRequest(msg) => Self::bad(msg),
            mygo_trust::Error::Forbidden(msg) => Self::forbidden(msg),
            mygo_trust::Error::Internal(msg) => Self::internal(msg),
        }
    }
}
impl From<getrandom::Error> for Error {
    fn from(_: getrandom::Error) -> Self {
        Self::internal("entropy unavailable")
    }
}
impl From<rusqlite::Error> for Error {
    fn from(err: rusqlite::Error) -> Self {
        if matches!(err, rusqlite::Error::QueryReturnedNoRows) {
            Self::not_found("not found")
        } else {
            Self::internal(err.to_string())
        }
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::internal(e.to_string())
    }
}
impl From<mygo_tools::PairError> for Error {
    fn from(error: mygo_tools::PairError) -> Self {
        Self::conflict(error.to_string())
    }
}
