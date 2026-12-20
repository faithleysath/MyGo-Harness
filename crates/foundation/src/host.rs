use serde_json::Value;
use std::borrow::Cow;

#[derive(Debug)]
pub struct HostError {
    message: String,
    code: Option<Cow<'static, str>>,
}
impl HostError {
    pub fn coded(code: impl Into<Cow<'static, str>>, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: Some(code.into()),
        }
    }
    pub fn message(&self) -> &str {
        &self.message
    }
    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }
    pub fn context(mut self, context: String) -> Self {
        self.message = format!("{context}: {}", self.message);
        self
    }
}
impl From<String> for HostError {
    fn from(message: String) -> Self {
        Self {
            message,
            code: None,
        }
    }
}
impl From<&str> for HostError {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}
impl From<std::io::Error> for HostError {
    fn from(error: std::io::Error) -> Self {
        use std::io::ErrorKind::*;
        let code = match error.kind() {
            NotFound => "ENOENT",
            PermissionDenied => "EACCES",
            AlreadyExists => "EEXIST",
            NotADirectory => "ENOTDIR",
            IsADirectory => "EISDIR",
            DirectoryNotEmpty => "ENOTEMPTY",
            CrossesDevices => "EXDEV",
            ReadOnlyFilesystem => "EROFS",
            StorageFull => "ENOSPC",
            InvalidInput => "EINVAL",
            InvalidData => "EILSEQ",
            Unsupported => "ENOTSUP",
            FileTooLarge => "EFBIG",
            Interrupted => "EINTR",
            ResourceBusy => "EBUSY",
            QuotaExceeded => "EDQUOT",
            _ => "EIO",
        };
        Self {
            message: error.to_string(),
            code: Some(Cow::Borrowed(code)),
        }
    }
}

pub struct Reply {
    pub value: Value,
    pub data: Option<bytes::Bytes>,
}
impl Reply {
    pub fn value(value: Value) -> Self {
        Self { value, data: None }
    }
}

#[derive(Clone, Copy, Default)]
pub struct JsMemorySnapshot {
    pub malloc_size: i64,
    pub malloc_limit: i64,
    pub memory_used_size: i64,
    pub obj_count: i64,
    pub str_size: i64,
    pub atom_count: i64,
}

#[derive(Clone)]
pub struct StdioConfig {
    pub command: String,
    pub args: Vec<String>,
    pub env: std::collections::BTreeMap<String, String>,
    pub cwd: Option<String>,
}
