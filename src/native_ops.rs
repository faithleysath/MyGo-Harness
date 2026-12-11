pub(crate) mod files;
mod internal;
pub(crate) mod live;
#[cfg(unix)]
mod process;
pub(crate) mod streams;
#[cfg(windows)]
mod windows;
use crate::{
    App,
    id::{BranchId, MessageId},
};
pub(crate) use internal::{dispatch_internal, internal_request};
use std::{
    borrow::Cow,
    sync::{Arc, Mutex},
};
#[derive(Clone)]
pub(crate) struct CapabilityContext {
    pub app: App,
    pub bid: BranchId,
    pub origin: MessageId,
    pub cancel: CancellationToken,
    pub streams: Arc<streams::Streams>,
    pub live: Arc<Mutex<live::LiveState>>,
}
#[derive(Debug)]
pub struct HostError {
    message: String,
    code: Option<Cow<'static, str>>,
}
impl HostError {
    pub(crate) fn coded(code: impl Into<Cow<'static, str>>, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: Some(code.into()),
        }
    }
    pub(crate) fn message(&self) -> &str {
        &self.message
    }
    pub(crate) fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }
    pub(super) fn context(mut self, context: String) -> Self {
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
    pub data: Option<axum::body::Bytes>,
}
impl Reply {
    pub(crate) fn value(value: Value) -> Self {
        Self { value, data: None }
    }
}
mod http;
pub(crate) use http::is_read_method;
use http::local_request;
pub(crate) use http::{
    collect_http_body, execute_http_prepared, execute_mygo_prepared, http_timeout_message,
    http_validate_error,
};
mod command;
pub(crate) use command::PreparedCommand;
use command::command_local;

use std::{
    io,
    path::{Path, PathBuf},
    pin::Pin,
    time::Duration,
};

use axum::body::Bytes;
use futures_util::stream::BoxStream;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use self::streams::Resource;

pub(crate) const BODY_LIMIT: usize = 8 * 1024 * 1024;
const OUTPUT_LIMIT: usize = 1024 * 1024;
const DRAIN_GRACE: Duration = Duration::from_millis(250);

const BODY_LIMIT_HINT: &str = "use stream: true for larger responses";
const MAX_HTTP_ERROR_BYTES: usize = 384;
const MAX_HTTP_TARGET_BYTES: usize = 160;
const MAX_HTTP_CAUSE_DEPTH: usize = 4;

pub(crate) type BoxBodyStream =
    Pin<Box<dyn futures_util::Stream<Item = Result<Bytes, HostError>> + Send>>;
pub(crate) type BoxUploadStream = BoxStream<'static, io::Result<Vec<u8>>>;

pub(crate) struct PreparedHttpResponse {
    pub status: u16,
    content_length: Option<u64>,
    pub headers: Map<String, Value>,
    pub stream: BoxBodyStream,
    pub target: String,
    pub stream_deadline: Option<(tokio::time::Instant, String)>,
}

pub(crate) fn command_output(
    exit_code: Option<i64>,
    signal: Option<i32>,
    timed_out: bool,
    stdout: String,
    stderr: String,
    truncated: bool,
) -> Value {
    Value::Object(Map::from_iter([
        ("exit_code".into(), exit_code.into()),
        ("signal".into(), signal.into()),
        ("timed_out".into(), timed_out.into()),
        ("stdout".into(), stdout.into()),
        ("stderr".into(), stderr.into()),
        ("truncated".into(), truncated.into()),
    ]))
}

pub(crate) async fn execute_local_proc(
    host: &CapabilityContext,
    node_name: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    // Managed processes must finish their own cancellation and group cleanup.
    Ok(Reply::value(
        command_local(host, node_name, args, data).await?,
    ))
}

pub(crate) async fn execute_local_fs_cancellable(
    host: &CapabilityContext,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = local_fs(host, op, args, data) => result,
    }
}

pub(crate) async fn execute_local_request_cancellable(
    host: &CapabilityContext,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = local_request(host, op, args, data) => result,
    }
}

async fn local_fs(
    host: &CapabilityContext,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    match op {
        "fs.read" if files::flag(args, "stream", false)? => {
            let path = files::validate_stream_read(args, data.is_some())?;
            let slot = host.streams.reserve()?;
            let file = files::reader(&host.app, &path, &host.cancel).await?;
            Ok(Reply::value(json!(slot.insert(Resource::Reader(file)))))
        }
        "fs.write" if files::flag(args, "stream", false)? => {
            let (path, append) = files::validate_stream_write(args, data.is_some())?;
            let slot = host.streams.reserve()?;
            let file = files::writer(&host.app, &path, append, &host.cancel).await?;
            Ok(Reply::value(json!(slot.insert(Resource::Writer(file)))))
        }
        "fs.readDir" => {
            let path = files::path_arg(args, "path")?
                .to_string_lossy()
                .into_owned();
            let slot = host.streams.reserve()?;
            let dir = files::directory(&host.app, &path, &host.cancel).await?;
            Ok(Reply::value(json!(slot.insert(Resource::Directory(dir)))))
        }
        _ => files::execute_local(&host.app, &host.cancel, op, args, data).await,
    }
}

pub(crate) fn string<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    args[key]
        .as_str()
        .ok_or_else(|| format!("{key} must be a string"))
}

pub(crate) fn timeout(args: &Value) -> Result<Option<Duration>, String> {
    args.get("timeoutMs")
        .map(|v| {
            v.as_u64()
                .filter(|ms| *ms > 0 && *ms <= 9_007_199_254_740_991)
                .map(Duration::from_millis)
                .ok_or_else(|| "timeoutMs must be a positive safe integer".to_owned())
        })
        .transpose()
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapPrimitive {
    Fs,
    Http,
    Proc,
    Mcp,
    MygoApi,
    Ext,
}

impl CapPrimitive {
    pub fn from_method(method: &str) -> Option<Self> {
        if method.starts_with("fs.") {
            Some(Self::Fs)
        } else if method == "http.request" {
            Some(Self::Http)
        } else if method == "proc.exec" {
            Some(Self::Proc)
        } else if method.starts_with("mcp.") {
            Some(Self::Mcp)
        } else if method == "mygo.request" {
            Some(Self::MygoApi)
        } else if method.starts_with("ext.") {
            Some(Self::Ext)
        } else {
            None
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fs => "fs",
            Self::Http => "http",
            Self::Proc => "proc",
            Self::Mcp => "mcp",
            Self::MygoApi => "mygo_api",
            Self::Ext => "ext",
        }
    }
}

pub(crate) struct Environment {
    home: Option<PathBuf>,
    pub client: reqwest::Client,
}
impl Environment {
    pub fn new(client: reqwest::Client) -> Self {
        Self {
            home: std::env::home_dir().filter(|dir| dir.is_absolute()),
            client,
        }
    }
    pub fn home_dir(&self) -> Option<&Path> {
        self.home.as_deref()
    }
}
