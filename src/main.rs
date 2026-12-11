#![recursion_limit = "256"]

mod agent;
mod api;
mod blobs;
mod calls;
mod catalog;
mod cluster;
mod cluster_cli;
mod codemode;
mod daemon;
mod delegation;
mod docs;
mod events;
mod exec_cli;
mod extensions;
mod graph;
mod heap;
mod id;

#[cfg(target_os = "macos")]
#[global_allocator]
static ALLOC: heap::Direct = heap::Direct;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
#[cfg_attr(windows, path = "install/windows.rs")]
mod install;
#[cfg(windows)]
mod launcher;
#[cfg(target_os = "macos")]
mod macos;
mod mcp;
mod media;
mod model;
mod observability;
mod outbound;
mod plans;
mod pricing;
mod resources;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
mod service;
#[cfg(unix)]
mod socket;
mod store;
mod style;
mod system;
mod tools;
mod update;
mod utc;
mod vfs;
mod webui;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
mod webui_cli;

use axum::{
    body::Bytes,
    extract::{FromRequest, FromRequestParts, OptionalFromRequest, Request},
    http::{StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use serde::{Serialize, de::DeserializeOwned};
#[cfg(unix)]
use std::path::PathBuf;
use std::{
    ffi::{OsStr, OsString},
    fmt, io,
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroUsize,
    path::Path,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};
use store::Db;
use style::Style;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub const BIN_NAME: &str = "mygo";
pub const VERSION: &str = env!("MYGO_VERSION");
const DEFAULT_PORT: u16 = 26946;
const DEFAULT_PORT_ATTEMPTS: u16 = 100;

type Result<T> = std::result::Result<T, Error>;
#[derive(Clone, Debug)]
struct Error(
    StatusCode,
    String,
    Option<Box<serde_json::Map<String, serde_json::Value>>>,
);
impl Error {
    fn new(status: StatusCode, message: String) -> Self {
        Self(status, message, None)
    }
    fn conflict_details(
        message: &str,
        details: serde_json::Map<String, serde_json::Value>,
    ) -> Self {
        Self(
            StatusCode::CONFLICT,
            message.to_owned(),
            Some(Box::new(details)),
        )
    }
    fn bad(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message.into())
    }
    fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message.into())
    }
    fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, message.into())
    }
    fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message.into())
    }
    fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message.into())
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.1)
    }
}
impl std::error::Error for Error {}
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
/// Lean JSON extractor/responder replacing `axum::Json` (avoids `serde_path_to_error` monomorphization).
#[derive(Debug, Clone, Copy, Default)]
pub struct Json<T>(pub T);

impl<T> std::ops::Deref for Json<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::DerefMut for Json<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

fn is_json_content_type(headers: &axum::http::HeaderMap) -> bool {
    let Some(raw) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let essence = raw.split(';').next().unwrap_or("").trim();
    let Some((ty, sub)) = essence.split_once('/') else {
        return false;
    };
    ty.eq_ignore_ascii_case("application")
        && (sub.eq_ignore_ascii_case("json")
            || sub.len() > 5 && sub[sub.len() - 5..].eq_ignore_ascii_case("+json"))
}

pub(crate) fn decompress_asset(src: &[u8]) -> Vec<u8> {
    let raw_len = u32::from_le_bytes(src[..4].try_into().unwrap()) as usize;
    let mut out = Vec::with_capacity(raw_len);
    let mut i = 4usize;
    while i < src.len() {
        let token = src[i];
        i += 1;
        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                let b = src[i] as usize;
                i += 1;
                lit_len += b;
                if b != 255 {
                    break;
                }
            }
        }
        out.extend_from_slice(&src[i..i + lit_len]);
        i += lit_len;
        if i >= src.len() {
            break;
        }
        let offset = u16::from_le_bytes([src[i], src[i + 1]]) as usize;
        i += 2;
        let mut match_len = (token & 0x0f) as usize + 4;
        if (token & 0x0f) == 15 {
            loop {
                let b = src[i] as usize;
                i += 1;
                match_len += b;
                if b != 255 {
                    break;
                }
            }
        }
        let start = out.len() - offset;
        for j in 0..match_len {
            let b = out[start + j];
            out.push(b);
        }
    }
    debug_assert_eq!(out.len(), raw_len);
    out
}

pub(crate) fn decompress_asset_str(src: &[u8]) -> String {
    String::from_utf8(decompress_asset(src)).expect("embedded asset must be valid UTF-8")
}

#[inline(never)]
async fn read_json_body(req: Request) -> std::result::Result<Bytes, Box<Response>> {
    if !is_json_content_type(req.headers()) {
        return Err(Box::new(
            Error::new(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Expected request with `Content-Type: application/json`".into(),
            )
            .into_response(),
        ));
    }
    Bytes::from_request(req, &())
        .await
        .map_err(|err| Box::new(err.into_response()))
}

#[inline(never)]
async fn read_optional_json_body(
    req: Request,
) -> std::result::Result<Option<Bytes>, Box<Response>> {
    if !req.headers().contains_key(header::CONTENT_TYPE) {
        return Ok(None);
    }
    let bytes = read_json_body(req).await?;
    Ok((!bytes.is_empty()).then_some(bytes))
}

#[inline(never)]
fn json_decode_err(err: serde_json::Error) -> Box<Response> {
    let status = if err.is_data() {
        StatusCode::UNPROCESSABLE_ENTITY
    } else {
        StatusCode::BAD_REQUEST
    };
    Box::new(
        Error::new(
            status,
            format!("Failed to deserialize the JSON body: {err}"),
        )
        .into_response(),
    )
}

fn decode_json_bytes<T: DeserializeOwned>(bytes: &[u8]) -> std::result::Result<T, Box<Response>> {
    serde_json::from_slice(bytes).map_err(json_decode_err)
}

#[inline(never)]
fn json_into_response(res: serde_json::Result<Vec<u8>>) -> Response {
    match res {
        Ok(bytes) => ([(header::CONTENT_TYPE, "application/json")], bytes).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

impl<T, S> FromRequest<S> for Json<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(req: Request, _state: &S) -> std::result::Result<Self, Self::Rejection> {
        let bytes = read_json_body(req).await.map_err(|e| *e)?;
        Ok(Self(decode_json_bytes(&bytes).map_err(|e| *e)?))
    }
}

impl<T, S> OptionalFromRequest<S> for Json<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(
        req: Request,
        _state: &S,
    ) -> std::result::Result<Option<Self>, Self::Rejection> {
        match read_optional_json_body(req).await.map_err(|e| *e)? {
            Some(bytes) => Ok(Some(Self(decode_json_bytes(&bytes).map_err(|e| *e)?))),
            None => Ok(None),
        }
    }
}

impl<T: Serialize> IntoResponse for Json<T> {
    fn into_response(self) -> Response {
        json_into_response(serde_json::to_vec(&self.0))
    }
}

/// Lean URL query extractor replacing `axum::extract::Query` (drops `serde_path_to_error` and `serde_urlencoded`).
#[derive(Debug, Clone, Copy, Default)]
pub struct Query<T>(pub T);

#[derive(Debug)]
struct QueryDeErr(String);
impl fmt::Display for QueryDeErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for QueryDeErr {}
impl serde::de::Error for QueryDeErr {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

struct QueryVal<'a>(&'a str);
impl<'de> serde::Deserializer<'de> for QueryVal<'de> {
    type Error = QueryDeErr;
    fn deserialize_any<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_str(self.0)
    }
    fn deserialize_bool<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        match self.0 {
            "true" => v.visit_bool(true),
            "false" => v.visit_bool(false),
            other => Err(QueryDeErr(format!("invalid bool `{other}`"))),
        }
    }
    fn deserialize_i64<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_i64(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_u8<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_u8(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_u16<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_u16(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_u32<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_u32(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_u64<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_u64(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_i32<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_i32(self.0.parse().map_err(|e| QueryDeErr(format!("{e}")))?)
    }
    fn deserialize_option<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_some(self)
    }
    fn deserialize_newtype_struct<V: serde::de::Visitor<'de>>(
        self,
        _: &'static str,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_newtype_struct(self)
    }
    fn deserialize_enum<V: serde::de::Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_enum(serde::de::value::StrDeserializer::new(self.0))
    }
    serde::forward_to_deserialize_any! {
        i8 i16 i128 u128 f32 f64 char str string bytes byte_buf unit unit_struct
        seq tuple tuple_struct map struct identifier ignored_any
    }
}

struct QueryMap<'a>(
    std::slice::Iter<'a, (std::borrow::Cow<'a, str>, std::borrow::Cow<'a, str>)>,
    Option<&'a str>,
);
impl<'de> serde::de::MapAccess<'de> for QueryMap<'de> {
    type Error = QueryDeErr;
    fn next_key_seed<K: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> std::result::Result<Option<K::Value>, Self::Error> {
        match self.0.next() {
            Some((k, v)) => {
                self.1 = Some(v.as_ref());
                seed.deserialize(serde::de::value::StrDeserializer::new(k.as_ref()))
                    .map(Some)
            }
            None => Ok(None),
        }
    }
    fn next_value_seed<V: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        let v = self.1.take().unwrap_or("");
        seed.deserialize(QueryVal(v))
    }
}

struct QueryDeserializer<'a>(&'a [(std::borrow::Cow<'a, str>, std::borrow::Cow<'a, str>)]);
impl<'de> serde::Deserializer<'de> for QueryDeserializer<'de> {
    type Error = QueryDeErr;
    fn deserialize_any<V: serde::de::Visitor<'de>>(
        self,
        v: V,
    ) -> std::result::Result<V::Value, Self::Error> {
        v.visit_map(QueryMap(self.0.iter(), None))
    }
    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes
        byte_buf option unit unit_struct newtype_struct seq tuple tuple_struct map
        struct enum identifier ignored_any
    }
}

#[inline(never)]
fn parse_query_pairs(parts: &Parts) -> Vec<(std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>)> {
    form_urlencoded::parse(parts.uri.query().unwrap_or_default().as_bytes()).collect()
}

#[inline(never)]
fn query_decode_err(err: QueryDeErr) -> Response {
    Error::bad(format!("Failed to deserialize query string: {err}")).into_response()
}

impl<T, S> FromRequestParts<S> for Query<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        _state: &S,
    ) -> std::result::Result<Self, Self::Rejection> {
        let pairs = parse_query_pairs(parts);
        T::deserialize(QueryDeserializer(&pairs))
            .map(Self)
            .map_err(query_decode_err)
    }
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        if let Some(mut details) = self.2 {
            details.insert("error".into(), self.1.into());
            return (self.0, Json(details)).into_response();
        }
        (self.0, Json(ErrorBody { error: self.1 })).into_response()
    }
}

struct StderrSubscriber(std::sync::atomic::AtomicU64, Option<daemon::LogSender>);

struct LineVisitor {
    message: String,
    fields: String,
}

impl tracing::field::Visit for LineVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
        use std::fmt::Write;
        if field.name() == "message" {
            let _ = write!(&mut self.message, "{value:?}");
        } else {
            if !self.fields.is_empty() {
                self.fields.push(' ');
            }
            let _ = write!(&mut self.fields, "{}={value:?}", field.name());
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            if !self.fields.is_empty() {
                self.fields.push(' ');
            }
            self.fields.push_str(field.name());
            self.fields.push('=');
            self.fields.push_str(value);
        }
    }
}

impl tracing::Subscriber for StderrSubscriber {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::INFO
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(
            self.0
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                .max(1),
        )
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        use std::io::Write;
        if !self.enabled(event.metadata()) {
            return;
        }
        let mut visitor = LineVisitor {
            message: String::new(),
            fields: String::new(),
        };
        event.record(&mut visitor);
        let ts = utc::format_rfc3339_ms(utc::now_ms());
        let level = event.metadata().level();
        let sep = if visitor.message.is_empty() || visitor.fields.is_empty() {
            ""
        } else {
            " "
        };
        let mut line = format!("{ts} {level:>5} {}{sep}{}", visitor.message, visitor.fields);
        if let Some(sender) = &self.1 {
            if line.len() > 16 * 1024 {
                line.truncate(line.floor_char_boundary(16 * 1024));
                line.shrink_to_fit();
            }
            line.push('\n');
            let _ = sender.try_send(daemon::LogMessage::Line(line));
        } else {
            let _ = writeln!(io::stderr().lock(), "{line}");
        }
    }

    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

#[derive(Clone)]
struct App {
    internal_router: std::sync::Weak<axum::Router>,
    db: Db,
    cluster: Arc<cluster::Cluster>,
    exec: Arc<cluster::exec::ExecPlane>,
    codemode: Arc<codemode::Engine>,
    extensions: Arc<extensions::ExtensionManager>,
    client: reqwest::Client,
    mcp_probes: Arc<tokio::sync::Semaphore>,
    discovery: Arc<catalog::Discovery>,
    system: Arc<system::SystemState>,
    streams: events::Hub,
    stopping: CancellationToken,
    workers: TaskTracker,
}

fn help() {
    let s = Style::stdout();
    println!("{} {VERSION}", s.heading("MyGo Harness"));
    println!("A single-binary AI agent runtime with a built-in WebUI and P2P clustering.\n");
    s.usage("mygo <COMMAND> [OPTIONS]");
    s.section("Commands:");
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    {
        s.row("webui", "Open the local WebUI and sign in automatically");
        s.row(
            "service",
            "Manage the background service for the current user",
        );
        #[cfg(target_os = "macos")]
        s.row(
            "permissions",
            "Check and grant macOS permissions for unattended runs",
        );
    }
    s.row(
        "exec",
        "Run a prompt against the daemon or attach to an existing session",
    );
    s.row(
        "cluster",
        "Manage P2P cluster membership, roles, and governance",
    );
    s.row(
        "daemon",
        "Start the agent daemon with WebUI, HTTP/SSE API and P2P clustering",
    );
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    {
        s.row("update", "Verify and install the latest release in place");
        #[cfg(unix)]
        s.row(
            "install",
            "Install the executable for the current user or system-wide",
        );
        #[cfg(windows)]
        s.row(
            "install",
            "Install the executable and launcher shortcuts for the current user",
        );
        s.row(
            "uninstall",
            "Stop and unregister the service and remove the executable, keeping data and logs",
        );
    }
    s.section("Options:");
    s.help_option();
    s.row("-V, --version", "Print the version");
    println!(
        "\n{}",
        s.dim("Run 'mygo <command> --help' for command options.")
    );
}

fn daemon_help() {
    let s = Style::stdout();
    s.usage("mygo daemon [OPTIONS]");
    println!("Start the agent daemon in the background and log to ./mygo.log.");
    s.section("Options:");
    s.row(
        "--foreground",
        "Stay attached to this terminal and log to stderr",
    );
    s.row(
        "--js-threads <COUNT>",
        "JavaScript workers (default: up to four logical CPUs)",
    );
    s.row("--listen <IP:PORT>", &format!("Bind once at this address (0 picks a free port). Default: try {DEFAULT_PORT_ATTEMPTS} ports from 127.0.0.1:{DEFAULT_PORT}"));
    s.row(
        "--token <TOKEN>",
        "TCP Bearer token (default: generate and show once on a terminal)",
    );
    s.row("--cluster-local", "Disable public relay and DNS discovery");
    s.row(
        "--cluster-bind <IP:PORT>",
        &format!(
            "Bind the cluster endpoint to this UDP address (default: dual-stack UDP {})",
            cluster::DEFAULT_P2P_PORT
        ),
    );
    s.row(
        "--cluster-public-addr <IP:PORT>",
        "Advertise an explicit public UDP address for this node (repeatable)",
    );
    s.row(
        "--cap-deny <LIST>",
        "Deny remote capability primitives locally (comma-separated: fs,http,proc,mcp,mygo_api,ext)",
    );
    s.row(
        "--worker-mode",
        "Enforce a local worker ceiling (no synced data, no session execution, no outbound caps)",
    );
    s.row(
        "--allow-db-rollback",
        "Accept a SQLite database whose WAL mark is behind the local sentinel file",
    );
    #[cfg(unix)]
    {
        s.row(
            "--unix-socket <PATH>",
            "Local socket (default: mygo-<uid>/mygo.sock in the system temp directory)",
        );
        s.row(
            "--no-unix-socket",
            "Disable the local socket and serve only TCP",
        );
    }
    s.help_option();
}

struct DaemonOptions {
    foreground: bool,
    js_threads: Option<NonZeroUsize>,
    listen: Option<SocketAddr>,
    token: Option<String>,
    cluster_local: bool,
    cluster_bind: Option<SocketAddr>,
    cluster_public_addrs: Vec<SocketAddr>,
    cap_ceiling: cluster::gov::LocalCapCeiling,
    allow_db_rollback: bool,
    #[cfg(unix)]
    unix_socket: Option<PathBuf>,
    #[cfg(unix)]
    no_unix_socket: bool,
}

enum Cli {
    Run(DaemonOptions),
    Exec(exec_cli::Options),
    Cluster(cluster_cli::Options),
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    Manage(install::Scope, service::Action),
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    Webui(webui_cli::Options),
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    Update(install::Scope, Option<String>, Option<String>),
    #[cfg(target_os = "macos")]
    Permissions(macos::cli::Action),
    #[cfg(windows)]
    Launcher,
    Exit(ExitCode),
}

fn split_long_eq(arg: &OsStr) -> Option<(&str, OsString)> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        let bytes = arg.as_bytes();
        let eq = bytes.iter().position(|&b| b == b'=')?;
        let key = std::str::from_utf8(&bytes[..eq]).ok()?;
        Some((key, OsString::from_vec(bytes[eq + 1..].to_vec())))
    }
    #[cfg(not(unix))]
    {
        let text = arg.to_str()?;
        let (key, val) = text.split_once('=')?;
        Some((key, OsString::from(val)))
    }
}

fn starts_with_hyphen(value: &OsStr) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        value.as_bytes().starts_with(b"-")
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        value.encode_wide().next() == Some(b'-' as u16)
    }
    #[cfg(not(any(unix, windows)))]
    {
        value.to_str().is_some_and(|s| s.starts_with('-'))
    }
}

pub(crate) struct CliArgs<I: Iterator<Item = OsString>> {
    iter: std::iter::Peekable<I>,
}

impl<I: Iterator<Item = OsString>> CliArgs<I> {
    pub(crate) fn new(iter: I) -> Self {
        Self {
            iter: iter.peekable(),
        }
    }

    pub(crate) fn next_raw(&mut self) -> Option<OsString> {
        self.iter.next()
    }

    #[cfg(unix)]
    pub(crate) fn next_if(&mut self, pred: impl FnOnce(&OsString) -> bool) -> Option<OsString> {
        self.iter.next_if(pred)
    }

    pub(crate) fn next_flag(
        &mut self,
    ) -> std::result::Result<Option<(String, Option<OsString>)>, String> {
        let Some(arg) = self.iter.next() else {
            return Ok(None);
        };
        match split_long_eq(&arg) {
            Some((key, val)) => Ok(Some((key.to_owned(), Some(val)))),
            None => match arg.into_string() {
                Ok(s) => Ok(Some((s, None))),
                Err(_) => Err("unexpected non-UTF-8 argument".into()),
            },
        }
    }

    pub(crate) fn take_os(
        &mut self,
        inline: Option<OsString>,
        flag: &str,
    ) -> std::result::Result<OsString, String> {
        match inline {
            Some(value) => Ok(value),
            None => match self.iter.next() {
                Some(value) if !starts_with_hyphen(&value) => Ok(value),
                _ => Err(format!(
                    "a value is required for '{flag}' but none was supplied"
                )),
            },
        }
    }

    pub(crate) fn take_str(
        &mut self,
        inline: Option<OsString>,
        flag: &str,
    ) -> std::result::Result<String, String> {
        self.take_os(inline, flag)?
            .into_string()
            .map_err(|_| format!("invalid UTF-8 value for '{flag}'"))
    }
}

fn parse() -> std::result::Result<Cli, String> {
    let mut args = std::env::args_os().skip(1);
    let Some(command) = args.next() else {
        cfg_select! {
            windows => { return Ok(Cli::Launcher); }
            target_os = "macos" => {
                if macos::cli::is_app_relaunch(None) {
                    return Ok(Cli::Permissions(macos::cli::Action::AppRelaunch));
                }
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            _ => {
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
        }
    };
    #[cfg(target_os = "macos")]
    if macos::cli::is_app_relaunch(command.to_str()) {
        return Ok(Cli::Permissions(macos::cli::Action::AppRelaunch));
    }
    match command.to_str() {
        Some("-h" | "--help" | "-V" | "--version") => {
            if let Some(extra) = args.next() {
                return Err(format!("unexpected argument {extra:?}"));
            }
            if command == "-V" || command == "--version" {
                println!("{BIN_NAME} {VERSION}");
            } else {
                help();
            }
        }
        Some("webui") => {
            cfg_select! {
                any(target_os = "macos", target_os = "linux", windows) => { return webui_cli::parse(args); }
                _ => { return Err("webui is not supported on this platform".into()); }
            }
        }
        Some("exec") => return exec_cli::parse(args),
        Some("cluster") => return cluster_cli::parse(args),
        Some("daemon") => return DaemonOptions::parse(args),
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        Some("update") => return update::parse(args),
        Some("permissions") => {
            cfg_select! {
                target_os = "macos" => { return macos::cli::parse(args); }
                _ => { return Err("permissions is only supported on macOS".into()); }
            }
        }
        Some(name @ ("install" | "uninstall" | "service")) => {
            cfg_select! {
                any(target_os = "macos", target_os = "linux", windows) => { return service::parse(name, args); }
                _ => { return Err(format!("{name} is not supported on this platform")); }
            }
        }
        _ => {
            return Err(format!(
                "unknown command {command:?}\nRun 'mygo --help' to see available commands."
            ));
        }
    }
    Ok(Cli::Exit(ExitCode::SUCCESS))
}

impl DaemonOptions {
    fn parse(args: impl Iterator<Item = OsString>) -> std::result::Result<Cli, String> {
        let mut args = CliArgs::new(args);
        let mut foreground = false;
        let mut js_threads: Option<NonZeroUsize> = None;
        let mut listen: Option<SocketAddr> = None;
        let mut token: Option<String> = None;
        let mut cluster_local = false;
        let mut cluster_bind: Option<SocketAddr> = None;
        let mut cluster_public_addrs: Vec<SocketAddr> = Vec::new();
        let mut cap_ceiling = cluster::gov::LocalCapCeiling::default();
        let mut cap_deny_seen = false;
        let mut worker_mode = false;
        let mut allow_db_rollback = false;
        #[cfg(unix)]
        let mut unix_socket: Option<PathBuf> = None;
        #[cfg(unix)]
        let mut no_unix_socket = false;

        while let Some((flag, inline)) = args.next_flag()? {
            match flag.as_str() {
                "-h" | "--help" if inline.is_none() => {
                    daemon_help();
                    return Ok(Cli::Exit(ExitCode::SUCCESS));
                }
                "--foreground" if inline.is_none() => {
                    if foreground {
                        return Err(
                            "the argument '--foreground' cannot be used multiple times".into()
                        );
                    }
                    foreground = true;
                }
                "--js-threads" => {
                    if js_threads.is_some() {
                        return Err(
                            "the argument '--js-threads <COUNT>' cannot be used multiple times"
                                .into(),
                        );
                    }
                    let val = args.take_str(inline, "--js-threads")?;
                    js_threads =
                        Some(val.parse::<NonZeroUsize>().map_err(|e| {
                            format!("invalid value '{val}' for '--js-threads': {e}")
                        })?);
                }
                "--listen" => {
                    if listen.is_some() {
                        return Err(
                            "the argument '--listen <IP:PORT>' cannot be used multiple times"
                                .into(),
                        );
                    }
                    let val = args.take_str(inline, "--listen")?;
                    listen = Some(
                        val.parse::<SocketAddr>()
                            .map_err(|e| format!("invalid value '{val}' for '--listen': {e}"))?,
                    );
                }
                "--token" => {
                    if token.is_some() {
                        return Err(
                            "the argument '--token <TOKEN>' cannot be used multiple times".into(),
                        );
                    }
                    token = Some(args.take_str(inline, "--token")?);
                }
                "--cluster-local" if inline.is_none() => {
                    if cluster_local {
                        return Err(
                            "the argument '--cluster-local' cannot be used multiple times".into(),
                        );
                    }
                    cluster_local = true;
                }
                "--cluster-bind" => {
                    if cluster_bind.is_some() {
                        return Err(
                            "the argument '--cluster-bind <IP:PORT>' cannot be used multiple times"
                                .into(),
                        );
                    }
                    let val = args.take_str(inline, "--cluster-bind")?;
                    cluster_bind =
                        Some(val.parse::<SocketAddr>().map_err(|e| {
                            format!("invalid value '{val}' for '--cluster-bind': {e}")
                        })?);
                }
                "--cluster-public-addr" => {
                    let val = args.take_str(inline, "--cluster-public-addr")?;
                    let addr = val.parse::<SocketAddr>().map_err(|e| {
                        format!("invalid value '{val}' for '--cluster-public-addr': {e}")
                    })?;
                    if addr.port() == 0 {
                        return Err(
                            "value for '--cluster-public-addr' must include a non-zero port".into(),
                        );
                    }
                    if cluster_public_addrs.len() >= 8 {
                        return Err("at most 8 '--cluster-public-addr' values are allowed".into());
                    }
                    if !cluster_public_addrs.contains(&addr) {
                        cluster_public_addrs.push(addr);
                    }
                }
                "--cap-deny" => {
                    if cap_deny_seen {
                        return Err(
                            "the argument '--cap-deny <LIST>' cannot be used multiple times".into(),
                        );
                    }
                    let val = args.take_str(inline, "--cap-deny")?;
                    let allowed = cluster::gov::LocalCapCeiling::parse_deny_list(&val)
                        .map_err(|e| e.to_string())?;
                    cap_ceiling.allowed_provide = cap_ceiling.allowed_provide.intersect(&allowed);
                    cap_deny_seen = true;
                }
                "--worker-mode" if inline.is_none() => {
                    if worker_mode {
                        return Err(
                            "the argument '--worker-mode' cannot be used multiple times".into()
                        );
                    }
                    worker_mode = true;
                    cap_ceiling.worker_mode = true;
                }
                "--allow-db-rollback" if inline.is_none() => {
                    if allow_db_rollback {
                        return Err(
                            "the argument '--allow-db-rollback' cannot be used multiple times"
                                .into(),
                        );
                    }
                    allow_db_rollback = true;
                }
                #[cfg(unix)]
                "--unix-socket" => {
                    if unix_socket.is_some() {
                        return Err(
                            "the argument '--unix-socket <PATH>' cannot be used multiple times"
                                .into(),
                        );
                    }
                    if no_unix_socket {
                        return Err(
                            "the argument '--unix-socket <PATH>' cannot be used with '--no-unix-socket'"
                                .into(),
                        );
                    }
                    unix_socket = Some(PathBuf::from(args.take_os(inline, "--unix-socket")?));
                }
                #[cfg(unix)]
                "--no-unix-socket" if inline.is_none() => {
                    if no_unix_socket {
                        return Err(
                            "the argument '--no-unix-socket' cannot be used multiple times".into(),
                        );
                    }
                    if unix_socket.is_some() {
                        return Err(
                            "the argument '--no-unix-socket' cannot be used with '--unix-socket <PATH>'"
                                .into(),
                        );
                    }
                    no_unix_socket = true;
                }
                other => {
                    return Err(format!("unexpected argument '{other}' found"));
                }
            }
        }
        Ok(Cli::Run(Self {
            foreground,
            js_threads,
            listen,
            token,
            cluster_local,
            cluster_bind,
            cluster_public_addrs,
            cap_ceiling,
            allow_db_rollback,
            #[cfg(unix)]
            unix_socket,
            #[cfg(unix)]
            no_unix_socket,
        }))
    }
}

#[cfg(any(target_os = "macos", target_os = "linux", windows))]
fn cli_error(err: io::Error) -> ExitCode {
    eprintln!("{} {err}", Style::stderr().error("error:"));
    ExitCode::FAILURE
}

fn main() -> ExitCode {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let command = parse();
    #[cfg(windows)]
    if !matches!(command, Ok(Cli::Launcher)) {
        install::cleanup_old();
    }
    let options = match command {
        Ok(Cli::Run(options)) => options,
        Ok(Cli::Exec(options)) => return options.run(),
        Ok(Cli::Cluster(options)) => return options.run(),
        Ok(Cli::Exit(code)) => return code,
        #[cfg(windows)]
        Ok(Cli::Launcher) => return launcher::run().map_or_else(cli_error, |()| ExitCode::SUCCESS),
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        Ok(Cli::Update(scope, channel, source)) => {
            return update::run(scope, channel, source)
                .map_or_else(cli_error, |_| ExitCode::SUCCESS);
        }
        #[cfg(target_os = "macos")]
        Ok(Cli::Permissions(action)) => {
            return macos::cli::run(action).unwrap_or_else(cli_error);
        }
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        Ok(Cli::Webui(options)) => {
            return options.run().map_or_else(cli_error, |()| ExitCode::SUCCESS);
        }
        #[cfg(any(target_os = "macos", target_os = "linux", windows))]
        Ok(Cli::Manage(scope, action)) => {
            #[cfg(unix)]
            let system_query = scope == install::Scope::System
                && matches!(
                    action,
                    service::Action::Status | service::Action::Logs { .. }
                );
            return service::run(scope, action).unwrap_or_else(|err| {
                #[cfg(unix)]
                let denied = err.kind() == io::ErrorKind::PermissionDenied;
                let code = cli_error(err);
                #[cfg(unix)]
                if system_query && denied {
                    eprintln!("{} try this query with sudo", Style::stderr().dim("note:"));
                }
                code
            });
        }
        Err(reason) => {
            eprintln!("{} {reason}", Style::stderr().error("error:"));
            return ExitCode::from(2);
        }
    };
    let logger = match std::env::var_os(daemon::LOG_ENV)
        .map(|p| daemon::start_log(Path::new(&p)))
        .transpose()
    {
        Ok(logger) => logger,
        Err(e) => return cli_error(e),
    };
    let _ = tracing::subscriber::set_global_default(StderrSubscriber(
        std::sync::atomic::AtomicU64::new(1),
        logger.as_ref().map(|(sender, _)| sender.clone()),
    ));
    let status = match daemon::start(options) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "server failed");
            ExitCode::FAILURE
        }
    };
    if let Some((sender, worker)) = logger {
        let _ = sender.send(daemon::LogMessage::Stop);
        let _ = worker.join();
    }
    status
}

fn run(
    options: DaemonOptions,
    parent: &mut Option<io::Stdout>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(serve(options, parent));
    // Blocking filesystem calls may outlive their cancelled owner on an unresponsive volume.
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}

async fn bind_tcp(listen: Option<SocketAddr>) -> io::Result<tokio::net::TcpListener> {
    if let Some(addr) = listen {
        return tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| io::Error::new(e.kind(), format!("bind TCP {addr}: {e}")));
    }
    for offset in 0..DEFAULT_PORT_ATTEMPTS {
        let Some(port) = DEFAULT_PORT.checked_add(offset) else {
            break;
        };
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        match tokio::net::TcpListener::bind(addr).await {
            Err(err) if err.kind() == io::ErrorKind::AddrInUse => continue,
            Err(e) => return Err(io::Error::new(e.kind(), format!("bind TCP {addr}: {e}"))),
            Ok(listener) => return Ok(listener),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AddrInUse,
        format!(
            "all loopback ports {DEFAULT_PORT}..={} are in use",
            DEFAULT_PORT.saturating_add(DEFAULT_PORT_ATTEMPTS - 1)
        ),
    ))
}

struct StartedDaemon {
    app: App,
    _internal_router: Arc<axum::Router>,
    _cap_server: Arc<cluster::cap::CapServer>,
    _exec_server: Arc<cluster::exec::ExecServer>,
    server: std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>>,
    signal: std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>>,
}

async fn serve(
    options: DaemonOptions,
    parent: &mut Option<io::Stdout>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    observability::mark_started();
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    let pending_update = update::begin_pending_update(Path::new("."))?;
    let started = match start_daemon_components(options, parent).await {
        Ok(parts) => {
            #[cfg(any(target_os = "macos", target_os = "linux", windows))]
            if let Some(pending) = pending_update.as_ref() {
                update::settle_pending_update(Path::new("."), pending);
            }
            parts
        }
        Err(err) => {
            #[cfg(any(target_os = "macos", target_os = "linux", windows))]
            if let Some(pending) = pending_update.as_ref()
                && pending.attempts >= update::MAX_PENDING_ATTEMPTS
            {
                let note = update::rollback_pending_update(Path::new("."), pending);
                return Err(format!("{err} ({note})").into());
            }
            return Err(err);
        }
    };
    let StartedDaemon {
        app,
        _internal_router,
        _cap_server,
        _exec_server,
        server,
        signal,
    } = started;
    tokio::pin!(server);
    let (exit, workers) = tokio::select! {
        result = &mut server => (result, app.shutdown().await),
        signal_result = signal => {
            let (workers, http) = tokio::join!(app.shutdown(), tokio::time::timeout(Duration::from_secs(6), server));
            (signal_result.and(http.unwrap_or(Ok(()))), workers)
        }
    };
    app.cluster.shutdown().await;
    let mark = app
        .db
        .flush_wal_mark()
        .await
        .inspect_err(|err| tracing::warn!(%err, "final WAL sentinel mark failed on shutdown"));
    exit?;
    workers?;
    mark?;
    Ok(())
}

async fn start_daemon_components(
    options: DaemonOptions,
    parent: &mut Option<io::Stdout>,
) -> std::result::Result<StartedDaemon, Box<dyn std::error::Error>> {
    let generated = options.token.is_none();
    let token = match options.token {
        Some(value) if !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic()) => value,
        Some(_) => {
            return Err("--token must contain visible ASCII characters without spaces".into());
        }
        None => {
            let mut bytes = [0u8; 32];
            getrandom::fill(&mut bytes)?;
            bytes.iter().map(|byte| format!("{byte:02x}")).collect()
        }
    };
    let listener = bind_tcp(options.listen).await?;
    let listen = listener.local_addr()?;
    #[cfg(unix)]
    let unix = (!options.no_unix_socket)
        .then(|| socket::SocketFile::bind(options.unix_socket.as_deref()))
        .transpose()?;
    let threads = options.js_threads.map_or_else(
        || std::thread::available_parallelism().map_or(1, |n| n.get().min(4)),
        |n| n.get(),
    );
    let app = {
        let make_client = || {
            reqwest::Client::builder()
                // Record each attempt against the frozen input plan.
                .retry(reqwest::retry::never())
                .connect_timeout(Duration::from_secs(30))
                .redirect(reqwest::redirect::Policy::none())
                .build()
        };
        let streams = events::Hub::new()?;
        let signal = Arc::new(cluster::ClusterSignal::new());
        let presence = cluster::exec::PresenceState::new();
        let db = Db::open(
            Path::new("mygo.sqlite3"),
            options.allow_db_rollback,
            streams.clone(),
            signal.clone(),
            presence.clone(),
            options.cap_ceiling.clone(),
        )?;
        let client = make_client()?;
        let stopping = CancellationToken::new();
        let workers = TaskTracker::new();
        let cluster = cluster::Cluster::start(
            cluster::ClusterStart {
                db: db.clone(),
                streams: streams.clone(),
                signal,
                presence: presence.clone(),
                config: cluster::ClusterConfig {
                    local_only: options.cluster_local,
                    bind_addr: options.cluster_bind,
                    public_addrs: options.cluster_public_addrs,
                    cap_ceiling: options.cap_ceiling,
                },
                stopping: stopping.clone(),
            },
            &workers,
        )
        .await?;
        let exec = cluster::exec::ExecPlane::new(
            db.clone(),
            cluster.net.clone(),
            presence,
            cluster.sync.clone(),
            stopping.clone(),
            workers.clone(),
        );
        cluster.net.attach_exec_plane(Arc::downgrade(&exec));
        let data_dir = std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from("."));
        let extensions = Arc::new(extensions::ExtensionManager::new(&data_dir));
        extensions.init(&db).await?;
        let mut app = App {
            internal_router: std::sync::Weak::new(),
            codemode: Arc::new(codemode::Engine::new(threads, make_client()?)?),
            extensions,
            mcp_probes: Arc::new(tokio::sync::Semaphore::new(4)),
            discovery: Arc::default(),
            system: Arc::default(),
            db,
            cluster,
            exec: exec.clone(),
            client,
            streams,
            stopping,
            workers,
        };
        let (routes, internal_router) = api::bind_routes(&mut app);
        app.extensions.start_cron_loop(app.clone());
        exec.spawn_loops();
        let cap_server = Arc::new(cluster::cap::CapServer::new(app.clone()));
        app.cluster
            .net
            .attach_cap_handler(Arc::downgrade(&cap_server));
        let exec_server = Arc::new(cluster::exec::ExecServer::new(app.clone()));
        app.cluster
            .net
            .attach_exec_handler(Arc::downgrade(&exec_server));
        (app, routes, internal_router, cap_server, exec_server)
    };
    let (app, routes, _internal_router, _cap_server, _exec_server) = app;
    app.workers
        .spawn(mcp::reap_idle(app.db.clone(), app.stopping.clone()));
    app.workers.spawn(media::reap_orphan_blobs(
        app.db.clone(),
        app.stopping.clone(),
    ));
    app.workers.spawn(catalog::reap_idle(
        app.discovery.clone(),
        app.stopping.clone(),
    ));
    app.workers
        .spawn(store::keep_wal_mark(app.db.clone(), app.stopping.clone()));
    let web = webui::routes();
    let docs = listen.ip().is_loopback().then(docs::routes);
    #[cfg(not(windows))]
    let signal = shutdown_signal()?;
    #[cfg(windows)]
    let signal = {
        let service_stop = service::publish_runtime(
            listen,
            Arc::from(token.as_str()),
            app.cluster.net.clone(),
            app.stopping.clone(),
            app.workers.clone(),
        )?;
        async move {
            match service_stop {
                Some(stop) => stop.await.map_err(io::Error::other),
                None => shutdown_signal()?.await,
            }
        }
    };
    daemon::Ready {
        listen,
        #[cfg(unix)]
        socket: unix
            .as_ref()
            .map(|(_, file)| file.path.display().to_string()),
        token: generated.then(|| token.clone()),
    }
    .announce(parent)?;
    let token = Arc::<str>::from(token);
    let mut tcp_routes = routes
        .clone()
        .layer(axum::middleware::from_fn_with_state(
            token.clone(),
            api::authorize_tcp,
        ))
        .merge(web.clone());
    if let Some(docs) = docs {
        tcp_routes = tcp_routes.merge(docs);
    }
    let tcp_server = axum::serve(listener, tcp_routes)
        .with_graceful_shutdown(app.stopping.clone().cancelled_owned());
    #[cfg(unix)]
    let unix_net = app.cluster.net.clone();
    #[cfg(unix)]
    let unix_stopping = app.stopping.clone();
    let server: std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>> = Box::pin(async move {
        #[cfg(unix)]
        if let Some((listener, _socket_file)) = unix {
            let unix_server = axum::serve(
                listener,
                routes
                    .merge(web)
                    .merge(socket::runtime_route(listen, token, unix_net)),
            )
            .with_graceful_shutdown(unix_stopping.cancelled_owned());
            return tokio::try_join!(tcp_server.into_future(), unix_server.into_future())
                .map(|_| ());
        }
        tcp_server.await
    });
    let signal: std::pin::Pin<Box<dyn Future<Output = io::Result<()>>>> = Box::pin(signal);
    Ok(StartedDaemon {
        app,
        _internal_router,
        _cap_server,
        _exec_server,
        server,
        signal,
    })
}

fn shutdown_signal() -> io::Result<impl Future<Output = io::Result<()>>> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        Ok(async move {
            tokio::select! { _ = interrupt.recv() => Ok(()), _ = term.recv() => Ok(()) }
        })
    }
    #[cfg(not(unix))]
    Ok(tokio::signal::ctrl_c())
}
