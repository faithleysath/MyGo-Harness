use crate::{Cli, style::Style};
use futures_util::{StreamExt, TryStreamExt};
use serde::Deserialize;
use serde_json::{Map, Value, json};
#[cfg(unix)]
use std::path::PathBuf;
use std::{
    collections::HashSet,
    ffi::OsString,
    io::{self, IsTerminal, Read, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    process::ExitCode,
    time::Duration,
};
use tokio_util::codec::FramedRead;
use tokio_util::io::StreamReader;

const SSE_LINE_LIMIT: usize = 4 * 1024 * 1024;
const EXIT_TIMEOUT: u8 = 124;
const EXIT_SIGINT: u8 = 130;
#[cfg(unix)]
const EXIT_SIGTERM: u8 = 143;

pub struct Options {
    session: Option<String>,
    model: Option<String>,
    reasoning: Option<String>,
    cache_ttl: Option<String>,
    title: Option<String>,
    node: Option<String>,
    timeout: Option<Duration>,
    json: bool,
    connect: ConnectArgs,
    prompt_parts: Vec<String>,
}

fn help() {
    let s = Style::stdout();
    s.usage("mygo exec [OPTIONS] [PROMPT...]");
    println!("Run a prompt against a MyGo daemon (new session or attach to an existing one).");
    println!("Reads the prompt from positional arguments, '-' or piped stdin.");
    s.section("Options:");
    s.row("-s, --session <ID>", "Continue or attach to an existing session (ses_...)");
    s.row("-m, --model <ID_OR_KEY>", "Model ID (mdl_...) or unique model_key");
    s.row("--reasoning <EFFORT>", "Reasoning effort (e.g. none, low, medium, high)");
    s.row("--cache-ttl <5m|1h>", "Prompt cache TTL (Anthropic models)");
    s.row("--title <TITLE>", "Session title");
    s.row("--node <TARGET>", "Target cluster node ID or name for this run");
    s.row("--timeout <SECS>", "Soft-pause and exit 124 after this many seconds");
    s.row("--json", "Emit line-flushed NDJSON events to stdout");
    s.row("--url <URL>", "Daemon base URL (or env MYGO_URL)");
    s.row("--token <TOKEN>", "Bearer token for --url (or env MYGO_TOKEN)");
    #[cfg(unix)]
    s.row("--unix-socket <PATH>", "Connect via this local daemon Unix socket (alias: --socket)");
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    s.row("--system", "Connect to the system-wide service instead of the user service");
    s.help_option();
}

pub fn parse(args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut iter = args.peekable();
    let mut options = Options {
        session: None,
        model: None,
        reasoning: None,
        cache_ttl: None,
        title: None,
        node: None,
        timeout: None,
        json: false,
        connect: ConnectArgs::default(),
        prompt_parts: Vec::new(),
    };
    let mut positional_only = false;

    while let Some(raw) = iter.next() {
        if positional_only {
            options
                .prompt_parts
                .push(raw.into_string().map_err(|_| "non-UTF-8 prompt argument")?);
            continue;
        }
        let s = raw
            .to_str()
            .ok_or_else(|| "unexpected non-UTF-8 argument".to_owned())?;
        if s == "--" {
            positional_only = true;
            continue;
        }
        if s == "-" || !s.starts_with('-') {
            options.prompt_parts.push(s.to_owned());
            continue;
        }
        let (flag, inline) = split_flag_eq(s);
        let mut take_val = |flag_name: &str, inline: Option<String>| -> Result<String, String> {
            match inline {
                Some(v) => Ok(v),
                None => {
                    let next = iter.next().ok_or_else(|| {
                        format!("a value is required for '{flag_name}' but none was supplied")
                    })?;
                    next.into_string()
                        .map_err(|_| format!("non-UTF-8 value for '{flag_name}'"))
                }
            }
        };
        if options
            .connect
            .try_parse_flag(flag, inline.clone(), &mut take_val)?
        {
            continue;
        }
        match flag {
            "-h" | "--help" if inline.is_none() => {
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            "-s" | "--session" if options.session.is_none() => {
                let v = take_val(flag, inline)?;
                if v.trim().is_empty() {
                    return Err("--session requires a non-empty session ID".into());
                }
                options.session = Some(v);
            }
            "-m" | "--model" if options.model.is_none() => {
                let v = take_val(flag, inline)?;
                if v.trim().is_empty() {
                    return Err("--model requires a model ID or model_key".into());
                }
                options.model = Some(v);
            }
            "--reasoning" if options.reasoning.is_none() => {
                options.reasoning = Some(take_val(flag, inline)?);
            }
            "--cache-ttl" if options.cache_ttl.is_none() => {
                let v = take_val(flag, inline)?;
                if !matches!(v.as_str(), "5m" | "1h") {
                    return Err("--cache-ttl must be '5m' or '1h'".into());
                }
                options.cache_ttl = Some(v);
            }
            "--title" if options.title.is_none() => {
                options.title = Some(take_val(flag, inline)?);
            }
            "--node" if options.node.is_none() => {
                let v = take_val(flag, inline)?;
                if v.trim().is_empty() {
                    return Err("--node requires a node ID or name".into());
                }
                options.node = Some(v);
            }
            "--timeout" if options.timeout.is_none() => {
                let raw_secs = take_val(flag, inline)?;
                let secs: f64 = raw_secs
                    .parse()
                    .map_err(|_| format!("invalid --timeout value {raw_secs:?}"))?;
                if !secs.is_finite() || secs <= 0.0 || secs > 86_400.0 {
                    return Err("--timeout must be a positive number of seconds (<= 86400)".into());
                }
                options.timeout = Some(Duration::from_secs_f64(secs));
            }
            "--json" if inline.is_none() && !options.json => {
                options.json = true;
            }
            _ => return Err(format!("unexpected or duplicate option {flag:?} for exec")),
        }
    }

    options.connect.validate()?;
    Ok(Cli::Exec(options))
}

pub(crate) fn split_flag_eq(s: &str) -> (&str, Option<String>) {
    match s.split_once('=') {
        Some((k, v)) => (k, Some(v.to_owned())),
        None => (s, None),
    }
}

pub(crate) fn run_cli_async<R>(fut: impl std::future::Future<Output = R>) -> Result<R, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to start runtime: {e}"))?;
    let res = runtime.block_on(fut);
    runtime.shutdown_timeout(Duration::from_secs(1));
    Ok(res)
}

pub(crate) struct Endpoint {
    pub(crate) base_url: String,
    pub(crate) token: Option<String>,
}

#[derive(Default)]
pub(crate) struct ConnectArgs {
    pub(crate) url: Option<String>,
    pub(crate) token: Option<String>,
    #[cfg(unix)]
    pub(crate) socket: Option<PathBuf>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub(crate) system: bool,
}

impl ConnectArgs {
    pub(crate) fn try_parse_flag(
        &mut self,
        flag: &str,
        inline: Option<String>,
        take_val: &mut impl FnMut(&str, Option<String>) -> Result<String, String>,
    ) -> Result<bool, String> {
        match flag {
            "--url" => {
                if self.url.is_some() {
                    return Err("duplicate option '--url'".into());
                }
                let v = take_val(flag, inline)?;
                if v.trim().is_empty() {
                    return Err("--url requires a base URL".into());
                }
                self.url = Some(v);
                Ok(true)
            }
            "--token" => {
                if self.token.is_some() {
                    return Err("duplicate option '--token'".into());
                }
                self.token = Some(take_val(flag, inline)?);
                Ok(true)
            }
            #[cfg(unix)]
            "--unix-socket" | "--socket" => {
                if self.socket.is_some() {
                    return Err(format!("duplicate option '{flag}'"));
                }
                let v = take_val(flag, inline)?;
                if v.is_empty() {
                    return Err(format!("{flag} requires a socket path"));
                }
                self.socket = Some(PathBuf::from(v));
                Ok(true)
            }
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            "--system" if inline.is_none() => {
                if self.system {
                    return Err("duplicate option '--system'".into());
                }
                self.system = true;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if self.system && (self.socket.is_some() || self.url.is_some()) {
            return Err("--system cannot be combined with --unix-socket or --url".into());
        }
        #[cfg(unix)]
        if self.socket.is_some() && self.url.is_some() {
            return Err("--unix-socket and --url cannot be used together".into());
        }
        Ok(())
    }

    pub(crate) fn resolve_endpoint(&self) -> io::Result<Endpoint> {
        let env_url = std::env::var("MYGO_URL").ok().filter(|s| !s.trim().is_empty());
        let env_token = std::env::var("MYGO_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let explicit_token = self.token.clone().or(env_token);

        #[cfg(unix)]
        let use_local_socket = self.socket.is_some();
        #[cfg(not(unix))]
        let use_local_socket = false;

        if let Some(url) = self
            .url
            .clone()
            .or_else(|| (!use_local_socket).then_some(env_url).flatten())
        {
            return Ok(Endpoint {
                base_url: url.trim_end_matches('/').to_owned(),
                token: explicit_token,
            });
        }

        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            let info = if let Some(path) = &self.socket {
                crate::socket::query_runtime(path)
                    .and_then(|info| {
                        info.ok_or_else(|| {
                            io::Error::other("daemon did not provide runtime information")
                        })
                    })
                    .map_err(|e| {
                        io::Error::new(e.kind(), format!("query {}: {e}", path.display()))
                    })?
            } else {
                let scope = if self.system {
                    crate::install::Scope::System
                } else {
                    crate::install::Scope::User
                };
                crate::service::webui_runtime(scope).map_err(|e| {
                    if self.system && e.kind() == io::ErrorKind::PermissionDenied {
                        io::Error::new(
                            e.kind(),
                            format!("{e}; try running with sudo or pass --url and --token"),
                        )
                    } else {
                        io::Error::new(
                            e.kind(),
                            format!("{e} (start the daemon with 'mygo daemon' or pass --url)"),
                        )
                    }
                })?
            };
            let addr = normalize_local_addr(info.listen);
            Ok(Endpoint {
                base_url: format!("http://{addr}"),
                token: explicit_token.or(Some(info.token)),
            })
        }

        #[cfg(windows)]
        {
            let info = crate::service::runtime(crate::install::Scope::User).map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("{e} (start the service or pass --url and --token)"),
                )
            })?;
            let addr = normalize_local_addr(info.listen);
            Ok(Endpoint {
                base_url: format!("http://{addr}"),
                token: explicit_token.or(Some(info.token)),
            })
        }

        #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
        Err(io::Error::other(
            "pass --url <URL> (and --token <TOKEN>) to connect to a MyGo daemon on this platform",
        ))
    }
}

pub(crate) fn normalize_local_addr(mut addr: SocketAddr) -> SocketAddr {
    if addr.ip().is_unspecified() {
        addr = SocketAddr::new(
            match addr.ip() {
                IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
                IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
            },
            addr.port(),
        );
    }
    addr
}

impl Options {
    fn resolve_prompt(&self) -> io::Result<Option<String>> {
        if self.prompt_parts.len() == 1 && self.prompt_parts[0] == "-" {
            let mut buf = String::new();
            io::stdin().read_to_string(&mut buf)?;
            let trimmed = buf.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "empty prompt from stdin",
                ));
            }
            return Ok(Some(trimmed.to_owned()));
        }
        if !self.prompt_parts.is_empty() {
            return Ok(Some(self.prompt_parts.join(" ")));
        }
        if !io::stdin().is_terminal() {
            let mut buf = String::new();
            io::stdin().read_to_string(&mut buf)?;
            let trimmed = buf.trim_end_matches(['\r', '\n']);
            if !trimmed.is_empty() {
                return Ok(Some(trimmed.to_owned()));
            }
        }
        if self.session.is_some() {
            return Ok(None);
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "prompt required (pass arguments, pipe stdin, or attach with --session <ID>)",
        ))
    }

    pub fn run(self) -> ExitCode {
        let prompt = match self.resolve_prompt() {
            Ok(p) => p,
            Err(e) => {
                eprintln!("{} {e}", Style::stderr().error("error:"));
                return ExitCode::from(2);
            }
        };
        let endpoint = match self.connect.resolve_endpoint() {
            Ok(ep) => ep,
            Err(e) => {
                eprintln!("{} {e}", Style::stderr().error("error:"));
                return ExitCode::FAILURE;
            }
        };
        match run_cli_async(exec_async(self, endpoint, prompt)) {
            Ok(code) => code,
            Err(e) => {
                eprintln!("{} {e}", Style::stderr().error("error:"));
                ExitCode::FAILURE
            }
        }
    }
}

#[derive(Deserialize)]
struct ModelSummary {
    id: String,
    model_key: String,
}

#[derive(Deserialize)]
struct SessionSummary {
    id: String,
    status: String,
    #[serde(default)]
    last_error: String,
    model_id: String,
}

#[derive(Deserialize)]
struct ApiErrorBody {
    error: String,
}

pub(crate) struct ApiClient {
    http: reqwest::Client,
    base_url: String,
    token: Option<String>,
}

impl ApiClient {
    pub(crate) fn new(endpoint: Endpoint, timeout: Option<Duration>) -> Result<Self, String> {
        let mut builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::none());
        if let Some(t) = timeout {
            builder = builder.timeout(t);
        }
        let http = builder
            .build()
            .map_err(|e| format!("init HTTP client: {e}"))?;
        Ok(Self {
            http,
            base_url: endpoint.base_url,
            token: endpoint.token,
        })
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut req = self.http.request(method, format!("{}{path}", self.base_url));
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        req
    }

    async fn read_api_error(res: reqwest::Response) -> String {
        let status = res.status();
        let body = res.text().await.unwrap_or_default();
        if let Ok(parsed) = serde_json::from_str::<ApiErrorBody>(&body)
            && !parsed.error.trim().is_empty()
        {
            return format!("HTTP {status}: {}", parsed.error);
        }
        let trimmed = body.trim();
        if trimmed.is_empty() {
            format!("HTTP {status}")
        } else {
            format!("HTTP {status}: {trimmed}")
        }
    }

    pub(crate) async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
    ) -> Result<T, String> {
        let res = self
            .request(reqwest::Method::GET, path)
            .send()
            .await
            .map_err(|e| format!("GET {path} failed: {e}"))?;
        if !res.status().is_success() {
            return Err(Self::read_api_error(res).await);
        }
        let bytes = res
            .bytes()
            .await
            .map_err(|e| format!("read GET {path}: {e}"))?;
        serde_json::from_slice::<T>(&bytes).map_err(|e| format!("decode GET {path}: {e}"))
    }

    pub(crate) async fn send_json<T: serde::de::DeserializeOwned>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: &Value,
    ) -> Result<T, String> {
        let bytes = self.send_raw(method.clone(), path, Some(body)).await?;
        serde_json::from_slice::<T>(&bytes).map_err(|e| format!("decode {method} {path}: {e}"))
    }

    pub(crate) async fn send_opt_value(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Option<Value>, String> {
        let bytes = self.send_raw(method.clone(), path, body).await?;
        if bytes.is_empty() {
            return Ok(None);
        }
        serde_json::from_slice::<Value>(&bytes)
            .map(Some)
            .map_err(|e| format!("decode {method} {path}: {e}"))
    }

    async fn send_raw(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<axum::body::Bytes, String> {
        let mut req = self.request(method.clone(), path);
        if let Some(b) = body {
            let encoded =
                serde_json::to_vec(b).map_err(|e| format!("encode {method} {path}: {e}"))?;
            req = req
                .header("Content-Type", "application/json")
                .body(encoded);
        }
        let res = req
            .send()
            .await
            .map_err(|e| format!("{method} {path} failed: {e}"))?;
        if !res.status().is_success() {
            return Err(Self::read_api_error(res).await);
        }
        res.bytes()
            .await
            .map_err(|e| format!("read {method} {path}: {e}"))
    }

    async fn soft_pause(&self, sid: &str) {
        let path = format!("/sessions/{sid}/run?mode=soft");
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            self.request(reqwest::Method::DELETE, &path).send(),
        )
        .await;
    }
}

async fn resolve_model_id(client: &ApiClient, spec: Option<&str>) -> Result<String, String> {
    if let Some(s) = spec
        && s.starts_with("mdl_")
    {
        return Ok(s.to_owned());
    }
    let models: Vec<ModelSummary> = client.get_json("/models").await?;
    match spec {
        None => match models.as_slice() {
            [] => Err(
                "no available models configured on the daemon; add a provider/model first or pass --model"
                    .into(),
            ),
            [only] => Ok(only.id.clone()),
            many => {
                let list: Vec<String> = many
                    .iter()
                    .take(10)
                    .map(|m| format!("{} ({})", m.model_key, m.id))
                    .collect();
                Err(format!(
                    "multiple models available; pass --model <ID_OR_KEY>: {}",
                    list.join(", ")
                ))
            }
        },
        Some(target) => {
            let exact: Vec<&ModelSummary> = models
                .iter()
                .filter(|m| m.id == target || m.model_key == target)
                .collect();
            match exact.as_slice() {
                [only] => Ok(only.id.clone()),
                [] => {
                    let ci: Vec<&ModelSummary> = models
                        .iter()
                        .filter(|m| m.model_key.eq_ignore_ascii_case(target))
                        .collect();
                    if ci.len() == 1 {
                        return Ok(ci[0].id.clone());
                    }
                    Err(format!(
                        "model {target:?} not found; run against /models or pass a valid model ID/key"
                    ))
                }
                many => {
                    let ids: Vec<&str> = many.iter().map(|m| m.id.as_str()).collect();
                    Err(format!(
                        "model key {target:?} is ambiguous ({}); pass an explicit mdl_... ID",
                        ids.join(", ")
                    ))
                }
            }
        }
    }
}

fn default_title(prompt: &str) -> String {
    let mut out = String::with_capacity(prompt.len().min(80));
    let mut space = false;
    for ch in prompt.chars() {
        if out.len() == 80 {
            break;
        }
        if ch.is_whitespace() {
            space = !out.is_empty();
            continue;
        }
        if space {
            out.push(' ');
            space = false;
        }
        if out.len() + ch.len_utf8() > 80 {
            break;
        }
        out.push(ch);
    }
    out
}

fn json_line(out: &mut impl Write, value: &impl serde::Serialize) {
    let _ = serde_json::to_writer(&mut *out, value);
    let _ = out.write_all(b"\n");
    let _ = out.flush();
}

fn emit_json_line(value: &Value) {
    json_line(&mut io::stdout().lock(), value);
}

fn extract_assistant_text(payload: &Value) -> String {
    let mut text = String::new();
    if let Some(parts) = payload.get("content").and_then(Value::as_array) {
        for part in parts {
            let piece = match part.get("type").and_then(Value::as_str) {
                Some("output_text" | "text") => part.get("text").and_then(Value::as_str),
                Some("refusal") => part.get("refusal").and_then(Value::as_str),
                _ => None,
            };
            if let Some(piece) = piece {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(piece);
            }
        }
    } else if let Some(s) = payload.get("content").and_then(Value::as_str) {
        text.push_str(s);
    }
    text
}

enum RunOutcome {
    Idle,
    Paused(String),
    Timeout,
    Interrupted(u8),
    StreamError(String),
}

struct HumanPrinter {
    out: io::StdoutLock<'static>,
    streamed_text_calls: HashSet<String>,
    wrote_stdout: bool,
    last_stdout_newline: bool,
}

impl HumanPrinter {
    fn new() -> Self {
        Self {
            out: io::stdout().lock(),
            streamed_text_calls: HashSet::new(),
            wrote_stdout: false,
            last_stdout_newline: true,
        }
    }

    fn write_stdout_text(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        let _ = self.out.write_all(text.as_bytes());
        let _ = self.out.flush();
        self.wrote_stdout = true;
        self.last_stdout_newline = text.ends_with('\n');
    }

    fn ensure_stdout_newline(&mut self) {
        if self.wrote_stdout && !self.last_stdout_newline {
            let _ = self.out.write_all(b"\n");
            let _ = self.out.flush();
            self.last_stdout_newline = true;
        }
    }

    fn handle_event(&mut self, event: &str, data: &Value) {
        match event {
            "item.delta" => {
                if data["field"].as_str() == Some("text")
                    && let Some(delta) = data["delta"].as_str()
                {
                    if let Some(cid) = data["llm_call_id"].as_str()
                        && !self.streamed_text_calls.contains(cid)
                    {
                        self.streamed_text_calls.insert(cid.to_owned());
                    }
                    self.write_stdout_text(delta);
                }
            }
            "item.started" => {
                if data["kind"].as_str() == Some("function_call") {
                    let name = data["name"].as_str().unwrap_or("tool");
                    self.ensure_stdout_newline();
                    eprintln!("{} {name}", Style::stderr().dim("[tool]"));
                }
            }
            "item.saved" => {
                if data["kind"].as_str() == Some("assistant_message") {
                    let already = data["llm_call_id"]
                        .as_str()
                        .is_some_and(|cid| self.streamed_text_calls.contains(cid));
                    if !already {
                        let text = extract_assistant_text(&data["payload"]);
                        if !text.is_empty() {
                            self.write_stdout_text(&text);
                        }
                    }
                }
            }
            "attempt.retry" => {
                let attempt = data["attempt"].as_u64().unwrap_or(1);
                let reason = data["reason"].as_str().unwrap_or("transient error");
                let backoff_ms = data["backoff_ms"].as_i64().unwrap_or(0);
                self.ensure_stdout_newline();
                eprintln!(
                    "{} {reason} ({backoff_ms}ms)",
                    Style::stderr().dim(&format!("[retry #{attempt}]"))
                );
            }
            _ => {}
        }
    }
}

async fn exec_async(options: Options, endpoint: Endpoint, prompt: Option<String>) -> ExitCode {
    let client = match ApiClient::new(endpoint, None) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{} {e}", Style::stderr().error("error:"));
            return ExitCode::FAILURE;
        }
    };

    // 1. Create or attach/patch session
    let (session, created) = match &options.session {
        None => {
            let model_id = match resolve_model_id(&client, options.model.as_deref()).await {
                Ok(id) => id,
                Err(e) => {
                    eprintln!("{} {e}", Style::stderr().error("error:"));
                    return ExitCode::FAILURE;
                }
            };
            let mut body = Map::new();
            body.insert("model_id".into(), json!(model_id));
            if let Some(ref effort) = options.reasoning {
                body.insert("reasoning_effort".into(), json!(effort));
            }
            if let Some(ref ttl) = options.cache_ttl {
                body.insert("cache_ttl".into(), json!(ttl));
            }
            let title = options
                .title
                .clone()
                .or_else(|| prompt.as_deref().map(default_title))
                .unwrap_or_default();
            if !title.is_empty() {
                body.insert("title".into(), json!(title));
            }
            match client
                .send_json::<SessionSummary>(
                    reqwest::Method::POST,
                    "/sessions",
                    &Value::Object(body),
                )
                .await
            {
                Ok(s) => (s, true),
                Err(e) => {
                    eprintln!("{} create session: {e}", Style::stderr().error("error:"));
                    return ExitCode::FAILURE;
                }
            }
        }
        Some(sid) => {
            let mut patch = Map::new();
            if let Some(ref spec) = options.model {
                match resolve_model_id(&client, Some(spec)).await {
                    Ok(id) => {
                        patch.insert("model_id".into(), json!(id));
                    }
                    Err(e) => {
                        eprintln!("{} {e}", Style::stderr().error("error:"));
                        return ExitCode::FAILURE;
                    }
                }
            }
            if let Some(ref effort) = options.reasoning {
                patch.insert("reasoning_effort".into(), json!(effort));
            }
            if let Some(ref ttl) = options.cache_ttl {
                patch.insert("cache_ttl".into(), json!(ttl));
            }
            if let Some(ref title) = options.title {
                patch.insert("title".into(), json!(title));
            }
            let path = format!("/sessions/{sid}");
            let res = if patch.is_empty() {
                client.get_json::<SessionSummary>(&path).await
            } else {
                client
                    .send_json::<SessionSummary>(
                        reqwest::Method::PATCH,
                        &path,
                        &Value::Object(patch),
                    )
                    .await
            };
            match res {
                Ok(s) => (s, false),
                Err(e) => {
                    eprintln!("{} session {sid}: {e}", Style::stderr().error("error:"));
                    return ExitCode::FAILURE;
                }
            }
        }
    };

    let sid = session.id.clone();
    if options.json {
        emit_json_line(&json!({
            "type": "session",
            "session_id": sid,
            "model_id": session.model_id,
            "created": created,
        }));
    } else {
        eprintln!(
            "{} session {sid} ({})",
            Style::stderr().dim("[mygo]"),
            session.model_id
        );
    }

    // 2. Enqueue prompt message (if provided)
    if let Some(text) = prompt {
        let msg_path = format!("/sessions/{sid}/messages");
        let payload = json!({"content": [{"type": "text", "text": text}]});
        if let Err(e) = client
            .send_json::<Value>(reqwest::Method::POST, &msg_path, &payload)
            .await
        {
            eprintln!("{} enqueue message: {e}", Style::stderr().error("error:"));
            return ExitCode::FAILURE;
        }
    }

    // 3. Subscribe to SSE BEFORE triggering PUT /run so fast completions are never missed
    let events_path = format!("/sessions/{sid}/events");
    let sse_res = match client
        .request(reqwest::Method::GET, &events_path)
        .header("Accept", "text/event-stream")
        .send()
        .await
    {
        Ok(res) if res.status().is_success() => res,
        Ok(res) => {
            let err = ApiClient::read_api_error(res).await;
            eprintln!(
                "{} subscribe events: {err}",
                Style::stderr().error("error:")
            );
            return ExitCode::FAILURE;
        }
        Err(e) => {
            eprintln!("{} subscribe events: {e}", Style::stderr().error("error:"));
            return ExitCode::FAILURE;
        }
    };

    // 4. Start (or resume) the session run
    let run_path = format!("/sessions/{sid}/run");
    let run_body = match &options.node {
        Some(node) => json!({"node": node}),
        None => json!({}),
    };
    let started: SessionSummary = match client
        .send_json(reqwest::Method::PUT, &run_path, &run_body)
        .await
    {
        Ok(s) => s,
        Err(e) => {
            eprintln!("{} start run: {e}", Style::stderr().error("error:"));
            return ExitCode::FAILURE;
        }
    };

    if started.status == "idle" {
        if options.json {
            emit_json_line(&json!({
                "type": "result",
                "session_id": sid,
                "status": "idle",
            }));
        }
        return ExitCode::SUCCESS;
    }
    if started.status == "paused" {
        if options.json {
            emit_json_line(&json!({
                "type": "result",
                "session_id": sid,
                "status": "paused",
                "error": started.last_error,
            }));
        } else {
            eprintln!(
                "{} session paused: {}",
                Style::stderr().error("error:"),
                started.last_error
            );
        }
        return ExitCode::FAILURE;
    }

    // 5. Stream SSE events until session settles, times out, or receives SIGINT/SIGTERM
    let byte_stream = sse_res.bytes_stream().map_err(io::Error::other);
    let mut lines = FramedRead::new(
        StreamReader::new(byte_stream),
        crate::model::SseLines::new(SSE_LINE_LIMIT),
    );
    let mut printer = HumanPrinter::new();
    let deadline = options.timeout.map(|d| tokio::time::Instant::now() + d);

    #[cfg(unix)]
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();

    let mut cur_event = String::new();
    let mut cur_data = String::new();

    let outcome = loop {
        let next_line = tokio::select! {
            biased;
            _ = tokio::signal::ctrl_c() => {
                break RunOutcome::Interrupted(EXIT_SIGINT);
            }
            _ = async {
                #[cfg(unix)]
                if let Some(sig) = sigterm.as_mut() {
                    let _ = sig.recv().await;
                    return;
                }
                std::future::pending::<()>().await
            } => {
                #[cfg(unix)]
                break RunOutcome::Interrupted(EXIT_SIGTERM);
                #[cfg(not(unix))]
                unreachable!()
            }
            _ = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => {
                break RunOutcome::Timeout;
            }
            line = lines.next() => line,
        };

        let line = match next_line {
            Some(Ok(l)) => l,
            Some(Err(e)) => break RunOutcome::StreamError(format!("SSE read error: {e}")),
            None => {
                // Stream closed cleanly; verify final session status once.
                let path = format!("/sessions/{sid}");
                match client.get_json::<SessionSummary>(&path).await {
                    Ok(s) if s.status == "idle" => break RunOutcome::Idle,
                    Ok(s) if s.status == "paused" => break RunOutcome::Paused(s.last_error),
                    Ok(s) => {
                        break RunOutcome::StreamError(format!(
                            "event stream closed while session was {}",
                            s.status
                        ));
                    }
                    Err(e) => break RunOutcome::StreamError(e),
                }
            }
        };

        let Ok(line) = std::str::from_utf8(&line) else {
            break RunOutcome::StreamError("SSE read error: Unable to decode input as UTF8".into());
        };
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.is_empty() {
            if cur_data.is_empty() {
                cur_event.clear();
                continue;
            }
            let event_name = if cur_event.is_empty() {
                "message"
            } else {
                cur_event.as_str()
            };
            if !options.json
                && !matches!(
                    event_name,
                    "session.status"
                        | "item.delta"
                        | "item.started"
                        | "item.saved"
                        | "attempt.retry"
                )
            {
                cur_event.clear();
                cur_data.clear();
                continue;
            }
            let parsed = serde_json::from_str::<Value>(&cur_data)
                .unwrap_or_else(|_| Value::String(cur_data.clone()));
            if options.json {
                #[derive(serde::Serialize)]
                struct Line<'a> {
                    data: &'a Value,
                    event: &'a str,
                    r#type: &'static str,
                }
                json_line(
                    &mut printer.out,
                    &Line {
                        data: &parsed,
                        event: event_name,
                        r#type: "event",
                    },
                );
            } else {
                printer.handle_event(event_name, &parsed);
            }

            if event_name == "session.status" {
                match parsed["status"].as_str() {
                    Some("idle") => break RunOutcome::Idle,
                    Some("paused") => {
                        let reason = parsed["reason"].as_str().unwrap_or("").to_owned();
                        break RunOutcome::Paused(reason);
                    }
                    _ => {}
                }
            }
            cur_event.clear();
            cur_data.clear();
            continue;
        }
        if line.starts_with(':') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("event:") {
            cur_event.clear();
            cur_event.push_str(rest.strip_prefix(' ').unwrap_or(rest));
        } else if let Some(rest) = line.strip_prefix("data:") {
            if !cur_data.is_empty() {
                cur_data.push('\n');
            }
            cur_data.push_str(rest.strip_prefix(' ').unwrap_or(rest));
        }
    };

    if !options.json {
        printer.ensure_stdout_newline();
    }

    match outcome {
        RunOutcome::Idle => {
            if options.json {
                emit_json_line(&json!({
                    "type": "result",
                    "session_id": sid,
                    "status": "idle",
                }));
            }
            ExitCode::SUCCESS
        }
        RunOutcome::Paused(reason) => {
            if options.json {
                emit_json_line(&json!({
                    "type": "result",
                    "session_id": sid,
                    "status": "paused",
                    "error": reason,
                }));
            } else if !reason.is_empty() {
                eprintln!(
                    "{} session paused: {reason}",
                    Style::stderr().error("error:")
                );
            } else {
                eprintln!("{} session paused", Style::stderr().error("error:"));
            }
            ExitCode::FAILURE
        }
        RunOutcome::Timeout => {
            client.soft_pause(&sid).await;
            if options.json {
                emit_json_line(&json!({
                    "type": "result",
                    "session_id": sid,
                    "status": "timeout",
                    "error": "timed out; soft pause requested",
                }));
            } else {
                eprintln!(
                    "{} timed out; soft pause requested for {sid}",
                    Style::stderr().error("error:")
                );
            }
            ExitCode::from(EXIT_TIMEOUT)
        }
        RunOutcome::Interrupted(code) => {
            client.soft_pause(&sid).await;
            if options.json {
                emit_json_line(&json!({
                    "type": "result",
                    "session_id": sid,
                    "status": "interrupted",
                }));
            } else {
                eprintln!(
                    "{} interrupted; soft pause requested for {sid}",
                    Style::stderr().dim("[mygo]")
                );
            }
            ExitCode::from(code)
        }
        RunOutcome::StreamError(msg) => {
            if options.json {
                emit_json_line(&json!({
                    "type": "result",
                    "session_id": sid,
                    "status": "error",
                    "error": msg,
                }));
            } else {
                eprintln!("{} {msg}", Style::stderr().error("error:"));
            }
            ExitCode::FAILURE
        }
    }
}
