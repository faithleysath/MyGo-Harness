use super::{WIRE_LIMIT, oauth, stdio::StdioTransport};
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde_json::{Map, Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{runtime::Handle, sync::Mutex, time::Instant};

pub(super) const KNOWN_VERSIONS: &[&str] =
    &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

#[derive(Clone, Debug)]
pub(super) enum McpError {
    Protocol { code: i64, message: String },
    AuthRequired,
    RefresherOffline(String),
    RefreshRetry,
    SessionExpired,
    HttpStatus(u16),
    ResponseTooLarge(usize),
    UnexpectedContentType,
    ConnectFailed,
    TimedOut,
    NoCompatibleProtocolVersion,
    TransportClosed,
    TransportClosedWithDetail(String),
    InvalidResponse,
}

impl McpError {
    pub(super) fn is_auth_required(&self) -> bool {
        matches!(self, Self::AuthRequired)
    }

    pub(super) fn should_retire(&self) -> bool {
        matches!(
            self,
            Self::TransportClosed
                | Self::TransportClosedWithDetail(_)
                | Self::SessionExpired
                | Self::ConnectFailed
        )
    }
}

pub(super) struct ListCap {
    pub list_changed: bool,
}

pub(super) struct ServerCapabilities {
    pub tools: Option<ListCap>,
    pub resources: Option<ListCap>,
    pub prompts: Option<ListCap>,
}

impl ServerCapabilities {
    fn from_json(caps: Option<&Value>) -> Self {
        let list_cap = |key: &str| {
            caps.and_then(|c| c.get(key))
                .and_then(Value::as_object)
                .map(|obj| ListCap {
                    list_changed: obj
                        .get("listChanged")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                })
        };
        Self {
            tools: list_cap("tools"),
            resources: list_cap("resources"),
            prompts: list_cap("prompts"),
        }
    }
}

pub(super) struct ServerInfo {
    pub protocol_version: String,
    pub capabilities: ServerCapabilities,
}

enum Transport {
    Http(HttpTransport),
    Stdio(StdioTransport),
}

struct HttpInner {
    http: oauth::HttpClient,
    url: String,
    headers: HashMap<HeaderName, HeaderValue>,
    session_id: std::sync::RwLock<Option<String>>,
    protocol_version: std::sync::RwLock<Option<String>>,
    closed: AtomicBool,
    delete_sent: AtomicBool,
    cache_epoch: Arc<AtomicU64>,
}

struct HttpTransport {
    inner: Arc<HttpInner>,
    runtime: Handle,
}

impl Drop for HttpTransport {
    fn drop(&mut self) {
        self.inner.closed.store(true, Ordering::Release);
        if self.inner.session_id.read().unwrap().is_some()
            && !self.inner.delete_sent.load(Ordering::Acquire)
        {
            self.runtime
                .spawn(delete_session(self.inner.clone(), Duration::from_secs(5)));
        }
    }
}

struct CacheEntry {
    key: (&'static str, Option<String>),
    expires_at: Instant,
    val: Arc<Value>,
    bytes: usize,
}

#[derive(Default)]
struct ResponseCache {
    epoch: u64,
    entries: Vec<CacheEntry>,
}

impl ResponseCache {
    fn sync_epoch(&mut self, epoch: u64) {
        if epoch > self.epoch {
            self.epoch = epoch;
            self.entries.clear();
        }
    }

    fn get(&mut self, epoch: u64, key: &(&'static str, Option<String>)) -> Option<Arc<Value>> {
        self.sync_epoch(epoch);
        if epoch < self.epoch {
            return None;
        }
        let now = Instant::now();
        self.entries.retain(|entry| entry.expires_at > now);
        self.entries
            .iter()
            .find(|entry| &entry.key == key)
            .map(|entry| entry.val.clone())
    }

    fn insert(
        &mut self,
        req_epoch: u64,
        cur_epoch: u64,
        key: (&'static str, Option<String>),
        val: Arc<Value>,
        size: usize,
    ) {
        self.sync_epoch(cur_epoch);
        if req_epoch != cur_epoch || cur_epoch != self.epoch {
            return;
        }
        let now = Instant::now();
        self.entries.retain(|entry| entry.expires_at > now);
        let expires_at = now + Duration::from_secs(5);
        let bytes = size + key.1.as_ref().map_or(0, String::capacity);
        self.entries.retain(|entry| entry.key != key);
        if bytes > super::BYTE_LIMIT {
            return;
        }
        while self.entries.len() >= 4
            || bytes + self.entries.iter().map(|e| e.bytes).sum::<usize>() > super::BYTE_LIMIT
        {
            self.entries.remove(0);
        }
        self.entries.push(CacheEntry {
            key,
            expires_at,
            bytes,
            val,
        });
    }
}

pub(super) struct Client {
    transport: Transport,
    info: ServerInfo,
    next_id: AtomicU64,
    cache: Option<Mutex<ResponseCache>>,
    cache_epoch: Arc<AtomicU64>,
}

pub(super) fn parse_rpc_message(mut msg: Value) -> Result<Value, McpError> {
    if let Some(err) = msg.get("error") {
        let Some(obj) = err.as_object() else {
            return Err(McpError::InvalidResponse);
        };
        let code = obj.get("code").and_then(Value::as_i64).unwrap_or(-32603);
        let message = obj
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        return Err(McpError::Protocol { code, message });
    }
    msg.get_mut("result")
        .map(Value::take)
        .ok_or(McpError::InvalidResponse)
}

fn check_rpc_error(body: &[u8]) -> Result<(), McpError> {
    if let Ok(msg) = serde_json::from_slice::<Value>(body)
        && msg.get("error").is_some()
    {
        parse_rpc_message(msg)?;
    }
    Ok(())
}

fn classify_reqwest_error(err: reqwest::Error) -> McpError {
    if let Some(status) = err.status() {
        return McpError::HttpStatus(status.as_u16());
    }
    if err.is_connect() {
        return McpError::ConnectFailed;
    }
    if err.is_timeout() {
        return McpError::TimedOut;
    }
    McpError::TransportClosed
}

fn content_type_is(headers: &HeaderMap, expected: &str) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(';').next())
        .is_some_and(|essence| essence.trim().eq_ignore_ascii_case(expected))
}

async fn read_bounded(mut response: reqwest::Response) -> Result<Vec<u8>, McpError> {
    if response
        .content_length()
        .is_some_and(|len| len > WIRE_LIMIT as u64)
    {
        return Err(McpError::ResponseTooLarge(WIRE_LIMIT));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(classify_reqwest_error)? {
        if chunk.len() > WIRE_LIMIT - body.len() {
            return Err(McpError::ResponseTooLarge(WIRE_LIMIT));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[derive(Default)]
struct SseDecoder {
    line: Vec<u8>,
    event_data: Vec<u8>,
    has_data: bool,
    pending_cr: bool,
}

impl SseDecoder {
    fn handle_line(&mut self, out: &mut Vec<Vec<u8>>) -> Result<(), McpError> {
        if self.line.is_empty() {
            if self.has_data {
                self.has_data = false;
                out.push(std::mem::take(&mut self.event_data));
            }
            return Ok(());
        }
        if let Some(val) = self.line.strip_prefix(b"data:") {
            let val = val.strip_prefix(b" ").unwrap_or(val);
            let extra = val.len() + usize::from(self.has_data);
            if extra > WIRE_LIMIT - self.event_data.len() {
                return Err(McpError::ResponseTooLarge(WIRE_LIMIT));
            }
            if self.has_data {
                self.event_data.push(b'\n');
            }
            self.event_data.extend_from_slice(val);
            self.has_data = true;
        }
        self.line.clear();
        Ok(())
    }

    fn push(&mut self, mut chunk: &[u8]) -> Result<Vec<Vec<u8>>, McpError> {
        let mut out = Vec::new();
        if self.pending_cr {
            self.pending_cr = false;
            if let Some(rest) = chunk.strip_prefix(b"\n") {
                chunk = rest;
            }
        }
        while !chunk.is_empty() {
            if let Some(pos) = chunk.iter().position(|&b| b == b'\n' || b == b'\r') {
                let slice = &chunk[..pos];
                if slice.len() > WIRE_LIMIT - self.line.len() {
                    return Err(McpError::ResponseTooLarge(WIRE_LIMIT));
                }
                self.line.extend_from_slice(slice);
                let delim = chunk[pos];
                chunk = &chunk[pos + 1..];
                if delim == b'\r' {
                    if let Some(rest) = chunk.strip_prefix(b"\n") {
                        chunk = rest;
                    } else if chunk.is_empty() {
                        self.pending_cr = true;
                    }
                }
                self.handle_line(&mut out)?;
            } else {
                if chunk.len() > WIRE_LIMIT - self.line.len() {
                    return Err(McpError::ResponseTooLarge(WIRE_LIMIT));
                }
                self.line.extend_from_slice(chunk);
                break;
            }
        }
        Ok(out)
    }

    fn finish(mut self) -> Result<Option<Vec<u8>>, McpError> {
        let mut out = Vec::new();
        if !self.line.is_empty() {
            self.handle_line(&mut out)?;
        }
        if self.has_data {
            out.push(self.event_data);
        }
        Ok(out.into_iter().next())
    }
}

pub(super) enum IncomingRpc {
    Response { id: Option<u64>, message: Value },
    Reply(Value),
    Ignore,
}

impl IncomingRpc {
    pub(super) fn classify(message: Value, epoch: &AtomicU64) -> Self {
        let Some(method) = message["method"].as_str() else {
            return Self::Response {
                id: message["id"].as_u64(),
                message,
            };
        };
        if !message["id"].is_null() {
            let id = &message["id"];
            return Self::Reply(if method == "ping" {
                json!({"jsonrpc":"2.0","id":id,"result":{}})
            } else {
                json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"method not found"}})
            });
        }
        if matches!(
            method,
            "notifications/tools/list_changed"
                | "notifications/prompts/list_changed"
                | "notifications/resources/list_changed"
        ) {
            epoch.fetch_add(1, Ordering::Release);
        }
        Self::Ignore
    }

    fn http_response(self, expected: u64) -> Option<Result<Value, McpError>> {
        match self {
            Self::Response { id, message }
                if id == Some(expected) || (id.is_none() && message.get("error").is_some()) =>
            {
                Some(parse_rpc_message(message))
            }
            _ => None,
        }
    }
}

async fn delete_session(inner: Arc<HttpInner>, timeout: Duration) {
    inner.closed.store(true, Ordering::Release);
    if inner.delete_sent.swap(true, Ordering::AcqRel) {
        return;
    }
    let Some(sid) = inner.session_id.read().unwrap().clone() else {
        return;
    };
    let ver = inner.protocol_version.read().unwrap().clone();
    let _ = tokio::time::timeout(timeout, async {
        let Ok(token) = inner.http.acquire_token(&inner.url).await else {
            return;
        };
        let mut headers = HeaderMap::new();
        for (name, value) in &inner.headers {
            headers.insert(name, value.clone());
        }
        if let Ok(val) = HeaderValue::from_str(&sid) {
            headers.insert("mcp-session-id", val);
        }
        if let Some(ver) = ver.as_deref()
            && let Ok(val) = HeaderValue::from_str(ver)
        {
            headers.insert("mcp-protocol-version", val);
        }
        if let Some(t) = token.as_deref()
            && super::oauth::HttpClient::attach_bearer(&mut headers, t).is_err()
        {
            return;
        }
        let _ = inner
            .http
            .http
            .delete(&inner.url)
            .headers(headers)
            .send()
            .await;
    })
    .await;
}

impl HttpTransport {
    fn build_headers(&self) -> (HeaderMap, bool) {
        let mut headers = HeaderMap::new();
        for (name, value) in &self.inner.headers {
            headers.insert(name, value.clone());
        }
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("text/event-stream, application/json"),
        );
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

        let session = self.inner.session_id.read().unwrap().clone();
        let session_was_attached = session.is_some();
        if let Some(sid) = session
            && let Ok(val) = HeaderValue::from_str(&sid)
        {
            headers.insert("mcp-session-id", val);
        }

        if let Some(ver) = self.inner.protocol_version.read().unwrap().as_deref()
            && let Ok(val) = HeaderValue::from_str(ver)
        {
            headers.insert("mcp-protocol-version", val);
        }
        (headers, session_was_attached)
    }

    async fn post_reply(&self, payload: Vec<u8>) {
        if self.inner.closed.load(Ordering::Acquire) {
            return;
        }
        let Ok(token) = self.inner.http.acquire_token(&self.inner.url).await else {
            return;
        };
        let (mut headers, _) = self.build_headers();
        if let Some(t) = token.as_deref()
            && super::oauth::HttpClient::attach_bearer(&mut headers, t).is_err()
        {
            return;
        }
        let Ok(Ok(resp)) = tokio::time::timeout(
            Duration::from_secs(5),
            self.inner
                .http
                .http
                .post(&self.inner.url)
                .headers(headers)
                .body(payload)
                .send(),
        )
        .await
        else {
            return;
        };
        if resp.status() == reqwest::StatusCode::UNAUTHORIZED {
            self.inner.http.on_unauthorized(token).await;
        }
    }

    async fn handle_sse_message(
        &self,
        msg: Value,
        expected_id: u64,
    ) -> Option<Result<Value, McpError>> {
        match IncomingRpc::classify(msg, &self.inner.cache_epoch) {
            IncomingRpc::Reply(reply) => {
                if let Ok(bytes) = serde_json::to_vec(&reply) {
                    self.post_reply(bytes).await;
                }
                None
            }
            other => other.http_response(expected_id),
        }
    }

    async fn post(
        &self,
        payload: Vec<u8>,
        expected_id: Option<u64>,
    ) -> Result<Option<Value>, McpError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(McpError::TransportClosed);
        }
        let request = self.inner.http.http.post(&self.inner.url).body(payload);
        let mut retried = false;
        let (response, session_was_attached) = loop {
            let token = self.inner.http.acquire_token(&self.inner.url).await?;
            let (mut headers, session_was_attached) = self.build_headers();
            if let Some(t) = token.as_deref() {
                super::oauth::HttpClient::attach_bearer(&mut headers, t)?;
            }

            let response = request
                .try_clone()
                .ok_or(McpError::InvalidResponse)?
                .headers(headers)
                .send()
                .await
                .map_err(classify_reqwest_error)?;
            if response.status() != reqwest::StatusCode::UNAUTHORIZED {
                break (response, session_was_attached);
            }
            let oauth = token.is_some();
            self.inner.http.on_unauthorized(token).await;
            if !oauth || retried {
                return Err(McpError::AuthRequired);
            }
            retried = true;
        };
        let status = response.status();
        if status == reqwest::StatusCode::FORBIDDEN
            && super::oauth::header_has_bearer_challenge(response.headers())
        {
            return Err(McpError::AuthRequired);
        }
        if status == reqwest::StatusCode::NOT_FOUND && session_was_attached {
            return Err(McpError::SessionExpired);
        }

        let is_json = content_type_is(response.headers(), "application/json");
        let is_sse = content_type_is(response.headers(), "text/event-stream");

        if !status.is_success() {
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS
                || status == reqwest::StatusCode::FORBIDDEN
                || !is_json
            {
                return Err(McpError::HttpStatus(status.as_u16()));
            }
            check_rpc_error(&read_bounded(response).await?)?;
            return Err(McpError::HttpStatus(status.as_u16()));
        }

        if let Some(sid) = response
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
        {
            *self.inner.session_id.write().unwrap() = Some(sid.to_owned());
        }

        if matches!(
            status,
            reqwest::StatusCode::ACCEPTED | reqwest::StatusCode::NO_CONTENT
        ) {
            return if expected_id.is_none() {
                Ok(None)
            } else {
                Err(McpError::InvalidResponse)
            };
        }

        let Some(expected_id) = expected_id else {
            if is_json {
                check_rpc_error(&read_bounded(response).await?)?;
            }
            return Ok(None);
        };

        if is_json {
            let body = read_bounded(response).await?;
            let msg =
                serde_json::from_slice::<Value>(&body).map_err(|_| McpError::InvalidResponse)?;
            return IncomingRpc::classify(msg, &self.inner.cache_epoch)
                .http_response(expected_id)
                .unwrap_or(Err(McpError::InvalidResponse))
                .map(Some);
        }

        if is_sse {
            let mut decoder = SseDecoder::default();
            let mut resp = response;
            while let Some(chunk) = resp.chunk().await.map_err(classify_reqwest_error)? {
                for event in decoder.push(&chunk)? {
                    if event.is_empty() {
                        continue;
                    }
                    if let Ok(msg) = serde_json::from_slice::<Value>(&event)
                        && let Some(res) = self.handle_sse_message(msg, expected_id).await
                    {
                        return res.map(Some);
                    }
                }
            }
            if let Some(event) = decoder.finish()?
                && !event.is_empty()
                && let Ok(msg) = serde_json::from_slice::<Value>(&event)
                && let Some(res) = self.handle_sse_message(msg, expected_id).await
            {
                return res.map(Some);
            }
            return Err(McpError::TransportClosed);
        }

        Err(McpError::UnexpectedContentType)
    }
}

impl Client {
    pub(super) async fn connect_http(
        version: &str,
        http: oauth::HttpClient,
        url: String,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<Self, McpError> {
        let cache_epoch = Arc::new(AtomicU64::new(0));
        let transport = Transport::Http(HttpTransport {
            inner: Arc::new(HttpInner {
                http,
                url,
                headers,
                session_id: std::sync::RwLock::new(None),
                protocol_version: std::sync::RwLock::new(None),
                closed: AtomicBool::new(false),
                delete_sent: AtomicBool::new(false),
                cache_epoch: cache_epoch.clone(),
            }),
            runtime: Handle::current(),
        });
        Self::handshake(version, transport, cache_epoch).await
    }

    pub(super) async fn connect_stdio(
        version: &str,
        spawned: super::stdio::SpawnedChild,
    ) -> Result<Self, McpError> {
        let cache_epoch = Arc::new(AtomicU64::new(0));
        let transport = Transport::Stdio(StdioTransport::start(spawned, cache_epoch.clone()));
        Self::handshake(version, transport, cache_epoch).await
    }

    async fn handshake(
        version: &str,
        transport: Transport,
        cache_epoch: Arc<AtomicU64>,
    ) -> Result<Self, McpError> {
        let mut client = Self {
            transport,
            info: ServerInfo {
                protocol_version: String::new(),
                capabilities: ServerCapabilities {
                    tools: None,
                    resources: None,
                    prompts: None,
                },
            },
            next_id: AtomicU64::new(1),
            cache: None,
            cache_epoch,
        };
        let init_params = json!({
            "protocolVersion": KNOWN_VERSIONS[0],
            "capabilities": {},
            "clientInfo": {
                "name": "mygo-harness",
                "version": version,
            }
        });
        let result = client.request("initialize", init_params).await?;
        let ver = result
            .get("protocolVersion")
            .and_then(Value::as_str)
            .unwrap_or(KNOWN_VERSIONS[0]);
        if !KNOWN_VERSIONS.contains(&ver) {
            return Err(McpError::NoCompatibleProtocolVersion);
        }
        let capabilities = ServerCapabilities::from_json(result.get("capabilities"));
        client.set_protocol_version(ver);
        client.notify("notifications/initialized", None).await?;
        let info = ServerInfo {
            protocol_version: ver.to_owned(),
            capabilities,
        };
        // Only stdio receives pushed list_changed notifications; HTTP has no GET SSE stream.
        let receives_notifications = matches!(client.transport, Transport::Stdio(_));
        let has_list_changed = [
            &info.capabilities.tools,
            &info.capabilities.resources,
            &info.capabilities.prompts,
        ]
        .into_iter()
        .any(|cap| cap.as_ref().is_some_and(|c| c.list_changed));
        client.info = info;
        if receives_notifications || !has_list_changed {
            client.cache = Some(Mutex::new(ResponseCache::default()));
        }
        Ok(client)
    }

    fn set_protocol_version(&self, ver: &str) {
        if let Transport::Http(http) = &self.transport {
            *http.inner.protocol_version.write().unwrap() = Some(ver.to_owned());
        }
    }

    pub(super) fn peer_info(&self) -> &ServerInfo {
        &self.info
    }

    pub(super) fn is_closed(&self) -> bool {
        match &self.transport {
            Transport::Http(http) => http.inner.closed.load(Ordering::Acquire),
            Transport::Stdio(stdio) => stdio.is_closed(),
        }
    }

    pub(super) fn stdio_pid(&self) -> Option<u32> {
        match &self.transport {
            Transport::Http(_) => None,
            Transport::Stdio(stdio) => stdio.pid(),
        }
    }

    pub(super) fn cancel(&self) {
        match &self.transport {
            Transport::Http(http) => http.inner.closed.store(true, Ordering::Release),
            Transport::Stdio(stdio) => stdio.cancel(),
        }
    }

    pub(super) async fn close(self, timeout: Duration) {
        match &self.transport {
            Transport::Http(http) => delete_session(http.inner.clone(), timeout).await,
            Transport::Stdio(stdio) => stdio.close(timeout).await,
        }
    }

    fn payload(&self, msg: &Value) -> Result<Vec<u8>, McpError> {
        if matches!(self.transport, Transport::Stdio(_)) {
            struct Line(Vec<u8>);
            impl std::io::Write for Line {
                fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                    self.0.reserve(bytes.len() + 1);
                    self.0.extend_from_slice(bytes);
                    Ok(bytes.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let mut line = Line(Vec::with_capacity(128));
            serde_json::to_writer(&mut line, msg).map_err(|_| McpError::InvalidResponse)?;
            line.0.push(b'\n');
            Ok(line.0)
        } else {
            serde_json::to_vec(msg).map_err(|_| McpError::InvalidResponse)
        }
    }

    async fn notify(&self, method: &str, params: Option<Value>) -> Result<(), McpError> {
        let mut msg = json!({"jsonrpc":"2.0","method":method});
        if let Some(p) = params {
            msg["params"] = p;
        }
        let payload = self.payload(&msg)?;
        match &self.transport {
            Transport::Http(http) => {
                http.post(payload, None).await?;
                Ok(())
            }
            Transport::Stdio(stdio) => stdio.notify(payload).await,
        }
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value, McpError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut msg = json!({"jsonrpc":"2.0","id":id,"method":method});
        msg["params"] = params;
        let payload = self.payload(&msg)?;
        match &self.transport {
            Transport::Http(http) => http
                .post(payload, Some(id))
                .await?
                .ok_or(McpError::InvalidResponse),
            Transport::Stdio(stdio) => stdio.request(id, payload).await,
        }
    }

    async fn list_cached(
        &self,
        method: &'static str,
        cursor: Option<String>,
    ) -> Result<Arc<Value>, McpError> {
        let key = (method, cursor.clone());
        let req_epoch = self.cache_epoch.load(Ordering::Acquire);
        if let Some(cache) = &self.cache
            && let Some(hit) = cache.lock().await.get(req_epoch, &key)
        {
            return Ok(hit);
        }
        let params = match cursor {
            Some(c) => json!({"cursor": c}),
            None => json!({}),
        };
        let result = Arc::new(self.request(method, params).await?);
        if let Some(cache) = &self.cache
            && let Some(size) = super::json_size(&result, super::BYTE_LIMIT)
        {
            let cur_epoch = self.cache_epoch.load(Ordering::Acquire);
            cache
                .lock()
                .await
                .insert(req_epoch, cur_epoch, key, result.clone(), size);
        }
        Ok(result)
    }

    pub(super) async fn list_tools(&self, cursor: Option<String>) -> Result<Arc<Value>, McpError> {
        self.list_cached("tools/list", cursor).await
    }

    pub(super) async fn list_resources(
        &self,
        cursor: Option<String>,
    ) -> Result<Arc<Value>, McpError> {
        self.list_cached("resources/list", cursor).await
    }

    pub(super) async fn list_resource_templates(
        &self,
        cursor: Option<String>,
    ) -> Result<Arc<Value>, McpError> {
        self.list_cached("resources/templates/list", cursor).await
    }

    pub(super) async fn read_resource(&self, uri: &str) -> Result<Value, McpError> {
        self.request("resources/read", json!({"uri": uri})).await
    }

    pub(super) async fn list_prompts(
        &self,
        cursor: Option<String>,
    ) -> Result<Arc<Value>, McpError> {
        self.list_cached("prompts/list", cursor).await
    }

    pub(super) async fn get_prompt(
        &self,
        name: &str,
        args: Option<Map<String, Value>>,
    ) -> Result<Value, McpError> {
        let params = match args {
            Some(args) => json!({"name": name, "arguments": args}),
            None => json!({"name": name}),
        };
        self.request("prompts/get", params).await
    }

    pub(super) async fn call_tool(
        &self,
        name: &str,
        args: Map<String, Value>,
    ) -> Result<Value, McpError> {
        self.request("tools/call", json!({"name": name, "arguments": args}))
            .await
    }
}
