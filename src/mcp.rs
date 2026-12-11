mod capabilities;
mod client;
mod config;
mod content;
pub(crate) mod diagnostics;
pub(crate) mod errors;
pub(crate) mod oauth;
mod shape;
mod stdio;
pub use config::routes;

use crate::{
    App, Error, Result,
    codemode::Reply,
    id::{BranchId, McpServerId, MessageId},
    store::Db,
};
use capabilities::AttemptError;
use client::{Client, McpError};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::OnceCell,
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;

// Media travels separately from the JSON returned to QuickJS. Base64 counts against the wire budget.
const BYTE_LIMIT: usize = 2 * 1024 * 1024;
const WIRE_LIMIT: usize = 16 * 1024 * 1024;
fn json_size(value: &Value, limit: usize) -> Option<usize> {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_sub(buf.len())
                .ok_or(std::io::ErrorKind::WriteZero)?;
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut left = Count(limit);
    serde_json::to_writer(&mut left, value).ok()?;
    Some(limit - left.0)
}

const MAX_CONNECTIONS: usize = 64;
const IDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const FAILURE_BACKOFF: Duration = Duration::from_secs(60);
const MAX_TRACKED_FAILURES: usize = 128;

struct ConnectFailure {
    at: Instant,
    revision: i64,
    reason: String,
}

#[derive(Default)]
struct Slot {
    client: OnceCell<Client>,
    retired: AtomicBool,
}
impl Slot {
    fn available(&self) -> bool {
        !self.retired.load(Ordering::Acquire) && self.client.get().is_none_or(|c| !c.is_closed())
    }
    fn check(&self) -> std::result::Result<(), String> {
        if self.available() {
            Ok(())
        } else {
            Err("MCP configuration changed or connection closed".into())
        }
    }
    fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }
}

// Owned by the database worker: admission and committed configuration changes are ordered.
// An in-flight operation retains its Arc while a replacement can open a fresh connection.
#[derive(Default)]
pub struct Connections {
    slots: HashMap<(BranchId, McpServerId), (Arc<Slot>, Instant)>,
    configs: std::collections::VecDeque<(McpServerId, Arc<config::Endpoint>, usize)>,
    failures: HashMap<McpServerId, ConnectFailure>,
    observed: shape::ObservedCache,
    oauth: oauth::Runtime,
}
impl Connections {
    fn oauth(&mut self) -> &mut oauth::Runtime {
        &mut self.oauth
    }
    pub(super) fn check_failure(
        &mut self,
        id: McpServerId,
        revision: i64,
        server_name: &str,
    ) -> Result<()> {
        let Some(entry) = self.failures.get(&id) else {
            return Ok(());
        };
        if entry.revision != revision {
            self.failures.remove(&id);
            return Ok(());
        }
        let elapsed = entry.at.elapsed();
        if elapsed >= FAILURE_BACKOFF {
            self.failures.remove(&id);
            return Ok(());
        }
        let age = elapsed.as_secs();
        let wait = FAILURE_BACKOFF.saturating_sub(elapsed).as_secs().max(1);
        Err(Error::internal(format!(
            "MCP server '{server_name}' connection failed {age}s ago: {} (retry in {wait}s or run POST /mcp/servers/{id}/test to retry now)",
            entry.reason
        )))
    }
    pub(super) fn record_failure(&mut self, id: McpServerId, revision: i64, reason: &str) {
        let clean = crate::redact::sanitize_text(reason, 256);
        let msg = if clean.is_empty() {
            "connection failed".to_owned()
        } else {
            clean
        };
        if self.failures.len() >= MAX_TRACKED_FAILURES && !self.failures.contains_key(&id) {
            self.failures
                .retain(|_, f| f.at.elapsed() < FAILURE_BACKOFF);
            if self.failures.len() >= MAX_TRACKED_FAILURES
                && let Some(&oldest) = self
                    .failures
                    .iter()
                    .min_by_key(|(_, f)| f.at)
                    .map(|(k, _)| k)
            {
                self.failures.remove(&oldest);
            }
        }
        self.failures.insert(
            id,
            ConnectFailure {
                at: Instant::now(),
                revision,
                reason: msg,
            },
        );
    }
    pub(super) fn clear_failure(&mut self, id: McpServerId) {
        self.failures.remove(&id);
    }
    fn record_observed_output(
        &mut self,
        server_id: McpServerId,
        revision: i64,
        tool_name: &str,
        reply_value: &Value,
    ) {
        self.observed
            .record_tool_result(server_id, revision, tool_name, reply_value);
    }
    fn lookup_observed_output(
        &mut self,
        server_id: McpServerId,
        revision: i64,
        tool_name: &str,
        fingerprint: [u8; 32],
    ) -> Option<(&'static str, String)> {
        self.observed
            .lookup_for_tool(server_id, revision, tool_name, fingerprint)
    }
    fn acquire(&mut self, bid: BranchId, id: McpServerId) -> Result<Arc<Slot>> {
        let key = (bid, id);
        let now = Instant::now();
        if let Some((slot, touched)) = self.slots.get_mut(&key)
            && slot.available()
        {
            *touched = now;
            return Ok(slot.clone());
        }
        if self.slots.len() >= MAX_CONNECTIONS && !self.slots.contains_key(&key) {
            let idle = self
                .slots
                .iter()
                .filter(|(_, (slot, _))| Arc::strong_count(slot) == 1)
                .min_by_key(|(_, (_, last))| *last)
                .map(|(key, _)| *key)
                .ok_or_else(|| Error::conflict("MCP connection limit reached"))?;
            self.slots.remove(&idle);
        }
        let slot = Arc::new(Slot::default());
        self.slots.insert(key, (slot.clone(), now));
        Ok(slot)
    }
    fn forget(&mut self, id: McpServerId) {
        self.configs.retain(|(key, _, _)| *key != id);
        self.failures.remove(&id);
        self.observed.forget_server(id);
        self.slots.retain(|(_, server), (slot, _)| {
            if *server == id {
                slot.retire();
                return false;
            }
            true
        });
    }
    pub(crate) fn apply_sync_change(&mut self, change: crate::cluster::ledger::McpChange) {
        if change.cancel_login {
            self.oauth().cancel_login(change.id);
        }
        if change.evict_pool {
            self.forget(change.id);
        }
    }
    pub fn forget_branch(&mut self, bid: BranchId) {
        self.slots.retain(|(branch, _), (slot, _)| {
            if *branch == bid {
                slot.retire();
                return false;
            }
            true
        });
    }

    pub fn active_clients(&self, conn: &rusqlite::Connection) -> Result<Vec<ActiveMcpClientView>> {
        let now = Instant::now();
        let mut out = Vec::with_capacity(self.slots.len());
        let ids: BTreeSet<_> = self
            .slots
            .iter()
            .filter(|(_, (slot, _))| slot.available())
            .map(|(&(_, server), _)| server)
            .collect();
        if ids.is_empty() {
            return Ok(out);
        }
        let mut servers = HashMap::with_capacity(ids.len());
        let mut stmt = conn.prepare_cached(
            "SELECT s.id,s.name,s.transport,s.config_json,o.credentials,o.pending,o.rejected
             FROM mcp_servers s LEFT JOIN mcp_oauth o ON o.server_id=s.id
             WHERE s.id IN (SELECT value FROM json_each(?1)) AND s.deleted=0",
        )?;
        let mut rows = stmt.query([json!(ids)])?;
        while let Some(r) = rows.next()? {
            let server_id: McpServerId = r.get(0)?;
            let (Ok(name), Ok(transport), Ok(config)) = (
                r.get::<_, String>(1),
                r.get::<_, String>(2),
                r.get::<_, String>(3),
            ) else {
                continue;
            };
            let oauth = serde_json::from_str::<Value>(&config).is_ok_and(|v| !v["oauth"].is_null());
            let (status, expires) = if oauth {
                match (
                    r.get::<_, Option<String>>(4),
                    r.get::<_, Option<String>>(5),
                    r.get::<_, bool>(6),
                ) {
                    (Ok(Some(creds)), Ok(_), Ok(false)) => (
                        "authorized",
                        serde_json::from_str::<Value>(&creds)
                            .ok()
                            .and_then(|v| v["expires_at"].as_i64()),
                    ),
                    (Ok(_), Ok(Some(_)), Ok(_)) => ("pending", None),
                    _ => ("required", None),
                }
            } else {
                ("disabled", None)
            };
            servers.insert(server_id, (name, transport, status, expires));
        }
        for (&(bid, server_id), (slot, touched)) in &self.slots {
            if !slot.available() {
                continue;
            }
            let (name, transport, oauth_status, oauth_expires_at) = servers
                .get(&server_id)
                .cloned()
                .unwrap_or_else(|| (server_id.to_string(), "unknown".into(), "disabled", None));
            let pid = slot.client.get().and_then(Client::stdio_pid);
            let connected = slot.client.get().is_some();
            let inflight_calls = Arc::strong_count(slot).saturating_sub(1);
            out.push(ActiveMcpClientView {
                branch_id: bid,
                server_id,
                name,
                transport,
                connected,
                pid,
                idle_ms: now.saturating_duration_since(*touched).as_millis() as u64,
                inflight_calls,
                oauth_status,
                oauth_expires_at,
            });
        }
        out.sort_by(|a, b| {
            a.name
                .cmp(&b.name)
                .then_with(|| a.branch_id.cmp(&b.branch_id))
        });
        Ok(out)
    }
}

#[derive(serde::Serialize)]
pub struct ActiveMcpClientView {
    pub branch_id: BranchId,
    pub server_id: McpServerId,
    pub name: String,
    pub transport: String,
    pub connected: bool,
    pub pid: Option<u32>,
    pub idle_ms: u64,
    pub inflight_calls: usize,
    pub oauth_status: &'static str,
    pub oauth_expires_at: Option<i64>,
}

pub async fn close(db: &Db) -> Result<()> {
    let slots = db
        .call(|s| Ok(std::mem::take(&mut s.runtime.mcp.slots)))
        .await?;
    futures_util::future::join_all(slots.into_values().map(|(slot, _)| async move {
        slot.retire();
        match Arc::try_unwrap(slot) {
            Ok(slot) => {
                if let Some(client) = slot.client.into_inner() {
                    client.close(Duration::from_secs(1)).await;
                }
            }
            Err(slot) => {
                if let Some(client) = slot.client.get() {
                    client.cancel();
                }
            }
        }
    }))
    .await;
    Ok(())
}

pub async fn reap_idle(db: Db, stop: CancellationToken) {
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(60)) => {}
        }
        if db
            .call(|s| {
                s.runtime.mcp.slots.retain(|_, (slot, last)| {
                    if Arc::strong_count(slot) > 1 {
                        *last = Instant::now();
                    }
                    last.elapsed() < IDLE_TIMEOUT && slot.available()
                });
                s.runtime
                    .mcp
                    .failures
                    .retain(|_, f| f.at.elapsed() < FAILURE_BACKOFF);
                Ok(())
            })
            .await
            .is_err()
        {
            break;
        }
    }
}

async fn require_endpoint(app: &App, endpoint: &config::Endpoint) -> Result<()> {
    crate::delegation::current()?
        .checked(app)
        .await?
        .require_cap(crate::cluster::gov::CapPrimitive::Mcp)?;
    if matches!(endpoint.transport, config::Transport::Stdio(_)) {
        crate::delegation::require_proc_spawn(app).await?;
    }
    Ok(())
}

async fn connect(app: &App, endpoint: config::Endpoint) -> std::result::Result<Client, String> {
    let client = match endpoint.transport {
        config::Transport::Http {
            url,
            headers,
            oauth,
        } => {
            let http = oauth::HttpClient::new(
                app.client.clone(),
                app.db.clone(),
                app.cluster.clone(),
                app.workers.clone(),
                endpoint.id,
                endpoint.revision,
                oauth,
                endpoint.allow_disabled,
            )
            .await?;
            Client::connect_http(http, url, headers).await
        }
        config::Transport::Stdio(config) => {
            let default_cwd = app.codemode.home_dir().map(std::path::Path::to_path_buf);
            // PATH and cwd can be on a slow filesystem. Starting the child must not stall the
            // daemon's single I/O thread. Its RAII guard also owns cleanup if this wait is cancelled.
            let spawned = tokio::task::spawn_blocking(move || stdio::spawn(config, default_cwd))
                .await
                .map_err(|_| "MCP stdio launch worker stopped")?
                .map_err(|e| format!("MCP stdio launch failed ({})", e.kind()))?;
            Client::connect_stdio(spawned).await
        }
    }
    .map_err(errors::handshake)?;
    Ok(client)
}

#[derive(Deserialize)]
struct Discovery {
    #[serde(default)]
    query: String,
    cursor: Option<String>,
    #[serde(default)]
    compact: bool,
}

struct DiscoveredTool {
    name: String,
    description: Option<String>,
    input_schema: serde_json::Map<String, Value>,
    output_schema: Option<serde_json::Map<String, Value>>,
    fingerprint: [u8; 32],
}

async fn discover(
    app: &App,
    server_id: McpServerId,
    revision: i64,
    client: &Client,
    slot: &Slot,
    query: Discovery,
    allowed: Option<&BTreeSet<String>>,
) -> std::result::Result<Reply, AttemptError> {
    let filter = query.query.to_lowercase();
    let compact = query.compact;
    let mut cursor = query.cursor;
    let mut seen = HashSet::new();
    let mut count = 0;
    for _ in 0..64 {
        slot.check()?;
        seen.insert(cursor.clone());
        let page = client.list_tools(cursor).await?;
        let raw_tools = page
            .get("tools")
            .and_then(Value::as_array)
            .ok_or(McpError::InvalidResponse)?;
        if raw_tools.len() > 4096 {
            return Err("MCP server returned more than 4096 tools in one page"
                .to_owned()
                .into());
        }
        count += raw_tools.len();
        cursor = capabilities::next_cursor(&page)?;
        if cursor.is_some() && seen.contains(&cursor) {
            return Err("MCP tool list repeated a cursor".to_string().into());
        }
        let mut matched = Vec::new();
        for tool in raw_tools {
            let Some(name) = tool.get("name").and_then(Value::as_str) else {
                return Err(McpError::InvalidResponse.into());
            };
            if !allowed.is_none_or(|names| names.contains(name)) {
                continue;
            }
            let description = tool.get("description").and_then(Value::as_str);
            if !(filter.is_empty()
                || name.to_lowercase().contains(&filter)
                || description.is_some_and(|s| s.to_lowercase().contains(&filter)))
            {
                continue;
            }
            let Some(schema) = tool.get("inputSchema").and_then(Value::as_object) else {
                return Err(McpError::InvalidResponse.into());
            };
            let output_schema = tool.get("outputSchema").and_then(Value::as_object).cloned();
            let fingerprint = shape::tool_fingerprint(description, schema);
            matched.push(DiscoveredTool {
                name: name.to_owned(),
                description: description.map(str::to_owned),
                input_schema: schema.clone(),
                output_schema,
                fingerprint,
            });
        }
        if !matched.is_empty() || cursor.is_none() || count >= 4096 {
            let lookup_keys: Vec<(String, [u8; 32])> = matched
                .iter()
                .map(|t| (t.name.clone(), t.fingerprint))
                .collect();
            let observed_map = app
                .db
                .call(move |s| {
                    let mut out = HashMap::new();
                    for (name, fp) in lookup_keys {
                        if let Some(obs) = s
                            .runtime
                            .mcp
                            .lookup_observed_output(server_id, revision, &name, fp)
                        {
                            out.insert(name, obs);
                        }
                    }
                    Ok(out)
                })
                .await
                .unwrap_or_default();

            let mut tools = Vec::with_capacity(matched.len());
            for item in matched {
                let observed = if item.output_schema.is_none() {
                    observed_map.get(&item.name)
                } else {
                    None
                };
                if compact {
                    let mut entry = serde_json::Map::new();
                    entry.insert("name".into(), Value::String(item.name));
                    entry.insert(
                        "description".into(),
                        item.description.map_or(Value::Null, Value::String),
                    );
                    let input_val = Value::Object(item.input_schema);
                    if let Some(ts) = shape::render_json_schema_ts(&input_val) {
                        entry.insert("input".into(), Value::String(ts));
                    } else {
                        entry.insert("inputSchema".into(), input_val);
                    }
                    if let Some(out_schema) = item.output_schema {
                        let out_val = Value::Object(out_schema);
                        if let Some(ts) = shape::render_json_schema_ts(&out_val) {
                            entry.insert("output".into(), Value::String(ts));
                            entry.insert("outputSource".into(), Value::String("schema".into()));
                        } else {
                            entry.insert("outputSchema".into(), out_val);
                        }
                    } else if let Some((source, ts)) = observed {
                        entry.insert("output".into(), Value::String(ts.clone()));
                        entry.insert("outputSource".into(), Value::String((*source).into()));
                    }
                    tools.push(Value::Object(entry));
                } else {
                    let mut entry = serde_json::Map::new();
                    entry.insert("name".into(), Value::String(item.name));
                    entry.insert(
                        "description".into(),
                        item.description.map_or(Value::Null, Value::String),
                    );
                    entry.insert("inputSchema".into(), Value::Object(item.input_schema));
                    if let Some(out_schema) = item.output_schema {
                        entry.insert("outputSchema".into(), Value::Object(out_schema));
                    } else if let Some((source, ts)) = observed {
                        entry.insert(
                            "observedOutput".into(),
                            json!({"source": source, "type": ts}),
                        );
                    }
                    tools.push(Value::Object(entry));
                }
            }
            let mut reply = json!({"nextCursor":cursor});
            reply["tools"] = Value::Array(tools);
            return Ok(Reply::value(reply));
        }
    }
    // A sparse name filter can span more pages than one scan. The caller can continue from here.
    Ok(Reply::value(json!({"tools":[],"nextCursor":cursor})))
}

pub async fn execute(
    app: &App,
    bid: BranchId,
    origin: MessageId,
    op: &str,
    args: Value,
    stage: impl Fn(&'static str) + Send + Sync,
) -> std::result::Result<Reply, String> {
    if op == "mcp.servers" {
        return app
            .db
            .call(|s| config::enabled_servers(&s.conn))
            .await
            .map(Reply::value)
            .map_err(|e| e.to_string());
    }
    let server = args["server"]
        .as_str()
        .ok_or("expected an MCP server name")?;
    let tool = if op == "mcp.call" {
        Some(
            args["tool"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or("expected a nonempty MCP tool name")?,
        )
    } else {
        None
    };
    let name = server.to_owned();
    let tool_name = tool.map(str::to_owned);
    let lookup_name = name.clone();
    let endpoint = app
        .db
        .call(move |s| {
            let endpoint = config::endpoint(&s.conn, &lookup_name, &mut s.runtime.mcp)?;
            if let (Some(allowed), Some(tool)) = (&endpoint.allowed_tools, tool_name)
                && !allowed.contains(&tool)
            {
                return Err(Error::bad("MCP tool is not allowed for this service"));
            }
            Ok(endpoint)
        })
        .await
        .map_err(|e| e.to_string())?;
    require_endpoint(app, &endpoint)
        .await
        .map_err(|e| e.to_string())?;
    let checked = endpoint.clone();
    let slot = app
        .db
        .call(move |s| {
            let endpoint = config::endpoint(&s.conn, &name, &mut s.runtime.mcp)?;
            if (endpoint.id, endpoint.revision) != (checked.id, checked.revision) {
                return Err(Error::conflict(
                    "MCP configuration changed during admission",
                ));
            }
            let already_connected = s
                .runtime
                .mcp
                .slots
                .get(&(bid, endpoint.id))
                .is_some_and(|(slot, _)| slot.available() && slot.client.get().is_some());
            if !already_connected {
                s.runtime
                    .mcp
                    .check_failure(endpoint.id, endpoint.revision, &name)?;
            }
            s.runtime.mcp.acquire(bid, endpoint.id)
        })
        .await
        .map_err(|e| e.to_string())?;
    let server_id = endpoint.id;
    let server_revision = endpoint.revision;
    let allowed = endpoint.allowed_tools.as_ref();
    let duration = Duration::from_millis(endpoint.timeout_ms.into());
    let started = Instant::now();
    let mut sent = false;
    let was_connected = slot.client.get().is_some();
    let mut connected = was_connected;
    let mut connect_failed: Option<String> = None;
    let result = timeout(duration, async {
        stage("connecting");
        slot.check()?;
        let client = match slot
            .client
            .get_or_try_init(|| connect(app, (*endpoint).clone()))
            .await
        {
            Ok(client) => {
                connected = true;
                client
            }
            Err(err) => {
                connect_failed = Some(err.clone());
                return Err(err);
            }
        };
        slot.check()?;
        let attempt = match op {
            "mcp.tools" => {
                stage("discovering");
                let query = serde_json::from_value(args.clone())
                    .map_err(|_| "expected string query, cursor, and optional boolean compact")?;
                discover(
                    app,
                    server_id,
                    server_revision,
                    client,
                    &slot,
                    query,
                    allowed,
                )
                .await
            }
            _ => {
                stage(match op {
                    "mcp.resources" | "mcp.resourceTemplates" | "mcp.prompts" => "discovering",
                    _ => "requesting",
                });
                capabilities::attempt(client, op, &args, || {
                    slot.check()?;
                    sent = true;
                    Ok(())
                })
                .await
            }
        };
        let reply = attempt.map_err(|e| match e {
            AttemptError::Local(reason) => reason,
            AttemptError::Service(err) => errors::request(err, &slot, op, sent),
        })?;
        if json_size(&reply.value, BYTE_LIMIT).is_none() {
            return Err(if sent {
                "MCP tool replied but its JSON exceeds the byte limit; do not replay a write"
            } else {
                "MCP response JSON exceeds the byte limit"
            }
            .to_owned());
        }
        Ok(reply)
    })
    .await
    .unwrap_or_else(|_| {
        let msg = if sent {
            "MCP call timed out; result unknown; request was not replayed"
        } else {
            "MCP connection or request timed out"
        }
        .to_owned();
        if !connected {
            connect_failed = Some(msg.clone());
        }
        Err(msg)
    });
    if let Some(reason) = connect_failed {
        let _ = app
            .db
            .call(move |s| {
                s.runtime
                    .mcp
                    .record_failure(server_id, server_revision, &reason);
                Ok(())
            })
            .await;
    } else {
        if !was_connected && connected {
            let _ = app
                .db
                .call(move |s| {
                    s.runtime.mcp.clear_failure(server_id);
                    Ok(())
                })
                .await;
        }
        if op == "mcp.call"
            && let Ok(reply) = &result
            && reply.value["isError"] != true
            && let Some(tool_name) = tool
        {
            let tool_name = tool_name.to_owned();
            let value = reply.value.clone();
            let _ = app
                .db
                .call(move |s| {
                    s.runtime.mcp.record_observed_output(
                        server_id,
                        server_revision,
                        &tool_name,
                        &value,
                    );
                    Ok(())
                })
                .await;
        }
    }
    let status = match &result {
        Ok(v) if v.value["isError"] == true => "tool_error",
        Ok(_) => "ok",
        Err(_) => "error",
    };
    tracing::info!(
        %bid,
        %origin,
        server,
        tool = tool.unwrap_or(""),
        op,
        status,
        elapsed_ms = started.elapsed().as_millis(),
        "MCP operation"
    );
    result
}
