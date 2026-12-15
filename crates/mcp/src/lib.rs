mod capabilities;
mod client;
mod content;
mod diagnostics;
mod errors;
pub mod oauth;
mod stdio;

use capabilities::AttemptError;
use client::{Client, McpError};
pub use diagnostics::{Probe, probe};
use mygo_state::store::{
    Db, Result, delegation,
    mcp::{
        BYTE_LIMIT, ClientControl, ClientStatus, Slot, SlotKey,
        config::{Endpoint, Transport},
        shape,
    },
};
use mygo_tools::{CapPrimitive, Reply};
use mygo_trust::acl::LocalCapCeiling;
use mygo_types::id::{BranchId, McpServerId, MessageId};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::OnceCell,
    time::{Instant, timeout},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

// Media travels separately from the JSON returned to QuickJS. Base64 counts against the wire budget.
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

pub struct Settings {
    pub node_id: String,
    pub ceiling: LocalCapCeiling,
    pub home_dir: Option<std::path::PathBuf>,
    pub version: &'static str,
}

pub struct Mcp {
    db: Db,
    client: reqwest::Client,
    coordinator: Arc<dyn oauth::Coordinator>,
    workers: TaskTracker,
    stopping: CancellationToken,
    settings: Settings,
    clients: Arc<ClientCells>,
    probes: tokio::sync::Semaphore,
}

impl Mcp {
    pub fn new(
        db: Db,
        client: reqwest::Client,
        coordinator: Arc<dyn oauth::Coordinator>,
        workers: TaskTracker,
        stopping: CancellationToken,
        settings: Settings,
    ) -> Self {
        Self {
            db,
            client,
            coordinator,
            workers,
            stopping,
            settings,
            clients: Arc::default(),
            probes: tokio::sync::Semaphore::new(4),
        }
    }
}

// Storage only: no server lookup, reuse or eviction policy. A cell exists at most for
// the lifetime of its state-issued slot. Retired calls can finish on their own cell.
#[derive(Default)]
struct ClientCells(Mutex<HashMap<SlotKey, Arc<OnceCell<Client>>>>);
impl ClientControl for ClientCells {
    fn status(&self, key: SlotKey) -> ClientStatus {
        let cells = self.0.lock().unwrap();
        match cells.get(&key).and_then(|cell| cell.get()) {
            Some(c) => ClientStatus {
                connected: true,
                closed: c.is_closed(),
                pid: c.stdio_pid(),
            },
            None => ClientStatus::default(),
        }
    }
    fn release(&self, key: SlotKey) {
        let _cell = self.0.lock().unwrap().remove(&key);
    }
}
impl ClientCells {
    fn cell(&self, slot: &Slot) -> Arc<OnceCell<Client>> {
        self.0
            .lock()
            .unwrap()
            .entry(slot.key())
            .or_default()
            .clone()
    }
}

pub async fn close(mcp: &Mcp) -> Result<()> {
    let slots = mcp.db.drain_mcp().await?;
    futures_util::future::join_all(slots.into_iter().map(|slot| async move {
        slot.retire();
        let cell = mcp.clients.0.lock().unwrap().remove(&slot.key());
        if let Some(cell) = cell {
            match Arc::try_unwrap(cell) {
                Ok(cell) => {
                    if let Some(client) = cell.into_inner() {
                        client.close(Duration::from_secs(1)).await;
                    }
                }
                Err(cell) => {
                    if let Some(client) = cell.get() {
                        client.cancel();
                    }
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
        if db.reap_mcp().await.is_err() {
            break;
        }
    }
}

async fn require_access(mcp: &Mcp, transport: Option<&Transport>) -> Result<()> {
    let context = mcp
        .db
        .check_delegation(
            delegation::current()?.as_ref(),
            &mcp.settings.node_id,
            &mcp.settings.ceiling,
        )
        .await?;
    context.require_cap(CapPrimitive::Mcp)?;
    if matches!(transport, Some(Transport::Stdio(_))) {
        context.require_cap(CapPrimitive::Proc)?;
    }
    Ok(())
}

async fn connect(mcp: &Mcp, endpoint: Endpoint) -> std::result::Result<Client, String> {
    let client = match endpoint.transport {
        Transport::Http {
            url,
            headers,
            oauth,
        } => {
            let http = oauth::HttpClient::new(
                mcp,
                endpoint.id,
                endpoint.revision,
                oauth,
                endpoint.allow_disabled,
            )
            .await?;
            Client::connect_http(mcp.settings.version, http, url, headers).await
        }
        Transport::Stdio(config) => {
            let default_cwd = mcp.settings.home_dir.clone();
            // PATH and cwd can be on a slow filesystem. Starting the child must not stall the
            // daemon's single I/O thread. Its RAII guard also owns cleanup if this wait is cancelled.
            let spawned = tokio::task::spawn_blocking(move || stdio::spawn(config, default_cwd))
                .await
                .map_err(|_| "MCP stdio launch worker stopped")?
                .map_err(|e| format!("MCP stdio launch failed ({})", e.kind()))?;
            Client::connect_stdio(mcp.settings.version, spawned).await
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
    history: Option<(&Db, McpServerId, i64)>,
    client: &Client,
    slot: Option<&Slot>,
    query: Discovery,
    allowed: Option<&BTreeSet<String>>,
) -> std::result::Result<Reply, AttemptError> {
    let filter = query.query.to_lowercase();
    let compact = query.compact;
    let mut cursor = query.cursor;
    let mut seen = HashSet::new();
    let mut count = 0;
    for _ in 0..64 {
        if let Some(slot) = slot {
            slot.check()?;
        }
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
            let observed_map = match history {
                Some((db, server_id, revision)) => db
                    .mcp_output_shapes(server_id, revision, lookup_keys)
                    .await
                    .unwrap_or_default(),
                None => Default::default(),
            };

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

/// A Worker can run only its locally configured stdio servers, without a repository or OAuth.
pub async fn execute_stdio(
    config: mygo_tools::StdioConfig,
    op: &str,
    args: Value,
) -> std::result::Result<Reply, String> {
    let child = tokio::task::spawn_blocking(move || stdio::spawn(config, std::env::home_dir()))
        .await
        .map_err(|_| "MCP launch cancelled")?
        .map_err(|_| "MCP launch failed")?;
    let client = Client::connect_stdio(env!("CARGO_PKG_VERSION"), child)
        .await
        .map_err(errors::handshake)?;
    let result = if op == "mcp.tools" {
        let query = serde_json::from_value(args).map_err(|_| "invalid tools query")?;
        discover(None, &client, None, query, None).await
    } else {
        capabilities::attempt(&client, op, &args, || Ok(())).await
    };
    client.close(Duration::from_secs(1)).await;
    let reply = result.map_err(|e| match e {
        AttemptError::Local(msg) => msg,
        AttemptError::Service(_) => "Worker MCP request failed".to_owned(),
    })?;
    if json_size(&reply.value, BYTE_LIMIT).is_none() {
        return Err("MCP result too large".into());
    }
    Ok(reply)
}

pub async fn execute(
    mcp: &Mcp,
    bid: BranchId,
    origin: MessageId,
    op: &str,
    args: Value,
    stage: impl Fn(&'static str) + Send + Sync,
) -> std::result::Result<Reply, String> {
    if op == "mcp.servers" {
        require_access(mcp, None).await.map_err(|e| e.to_string())?;
        return mcp
            .db
            .enabled_mcp_servers()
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
    let endpoint = mcp
        .db
        .mcp_endpoint(name.clone(), tool_name)
        .await
        .map_err(|e| e.to_string())?;
    require_access(mcp, Some(&endpoint.transport))
        .await
        .map_err(|e| e.to_string())?;
    let slot = mcp
        .db
        .admit_mcp(
            bid,
            name,
            &endpoint,
            Arc::downgrade(&mcp.clients) as std::sync::Weak<dyn ClientControl>,
        )
        .await
        .map_err(|e| e.to_string())?;
    let cell = mcp.clients.cell(&slot);
    let server_id = endpoint.id;
    let server_revision = endpoint.revision;
    let allowed = endpoint.allowed_tools.as_ref();
    let duration = Duration::from_millis(endpoint.timeout_ms.into());
    let started = Instant::now();
    let mut sent = false;
    let was_connected = cell.get().is_some();
    let mut connected = was_connected;
    let mut connect_failed: Option<String> = None;
    let result = timeout(duration, async {
        stage("connecting");
        slot.check()?;
        let client = match cell
            .get_or_try_init(|| connect(mcp, (*endpoint).clone()))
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
                    Some((&mcp.db, server_id, server_revision)),
                    client,
                    Some(&slot),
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
        let _ = mcp
            .db
            .record_mcp_failure(server_id, server_revision, reason)
            .await;
    } else {
        if !was_connected && connected {
            let _ = mcp.db.clear_mcp_failure(server_id).await;
        }
        if op == "mcp.call"
            && let Ok(reply) = &result
            && reply.value["isError"] != true
            && let Some(tool_name) = tool
        {
            let _ = mcp
                .db
                .observe_mcp_result(
                    server_id,
                    server_revision,
                    tool_name.to_owned(),
                    reply.value.clone(),
                )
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
