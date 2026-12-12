pub(crate) mod config;
pub(crate) mod oauth;
pub(crate) mod shape;

use super::Db;
use crate::{
    Error, Result,
    id::{BranchId, McpServerId},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;

pub(crate) const BYTE_LIMIT: usize = 2 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 64;
const IDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const FAILURE_BACKOFF: Duration = Duration::from_secs(60);
const MAX_TRACKED_FAILURES: usize = 128;

struct ConnectFailure {
    at: Instant,
    revision: i64,
    reason: String,
}

// Keys belong to one database and never get reused, even if a retired caller is still running.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct SlotKey(u64);

#[derive(Default)]
pub(crate) struct ClientStatus {
    pub connected: bool,
    pub closed: bool,
    pub pid: Option<u32>,
}

// Synchronous inspection and release only. The client owner never holds a lock over I/O.
pub(crate) trait ClientControl: Send + Sync {
    fn status(&self, key: SlotKey) -> ClientStatus;
    fn release(&self, key: SlotKey);
}

pub(crate) struct Slot {
    key: SlotKey,
    clients: Weak<dyn ClientControl>,
    retired: AtomicBool,
}
impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(cells) = self.clients.upgrade() {
            cells.release(self.key);
        }
    }
}
impl Slot {
    pub(crate) fn key(&self) -> SlotKey {
        self.key
    }
    fn live_status(&self) -> Option<ClientStatus> {
        if self.retired.load(Ordering::Acquire) {
            return None;
        }
        let status = self.clients.upgrade()?.status(self.key);
        (!status.closed).then_some(status)
    }
    fn available(&self) -> bool {
        self.live_status().is_some()
    }
    pub(crate) fn check(&self) -> std::result::Result<(), String> {
        if self.available() {
            Ok(())
        } else {
            Err("MCP configuration changed or connection closed".into())
        }
    }
    pub(crate) fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }
}

// Owned by the database worker: admission and committed configuration changes are ordered.
// An in-flight operation retains its Arc while a replacement can open a fresh connection.
#[derive(Default)]
pub(crate) struct Connections {
    next_slot: u64,
    slots: HashMap<(BranchId, McpServerId), (Arc<Slot>, Instant)>,
    configs: std::collections::VecDeque<(McpServerId, Arc<config::Endpoint>, usize)>,
    failures: HashMap<McpServerId, ConnectFailure>,
    observed: shape::ObservedCache,
    oauth: oauth::Runtime,
}
impl Connections {
    fn invalidate_login(&mut self, id: McpServerId) {
        self.oauth.cancel_login(id);
        self.forget(id);
    }
    fn check_failure(&mut self, id: McpServerId, revision: i64, server_name: &str) -> Result<()> {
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
    fn record_failure(&mut self, id: McpServerId, revision: i64, reason: &str) {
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
    fn clear_failure(&mut self, id: McpServerId) {
        self.failures.remove(&id);
    }
    fn acquire(
        &mut self,
        bid: BranchId,
        id: McpServerId,
        clients: Weak<dyn ClientControl>,
    ) -> Result<Arc<Slot>> {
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
        self.next_slot = self
            .next_slot
            .checked_add(1)
            .ok_or_else(|| Error::conflict("MCP connection identity exhausted"))?;
        let slot = Arc::new(Slot {
            key: SlotKey(self.next_slot),
            clients,
            retired: AtomicBool::new(false),
        });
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
            self.oauth.cancel_login(change.id);
        }
        if change.evict_pool {
            self.forget(change.id);
        }
    }
    pub(crate) fn forget_branch(&mut self, bid: BranchId) {
        self.slots.retain(|(branch, _), (slot, _)| {
            if *branch == bid {
                slot.retire();
                return false;
            }
            true
        });
    }

    pub(crate) fn active_clients(
        &self,
        conn: &rusqlite::Connection,
    ) -> Result<Vec<ActiveMcpClientView>> {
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
            let Some(ClientStatus { pid, connected, .. }) = slot.live_status() else {
                continue;
            };
            let (name, transport, oauth_status, oauth_expires_at) = servers
                .get(&server_id)
                .cloned()
                .unwrap_or_else(|| (server_id.to_string(), "unknown".into(), "disabled", None));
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
pub(crate) struct ActiveMcpClientView {
    branch_id: BranchId,
    server_id: McpServerId,
    name: String,
    transport: String,
    connected: bool,
    pid: Option<u32>,
    idle_ms: u64,
    inflight_calls: usize,
    oauth_status: &'static str,
    oauth_expires_at: Option<i64>,
}

impl Db {
    pub(crate) async fn mcp_endpoint(
        &self,
        lookup_name: String,
        tool_name: Option<String>,
    ) -> Result<Arc<config::Endpoint>> {
        self.call(move |s| {
            let endpoint = config::endpoint(&s.conn, &lookup_name, &mut s.runtime.mcp)?;
            if let (Some(allowed), Some(tool)) = (&endpoint.allowed_tools, tool_name)
                && !allowed.contains(&tool)
            {
                return Err(Error::bad("MCP tool is not allowed for this service"));
            }
            Ok(endpoint)
        })
        .await
    }
    pub(crate) async fn admit_mcp(
        &self,
        bid: BranchId,
        name: String,
        checked: &config::Endpoint,
        clients: Weak<dyn ClientControl>,
    ) -> Result<Arc<Slot>> {
        let expected = (checked.id, checked.revision);
        self.call(move |s| {
            let endpoint = config::endpoint(&s.conn, &name, &mut s.runtime.mcp)?;
            if (endpoint.id, endpoint.revision) != expected {
                return Err(Error::conflict(
                    "MCP configuration changed during admission",
                ));
            }
            let already_connected = s
                .runtime
                .mcp
                .slots
                .get(&(bid, endpoint.id))
                .and_then(|(slot, _)| slot.live_status())
                .is_some_and(|status| status.connected);
            if !already_connected {
                s.runtime
                    .mcp
                    .check_failure(endpoint.id, endpoint.revision, &name)?;
            }
            s.runtime.mcp.acquire(bid, endpoint.id, clients)
        })
        .await
    }
    pub(crate) async fn drain_mcp(&self) -> Result<Vec<Arc<Slot>>> {
        self.call(|s| {
            Ok(s.runtime
                .mcp
                .slots
                .drain()
                .map(|(_, (slot, _))| slot)
                .collect())
        })
        .await
    }
    pub(crate) async fn reap_mcp(&self) -> Result<()> {
        self.call(|s| {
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
    }
    pub(crate) async fn record_mcp_failure(
        &self,
        id: McpServerId,
        revision: i64,
        reason: String,
    ) -> Result<()> {
        self.call(move |s| {
            s.runtime.mcp.record_failure(id, revision, &reason);
            Ok(())
        })
        .await
    }
    pub(crate) async fn clear_mcp_failure(&self, id: McpServerId) -> Result<()> {
        self.call(move |s| {
            s.runtime.mcp.clear_failure(id);
            Ok(())
        })
        .await
    }
    pub(crate) async fn observe_mcp_result(
        &self,
        id: McpServerId,
        revision: i64,
        tool: String,
        value: Value,
    ) -> Result<()> {
        self.call(move |s| {
            s.runtime
                .mcp
                .observed
                .record_tool_result(id, revision, &tool, &value);
            Ok(())
        })
        .await
    }
    pub(crate) async fn mcp_output_shapes(
        &self,
        server_id: McpServerId,
        revision: i64,
        lookup_keys: Vec<(String, [u8; 32])>,
    ) -> Result<HashMap<String, (&'static str, String)>> {
        self.call(move |s| {
            let mut out = HashMap::new();
            for (name, fp) in lookup_keys {
                if let Some(obs) = s
                    .runtime
                    .mcp
                    .observed
                    .lookup_for_tool(server_id, revision, &name, fp)
                {
                    out.insert(name, obs);
                }
            }
            Ok(out)
        })
        .await
    }
}
