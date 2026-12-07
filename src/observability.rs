use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    env, fs,
    path::Path,
    sync::OnceLock,
};

use axum::{
    Router,
    extract::{Path as AxumPath, State},
    routing::get,
};
use serde_json::{Map, Value, json};

use crate::{Json, 
    App, Result,
    cluster::{
        cap::CapServer,
        exec::ExecServer,
        identity::{current_arch, current_os},
        ledger::{list_session_leaves, read_vector, session_scope},
        net::MAX_GLOBAL_INFLIGHT_RPC,
    },
    codemode,
    events::HubStats,
    id::{AttachmentId, CallId, ContextNodeId, ItemId, SessionId},
    media,
    model::Protocol,
    store::{self, session},
};

static STARTED_AT_MS: OnceLock<i64> = OnceLock::new();

pub fn mark_started() {
    let _ = STARTED_AT_MS.set(crate::utc::now_ms());
}

fn started_at_ms() -> i64 {
    *STARTED_AT_MS.get_or_init(|| crate::utc::now_ms())
}

pub fn routes() -> Router<App> {
    Router::new()
        .route("/runtime", get(runtime_snapshot))
        .route("/sessions/{sid}/diagnostics", get(session_diagnostics))
}

#[cfg(target_os = "macos")]
fn os_process_stats() -> (Option<u64>, Option<u64>, Option<usize>) {
    // `TASK_VM_INFO` (flavor 22) rev1 covers 38 `u32` words (152 bytes / 19 `u64`s):
    // word[2] (offset 16) = `resident_size`, word[18] (offset 144) = `phys_footprint`.
    const TASK_VM_INFO: u32 = 22;
    const TASK_VM_INFO_REV1_COUNT: u32 = 38;
    const _: () = assert!(std::mem::size_of::<[u64; 19]>() == (TASK_VM_INFO_REV1_COUNT as usize) * 4);
    unsafe extern "C" {
        static mach_task_self_: u32;
        fn task_info(target_task: u32, flavor: u32, info: *mut u32, count: *mut u32) -> i32;
    }
    let (rss, footprint) = {
        let mut words = [0u64; 19];
        let mut count = TASK_VM_INFO_REV1_COUNT;
        // SAFETY: `words` is an 8-byte-aligned 152-byte buffer matching `TASK_VM_INFO_REV1_COUNT`.
        let kr = unsafe {
            task_info(
                mach_task_self_,
                TASK_VM_INFO,
                words.as_mut_ptr().cast::<u32>(),
                &mut count,
            )
        };
        if kr == 0 && count >= TASK_VM_INFO_REV1_COUNT {
            (Some(words[2]), Some(words[18]))
        } else {
            (None, None)
        }
    };
    let open_fds = fs::read_dir("/dev/fd")
        .ok()
        .map(|rd| rd.count().saturating_sub(1));
    (rss, footprint, open_fds)
}

#[cfg(target_os = "linux")]
fn os_process_stats() -> (Option<u64>, Option<u64>, Option<usize>) {
    let rss = fs::read_to_string("/proc/self/status").ok().and_then(|txt| {
        txt.lines().find_map(|line| {
            let rest = line.strip_prefix("VmRSS:")?.trim();
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            kb.checked_mul(1024)
        })
    });
    let open_fds = fs::read_dir("/proc/self/fd")
        .ok()
        .map(|rd| rd.count().saturating_sub(1));
    (rss, None, open_fds)
}

#[cfg(windows)]
fn os_process_stats() -> (Option<u64>, Option<u64>, Option<usize>) {
    use windows_sys::Win32::System::{
        ProcessStatus::{K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS},
        Threading::{GetCurrentProcess, GetProcessHandleCount},
    };

    // SAFETY: `GetCurrentProcess` returns a pseudo-handle that never needs closing.
    let process = unsafe { GetCurrentProcess() };
    let mut counters = PROCESS_MEMORY_COUNTERS {
        cb: std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
        ..Default::default()
    };
    // SAFETY: `counters` is a valid, properly sized `PROCESS_MEMORY_COUNTERS` buffer.
    let rss = if unsafe { K32GetProcessMemoryInfo(process, &mut counters, counters.cb) } != 0 {
        u64::try_from(counters.WorkingSetSize).ok()
    } else {
        None
    };

    let mut handles: u32 = 0;
    // SAFETY: `handles` is a valid writable `u32` pointer for the current process handle count.
    let open_fds = if unsafe { GetProcessHandleCount(process, &mut handles) } != 0 {
        usize::try_from(handles).ok()
    } else {
        None
    };

    (rss, None, open_fds)
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
fn os_process_stats() -> (Option<u64>, Option<u64>, Option<usize>) {
    (None, None, None)
}

fn redact_proxy_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let (scheme, rest) = match trimmed.split_once("://") {
        Some((s, r)) => (Some(s), r),
        None => (None, trimmed),
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = match authority.rsplit_once('@') {
        Some((_, hp)) => hp,
        None => authority,
    };
    let safe_hp = crate::calls::truncate_utf8(host_port, 128);
    match scheme {
        Some(s) => format!("{s}://{safe_hp}"),
        None => safe_hp,
    }
}

fn read_proxy_env(upper: &str, lower: &str) -> Option<String> {
    let raw = env::var(upper).or_else(|_| env::var(lower)).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(redact_proxy_url(trimmed))
}

fn read_no_proxy_env() -> Option<String> {
    let raw = env::var("NO_PROXY").or_else(|_| env::var("no_proxy")).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(crate::calls::truncate_utf8(trimmed, 256))
}

fn file_size_or_zero(path: &Path) -> u64 {
    fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn sqlite_file_sizes(db_path: &Path) -> (u64, u64, u64) {
    let db_bytes = file_size_or_zero(db_path);
    let mut wal = db_path.as_os_str().to_os_string();
    wal.push("-wal");
    let wal_bytes = file_size_or_zero(Path::new(&wal));
    let mut shm = db_path.as_os_str().to_os_string();
    shm.push("-shm");
    let shm_bytes = file_size_or_zero(Path::new(&shm));
    (db_bytes, wal_bytes, shm_bytes)
}

#[derive(Clone, Copy)]
pub(crate) struct LogicalCounts {
    sessions: i64,
    items: i64,
    llm_calls: i64,
    attachments: i64,
    attachment_bytes: i64,
    missing_attachments: i64,
    hot_sync_sessions: i64,
    mcp_configured: i64,
    mcp_enabled: i64,
}

fn logical_counts(s: &mut store::Store) -> Result<LogicalCounts> {
    let changes = s.conn.total_changes();
    let version = s
        .conn
        .prepare_cached("PRAGMA data_version")?
        .query_row([], |r| r.get(0))?;
    let committed = s.conn.is_autocommit();
    if committed
        && let Some((old_changes, old_version, counts)) = s.runtime_counts
        && (old_changes, old_version) == (changes, version)
    {
        return Ok(counts);
    }
    let counts = s
        .conn
        .prepare_cached(
            "SELECT (SELECT count(*) FROM sessions WHERE deleted=0), (SELECT count(*) FROM items),
                (SELECT count(*) FROM llm_calls), (SELECT count(*) FROM attachments),
                (SELECT coalesce(sum(byte_len),0) FROM attachment_blobs),
                (SELECT count(*) FROM attachments WHERE local_present=0),
                (SELECT count(*) FROM sync_hot_sessions), count(*), coalesce(sum(enabled=1),0)
         FROM mcp_servers WHERE deleted=0",
        )?
        .query_row([], |r| {
            Ok(LogicalCounts {
                sessions: r.get(0)?,
                items: r.get(1)?,
                llm_calls: r.get(2)?,
                attachments: r.get(3)?,
                attachment_bytes: r.get(4)?,
                missing_attachments: r.get(5)?,
                hot_sync_sessions: r.get(6)?,
                mcp_configured: r.get(7)?,
                mcp_enabled: r.get(8)?,
            })
        })?;
    s.runtime_counts = committed.then_some((changes, version, counts));
    Ok(counts)
}

fn pragma_val<T: rusqlite::types::FromSql>(conn: &rusqlite::Connection, sql: &str) -> Result<T> {
    Ok(conn.prepare_cached(sql)?.query_row([], |r| r.get(0))?)
}

async fn runtime_snapshot(State(app): State<App>) -> Result<Json<Value>> {
    let mode = app.system.mode().await;
    let started_at = started_at_ms();
    let uptime_ms = (crate::utc::now_ms() - started_at).max(0);
    let (rss_bytes, footprint_bytes, open_fds) = os_process_stats();
    let metrics = tokio::runtime::Handle::current().metrics();
    let (db_bytes, wal_bytes, shm_bytes) = sqlite_file_sizes(app.db.db_path());
    let wal_ratio = if db_bytes > 0 {
        ((wal_bytes as f64 / db_bytes as f64) * 1000.0).round() / 1000.0
    } else {
        0.0
    };
    let writer = app.db.writer_stats();
    let (io_used, io_limit) = codemode::io_slots_stats();
    let (up_inflight, up_limit, up_bytes_used, up_bytes_limit) = media::upload_pool_stats();
    let hub: HubStats = app.streams.stats();
    let js_threads = app.codemode.js_threads();
    let outbound_used = app.cluster.net.rpc_outbound_used();
    let inbound_cap_used = app.cluster.net.cap_inbound_used();
    let inbound_exec_used = app.cluster.net.exec_inbound_used();
    let remote_relays = app.cluster.net.remote_sse_used();

    let (node_id, drift_ms, storage_json, active_sessions, cm_stats, mcp_json, hot_sync_sessions) =
        app.db
            .call(move |s| {
                let page_size: i64 = pragma_val(&s.conn, "PRAGMA page_size")?;
                let page_count: i64 = pragma_val(&s.conn, "PRAGMA page_count")?;
                let freelist_count: i64 = pragma_val(&s.conn, "PRAGMA freelist_count")?;
                let user_version: i64 = pragma_val(&s.conn, "PRAGMA user_version")?;
                let journal_mode: String = pragma_val(&s.conn, "PRAGMA journal_mode")?;
                let counts = logical_counts(s)?;
                let active_clients = s.mcp.active_clients(&s.conn)?;
                let cm = codemode::task_pool_stats(s);
                let storage = json!({
                    "db_bytes": db_bytes,
                    "wal_bytes": wal_bytes,
                    "shm_bytes": shm_bytes,
                    "wal_ratio": wal_ratio,
                    "page_size": page_size,
                    "page_count": page_count,
                    "freelist_count": freelist_count,
                    "user_version": user_version,
                    "journal_mode": journal_mode,
                    "rows": {
                        "sessions": counts.sessions,
                        "items": counts.items,
                        "llm_calls": counts.llm_calls,
                        "attachments": counts.attachments,
                    },
                    "attachment_bytes": counts.attachment_bytes,
                    "missing_attachments": counts.missing_attachments,
                    "writer": writer,
                });
                let mcp = json!({
                    "configured": counts.mcp_configured,
                    "enabled": counts.mcp_enabled,
                    "active_clients": active_clients,
                });
                Ok((
                    s.local_node_id.clone(),
                    s.hlc_drift_ms(),
                    storage,
                    s.active.len(),
                    cm,
                    mcp,
                    counts.hot_sync_sessions,
                ))
            })
            .await?;

    let mut process = json!({
        "pid": std::process::id(),
        "started_at": started_at,
        "uptime_ms": uptime_ms,
        "rss_bytes": rss_bytes,
        "open_fds": open_fds,
    });
    if let Some(fp) = footprint_bytes {
        process["footprint_bytes"] = json!(fp);
    }

    Ok(Json(json!({
        "node_id": node_id,
        "version": crate::VERSION,
        "os": current_os(),
        "arch": current_arch(),
        "mode": mode,
        "process": process,
        "tokio": {
            "workers": metrics.num_workers(),
            "alive_tasks": metrics.num_alive_tasks(),
            "global_queue_depth": metrics.global_queue_depth(),
        },
        "hlc": { "drift_ms": drift_ms },
        "storage": storage_json,
        "pools": {
            "active_sessions": active_sessions,
            "js_threads": js_threads,
            "codemode_tasks": {
                "active": cm_stats.0,
                "foreground": cm_stats.1,
                "background": cm_stats.2,
                "limit": cm_stats.3,
            },
            "io_slots": { "used": io_used, "limit": io_limit },
            "uploads": {
                "inflight": up_inflight,
                "limit": up_limit,
                "bytes_used": up_bytes_used,
                "bytes_limit": up_bytes_limit,
            },
            "sse": {
                "global_subscribers": hub.global_subscribers,
                "session_subscribers": hub.session_subscribers,
                "active_drafts": hub.active_drafts,
                "active_draft_bytes": hub.active_draft_bytes,
                "remote_relays": remote_relays,
                "remote_relays_limit": ExecServer::MAX_REMOTE_SSE,
                "lagged_resyncs": hub.lagged_resyncs,
                "relayed_dedups": hub.relayed_dedups,
            },
            "cluster_rpc": {
                "outbound_used": outbound_used,
                "outbound_limit": MAX_GLOBAL_INFLIGHT_RPC,
                "inbound_cap_used": inbound_cap_used,
                "inbound_cap_limit": CapServer::MAX_INBOUND,
                "inbound_exec_used": inbound_exec_used,
                "inbound_exec_limit": ExecServer::MAX_INBOUND,
                "hot_sync_sessions": hot_sync_sessions,
            },
        },
        "mcp": mcp_json,
        "proxy": {
            "http_proxy": read_proxy_env("HTTP_PROXY", "http_proxy"),
            "https_proxy": read_proxy_env("HTTPS_PROXY", "https_proxy"),
            "all_proxy": read_proxy_env("ALL_PROXY", "all_proxy"),
            "no_proxy": read_no_proxy_env(),
        },
    })))
}

fn join_text_parts(val: &Value, include_refusal: bool) -> String {
    val.as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|p| {
                    p["text"]
                        .as_str()
                        .or_else(|| include_refusal.then(|| p["refusal"].as_str()).flatten())
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_default()
}

fn preview_item(kind: &str, payload: &Value) -> String {
    let raw = match kind {
        "function_call" => format!(
            "{} {}",
            payload["name"].as_str().unwrap_or("tool"),
            payload["arguments"].as_str().unwrap_or("")
        ),
        "function_call_output" => payload["output"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| join_text_parts(&payload["output"], false)),
        "reasoning" => ["summary", "content"]
            .iter()
            .map(|k| join_text_parts(&payload[*k], false))
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(" "),
        "codemode_event" => format!(
            "{} #{}: {}",
            payload["event"].as_str().unwrap_or(""),
            payload["sequence"].as_i64().unwrap_or(0),
            join_text_parts(&payload["content"], false),
        ),
        "external_event" => format!(
            "[{} / {}]: {}",
            payload["source"].as_str().unwrap_or(""),
            payload["event_type"].as_str().unwrap_or(""),
            join_text_parts(&payload["content"], false),
        ),
        _ => payload["content"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| join_text_parts(&payload["content"], true)),
    };
    let clean: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    crate::calls::truncate_utf8(&clean, 140)
}

fn reasoning_would_skip(
    target: Protocol,
    provider_id: Option<crate::id::ProviderId>,
    model_key: &str,
    payload: &Value,
) -> bool {
    if let Some(pid) = provider_id {
        return !media::reasoning_replayable(target, pid, model_key, payload);
    }
    let src = payload.get("protocol").and_then(Value::as_str);
    match target {
        Protocol::OpenaiResponses => matches!(src, Some("openai-chat" | "anthropic-messages")),
        Protocol::OpenaiChat => src != Some("openai-chat"),
        Protocol::AnthropicMessages => src != Some("anthropic-messages"),
    }
}

async fn session_diagnostics(
    State(app): State<App>,
    AxumPath(sid): AxumPath<SessionId>,
) -> Result<Json<Value>> {
    if app.exec.presence().known_peer_count() > 0 {
        app.cluster.sync_session_on_demand(sid).await?;
    }
    let (active_subscribers, active_draft_bytes) = app.streams.session_stats(sid);
    let diag = app
        .db
        .call(move |s| {
            let info = session(&s.conn, sid)?;
            let (protocol, provider_id, model_key): (Protocol, Option<crate::id::ProviderId>, String) = s
                .conn
                .prepare_cached(
                    "SELECT p.protocol, m.provider_id, m.model_key FROM llm_models m
                     JOIN llm_providers p ON p.id=m.provider_id
                     WHERE m.id=?1",
                )?
                .query_row([info.model_id], |r| Ok((r.get(0)?, Some(r.get(1)?), r.get(2)?)))
                .unwrap_or((Protocol::OpenaiResponses, None, String::new()));
            let needs_model = store::needs_model(&s.conn, sid)?;
            let view_token = s.view_token(sid);

            let pending_user_messages: i64 = s.conn.prepare_cached(
                "SELECT count(*) FROM pending_inputs WHERE session_id=?1 AND kind='user_message'",
            )?
            .query_row([sid], |r| r.get(0))?;

            let mut ev_stmt = s.conn.prepare_cached(
                "SELECT i.id, i.payload FROM pending_inputs p
                 JOIN items i ON i.id=p.item_id
                 WHERE p.session_id=?1 AND p.kind='codemode_event'
                 ORDER BY p.item_id LIMIT 128",
            )?;
            let pending_codemode_events: Vec<Value> = ev_stmt
                .query_map([sid], |r| {
                    let id: ItemId = r.get(0)?;
                    let payload: Value = r.get(1)?;
                    Ok(json!({
                        "id": id,
                        "created_at": id.timestamp_ms(),
                        "task_id": payload["task_id"].as_str().unwrap_or(""),
                        "event": payload["event"].as_str().unwrap_or(""),
                        "sequence": payload["sequence"].as_i64().unwrap_or(0),
                        "notify": payload["notify"].as_bool().unwrap_or(false),
                    }))
                })?
                .collect::<rusqlite::Result<_>>()?;

            // Attachment bytes per item in active_context + missing attachments
            let mut att_by_item: HashMap<String, u64> = HashMap::new();
            let mut seen_atts: HashSet<AttachmentId> = HashSet::new();
            let mut total_attachment_bytes = 0u64;
            let mut missing_attachment_ids = Vec::new();
            {
                let mut att_stmt = s.conn.prepare_cached(
                    "SELECT ia.item_id, a.id, a.byte_len, (a.local_present=0)
                     FROM active_context ac
                     JOIN item_attachments ia ON ia.session_id=ac.session_id AND ia.item_id=coalesce(ac.item_id, ac.node_id)
                     JOIN attachments a ON a.id=ia.attachment_id
                     WHERE ac.session_id=?1",
                )?;
                let mut rows = att_stmt.query([sid])?;
                while let Some(r) = rows.next()? {
                    let item_id: String = r.get(0)?;
                    let att_id: AttachmentId = r.get(1)?;
                    let len = u64::try_from(r.get::<_, i64>(2)?).unwrap_or(0);
                    let missing: bool = r.get(3)?;
                    *att_by_item.entry(item_id).or_default() += len;
                    if seen_atts.insert(att_id) {
                        total_attachment_bytes = total_attachment_bytes.saturating_add(len);
                        if missing {
                            missing_attachment_ids.push(att_id);
                        }
                    }
                }
            }
            missing_attachment_ids.sort();

            // Context breakdown
            let mut total_items = 0usize;
            let mut total_payload_bytes = 0u64;
            let mut by_kind: BTreeMap<String, (usize, u64)> = BTreeMap::new();
            let mut skipped_count = 0usize;
            let mut skipped_bytes = 0u64;
            let mut ranked: Vec<(u64, i64, ItemId, String, u64, u64, String)> =
                Vec::with_capacity(11);
            {
                macro_rules! context_sizes {
                    ($bytes:literal) => { concat!("SELECT ac.position, i.id, i.kind, ", $bytes,
                        ", i.origin_node_id, CASE WHEN i.kind='reasoning' THEN i.payload END
                         FROM active_context ac JOIN items i ON i.id=ac.item_id
                         WHERE ac.session_id=?1 ORDER BY ac.position") };
                }
                let mut ctx_stmt = s.conn.prepare_cached(if s.has_octet_length {
                    context_sizes!("octet_length(i.payload)")
                } else { context_sizes!("length(CAST(i.payload AS BLOB))") })?;
                let mut rows = ctx_stmt.query([sid])?;
                while let Some(r) = rows.next()? {
                    let position: i64 = r.get(0)?;
                    let item_id: ItemId = r.get(1)?;
                    let kind: String = r.get(2)?;
                    let bytes = u64::try_from(r.get::<_, i64>(3)?).unwrap_or(0);
                    let origin_node_id: String = r.get(4)?;
                    let payload: Option<Value> = r.get(5)?;
                    total_items += 1;
                    total_payload_bytes = total_payload_bytes.saturating_add(bytes);
                    let entry = by_kind.entry(kind.clone()).or_default();
                    entry.0 += 1;
                    entry.1 = entry.1.saturating_add(bytes);
                    if kind == "reasoning"
                        && payload.as_ref().is_some_and(|p| reasoning_would_skip(protocol, provider_id, &model_key, p))
                    {
                        skipped_count += 1;
                        skipped_bytes = skipped_bytes.saturating_add(bytes);
                    }
                    let att_bytes = att_by_item.get(item_id.as_str()).copied().unwrap_or(0);
                    let weight = bytes.saturating_add(att_bytes);
                    if ranked.len() < 10
                        || ranked.last().is_some_and(|last| (weight, position) > (last.0, last.1))
                    {
                        ranked.push((weight, position, item_id, kind, bytes, att_bytes, origin_node_id));
                        ranked.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
                        ranked.truncate(10);
                    }
                }
            }
            let mut payload_stmt = s.conn.prepare_cached("SELECT payload FROM items WHERE id=?")?;
            let top_items: Vec<Value> = ranked
                .into_iter()
                .map(|(_, position, item_id, kind, payload_bytes, attachment_bytes, origin_node_id)| {
                    let payload: Value = payload_stmt.query_row([item_id], |r| r.get(0))?;
                    Ok(json!({
                        "position": position,
                        "item_id": item_id,
                        "kind": kind,
                        "payload_bytes": payload_bytes,
                        "attachment_bytes": attachment_bytes,
                        "created_at": item_id.timestamp_ms(),
                        "origin_node_id": origin_node_id,
                        "preview": preview_item(&kind, &payload),
                    }))
                })
                .collect::<rusqlite::Result<_>>()?;

            let by_kind_json: Map<String, Value> = by_kind
                .into_iter()
                .map(|(k, (count, payload_bytes))| {
                    (k, json!({ "count": count, "payload_bytes": payload_bytes }))
                })
                .collect();

            // Prompt cache break detection over succeeded calls
            let mut cache_breaks: VecDeque<Value> = VecDeque::with_capacity(20);
            {
                let mut call_stmt = s.conn.prepare_cached(
                    "SELECT id, started_at, input_end_position, input_uncached_tokens, cache_read_tokens, metrics
                     FROM llm_calls
                     WHERE session_id=?1 AND status='succeeded'
                     ORDER BY id ASC",
                )?;
                let mut rows = call_stmt.query([sid])?;
                let mut prev: Option<(Option<i64>, i64)> = None;
                while let Some(r) = rows.next()? {
                    let call_id: CallId = r.get(0)?;
                    let started_at: i64 = r.get(1)?;
                    let pos: Option<i64> = r.get(2)?;
                    let uncached: Option<i64> = r.get(3)?;
                    let cached: Option<i64> = r.get(4)?;
                    if let (Some(u), Some(c)) = (uncached, cached) {
                        if let Some((prev_pos, prev_cached)) = prev
                            && prev_cached > 0
                            && c == 0
                            && pos.zip(prev_pos).is_none_or(|(cur, old)| cur >= old)
                        {
                            let metrics: Option<Value> = r.get(5)?;
                            if cache_breaks.len() == 20 { cache_breaks.pop_front(); }
                            let diff = metrics.as_ref().and_then(|m| m.get("cache_diff"));
                            let mut entry = json!({
                                "call_id": call_id,
                                "started_at": started_at,
                                "input_end_position": pos,
                                "prev_input_end_position": prev_pos,
                                "prev_cache_read_tokens": prev_cached,
                                "input_uncached_tokens": u,
                            });
                            if let Some(attr) = diff.and_then(|d| d.get("reason")).and_then(Value::as_str) {
                                entry["attribution"] = json!(attr);
                            }
                            if let Some(dp) = diff.and_then(|d| d.get("first_diff_pos")).and_then(Value::as_i64) {
                                entry["first_diff_position"] = json!(dp);
                            }
                            if let Some(idle) = diff.and_then(|d| d.get("idle_ms")).and_then(Value::as_i64) {
                                entry["idle_ms"] = json!(idle);
                            }
                            cache_breaks.push_back(entry);
                        }
                        prev = Some((pos, c));
                    }
                }
            }

            // DAG branches + LCA relative to active_head
            let pruned_roots_count: i64 = s.conn.prepare_cached(
                "SELECT count(DISTINCT context_node_id) FROM pruned_context_nodes WHERE session_id=?1",
            )?
            .query_row([sid], |r| r.get(0))?;
            let leaves = list_session_leaves(&s.conn, sid)?;
            let mut primary_parents: HashMap<ContextNodeId, ContextNodeId> = HashMap::new();
            {
                let mut e_stmt = s.conn.prepare_cached(
                    "SELECT child_id, parent_id FROM context_edges
                     WHERE session_id=?1 AND deleted=0
                     ORDER BY child_id, ord ASC, parent_id ASC",
                )?;
                let mut rows = e_stmt.query([sid])?;
                while let Some(r) = rows.next()? {
                    primary_parents.entry(r.get(0)?).or_insert(r.get(1)?);
                }
            }
            let mut parent_map: HashMap<ContextNodeId, (Option<ContextNodeId>, i64)> =
                HashMap::new();
            {
                let mut n_stmt = s.conn.prepare_cached(
                    "SELECT id, depth FROM context_nodes WHERE session_id=?1",
                )?;
                let mut rows = n_stmt.query([sid])?;
                while let Some(r) = rows.next()? {
                    let id: ContextNodeId = r.get(0)?;
                    parent_map.insert(id, (primary_parents.get(&id).copied(), r.get(1)?));
                }
            }
            // Seed the active path, then compress each remaining parent walk into this map.
            // Inserting a provisional miss also terminates cycles and dangling paths.
            let mut nearest = HashMap::new();
            let mut active_depth = 0i64;
            let mut cur = info.active_head;
            while let Some(id) = cur && let Some(&(parent, depth)) = parent_map.get(&id) {
                if nearest.insert(id, (Some(id), depth)).is_some() { break; }
                if Some(id) == info.active_head { active_depth = depth; }
                cur = parent;
            }
            let mut path = Vec::new();
            let branches: Vec<Value> = leaves
                .into_iter()
                .map(|leaf| {
                    let is_active = info.active_head == Some(leaf.head_id);
                    let (lca_node_id, lca_depth) = if is_active {
                        (Some(leaf.head_id), leaf.depth)
                    } else {
                        let mut cur = Some(leaf.head_id);
                        let mut found = (None, 0);
                        while let Some(id) = cur {
                            if let Some(&ancestor) = nearest.get(&id) { found = ancestor; break; }
                            nearest.insert(id, (None, 0));
                            path.push(id);
                            cur = parent_map.get(&id).and_then(|(parent, _)| *parent);
                        }
                        for id in path.drain(..) { nearest.insert(id, found); }
                        found
                    };
                    json!({
                        "head_id": leaf.head_id,
                        "depth": leaf.depth,
                        "last_item_id": leaf.last_item_id,
                        "origin_node_id": leaf.origin_node_id,
                        "is_active": is_active,
                        "lca_node_id": lca_node_id,
                        "lca_depth": lca_depth,
                        "ahead": (leaf.depth - lca_depth).max(0),
                        "behind": (active_depth - lca_depth).max(0),
                    })
                })
                .collect();

            let sync_vectors: Vec<Value> = read_vector(&s.conn, &session_scope(sid))?
                .into_iter()
                .map(|(node_id, seq)| json!({ "node_id": node_id, "seq": seq }))
                .collect();

            Ok(json!({
                "session_id": sid,
                "model_id": info.model_id,
                "protocol": protocol.as_str(),
                "active_head": info.active_head,
                "state_machine": {
                    "needs_model": needs_model,
                    "view_token": view_token,
                    "active_subscribers": active_subscribers,
                    "active_draft_bytes": active_draft_bytes,
                    "pending_user_messages": usize::try_from(pending_user_messages).unwrap_or(0),
                    "pending_codemode_events": pending_codemode_events,
                },
                "context_breakdown": {
                    "total_items": total_items,
                    "total_payload_bytes": total_payload_bytes,
                    "total_attachment_bytes": total_attachment_bytes,
                    "missing_attachment_ids": missing_attachment_ids,
                    "by_kind": Value::Object(by_kind_json),
                    "skipped_reasoning": {
                        "count": skipped_count,
                        "payload_bytes": skipped_bytes,
                    },
                    "top_items": top_items,
                    "cache_breaks": Vec::from(cache_breaks),
                },
                "dag": {
                    "pruned_roots_count": pruned_roots_count,
                    "branches": branches,
                },
                "sync_vectors": sync_vectors,
            }))
        })
        .await?;

    Ok(Json(diag))
}
