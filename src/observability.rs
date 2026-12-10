use std::{collections::BTreeMap, env, fs, path::Path, sync::OnceLock};

use axum::{
    Router,
    extract::{Path as AxumPath, State},
    routing::get,
};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};

use crate::{
    App, Json, Result,
    cluster::{
        cap::CapServer,
        exec::ExecServer,
        identity::{current_arch, current_os},
        net::MAX_GLOBAL_INFLIGHT_RPC,
    },
    codemode,
    events::HubStats,
    id::{BranchId, InboxId, MessageId, PlanId, ProviderId, RunId},
    media,
    model::Protocol,
    store::{self, branch},
};

static STARTED_AT_MS: OnceLock<i64> = OnceLock::new();

pub fn mark_started() {
    let _ = STARTED_AT_MS.set(crate::utc::now_ms());
}

fn started_at_ms() -> i64 {
    *STARTED_AT_MS.get_or_init(crate::utc::now_ms)
}

pub fn routes() -> Router<App> {
    Router::new()
        .route("/runtime", get(runtime_snapshot))
        .route("/branches/{bid}/diagnostics", get(branch_diagnostics))
}

#[cfg(target_os = "macos")]
fn os_process_stats() -> (Option<u64>, Option<u64>, Option<usize>) {
    // `TASK_VM_INFO` (flavor 22) rev1 covers 38 `u32` words (152 bytes / 19 `u64`s):
    // word[2] (offset 16) = `resident_size`, word[18] (offset 144) = `phys_footprint`.
    const TASK_VM_INFO: u32 = 22;
    const TASK_VM_INFO_REV1_COUNT: u32 = 38;
    const _: () =
        assert!(std::mem::size_of::<[u64; 19]>() == (TASK_VM_INFO_REV1_COUNT as usize) * 4);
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
    let rss = fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|txt| {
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
    let raw = env::var("NO_PROXY")
        .or_else(|_| env::var("no_proxy"))
        .ok()?;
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
    branches: i64,
    messages: i64,
    inbox: i64,
    plans: i64,
    runs: i64,
    blobs: i64,
    blob_bytes: i64,
    missing_blobs: i64,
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
            "SELECT (SELECT count(*) FROM branches WHERE deleted=0),
                (SELECT count(*) FROM messages),
                (SELECT count(*) FROM inbox),
                (SELECT count(*) FROM input_plans),
                (SELECT count(*) FROM runs),
                (SELECT count(*) FROM blobs),
                (SELECT coalesce(sum(byte_len),0) FROM blobs),
                (SELECT count(*) FROM (SELECT DISTINCT r.blob_hash FROM blob_refs r
                    WHERE NOT EXISTS (SELECT 1 FROM blobs b WHERE b.content_hash=r.blob_hash))),
                count(*), coalesce(sum(enabled=1),0)
         FROM mcp_servers WHERE deleted=0",
        )?
        .query_row([], |r| {
            Ok(LogicalCounts {
                branches: r.get(0)?,
                messages: r.get(1)?,
                inbox: r.get(2)?,
                plans: r.get(3)?,
                runs: r.get(4)?,
                blobs: r.get(5)?,
                blob_bytes: r.get(6)?,
                missing_blobs: r.get(7)?,
                mcp_configured: r.get(8)?,
                mcp_enabled: r.get(9)?,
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

    let (node_id, drift_ms, storage_json, active_branches, cm_stats, mcp_json) = app
        .db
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
                    "branches": counts.branches,
                    "messages": counts.messages,
                    "inbox": counts.inbox,
                    "input_plans": counts.plans,
                    "runs": counts.runs,
                    "blobs": counts.blobs,
                },
                "blob_bytes": counts.blob_bytes,
                "missing_blobs": counts.missing_blobs,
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
            "active_branches": active_branches,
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
                "branch_subscribers": hub.branch_subscribers,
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
        "tool_call" => format!(
            "{} {}",
            payload["name"].as_str().unwrap_or("tool"),
            payload["arguments"].as_str().unwrap_or("")
        ),
        "tool_result" => payload["output"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| join_text_parts(&payload["output"], false)),
        "reasoning" => ["summary", "content"]
            .iter()
            .map(|k| join_text_parts(&payload[*k], false))
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(" "),
        "external_event" if payload.get("task_id").is_some() => format!(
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
        "checkpoint" => payload["summary"].as_str().unwrap_or("").to_owned(),
        "merge_import" => format!(
            "Imported {} from {}",
            payload["kind"].as_str().unwrap_or("message"),
            payload["source_message_id"].as_str().unwrap_or("")
        ),
        _ => payload["content"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| join_text_parts(&payload["content"], true)),
    };
    let clean: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    crate::calls::truncate_utf8(&clean, 140)
}

// Diagnostics examine a bounded recent window of this branch. Frozen run plans provide exact historical inputs.
const CONTEXT_SAMPLE: i64 = 128;
const CONTEXT_SAMPLE_BYTES: i64 = 16 * 1024 * 1024;

fn context_breakdown(
    s: &store::Store,
    bid: BranchId,
    model: Option<&(Protocol, ProviderId, String)>,
) -> Result<Value> {
    let end = store::max_context_position(&s.conn, bid)?;
    let size = if s.has_octet_length {
        "octet_length(m.payload_json)"
    } else {
        "length(CAST(m.payload_json AS BLOB))"
    };
    let sql = format!("SELECT c.position,m.id,m.kind,m.created_at,{size},
        CASE WHEN {size}<=8192 THEN m.payload_json END,
        (SELECT coalesce(sum(r.byte_len),0) FROM blob_refs r WHERE r.owner_kind='message_part' AND r.owner_id=m.id),
        CASE WHEN m.kind='reasoning' THEN json_object('protocol',json_extract(m.payload_json,'$.protocol'),
            'provider_id',json_extract(m.payload_json,'$.provider_id'),'model_key',json_extract(m.payload_json,'$.model_key')) END
        FROM branch_context c JOIN messages m ON m.id=c.message_id
        WHERE c.branch_id=?1 AND c.position>?2 ORDER BY c.position DESC LIMIT ?3");
    let mut stmt = s.conn.prepare_cached(&sql)?;
    let mut rows = stmt.query((bid, end - CONTEXT_SAMPLE, CONTEXT_SAMPLE))?;
    let mut kinds: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    let mut ranked = Vec::new();
    let (mut seen, mut payload_bytes, mut media_bytes) = (0, 0, 0);
    let (mut skipped_count, mut skipped_bytes) = (0, 0);
    let mut first = end + 1;
    while payload_bytes < CONTEXT_SAMPLE_BYTES
        && let Some(r) = rows.next()?
    {
        let position: i64 = r.get(0)?;
        let id: MessageId = r.get(1)?;
        let kind: String = r.get(2)?;
        let created_at: i64 = r.get(3)?;
        let size: i64 = r.get(4)?;
        let content: Option<Value> = r.get(5)?;
        let refs: i64 = r.get(6)?;
        if let Some((protocol, provider, key)) = model
            && let Some(identity) = r.get::<_, Option<Value>>(7)?
            && !media::wire::reasoning_replayable(*protocol, *provider, key, &identity)
        {
            skipped_count += 1;
            skipped_bytes += size;
        }
        let totals = kinds.entry(kind.clone()).or_default();
        totals.0 += 1;
        totals.1 += size;
        payload_bytes += size;
        media_bytes += refs;
        seen += 1;
        first = position;
        let weight = size + refs;
        let preview = content.as_ref().map(|body| preview_item(&kind, body));
        ranked.push((
            weight,
            position,
            json!({"position":position,"message_id":id,"kind":kind,"created_at":created_at,
            "payload_bytes":size,"media_bytes":refs,"preview":preview}),
        ));
    }
    ranked.sort_unstable_by_key(|r| std::cmp::Reverse((r.0, r.1)));
    let top: Vec<_> = ranked.into_iter().take(10).map(|(_, _, row)| row).collect();
    let by_kind: serde_json::Map<_, _> = kinds
        .into_iter()
        .map(|(kind, (count, bytes))| (kind, json!({"count":count,"payload_bytes":bytes})))
        .collect();
    let missing: Vec<Value> = s.conn.prepare_cached("SELECT r.owner_id,r.slot,r.byte_len FROM branch_context c
        JOIN blob_refs r ON r.owner_kind='message_part' AND r.owner_id=c.message_id
        WHERE c.branch_id=?1 AND c.position>=?2 AND NOT EXISTS(SELECT 1 FROM blobs b WHERE b.content_hash=r.blob_hash)
        ORDER BY c.position DESC LIMIT 64")?.query_map((bid,first), |r| Ok(json!({"message_id":r.get::<_,MessageId>(0)?,
            "slot":r.get::<_,String>(1)?,"byte_len":r.get::<_,i64>(2)?})))?.collect::<rusqlite::Result<_>>()?;
    Ok(
        json!({"total_messages":end,"sampled_messages":seen,"truncated":seen<end,"payload_bytes":payload_bytes,
        "referenced_media_bytes":media_bytes,"missing_parts":missing,"by_kind":by_kind,"skipped_reasoning":{"count":skipped_count,
        "payload_bytes":skipped_bytes},"top_messages":top,"cache_breaks":cache_breaks(&s.conn,bid)?}),
    )
}

fn cache_breaks(conn: &Connection, bid: BranchId) -> Result<Vec<Value>> {
    let mut stmt = conn.prepare_cached("WITH recent AS (SELECT id,plan_id,started_at,outcome,input_end_position,
        input_uncached_tokens,cache_read_tokens,metrics FROM runs WHERE branch_id=? ORDER BY id DESC LIMIT 128)
        SELECT id,plan_id,started_at,input_end_position,input_uncached_tokens,cache_read_tokens,
        substr(json_extract(metrics,'$.cache_diff.reason'),1,256),json_extract(metrics,'$.cache_diff.first_diff_pos'),
        json_extract(metrics,'$.cache_diff.idle_ms') FROM recent WHERE outcome='ok' AND input_uncached_tokens IS NOT NULL
        AND cache_read_tokens IS NOT NULL ORDER BY id")?;
    let mut rows = stmt.query([bid])?;
    let mut previous: Option<(Option<i64>, i64)> = None;
    let mut breaks = Vec::new();
    while let Some(r) = rows.next()? {
        let pos: Option<i64> = r.get(3)?;
        let cached: i64 = r.get(5)?;
        if let Some((prev_pos, prev_cached)) = previous
            && prev_cached > 0
            && cached == 0
            && pos.zip(prev_pos).is_none_or(|(now, old)| now >= old)
        {
            breaks.push(json!({"run_id":r.get::<_,RunId>(0)?,"plan_id":r.get::<_,PlanId>(1)?,"started_at":r.get::<_,i64>(2)?,
                "input_end_position":pos,"prev_input_end_position":prev_pos,"prev_cache_read_tokens":prev_cached,
                "input_uncached_tokens":r.get::<_,i64>(4)?,"attribution":r.get::<_,Option<String>>(6)?,
                "first_diff_position":r.get::<_,Option<i64>>(7)?,"idle_ms":r.get::<_,Option<i64>>(8)?}));
        }
        previous = Some((pos, cached));
    }
    if breaks.len() > 20 {
        breaks.drain(..breaks.len() - 20);
    }
    Ok(breaks)
}

async fn branch_diagnostics(
    State(app): State<App>,
    AxumPath(bid): AxumPath<BranchId>,
) -> Result<Json<Value>> {
    let (subscribers, draft_bytes) = app.streams.branch_stats(bid);
    let diagnostics = app.db.call(move |s| {
        let info = branch(&s.conn,bid)?;
        let model = s.conn.prepare_cached("SELECT p.protocol,m.provider_id,m.model_key FROM llm_models m JOIN llm_providers p ON p.id=m.provider_id WHERE m.id=?")?
            .query_row([info.model_id],|r| Ok((r.get::<_,Protocol>(0)?,r.get::<_,ProviderId>(1)?,r.get::<_,String>(2)?))).optional()?;
        let pending_user: i64 = s.conn.prepare_cached("SELECT count(*) FROM inbox WHERE branch_id=? AND withdrawn=0 AND consumed_by_message_id IS NULL AND kind='user'")?
            .query_row([bid],|r|r.get(0))?;
        let events: Vec<Value> = s.conn.prepare_cached("SELECT id,created_at,json_extract(payload_json,'$.task_id'),
            json_extract(payload_json,'$.event'),json_extract(payload_json,'$.sequence') FROM inbox WHERE branch_id=? AND
            withdrawn=0 AND consumed_by_message_id IS NULL AND kind='codemode_event' AND json_extract(payload_json,'$.notify')=1 ORDER BY created_at,id LIMIT 128")?
            .query_map([bid],|r| Ok(json!({"inbox_id":r.get::<_,InboxId>(0)?,"created_at":r.get::<_,i64>(1)?,
                "task_id":r.get::<_,String>(2)?,"event":r.get::<_,String>(3)?,"sequence":r.get::<_,i64>(4)?})))?.collect::<rusqlite::Result<_>>()?;
        let needs_model = (info.heads.len()<=1).then(|| store::needs_model(&s.conn,bid)).transpose()?;
        let context = context_breakdown(s,bid,model.as_ref())?;
        Ok(json!({"branch_id":bid,"model_id":info.model_id,"directory_id":info.directory_id,"heads":info.heads,
            "head_message_id":info.head_message_id,"protocol":model.as_ref().map(|m|m.0.as_str()),
            "state_machine":{"needs_model":needs_model,"view_token":s.view_token(bid),"active_subscribers":subscribers,
            "active_draft_bytes":draft_bytes,"pending_user_messages":pending_user,"pending_codemode_events":events},
            "context_breakdown":context}))
    }).await?;
    Ok(Json(diagnostics))
}
