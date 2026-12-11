use std::{env, fs, path::Path, sync::OnceLock};

use axum::{Router, extract::State, routing::get};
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
    media,
    store::{self},
};

static STARTED_AT_MS: OnceLock<i64> = OnceLock::new();

pub fn mark_started() {
    let _ = STARTED_AT_MS.set(crate::utc::now_ms());
}

fn started_at_ms() -> i64 {
    *STARTED_AT_MS.get_or_init(crate::utc::now_ms)
}

pub fn routes() -> Router<App> {
    Router::new().route("/runtime", get(runtime_snapshot))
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

fn pragma_val<T: rusqlite::types::FromSql>(conn: &rusqlite::Connection, sql: &str) -> Result<T> {
    Ok(conn.prepare_cached(sql)?.query_row([], |r| r.get(0))?)
}

async fn runtime_snapshot(State(app): State<App>) -> Result<Json<Value>> {
    let mode = app.system.mode().await;
    let started_at = started_at_ms();
    let uptime_ms = (crate::utc::now_ms() - started_at).max(0);
    let path = app.db.db_path().to_owned();
    let ((rss_bytes, footprint_bytes, open_fds), (db_bytes, wal_bytes, shm_bytes)) =
        tokio::task::spawn_blocking(move || (os_process_stats(), sqlite_file_sizes(&path)))
            .await
            .map_err(|e| crate::Error::internal(e.to_string()))?;
    let metrics = tokio::runtime::Handle::current().metrics();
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
            let counts = store::logical_counts(s)?;
            let active_clients = s.runtime.mcp.active_clients(&s.conn)?;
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
                s.runtime.active_branches().len(),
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
