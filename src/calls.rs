use crate::{
    App, Error, Result,
    id::{CallId, ModelId, SessionId},
    media,
    model::Input,
    pricing,
    store::DbTx,
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    routing::get,
};
use chrono::Utc;
use rusqlite::{OptionalExtension, Row, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

// Called inside the transaction which pins the session's input prefix.
pub fn begin(tx: &mut DbTx<'_>, sid: SessionId, end: i64) -> Result<Input> {
    let (
        model_id,
        provider_id,
        model,
        url,
        key,
        effort,
        cache_ttl,
        prices,
        head,
        protocol,
        max_output_tokens,
        capabilities,
    ) = tx
        .prepare_cached(
            "SELECT m.id,m.provider_id,m.model_key,p.base_url,p.api_key,s.reasoning_effort,s.cache_ttl,m.pricing,s.active_head,p.protocol,m.max_output_tokens,
                    m.archived_at IS NULL AND p.archived_at IS NULL,m.input_modalities,m.reasoning_efforts,m.cache_ttls
             FROM sessions s JOIN llm_models m ON m.id=s.model_id JOIN llm_providers p ON p.id=m.provider_id WHERE s.id=? AND s.deleted=0",
        )?
        .query_row([sid], |r| {
            Ok((
                r.get::<_, ModelId>(0)?,
                r.get::<_, crate::id::ProviderId>(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<String>>(6)?,
                pricing::compiled_book(r, 7)?,
                r.get::<_, Option<crate::id::ContextNodeId>>(8)?,
                r.get(9)?,
                r.get(10)?,
                crate::catalog::capability_columns(r, 11),
            ))
        })?;
    if !crate::cluster::ledger::session_branch_complete(tx, sid)? {
        return Err(Error::conflict(
            "session active branch changed or is incomplete",
        ));
    }
    let wire_head: Option<crate::id::ContextNodeId> = if end > 0 {
        let tip: Option<crate::id::ContextNodeId> = tx
            .prepare_cached(
                "SELECT node_id FROM active_context WHERE session_id=?1 AND position=?2",
            )?
            .query_row(params![sid, end], |r| r.get(0))
            .optional()?;
        if tip.is_none() {
            return Err(Error::conflict(
                "session active branch changed or is incomplete",
            ));
        }
        tip
    } else {
        None
    };
    let (system_prompt, system_hash) = crate::graph::effective_system_prompt(tx, sid)?;
    let (available, modalities, efforts, ttls) = capabilities?;
    crate::catalog::check_capabilities(
        model_id,
        available,
        &modalities,
        &efforts,
        &ttls,
        protocol,
    )?;
    media::check_call_input(tx, sid, model_id, protocol, &modalities, end, head)?;
    let prev_cache_end = if protocol == crate::model::Protocol::AnthropicMessages && end > 1 {
        tx.prepare_cached(
            "SELECT lc.input_end_position
             FROM llm_calls lc
             JOIN active_context ac
               ON ac.session_id = lc.session_id
              AND ac.position = lc.input_end_position
              AND (lc.input_head IS NULL OR ac.node_id = lc.input_head)
             WHERE lc.session_id = ?1
               AND lc.status = 'succeeded'
               AND lc.input_end_position IS NOT NULL
               AND lc.input_end_position > 0
               AND lc.input_end_position < ?2
             ORDER BY lc.id DESC
             LIMIT 1",
        )?
        .query_row(params![sid, end], |r| r.get::<_, i64>(0))
        .optional()?
    } else {
        None
    };
    let started_at = Utc::now().timestamp_millis();
    let snapshot = prices
        .as_ref()
        .and_then(|p| pricing::snapshot(p, started_at));
    let call_id = CallId::new()?;
    let origin_seq = crate::cluster::ledger::next_origin_seq(
        tx,
        crate::cluster::ledger::CALLS_SCOPE,
        tx.node_id,
    )?;
    tx.prepare_cached(
        "INSERT INTO llm_calls(id,session_id,model_id,reasoning_effort,cache_ttl,input_end_position,input_head,started_at,status,pricing_snapshot,origin_node_id,origin_seq)
         VALUES(?,?,?,?,?,?,?,?,'in_flight',?,?,?)",
    )?
    .execute(params![
        call_id,
        sid,
        model_id,
        effort,
        cache_ttl,
        end,
        head,
        started_at,
        snapshot,
        tx.node_id,
        origin_seq
    ])?;
    tx.stage_catalog();
    Ok(Input {
        call_id,
        provider_id,
        protocol,
        model,
        base_url: url,
        api_key: key,
        max_output_tokens,
        effort,
        cache_ttl,
        prev_cache_end,
        end,
        head,
        wire_head,
        system_prompt,
        system_hash,
        ephemeral_tail: None,
    })
}

pub const MAX_STORED_RAW_USAGE_BYTES: usize = 64 * 1024;
pub const MAX_STORED_ERROR_SUMMARY_BYTES: usize = 8 * 1024;
pub const MAX_STORED_RESPONSE_ID_BYTES: usize = 1024;
pub const MAX_STORED_METRICS_BYTES: usize = 4 * 1024;

pub(crate) fn truncate_utf8(s: &str, max: usize) -> String {
    s[..s.floor_char_boundary(max)].to_owned()
}

fn bounded_json(value: &Value, limit: usize) -> Option<String> {
    struct Buffer {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit - self.bytes.len() {
                return Err(std::io::ErrorKind::WriteZero.into());
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut buffer = Buffer {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut buffer, value).ok()?;
    String::from_utf8(buffer.bytes).ok()
}

pub(crate) fn clamp_raw_usage_str(raw: Option<String>) -> Option<String> {
    raw.filter(|s| s.len() <= MAX_STORED_RAW_USAGE_BYTES)
}

pub(crate) fn clamp_response_id(id: Option<String>) -> Option<String> {
    id.filter(|s| s.len() <= MAX_STORED_RESPONSE_ID_BYTES)
}

pub(crate) fn clamp_metrics_str(raw: Option<String>) -> Option<String> {
    raw.filter(|s| {
        s.len() <= MAX_STORED_METRICS_BYTES
            && serde_json::from_str::<Value>(s)
                .map(|v| v.is_object())
                .unwrap_or(false)
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetryRecord {
    pub attempt: u32,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    pub elapsed_ms: i64,
    pub backoff_ms: i64,
}

#[derive(Clone, Default)]
pub struct Report {
    pub protocol: crate::model::Protocol,
    pub cache_ttl: Option<String>,
    pub response_id: Option<String>,
    pub http_status: Option<u16>,
    pub usage: Option<Value>,
    pub request_bytes: Option<i64>,
    pub response_bytes: Option<i64>,
    pub ttfb_ms: Option<i64>,
    pub ttft_ms: Option<i64>,
    pub retry_count: i64,
    pub metrics: Option<Value>,
    pub stream_ended_at: Option<i64>,
}

impl Report {
    pub fn attach_retries(&mut self, retries: &[RetryRecord]) {
        self.retry_count = i64::try_from(retries.len()).unwrap_or(i64::MAX);
        if retries.is_empty() {
            return;
        }
        let total_ms: i64 = retries
            .iter()
            .fold(0i64, |acc, r| acc.saturating_add(r.elapsed_ms).saturating_add(r.backoff_ms));
        let obj = self
            .metrics
            .get_or_insert_with(|| serde_json::json!({}));
        if let Some(map) = obj.as_object_mut() {
            map.insert("retry_total_ms".into(), serde_json::json!(total_ms));
            map.insert("retries".into(), serde_json::json!(retries));
        }
    }

    pub fn finish(
        &mut self,
        tx: &mut DbTx<'_>,
        id: CallId,
        status: &str,
        reason: Option<&str>,
        at: i64,
    ) -> Result<()> {
        tx.savepoint("finish_call", |tx| {
            let Some((snapshot, origin_node_id)) = tx
                .prepare_cached(
                    "SELECT pricing_snapshot, origin_node_id FROM llm_calls WHERE id=? AND status='in_flight'",
                )?
                .query_row([id], |r| Ok((r.get::<_, Option<Value>>(0)?, r.get::<_, String>(1)?)))
                .optional()?
            else {
                return Ok(());
            };
            let origin_seq = crate::cluster::ledger::next_origin_seq(
                tx,
                crate::cluster::ledger::CALLS_SCOPE,
                &origin_node_id,
            )?;
            let full_usage = self.usage.as_ref().filter(|v| v.is_object());
            let bill = pricing::settle(
                self.protocol,
                self.cache_ttl.as_deref(),
                snapshot,
                full_usage,
            );
            let stored_usage = full_usage.and_then(|v| bounded_json(v, MAX_STORED_RAW_USAGE_BYTES));
            let stored_reason = reason.map(|r| truncate_utf8(r, MAX_STORED_ERROR_SUMMARY_BYTES));
            let stored_response_id = self.response_id.as_deref().filter(|s| s.len() <= MAX_STORED_RESPONSE_ID_BYTES);
            if let Some(ended_at) = self.stream_ended_at {
                let commit_ms = (Utc::now().timestamp_millis() - ended_at).max(0);
                let obj = self
                    .metrics
                    .get_or_insert_with(|| serde_json::json!({}));
                if let Some(map) = obj.as_object_mut() {
                    map.insert("commit_ms".into(), serde_json::json!(commit_ms));
                }
            }
            let stored_metrics = self.metrics.as_ref().filter(|v| v.is_object())
                .and_then(|v| bounded_json(v, MAX_STORED_METRICS_BYTES));
            tx.prepare_cached(
                "UPDATE llm_calls SET finished_at=?, status=?, error_summary=?, upstream_response_id=?,
                 http_status=?, raw_usage=?, input_uncached_tokens=?, cache_read_tokens=?, cache_write_tokens=?,
                 cache_write_1h_tokens=?, output_tokens=?, cost_nano_usd=?, pricing_snapshot=?,
                 request_bytes=?, response_bytes=?, ttfb_ms=?, ttft_ms=?, reasoning_tokens=?, retry_count=?, metrics=?,
                 origin_seq=? WHERE id=? AND status='in_flight'",
            )?
            .execute(params![
                at,
                status,
                stored_reason,
                stored_response_id,
                self.http_status,
                stored_usage,
                bill.input_uncached_tokens,
                bill.cache_read_tokens,
                bill.cache_write_tokens,
                bill.cache_write_1h_tokens,
                bill.output_tokens,
                bill.cost_nano_usd,
                bill.snapshot,
                self.request_bytes.filter(|v| *v >= 0),
                self.response_bytes.filter(|v| *v >= 0),
                self.ttfb_ms.filter(|v| *v >= 0),
                self.ttft_ms.filter(|v| *v >= 0),
                bill.reasoning_tokens,
                self.retry_count.max(0),
                stored_metrics,
                origin_seq,
                id
            ])?;
            tx.stage_catalog();
            Ok(())
        })
    }
}

pub fn routes() -> Router<App> {
    Router::new()
        .route("/calls", get(list))
        .route("/calls/summary", get(summary))
        .route("/calls/{id}", get(one))
}

#[derive(Serialize)]
struct Call {
    id: CallId,
    session_id: Option<SessionId>,
    model_id: ModelId,
    origin_node_id: String,
    reasoning_effort: Option<String>,
    cache_ttl: Option<String>,
    input_end_position: Option<i64>,
    started_at: i64,
    finished_at: Option<i64>,
    duration_ms: Option<i64>,
    status: String,
    upstream_response_id: Option<String>,
    http_status: Option<i64>,
    error_summary: Option<String>,
    raw_usage: Option<Value>,
    input_uncached_tokens: Option<i64>,
    cache_read_tokens: Option<i64>,
    cache_write_tokens: Option<i64>,
    cache_write_1h_tokens: Option<i64>,
    output_tokens: Option<i64>,
    reasoning_tokens: Option<i64>,
    pricing_snapshot: Option<Value>,
    cost_nano_usd: Option<i64>,
    cache_hit_ratio: Option<f64>,
    cache_saved_nano_usd: Option<i64>,
    request_bytes: Option<i64>,
    response_bytes: Option<i64>,
    ttfb_ms: Option<i64>,
    ttft_ms: Option<i64>,
    retry_count: i64,
    net_tps: Option<f64>,
    effective_tps: Option<f64>,
    tx_bytes_per_sec: Option<f64>,
    rx_bytes_per_sec: Option<f64>,
    metrics: Option<Value>,
}

fn rate_per_sec(quantity: i64, ms: i64) -> Option<f64> {
    if quantity <= 0 || ms <= 0 {
        return None;
    }
    Some(((quantity as f64) * 1000.0 / (ms as f64) * 100.0).round() / 100.0)
}

fn row(r: &Row<'_>) -> rusqlite::Result<Call> {
    let started_at: i64 = r.get("started_at")?;
    let finished_at: Option<i64> = r.get("finished_at")?;
    let duration_ms = finished_at.map(|f| (f - started_at).max(0));
    let input_uncached_tokens: Option<i64> = r.get("input_uncached_tokens")?;
    let cache_read_tokens: Option<i64> = r.get("cache_read_tokens")?;
    let cache_write_tokens: Option<i64> = r.get("cache_write_tokens")?;
    let output_tokens: Option<i64> = r.get("output_tokens")?;
    let pricing_snapshot: Option<Value> = r.get("pricing_snapshot")?;
    let request_bytes: Option<i64> = r.get("request_bytes")?;
    let response_bytes: Option<i64> = r.get("response_bytes")?;
    let ttfb_ms: Option<i64> = r.get("ttfb_ms")?;
    let ttft_ms: Option<i64> = r.get("ttft_ms")?;
    let metrics: Option<Value> = r.get("metrics")?;

    let cache_hit_ratio = match (input_uncached_tokens, cache_read_tokens, cache_write_tokens) {
        (Some(u), Some(cr), Some(cw)) => {
            let total = u.saturating_add(cr).saturating_add(cw);
            (total > 0).then(|| ((cr as f64 / total as f64) * 10000.0).round() / 10000.0)
        }
        _ => None,
    };
    let cache_saved_nano_usd =
        pricing::cache_saved_nano_usd(pricing_snapshot.as_ref(), cache_read_tokens);
    let generation_ms = duration_ms.and_then(|d| ttft_ms.map(|t| d - t)).filter(|ms| *ms > 0);
    let net_tps = output_tokens.and_then(|tok| generation_ms.and_then(|ms| rate_per_sec(tok, ms)));
    let effective_tps = output_tokens.and_then(|tok| duration_ms.and_then(|ms| rate_per_sec(tok, ms)));
    let upload_ms = metrics
        .as_ref()
        .and_then(|m| m.get("upload_ms"))
        .and_then(Value::as_i64)
        .filter(|ms| *ms > 0);
    let tx_bytes_per_sec =
        request_bytes.and_then(|b| upload_ms.or(ttfb_ms).and_then(|ms| rate_per_sec(b, ms)));
    let stream_ms = duration_ms.and_then(|d| ttfb_ms.map(|t| d - t)).filter(|ms| *ms > 0);
    let rx_bytes_per_sec = response_bytes.and_then(|b| {
        stream_ms
            .or(duration_ms)
            .and_then(|ms| rate_per_sec(b, ms))
    });

    Ok(Call {
        id: r.get("id")?,
        session_id: r.get("session_id")?,
        model_id: r.get("model_id")?,
        origin_node_id: r.get("origin_node_id")?,
        reasoning_effort: r.get("reasoning_effort")?,
        cache_ttl: r.get("cache_ttl")?,
        input_end_position: r.get("input_end_position")?,
        started_at,
        finished_at,
        duration_ms,
        status: r.get("status")?,
        upstream_response_id: r.get("upstream_response_id")?,
        http_status: r.get("http_status")?,
        error_summary: r.get("error_summary")?,
        raw_usage: r.get("raw_usage")?,
        input_uncached_tokens,
        cache_read_tokens,
        cache_write_tokens,
        cache_write_1h_tokens: r.get("cache_write_1h_tokens")?,
        output_tokens,
        reasoning_tokens: r.get("reasoning_tokens")?,
        pricing_snapshot,
        cost_nano_usd: r.get("cost_nano_usd")?,
        cache_hit_ratio,
        cache_saved_nano_usd,
        request_bytes,
        response_bytes,
        ttfb_ms,
        ttft_ms,
        retry_count: r.get("retry_count")?,
        net_tps,
        effective_tps,
        tx_bytes_per_sec,
        rx_bytes_per_sec,
        metrics,
    })
}

fn check_time_range(since: Option<i64>, until: Option<i64>) -> Result<()> {
    if since.is_some_and(|v| v < 0) || until.is_some_and(|v| v < 0) {
        return Err(Error::bad("since and until must be non-negative Unix ms"));
    }
    if let (Some(s), Some(u)) = (since, until)
        && s > u
    {
        return Err(Error::bad("since must not exceed until"));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filter {
    session_id: Option<SessionId>,
    model_id: Option<ModelId>,
    after: Option<CallId>,
    limit: Option<i64>,
    ids: Option<String>,
    since: Option<i64>,
    until: Option<i64>,
}

// The time index cannot also deliver global ID order. Probe its covering keys only,
// bounded by one page of candidates, before choosing it for a time-only ordered scan.
fn small_time_window(
    conn: &rusqlite::Connection,
    since: Option<i64>,
    until: Option<i64>,
) -> Result<bool> {
    let (sql, bounds): (_, &[&dyn rusqlite::ToSql]) = match (&since, &until) {
        (Some(lo), Some(hi)) => (
            "SELECT 1 FROM llm_calls WHERE started_at>=? AND started_at<=? LIMIT 1 OFFSET 200",
            &[lo, hi],
        ),
        (Some(lo), None) => (
            "SELECT 1 FROM llm_calls WHERE started_at>=? LIMIT 1 OFFSET 200",
            &[lo],
        ),
        (None, Some(hi)) => (
            "SELECT 1 FROM llm_calls WHERE started_at<=? LIMIT 1 OFFSET 200",
            &[hi],
        ),
        _ => return Ok(false),
    };
    Ok(conn.prepare_cached(sql)?.query(bounds)?.next()?.is_none())
}

// Every filter combination is static. A leading + keeps a broad time filter from
// displacing the ID cursor. Bounds are always bound as integers, matching column affinity.
macro_rules! call_query {
    ($q:expr, $small:expr, $prefix:expr, $tail:literal) => {{
        macro_rules! times {
            ($domain:literal, $index:literal, $col:literal) => {{
                macro_rules! sql {
                    ($time:expr) => {
                        concat!(
                            $prefix,
                            " FROM llm_calls ",
                            $index,
                            " WHERE 1",
                            $domain,
                            $time,
                            $tail
                        )
                    };
                }
                match ($q.since.is_some(), $q.until.is_some()) {
                    (false, false) => sql!(""),
                    (true, false) => sql!(concat!(" AND ", $col, ">=?3")),
                    (false, true) => sql!(concat!(" AND ", $col, "<=?4")),
                    (true, true) => sql!(concat!(" AND ", $col, ">=?3 AND ", $col, "<=?4")),
                }
            }};
        }
        macro_rules! scoped {
            ($where:literal, $index:literal) => {
                if $small {
                    times!($where, "INDEXED BY calls_by_started", "started_at")
                } else {
                    times!($where, $index, "started_at")
                }
            };
        }
        match ($q.session_id.is_some(), $q.model_id.is_some()) {
            (true, true) => scoped!(
                " AND session_id=?1 AND model_id=?2",
                "INDEXED BY calls_by_session"
            ),
            (true, false) => scoped!(" AND session_id=?1", "INDEXED BY calls_by_session"),
            (false, true) => scoped!(" AND model_id=?2", "INDEXED BY calls_by_model"),
            (false, false) if $small => times!("", "INDEXED BY calls_by_started", "started_at"),
            (false, false) => times!("", "", "+started_at"),
        }
    }};
}

fn bind_filters(stmt: &mut rusqlite::Statement<'_>, q: &SummaryFilter) -> rusqlite::Result<()> {
    if let Some(v) = &q.session_id {
        stmt.raw_bind_parameter(1, v)?;
    }
    if let Some(v) = &q.model_id {
        stmt.raw_bind_parameter(2, v)?;
    }
    if let Some(v) = q.since {
        stmt.raw_bind_parameter(3, v)?;
    }
    if let Some(v) = q.until {
        stmt.raw_bind_parameter(4, v)?;
    }
    Ok(())
}

async fn list(State(app): State<App>, Query(q): Query<Filter>) -> Result<Json<Vec<Call>>> {
    check_time_range(q.since, q.until)?;
    if let Some(raw_ids) = q.ids {
        if q.after.is_some() || q.limit.is_some() || q.since.is_some() || q.until.is_some() {
            return Err(Error::bad(
                "ids cannot be combined with after, limit, since, or until",
            ));
        }
        let mut ids = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for part in raw_ids.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                return Err(Error::bad("ids contains an empty entry"));
            }
            let id: CallId = trimmed.parse().map_err(Error::bad)?;
            if seen.insert(id) {
                if ids.len() >= 200 {
                    return Err(Error::bad("expected 1..200 call ids"));
                }
                ids.push(id);
            }
        }
        if ids.is_empty() {
            return Err(Error::bad("expected 1..200 call ids"));
        }
        return app
            .db
            .call(move |s| {
                let mut sql = String::from("SELECT * FROM llm_calls WHERE id IN (");
                sql.push_str(
                    &std::iter::repeat_n("?", ids.len())
                        .collect::<Vec<_>>()
                        .join(","),
                );
                sql.push(')');
                let mut bind: Vec<&dyn rusqlite::ToSql> =
                    ids.iter().map(|id| id as &dyn rusqlite::ToSql).collect();
                if let Some(sid) = &q.session_id {
                    sql.push_str(" AND session_id=?");
                    bind.push(sid);
                }
                if let Some(mid) = &q.model_id {
                    sql.push_str(" AND model_id=?");
                    bind.push(mid);
                }
                sql.push_str(" ORDER BY id");
                let mut stmt = s.conn.prepare(&sql)?;
                Ok(Json(
                    stmt.query_map(rusqlite::params_from_iter(bind), row)?
                        .collect::<rusqlite::Result<_>>()?,
                ))
            })
            .await;
    }
    let limit = q.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(Error::bad("expected limit 1..200"));
    }
    app.db
        .call(move |s| {
            let filters = SummaryFilter {
                session_id: q.session_id,
                model_id: q.model_id,
                since: q.since,
                until: q.until,
            };
            let small = small_time_window(&s.conn, filters.since, filters.until)?;
            let sql = call_query!(
                filters,
                small,
                "SELECT *",
                " AND id>?5 ORDER BY id LIMIT (?6+0)"
            );
            let mut stmt = s.conn.prepare_cached(sql)?;
            bind_filters(&mut stmt, &filters)?;
            stmt.raw_bind_parameter(5, q.after.as_ref().map_or("", CallId::as_str))?;
            stmt.raw_bind_parameter(6, limit)?;
            Ok(Json(
                stmt.raw_query()
                    .mapped(row)
                    .collect::<rusqlite::Result<_>>()?,
            ))
        })
        .await
}

async fn one(State(app): State<App>, Path(id): Path<CallId>) -> Result<Json<Call>> {
    app.db
        .call(move |s| {
            Ok(Json(
                s.conn
                    .prepare_cached("SELECT * FROM llm_calls WHERE id=?")?
                    .query_row([id], row)?,
            ))
        })
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SummaryFilter {
    session_id: Option<SessionId>,
    model_id: Option<ModelId>,
    since: Option<i64>,
    until: Option<i64>,
}

#[derive(Serialize)]
struct CallsSummary {
    call_count: i64,
    succeeded_count: i64,
    failed_count: i64,
    input_uncached_tokens: i64,
    cache_read_tokens: i64,
    cache_write_tokens: i64,
    cache_write_1h_tokens: i64,
    output_tokens: i64,
    reasoning_tokens: i64,
    cost_nano_usd: i64,
    cache_saved_nano_usd: i64,
    unpriced_succeeded_count: i64,
    last_input_tokens: Option<i64>,
    retry_count: i64,
    total_request_bytes: i64,
    total_response_bytes: i64,
    avg_ttfb_ms: Option<f64>,
    avg_ttft_ms: Option<f64>,
    avg_net_tps: Option<f64>,
}

fn round2(v: Option<f64>) -> Option<f64> {
    v.filter(|x| x.is_finite()).map(|x| (x * 100.0).round() / 100.0)
}

async fn summary(
    State(app): State<App>,
    Query(q): Query<SummaryFilter>,
) -> Result<Json<CallsSummary>> {
    check_time_range(q.since, q.until)?;
    app.db
        .call(move |s| {
            // Feed the original table order to the floating-point aggregates. Select only
            // the numeric inputs and status so the sorter never carries JSON payloads.
            let small = small_time_window(&s.conn, q.since, q.until)?;
            let aggregate_sql = call_query!(q, small,
                concat!("SELECT
                   count(*),
                   coalesce(sum(CASE WHEN status='succeeded' THEN 1 ELSE 0 END), 0),
                   coalesce(sum(CASE WHEN status IN ('failed','cancelled','interrupted') THEN 1 ELSE 0 END), 0),
                   coalesce(sum(coalesce(input_uncached_tokens, 0)), 0),
                   coalesce(sum(coalesce(cache_read_tokens, 0)), 0),
                   coalesce(sum(coalesce(cache_write_tokens, 0)), 0),
                   coalesce(sum(coalesce(cache_write_1h_tokens, 0)), 0),
                   coalesce(sum(coalesce(output_tokens, 0)), 0),
                   coalesce(sum(coalesce(reasoning_tokens, 0)), 0),
                   coalesce(sum(coalesce(cost_nano_usd, 0)), 0),
                   coalesce(sum(CASE WHEN status='succeeded' AND cost_nano_usd IS NULL THEN 1 ELSE 0 END), 0),
                   coalesce(sum(retry_count), 0),
                   coalesce(sum(coalesce(request_bytes, 0)), 0),
                   coalesce(sum(coalesce(response_bytes, 0)), 0),
                   avg(CASE WHEN status='succeeded' AND ttfb_ms IS NOT NULL THEN CAST(ttfb_ms AS REAL) END),
                   avg(CASE WHEN status='succeeded' AND ttft_ms IS NOT NULL THEN CAST(ttft_ms AS REAL) END),
                   avg(CASE WHEN status='succeeded' AND output_tokens > 0 AND finished_at IS NOT NULL AND ttft_ms IS NOT NULL
                                 AND (finished_at - started_at - ttft_ms) > 0
                            THEN (CAST(output_tokens AS REAL) * 1000.0) / CAST(finished_at - started_at - ttft_ms AS REAL) END)", " FROM (SELECT ",
                  "status,input_uncached_tokens,cache_read_tokens,cache_write_tokens,cache_write_1h_tokens,output_tokens,reasoning_tokens,cost_nano_usd,",
                  "retry_count,request_bytes,response_bytes,ttfb_ms,ttft_ms,finished_at,started_at"),
                " ORDER BY rowid)");
            let mut stmt = s.conn.prepare_cached(aggregate_sql)?;
            bind_filters(&mut stmt, &q)?;
            let mut summary = stmt.raw_query().next()?.map(|r| -> rusqlite::Result<CallsSummary> {
                Ok(CallsSummary {
                    call_count: r.get(0)?,
                    succeeded_count: r.get(1)?,
                    failed_count: r.get(2)?,
                    input_uncached_tokens: r.get(3)?,
                    cache_read_tokens: r.get(4)?,
                    cache_write_tokens: r.get(5)?,
                    cache_write_1h_tokens: r.get(6)?,
                    output_tokens: r.get(7)?,
                    reasoning_tokens: r.get(8)?,
                    cost_nano_usd: r.get(9)?,
                    cache_saved_nano_usd: 0,
                    unpriced_succeeded_count: r.get(10)?,
                    last_input_tokens: None,
                    retry_count: r.get(11)?,
                    total_request_bytes: r.get(12)?,
                    total_response_bytes: r.get(13)?,
                    avg_ttfb_ms: round2(r.get(14)?),
                    avg_ttft_ms: round2(r.get(15)?),
                    avg_net_tps: round2(r.get(16)?),
                })
            }).transpose()?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let mut last = s.conn.prepare_cached(call_query!(q, small,
                "SELECT coalesce(input_uncached_tokens,0)+coalesce(cache_read_tokens,0)+coalesce(cache_write_tokens,0)",
                " AND status='succeeded' AND (input_uncached_tokens IS NOT NULL OR cache_read_tokens IS NOT NULL OR cache_write_tokens IS NOT NULL) ORDER BY id DESC LIMIT 1"))?;
            bind_filters(&mut last, &q)?;
            summary.last_input_tokens = last.raw_query().next()?.map(|r| r.get(0)).transpose()?;
            let mut saved_stmt = s.conn.prepare_cached(call_query!(q, small, "SELECT pricing_snapshot,cache_read_tokens",
                " AND cache_read_tokens>0 AND pricing_snapshot IS NOT NULL"))?;
            bind_filters(&mut saved_stmt, &q)?;
            let mut rows = saved_stmt.raw_query();
            let mut saved_total = 0i64;
            while let Some(r) = rows.next()? {
                let snap: Option<Value> = r.get(0)?;
                let cached: Option<i64> = r.get(1)?;
                if let Some(saved) = pricing::cache_saved_nano_usd(snap.as_ref(), cached) {
                    saved_total = saved_total.saturating_add(saved);
                }
            }
            summary.cache_saved_nano_usd = saved_total;
            Ok(Json(summary))
        })
        .await
}
