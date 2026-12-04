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
    ) = tx
        .prepare_cached(
            "SELECT m.id,m.provider_id,m.model_key,p.base_url,p.api_key,s.reasoning_effort,s.cache_ttl,m.pricing,s.active_head,p.protocol,m.max_output_tokens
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
                r.get::<_, Option<Value>>(7)?,
                r.get::<_, Option<crate::id::ContextNodeId>>(8)?,
                r.get(9)?,
                r.get(10)?,
            ))
        })?;
    if end > 0 {
        let tip: Option<crate::id::ContextNodeId> = tx
            .prepare_cached(
                "SELECT node_id FROM active_context WHERE session_id=?1 AND position=?2",
            )?
            .query_row(params![sid, end], |r| r.get(0))
            .optional()?;
        if tip != head || head.is_none() {
            return Err(Error::conflict(
                "session active branch changed or is incomplete",
            ));
        }
    } else if head.is_some() {
        return Err(Error::conflict("session active context is incomplete"));
    }
    let (modalities, _, _, _) = crate::catalog::available_capabilities(tx, model_id)?;
    media::check_call_input(tx, sid, model_id, protocol, &modalities, end)?;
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
         VALUES(?,?,?,?,?,?,?,?,?,'in_flight',?,?,?)",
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
    })
}

pub const MAX_STORED_RAW_USAGE_BYTES: usize = 64 * 1024;
pub const MAX_STORED_ERROR_SUMMARY_BYTES: usize = 8 * 1024;
pub const MAX_STORED_RESPONSE_ID_BYTES: usize = 1024;
pub const MAX_STORED_METRICS_BYTES: usize = 4 * 1024;

pub(crate) fn truncate_utf8(s: &str, max: usize) -> String {
    s[..s.floor_char_boundary(max)].to_owned()
}

pub(crate) fn clamp_raw_usage(usage: Option<Value>) -> Option<Value> {
    usage.filter(|v| {
        serde_json::to_vec(v)
            .map(|b| b.len() <= MAX_STORED_RAW_USAGE_BYTES)
            .unwrap_or(false)
    })
}

pub(crate) fn clamp_raw_usage_str(raw: Option<String>) -> Option<String> {
    raw.filter(|s| s.len() <= MAX_STORED_RAW_USAGE_BYTES)
}

pub(crate) fn clamp_response_id(id: Option<String>) -> Option<String> {
    id.filter(|s| s.len() <= MAX_STORED_RESPONSE_ID_BYTES)
}

pub(crate) fn clamp_metrics(metrics: Option<Value>) -> Option<Value> {
    metrics.filter(|v| {
        v.is_object()
            && serde_json::to_vec(v)
                .map(|b| b.len() <= MAX_STORED_METRICS_BYTES)
                .unwrap_or(false)
    })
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
        mut self,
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
            let full_usage = self.usage.filter(Value::is_object);
            let bill = pricing::settle(
                self.protocol,
                self.cache_ttl.as_deref(),
                snapshot,
                full_usage.as_ref(),
            );
            let stored_usage = clamp_raw_usage(full_usage);
            let stored_reason = reason.map(|r| truncate_utf8(r, MAX_STORED_ERROR_SUMMARY_BYTES));
            let stored_response_id = clamp_response_id(self.response_id);
            if let Some(ended_at) = self.stream_ended_at {
                let commit_ms = (Utc::now().timestamp_millis() - ended_at).max(0);
                let obj = self
                    .metrics
                    .get_or_insert_with(|| serde_json::json!({}));
                if let Some(map) = obj.as_object_mut() {
                    map.insert("commit_ms".into(), serde_json::json!(commit_ms));
                }
            }
            let stored_metrics = clamp_metrics(self.metrics);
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
                let mut sql = String::from(
                    "SELECT * FROM llm_calls WHERE (?1 IS NULL OR session_id=?1) AND (?2 IS NULL OR model_id=?2) AND id IN (",
                );
                for idx in 0..ids.len() {
                    if idx > 0 {
                        sql.push(',');
                    }
                    use std::fmt::Write;
                    let _ = write!(sql, "?{}", idx + 3);
                }
                sql.push_str(") ORDER BY id");
                let mut bind: Vec<rusqlite::types::Value> = Vec::with_capacity(ids.len() + 2);
                bind.push(match q.session_id {
                    Some(sid) => rusqlite::types::Value::Text(sid.as_str().to_owned()),
                    None => rusqlite::types::Value::Null,
                });
                bind.push(match q.model_id {
                    Some(mid) => rusqlite::types::Value::Text(mid.as_str().to_owned()),
                    None => rusqlite::types::Value::Null,
                });
                for id in ids {
                    bind.push(rusqlite::types::Value::Text(id.as_str().to_owned()));
                }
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
            let mut stmt = s.conn.prepare_cached(
                "SELECT * FROM llm_calls
                 WHERE id>?1
                   AND (?2 IS NULL OR session_id=?2)
                   AND (?3 IS NULL OR model_id=?3)
                   AND (?4 IS NULL OR started_at>=?4)
                   AND (?5 IS NULL OR started_at<=?5)
                 ORDER BY id LIMIT ?6",
            )?;
            let after = q.after.as_ref().map_or("", CallId::as_str);
            Ok(Json(
                stmt.query_map(
                    params![after, q.session_id, q.model_id, q.since, q.until, limit],
                    row,
                )?
                .collect::<rusqlite::Result<_>>()?,
            ))
        })
        .await
}

async fn one(State(app): State<App>, Path(id): Path<CallId>) -> Result<Json<Call>> {
    app.db
        .call(move |s| {
            Ok(Json(s.conn.query_row(
                "SELECT * FROM llm_calls WHERE id=?",
                [id],
                row,
            )?))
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
            let mut summary = s.conn.prepare_cached(
                "SELECT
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
                            THEN (CAST(output_tokens AS REAL) * 1000.0) / CAST(finished_at - started_at - ttft_ms AS REAL) END)
                 FROM llm_calls
                 WHERE (?1 IS NULL OR session_id=?1)
                   AND (?2 IS NULL OR model_id=?2)
                   AND (?3 IS NULL OR started_at>=?3)
                   AND (?4 IS NULL OR started_at<=?4)",
            )?
            .query_row(params![q.session_id, q.model_id, q.since, q.until], |r| {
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
            })?;
            summary.last_input_tokens = s.conn.prepare_cached(
                "SELECT coalesce(input_uncached_tokens, 0) + coalesce(cache_read_tokens, 0) + coalesce(cache_write_tokens, 0)
                 FROM llm_calls
                 WHERE (?1 IS NULL OR session_id=?1)
                   AND (?2 IS NULL OR model_id=?2)
                   AND (?3 IS NULL OR started_at>=?3)
                   AND (?4 IS NULL OR started_at<=?4)
                   AND status='succeeded'
                   AND (input_uncached_tokens IS NOT NULL OR cache_read_tokens IS NOT NULL OR cache_write_tokens IS NOT NULL)
                 ORDER BY id DESC LIMIT 1",
            )?
            .query_row(params![q.session_id, q.model_id, q.since, q.until], |r| r.get(0))
            .optional()?;
            let mut saved_stmt = s.conn.prepare_cached(
                "SELECT pricing_snapshot, cache_read_tokens
                 FROM llm_calls
                 WHERE (?1 IS NULL OR session_id=?1)
                   AND (?2 IS NULL OR model_id=?2)
                   AND (?3 IS NULL OR started_at>=?3)
                   AND (?4 IS NULL OR started_at<=?4)
                   AND cache_read_tokens > 0
                   AND pricing_snapshot IS NOT NULL",
            )?;
            let mut rows = saved_stmt.query(params![q.session_id, q.model_id, q.since, q.until])?;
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
