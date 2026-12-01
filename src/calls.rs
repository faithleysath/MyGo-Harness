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
    let (model_id, model, url, key, effort, prices, head, protocol, max_output_tokens) = tx
        .prepare_cached(
            "SELECT m.id,m.model_key,p.base_url,p.api_key,s.reasoning_effort,m.pricing,s.active_head,p.protocol,m.max_output_tokens
             FROM sessions s JOIN llm_models m ON m.id=s.model_id JOIN llm_providers p ON p.id=m.provider_id WHERE s.id=? AND s.deleted=0",
        )?
        .query_row([sid], |r| {
            Ok((
                r.get::<_, ModelId>(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<Value>>(5)?,
                r.get::<_, Option<crate::id::ContextNodeId>>(6)?,
                r.get(7)?,
                r.get(8)?,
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
    let (modalities, _) = crate::catalog::available_capabilities(tx, model_id)?;
    media::check_call_input(tx, sid, model_id, &modalities, end)?;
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
        "INSERT INTO llm_calls(id,session_id,model_id,reasoning_effort,input_end_position,input_head,started_at,status,pricing_snapshot,origin_node_id,origin_seq)
         VALUES(?,?,?,?,?,?,?,'in_flight',?,?,?)",
    )?
    .execute(params![
        call_id,
        sid,
        model_id,
        effort,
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
        protocol,
        model,
        base_url: url,
        api_key: key,
        max_output_tokens,
        effort,
        end,
        head,
    })
}

pub const MAX_STORED_RAW_USAGE_BYTES: usize = 64 * 1024;
pub const MAX_STORED_ERROR_SUMMARY_BYTES: usize = 8 * 1024;
pub const MAX_STORED_RESPONSE_ID_BYTES: usize = 1024;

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

#[derive(Clone, Default)]
pub struct Report {
    pub protocol: crate::model::Protocol,
    pub response_id: Option<String>,
    pub http_status: Option<u16>,
    pub usage: Option<Value>,
}

impl Report {
    pub fn finish(
        self,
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
            let bill = pricing::settle(self.protocol, snapshot, full_usage.as_ref());
            let stored_usage = clamp_raw_usage(full_usage);
            let stored_reason = reason.map(|r| truncate_utf8(r, MAX_STORED_ERROR_SUMMARY_BYTES));
            let stored_response_id = clamp_response_id(self.response_id);
            tx.prepare_cached(
                "UPDATE llm_calls SET finished_at=?, status=?, error_summary=?, upstream_response_id=?,
                 http_status=?, raw_usage=?, input_uncached_tokens=?, cache_read_tokens=?, cache_write_tokens=?,
                 output_tokens=?, cost_nano_usd=?, pricing_snapshot=?, origin_seq=? WHERE id=? AND status='in_flight'",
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
                bill.output_tokens,
                bill.cost_nano_usd,
                bill.snapshot,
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
    reasoning_effort: Option<String>,
    input_end_position: Option<i64>,
    started_at: i64,
    finished_at: Option<i64>,
    status: String,
    upstream_response_id: Option<String>,
    http_status: Option<i64>,
    error_summary: Option<String>,
    raw_usage: Option<Value>,
    input_uncached_tokens: Option<i64>,
    cache_read_tokens: Option<i64>,
    cache_write_tokens: Option<i64>,
    output_tokens: Option<i64>,
    pricing_snapshot: Option<Value>,
    cost_nano_usd: Option<i64>,
}

fn row(r: &Row<'_>) -> rusqlite::Result<Call> {
    Ok(Call {
        id: r.get("id")?,
        session_id: r.get("session_id")?,
        model_id: r.get("model_id")?,
        reasoning_effort: r.get("reasoning_effort")?,
        input_end_position: r.get("input_end_position")?,
        started_at: r.get("started_at")?,
        finished_at: r.get("finished_at")?,
        status: r.get("status")?,
        upstream_response_id: r.get("upstream_response_id")?,
        http_status: r.get("http_status")?,
        error_summary: r.get("error_summary")?,
        raw_usage: r.get("raw_usage")?,
        input_uncached_tokens: r.get("input_uncached_tokens")?,
        cache_read_tokens: r.get("cache_read_tokens")?,
        cache_write_tokens: r.get("cache_write_tokens")?,
        output_tokens: r.get("output_tokens")?,
        pricing_snapshot: r.get("pricing_snapshot")?,
        cost_nano_usd: r.get("cost_nano_usd")?,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filter {
    session_id: Option<SessionId>,
    model_id: Option<ModelId>,
    after: Option<CallId>,
    limit: Option<i64>,
    ids: Option<String>,
}

async fn list(State(app): State<App>, Query(q): Query<Filter>) -> Result<Json<Vec<Call>>> {
    if let Some(raw_ids) = q.ids {
        if q.after.is_some() || q.limit.is_some() {
            return Err(Error::bad("ids cannot be combined with after or limit"));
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
    app.db.call(move |s| {
        let mut stmt = s.conn.prepare_cached("SELECT * FROM llm_calls WHERE id>?1 AND (?2 IS NULL OR session_id=?2) AND (?3 IS NULL OR model_id=?3) ORDER BY id LIMIT ?4")?;
        let after = q.after.as_ref().map_or("", CallId::as_str);
        Ok(Json(stmt.query_map(params![after, q.session_id, q.model_id, limit], row)?.collect::<rusqlite::Result<_>>()?))
    }).await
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
}

#[derive(Serialize)]
struct CallsSummary {
    call_count: i64,
    succeeded_count: i64,
    failed_count: i64,
    input_uncached_tokens: i64,
    cache_read_tokens: i64,
    cache_write_tokens: i64,
    output_tokens: i64,
    cost_nano_usd: i64,
    unpriced_succeeded_count: i64,
    last_input_tokens: Option<i64>,
}

async fn summary(
    State(app): State<App>,
    Query(q): Query<SummaryFilter>,
) -> Result<Json<CallsSummary>> {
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
                   coalesce(sum(coalesce(output_tokens, 0)), 0),
                   coalesce(sum(coalesce(cost_nano_usd, 0)), 0),
                   coalesce(sum(CASE WHEN status='succeeded' AND cost_nano_usd IS NULL THEN 1 ELSE 0 END), 0)
                 FROM llm_calls
                 WHERE (?1 IS NULL OR session_id=?1) AND (?2 IS NULL OR model_id=?2)",
            )?
            .query_row((q.session_id, q.model_id), |r| {
                Ok(CallsSummary {
                    call_count: r.get(0)?,
                    succeeded_count: r.get(1)?,
                    failed_count: r.get(2)?,
                    input_uncached_tokens: r.get(3)?,
                    cache_read_tokens: r.get(4)?,
                    cache_write_tokens: r.get(5)?,
                    output_tokens: r.get(6)?,
                    cost_nano_usd: r.get(7)?,
                    unpriced_succeeded_count: r.get(8)?,
                    last_input_tokens: None,
                })
            })?;
            summary.last_input_tokens = s.conn.prepare_cached(
                "SELECT coalesce(input_uncached_tokens, 0) + coalesce(cache_read_tokens, 0) + coalesce(cache_write_tokens, 0)
                 FROM llm_calls
                 WHERE (?1 IS NULL OR session_id=?1) AND (?2 IS NULL OR model_id=?2)
                   AND status='succeeded'
                   AND (input_uncached_tokens IS NOT NULL OR cache_read_tokens IS NOT NULL OR cache_write_tokens IS NOT NULL)
                 ORDER BY id DESC LIMIT 1",
            )?
            .query_row((q.session_id, q.model_id), |r| r.get(0))
            .optional()?;
            Ok(Json(summary))
        })
        .await
}
