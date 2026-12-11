use crate::{
    App, Json, Result,
    id::{BranchId, InboxId, MessageId, PlanId, ProviderId, RunId},
    model::Protocol,
    store::{self, branch},
};
use axum::extract::{Path as AxumPath, State};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use std::collections::BTreeMap;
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
            && !crate::model::wire::reasoning_replayable(*protocol, *provider, key, &identity)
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

pub(crate) async fn branch_diagnostics(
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
