use std::collections::{HashMap, HashSet};

use super::{DbTx, stage_tool_result};
use crate::{
    Error, Result, graph,
    id::{BranchId, InboxId, MessageId, RunId},
};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};

pub fn check_head_commit(
    conn: &Connection,
    bid: BranchId,
    expected: Option<Option<MessageId>>,
) -> Result<Option<MessageId>> {
    let head = graph::single_head(conn, bid)?;
    if expected.is_some_and(|wanted| wanted != head) {
        return Err(Error::conflict("branch head changed during execution"));
    }
    Ok(head)
}

pub fn add_context_item_at(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    kind: &str,
    item: &Value,
    run_id: RunId,
    expected: Option<Option<MessageId>>,
) -> Result<(MessageId, Option<MessageId>)> {
    let kind = match kind {
        "assistant_message" => "assistant",
        "function_call" => "tool_call",
        "function_call_output" => "tool_result",
        other => other,
    };
    let parent = check_head_commit(tx, bid, expected)?;
    let id = graph::append_message(tx, bid, parent, kind, item, &[], Some(run_id))?;
    Ok((id, Some(id)))
}

// Parallel receipts can finish in any order. Append them only after the entire assistant call
// group is present, in original call order. Local restart records the unknown external outcome.
pub fn publish_tools(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    recovering: bool,
    run_id: Option<RunId>,
    expected: Option<Option<MessageId>>,
) -> Result<(Vec<MessageId>, Option<MessageId>)> {
    let mut head = check_head_commit(tx, bid, expected)?;
    let run = match (run_id, head) {
        (Some(id), _) => Some(id),
        (None, Some(id)) => tx
            .prepare_cached("SELECT run_id FROM messages WHERE id=?")?
            .query_row([id], |r| r.get(0))?,
        _ => None,
    };
    let Some(run) = run else {
        return Ok((Vec::new(), head));
    };
    let calls = tx.prepare_cached("SELECT m.id,json_extract(m.payload_json,'$.call_id'),i.id,i.consumed_by_message_id
        FROM messages m JOIN branch_context c ON c.branch_id=?1 AND c.message_id=m.id
        LEFT JOIN inbox i ON i.branch_id=?1 AND i.idempotency_key='tool:'||m.id AND i.origin_node_id=m.origin_node_id
        WHERE m.run_id=?2 AND m.kind='tool_call' AND m.branch_origin_id=?1 ORDER BY c.position LIMIT 1025")?
        .query_map((bid,run),|r| Ok((r.get::<_,MessageId>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<InboxId>>(2)?,r.get::<_,Option<MessageId>>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    if calls.len() > 1024 {
        return Err(Error::conflict("parallel call group exceeds limit"));
    }
    let mut published = Vec::new();
    for (call, wire_id, receipt, consumed) in calls {
        if consumed.is_some() {
            continue;
        }
        let inbox = match receipt {
            Some(id) => id,
            None if recovering => {
                let body = json!({"type":"function_call_output","call_id":wire_id,"output":"Execution interrupted; result unknown."});
                stage_tool_result(tx, bid, call, &body, &[], false)?
            }
            None => return Err(Error::conflict("tool call is still awaiting a result")),
        };
        let id = super::inbox::consume_one(tx, bid, inbox, head, Some(run))?;
        head = Some(id);
        published.push(id);
    }
    Ok((published, head))
}

pub const LOOP_REMINDER_3: &str = "You have hit 3 consecutive repeated or failing tool steps. Pause, inspect the actual failure or state carefully, and try a genuinely different approach instead of repeating the same step.";
pub const LOOP_REMINDER_5: &str = "You have hit 5 consecutive repeated or failing tool steps. Stop retrying the same pattern—either diagnose the root cause with a different method or report the blocker clearly to the user. The harness will automatically pause this branch after 8 consecutive repeated or failing steps.";
pub const LOOP_STOP_THRESHOLD: usize = 8;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LoopStreak {
    pub repeat: usize,
    pub error: usize,
}

#[derive(Debug)]
struct ToolStepSummary {
    sigs: Option<Vec<[u8; 32]>>,
    all_failed: bool,
}

pub fn tool_output_is_failure(output: &Value) -> bool {
    let header = output.as_str().or_else(|| {
        output
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|part| part.get("text"))
            .and_then(Value::as_str)
    });
    let Some(header) = header else {
        return false;
    };
    let Ok(parsed) = serde_json::from_str::<Value>(header) else {
        return false;
    };
    matches!(
        parsed.get("status").and_then(Value::as_str),
        Some("error" | "failed")
    )
}

fn call_signature(name: &str, arguments: &str) -> Option<String> {
    match name {
        "codemode" => {
            if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(arguments)
                && let Some(code) = map.get("code").and_then(Value::as_str)
            {
                let trimmed = code.trim();
                if !trimmed.is_empty() {
                    return Some(format!("codemode:{trimmed}"));
                }
            }
            let trimmed = arguments.trim();
            (!trimmed.is_empty()).then(|| format!("codemode:raw:{trimmed}"))
        }
        "codemode_wait" => {
            if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(arguments) {
                let tc = map
                    .get("trigger_code")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                return tc.map(|code| format!("codemode_wait:{code}"));
            }
            let trimmed = arguments.trim();
            (!trimmed.is_empty() && trimmed != "{}").then(|| format!("codemode_wait:raw:{trimmed}"))
        }
        other => Some(format!("{other}:{}", arguments.trim())),
    }
}

fn summarize_step(calls: Vec<(Option<[u8; 32]>, bool)>) -> Option<ToolStepSummary> {
    if calls.is_empty() {
        return None;
    }
    let all_failed = calls.iter().all(|(_, failed)| *failed);
    let mut sigs = Vec::with_capacity(calls.len());
    let mut comparable = true;
    for (sig, _) in calls {
        match sig {
            Some(s) => sigs.push(s),
            None => comparable = false,
        }
    }
    let sigs = if comparable && !sigs.is_empty() {
        sigs.sort();
        Some(sigs)
    } else {
        None
    };
    Some(ToolStepSummary { sigs, all_failed })
}

fn compute_loop_streak(steps_newest_first: &[ToolStepSummary]) -> LoopStreak {
    let Some(first) = steps_newest_first.first() else {
        return LoopStreak::default();
    };
    let error = steps_newest_first
        .iter()
        .take_while(|step| step.all_failed)
        .count();
    let repeat = match &first.sigs {
        Some(target) => steps_newest_first
            .iter()
            .take_while(|step| step.sigs.as_ref() == Some(target))
            .count(),
        None => 0,
    };
    LoopStreak { repeat, error }
}

fn signature(name: &str, arguments: &str) -> Option<[u8; 32]> {
    call_signature(name, arguments).map(|s| *blake3::hash(s.as_bytes()).as_bytes())
}

// Inspect at most the last 128 active messages. Keep only fixed-size argument digests and
// success flags. A new user input, event or a completed text-only turn breaks the streak.
fn recent_tool_steps(
    conn: &Connection,
    bid: BranchId,
    skip_run: Option<RunId>,
) -> Result<Vec<ToolStepSummary>> {
    struct Row {
        id: MessageId,
        kind: String,
        target: Option<MessageId>,
        run: Option<RunId>,
    }
    let mut rows = conn.prepare_cached("SELECT m.id,m.kind,CASE WHEN m.kind='tool_result' THEN json_extract(m.payload_json,'$.call_message_id') END,m.run_id
        FROM branch_context c JOIN messages m ON m.id=c.message_id WHERE c.branch_id=?1 AND (?2 IS NULL OR m.run_id IS NOT ?2)
        ORDER BY c.position DESC LIMIT 128")?.query_map((bid,skip_run),|r|Ok(Row {id:r.get(0)?,kind:r.get(1)?,target:r.get(2)?,run:r.get(3)?}))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let runs: HashSet<_> = rows
        .iter()
        .filter(|r| r.kind == "tool_call")
        .filter_map(|r| r.run)
        .collect();
    if let Some(end) = rows.iter().position(|r| {
        matches!(
            r.kind.as_str(),
            "user" | "external_event" | "merge_import" | "checkpoint"
        ) || r.kind == "assistant" && r.run.is_none_or(|id| !runs.contains(&id))
    }) {
        rows.truncate(end);
    }
    let mut failed = HashMap::new();
    let mut call = conn.prepare_cached("SELECT json_extract(payload_json,'$.name'),json_extract(payload_json,'$.arguments') FROM messages WHERE id=?")?;
    let mut steps = Vec::new();
    let mut group = Vec::new();
    let mut last = None;
    for row in rows {
        if row.kind == "tool_result"
            && let Some(target) = row.target
        {
            let body: Value = conn
                .prepare_cached("SELECT payload_json FROM messages WHERE id=?")?
                .query_row([row.id], |r| r.get(0))?;
            failed.insert(target, tool_output_is_failure(&body["output"]));
        } else if row.kind == "tool_call" {
            if last != row.run
                && let Some(summary) = summarize_step(std::mem::take(&mut group))
            {
                steps.push(summary);
            }
            last = row.run;
            let sig = call.query_row([row.id], |r| {
                Ok(signature(r.get_ref(0)?.as_str()?, r.get_ref(1)?.as_str()?))
            })?;
            group.push((sig, failed.get(&row.id).copied().unwrap_or(false)));
        }
    }
    if let Some(summary) = summarize_step(group) {
        steps.push(summary);
    }
    Ok(steps)
}

pub fn recent_tool_streak(conn: &Connection, bid: BranchId) -> Result<LoopStreak> {
    Ok(compute_loop_streak(&recent_tool_steps(conn, bid, None)?))
}

pub fn loop_reminder_for_pending(
    conn: &Connection,
    bid: BranchId,
    original: MessageId,
    output: &Value,
) -> Result<Option<&'static str>> {
    let run: Option<RunId> = conn
        .prepare_cached(
            "SELECT run_id FROM messages WHERE id=?1 AND branch_origin_id=?2 AND kind='tool_call'",
        )?
        .query_row((original, bid), |r| r.get(0))
        .optional()?
        .flatten();
    let Some(run) = run else { return Ok(None) };
    let mut stmt=conn.prepare_cached("SELECT c.id,json_extract(c.payload_json,'$.name'),json_extract(c.payload_json,'$.arguments'),i.payload_json
        FROM messages c LEFT JOIN inbox i ON i.branch_id=c.branch_origin_id AND i.idempotency_key='tool:'||c.id AND i.origin_node_id=c.origin_node_id
        WHERE c.branch_origin_id=?1 AND c.run_id=?2 AND c.kind='tool_call' ORDER BY c.id LIMIT 1025")?;
    let mut rows = stmt.query((bid, run))?;
    let mut calls = Vec::new();
    while let Some(row) = rows.next()? {
        if calls.len() == 1024 {
            return Err(Error::bad("parallel tool limit exceeded"));
        }
        let id: MessageId = row.get(0)?;
        let is_failure = if id == original {
            tool_output_is_failure(output)
        } else if let Some(saved) = row.get::<_, Option<Value>>(3)? {
            tool_output_is_failure(&saved["output"])
        } else {
            return Ok(None);
        };
        let name = row.get_ref(1)?.as_str().map_err(rusqlite::Error::from)?;
        let args = row.get_ref(2)?.as_str().map_err(rusqlite::Error::from)?;
        calls.push((signature(name, args), is_failure));
    }
    let Some(pending) = summarize_step(calls) else {
        return Ok(None);
    };
    let mut steps = recent_tool_steps(conn, bid, Some(run))?;
    steps.insert(0, pending);
    let streak = compute_loop_streak(&steps);
    Ok(match streak.repeat.max(streak.error) {
        3 => Some(LOOP_REMINDER_3),
        5 => Some(LOOP_REMINDER_5),
        _ => None,
    })
}

pub fn attach_harness_notice(output: &Value, notice: &str) -> Value {
    match output {
        Value::String(s) => {
            if let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(s) {
                map.insert("harness_notice".into(), Value::String(notice.to_owned()));
                Value::String(Value::Object(map).to_string())
            } else {
                Value::String(format!("{s}\n\n[harness notice] {notice}"))
            }
        }
        Value::Array(items) => {
            let mut cloned = items.clone();
            cloned.push(json!({"type": "text", "text": format!("[harness notice] {notice}")}));
            Value::Array(cloned)
        }
        other => other.clone(),
    }
}
