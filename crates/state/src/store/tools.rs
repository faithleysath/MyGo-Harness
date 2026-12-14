use super::{DbTx, stage_tool_result};
use crate::{Error, Result, graph};
use mygo_types::id::{BranchId, InboxId, MessageId, RunId};
use rusqlite::Connection;
use serde_json::{Value, json};

pub(crate) fn check_head_commit(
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

pub(crate) fn add_context_item_at(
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
pub(crate) fn publish_tools(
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
            .prepare_cached(
                "SELECT CASE WHEN kind!='merge_import' THEN run_id END FROM messages WHERE id=?",
            )?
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
