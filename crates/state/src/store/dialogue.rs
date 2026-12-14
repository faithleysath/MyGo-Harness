use super::{Db, DbTx, Enqueued, branch};
use crate::{Error, Result, graph};
use mygo_types::{
    Branch, BranchStatus,
    id::{BranchId, EntryId, HistoryId, InboxId, MessageId},
};
use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use serde_json::{Value, json};

fn writable_head(
    tx: &DbTx<'_>,
    bid: BranchId,
    expected: Option<Option<MessageId>>,
) -> Result<Option<MessageId>> {
    let current = branch(tx, bid)?;
    if matches!(
        current.status,
        BranchStatus::Running | BranchStatus::Pausing
    ) {
        return Err(Error::conflict(
            "branch is running; queue input in its inbox",
        ));
    }
    let head = graph::single_head(tx, bid)?;
    if !crate::cluster::ledger::branch_complete(tx, bid)? {
        return Err(Error::conflict(
            "the selected message prefix is unavailable on this node",
        ));
    }
    if expected.is_some_and(|id| id != head) {
        return Err(Error::conflict("branch head changed"));
    }
    Ok(head)
}

const MAX_REFERENCES: usize = 16;
const MAX_RENDER_BYTES: usize = 512 * 1024;

fn render_references(
    conn: &Connection,
    content: &mut Value,
    ids: Vec<EntryId>,
    principal: &str,
) -> Result<Vec<graph::Observation>> {
    if ids.len() > MAX_REFERENCES {
        return Err(Error::bad(
            "at most 16 explicit resource references are allowed",
        ));
    }
    let mut authorized = false;
    let mut authorize = || -> Result<()> {
        if !authorized {
            crate::media::require_workspace_read(conn, principal)?;
            authorized = true;
        }
        Ok(())
    };
    if !ids.is_empty() {
        authorize()?;
    }
    let mut batch = crate::resources::ReferenceBatch::new(MAX_REFERENCES, MAX_RENDER_BYTES);
    for id in ids {
        batch.add(id)?;
    }
    let mut scan = |text: &str| -> Result<()> {
        if text.contains("entry://") || text.contains("vfs://") {
            authorize()?;
            batch.scan(conn, text)?;
        }
        Ok(())
    };
    match &*content {
        Value::String(text) => scan(text)?,
        Value::Array(parts) => {
            if parts.len() > 1024 {
                return Err(Error::bad("too many content parts"));
            }
            for part in parts {
                if matches!(part["type"].as_str(), Some("text" | "input_text"))
                    && let Some(text) = part["text"].as_str()
                {
                    scan(text)?;
                }
            }
        }
        _ => return Err(Error::bad("expected text or content parts")),
    }
    let references = batch.take_ids();
    if references.is_empty() {
        return Ok(Vec::new());
    }
    let mut parts = match content.take() {
        Value::Array(parts) => parts,
        text => vec![json!({"type":"text","text":text})],
    };
    let mut observations = Vec::with_capacity(references.len());
    for id in references {
        let (resource, observation) = batch.render(conn, id)?;
        let extra = resource.content_parts();
        if parts.len() + extra.len() > 1024 {
            return Err(Error::bad("referenced resources exceed the message budget"));
        }
        parts.extend(extra);
        observations.push(observation);
    }
    *content = Value::Array(parts);
    Ok(observations)
}

// Compare the original operation before rendering live resources or promoting temporary uploads.
fn request_digest(key: &Option<String>, input: impl Serialize) -> Result<Option<String>> {
    if key.is_none() {
        return Ok(None);
    }
    let mut hash = blake3::Hasher::new();
    serde_json::to_writer(&mut hash, &input).map_err(|e| Error::bad(e.to_string()))?;
    Ok(Some(hash.finalize().to_hex().to_string()))
}

fn existing_input(
    conn: &Connection,
    bid: BranchId,
    key: Option<&str>,
    digest: Option<&str>,
) -> Result<Option<InboxId>> {
    let Some(key) = key else {
        return Ok(None);
    };
    let existing: Option<(InboxId, Option<String>)> = conn.prepare_cached(
        "SELECT id,CASE WHEN withdrawn=0 THEN json_extract(delegation_json,'$.request_hash') END FROM inbox WHERE branch_id=? AND idempotency_key=? ORDER BY origin_node_id=(SELECT node_id FROM local_node WHERE id=1) DESC,id LIMIT 1",
    )?.query_row((bid,key),|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    match existing {
        Some((id, Some(saved))) if Some(saved.as_str()) == digest => Ok(Some(id)),
        Some(_) => Err(Error::conflict(
            "idempotency key reused for a different operation",
        )),
        None => Ok(None),
    }
}

struct UserInput {
    bid: BranchId,
    content: Value,
    entry_ids: Vec<EntryId>,
    key: Option<String>,
    digest: Option<String>,
    principal: String,
}

impl UserInput {
    async fn ready(self, db: &Db) -> Result<Self> {
        if !db.presence.has_null_attachments() {
            return Ok(self);
        }
        let actor = self.principal.clone();
        let bid = self.bid;
        let key = self.key.clone();
        let digest = self.digest.clone();
        db.prepare_content(
            self.content.clone(),
            self.entry_ids.clone(),
            actor,
            Some((bid, key, digest)),
        )
        .await?;
        Ok(self)
    }

    fn insert(
        mut self,
        tx: &mut DbTx<'_>,
        new_turn: bool,
        target: Option<&str>,
    ) -> Result<InboxId> {
        let observations =
            render_references(tx, &mut self.content, self.entry_ids, &self.principal)?;
        let payload = json!({"role":"user","content":self.content});
        let saved = super::enqueue_user_as(
            tx,
            self.bid,
            &payload,
            &observations,
            self.key.as_deref(),
            &self.principal,
            super::UserDelivery {
                new_turn,
                request_hash: self.digest.as_deref(),
                target,
            },
        )?;
        let Enqueued::Created(id) = saved else {
            return Err(Error::conflict("idempotency key is already in use"));
        };
        Ok(id)
    }
}

pub struct AppendInput {
    kind: String,
    payload: Value,
    entry_ids: Vec<EntryId>,
}

impl AppendInput {
    // Reject malformed payloads before probing a writer. References are resolved in the transaction.
    pub fn new(kind: String, payload: Value, entry_ids: Vec<EntryId>) -> Result<Self> {
        graph::validate_message(&kind, &payload)?;
        Ok(Self {
            kind,
            payload,
            entry_ids,
        })
    }
}

pub struct TurnInput {
    pub content: Value,
    pub entry_ids: Vec<EntryId>,
    pub parent_id: Option<Option<MessageId>>,
    pub auto_run: bool,
    pub node: Option<String>,
}

#[derive(Serialize)]
pub struct TurnReceipt {
    pub inbox_id: InboxId,
    pub message_id: Option<MessageId>,
    pub branch: Branch,
}

impl Db {
    // Only run the extra read while the store has placeholders. The final
    // write resolves the client handles again, including any changed path.
    async fn prepare_content(
        &self,
        content: Value,
        ids: Vec<EntryId>,
        actor: String,
        op: Option<(BranchId, Option<String>, Option<String>)>,
    ) -> Result<()> {
        for _ in 0..3 {
            let mut parts = content.clone();
            let entries = ids.clone();
            let principal = actor.clone();
            let operation = op.clone();
            let missing = self
                .call(move |s| {
                    if let Some((bid, key, digest)) = operation
                        && existing_input(&s.conn, bid, key.as_deref(), digest.as_deref())?
                            .is_some()
                    {
                        return Ok(std::collections::BTreeSet::new());
                    }
                    let observations = render_references(&s.conn, &mut parts, entries, &principal)?;
                    let mut missing =
                        crate::media::missing_resources(&s.conn, &observations, false)?;
                    if let Some(parts) = parts.as_array() {
                        for (hash, len) in crate::media::input_parts(&s.conn, parts, &principal)? {
                            if !crate::blobs::blob_present(&s.conn, &hash, Some(len))? {
                                missing.insert(hash);
                            }
                        }
                    }
                    Ok(missing)
                })
                .await?;
            if missing.is_empty() {
                return Ok(());
            }
            for hash in missing {
                self.hydrate(hash).await?;
            }
        }
        Err(Error::conflict("input sources changed while fetching"))
    }

    pub async fn append_message(
        &self,
        bid: BranchId,
        parent_id: Option<Option<MessageId>>,
        input: AppendInput,
        author: String,
    ) -> Result<MessageId> {
        if self.presence.has_null_attachments() {
            if input.kind == "user" {
                self.prepare_content(
                    input.payload["content"].clone(),
                    input.entry_ids.clone(),
                    author.clone(),
                    None,
                )
                .await?;
            } else {
                let parts = crate::media::stored_parts(&input.kind, &input.payload)?.to_vec();
                let actor = author.clone();
                let refs = self
                    .call(move |s| crate::media::input_parts(&s.conn, &parts, &actor))
                    .await?;
                self.hydrate_missing(refs).await?;
            }
        }
        self.write(
            move |tx| {
                let AppendInput {
                    kind,
                    mut payload,
                    entry_ids,
                } = input;
                let parent = writable_head(tx, bid, parent_id)?;
                let observations = if kind == "user" {
                    render_references(tx, &mut payload["content"], entry_ids, &author)?
                } else if entry_ids.is_empty() {
                    Vec::new()
                } else {
                    return Err(Error::bad("entry_ids require a user message"));
                };
                let id = graph::append_message_as(
                    tx,
                    bid,
                    parent,
                    &kind,
                    &payload,
                    &observations,
                    None,
                    &author,
                )?;
                Ok((id, branch(tx, bid)?))
            },
            move |s, (id, updated)| {
                s.item_saved(bid, id)?;
                s.publish_branch_updated(bid, updated);
                Ok(id)
            },
        )
        .await
    }

    pub async fn message_json(&self, mid: MessageId) -> Result<String> {
        self.call(move |s| {
            Ok(s.conn.prepare_cached(
                "SELECT json_object('id',id,'parent_id',parent_id,'depth',depth,
                    'branch_origin_id',branch_origin_id,'inbox_id',inbox_id,'turn_id',turn_id,'run_id',run_id,'kind',kind,
                    'payload',json(payload_json),'observations',json(observations_json),'source_origin_ids',json(source_origin_ids_json),
                    'send_to_llm',json(CASE send_to_llm WHEN 1 THEN 'true' ELSE 'false' END),'created_at',created_at)
                 FROM messages WHERE id=?",
            )?.query_row([mid], |r| r.get(0))?)
        }).await
    }

    pub async fn enqueue_user_local(
        &self,
        bid: BranchId,
        content: Value,
        entry_ids: Vec<EntryId>,
        key: Option<String>,
        principal: String,
    ) -> Result<(bool, InboxId)> {
        let digest = request_digest(&key, ("inbox", &principal, &content, &entry_ids))?;
        let input = UserInput {
            bid,
            content,
            entry_ids,
            key,
            digest,
            principal,
        }
        .ready(self)
        .await?;
        self.write(
            move |tx| {
                branch(tx, bid)?;
                if let Some(id) =
                    existing_input(tx, bid, input.key.as_deref(), input.digest.as_deref())?
                {
                    return Ok((false, id));
                }
                Ok((true, input.insert(tx, false, None)?))
            },
            move |s, (created, id)| {
                if created {
                    s.wake_waiters(bid);
                    s.item_saved(bid, id)?;
                }
                Ok((created, id))
            },
        )
        .await
    }

    pub async fn withdraw_local(&self, bid: BranchId, id: InboxId) -> Result<()> {
        self.write(
            move |tx| {
                branch(tx, bid)?;
                super::withdraw_input(tx, bid, id)
            },
            move |s, ()| {
                let view = s.bump_view_rev(bid);
                s.streams.publish_branch(
                    bid,
                    "inbox.withdrawn",
                    json!({"inbox_id":id,"id":id,"view":view}),
                );
                Ok(())
            },
        )
        .await
    }

    pub async fn create_turn(
        &self,
        bid: BranchId,
        req: TurnInput,
        key: Option<String>,
        principal: String,
    ) -> Result<(bool, TurnReceipt)> {
        let digest = request_digest(
            &key,
            (
                "turn",
                &principal,
                &req.content,
                &req.entry_ids,
                req.parent_id.is_some(),
                req.parent_id,
                req.auto_run,
                &req.node,
            ),
        )?;
        let input = UserInput {
            bid,
            content: req.content,
            entry_ids: req.entry_ids,
            key,
            digest,
            principal,
        }
        .ready(self)
        .await?;
        let target = req.node;
        self.write(
            move |tx| {
                let current = branch(tx, bid)?;
                if let Some(id) =
                    existing_input(tx, bid, input.key.as_deref(), input.digest.as_deref())?
                {
                    let message = tx
                        .prepare_cached(
                            "SELECT consumed_by_message_id FROM inbox WHERE id=? AND withdrawn=0",
                        )?
                        .query_row([id], |r| r.get::<_, Option<MessageId>>(0))?;
                    return Ok((false, id, message, current));
                }
                writable_head(tx, bid, req.parent_id)?;
                let id = input.insert(
                    tx,
                    true,
                    if req.auto_run {
                        target.as_deref()
                    } else {
                        None
                    },
                )?;
                let message = if req.auto_run {
                    None
                } else {
                    super::consume_inbox(tx, bid, &[id])?.pop()
                };
                Ok((true, id, message, branch(tx, bid)?))
            },
            move |s, (created, inbox, message, updated)| {
                let branch = if created {
                    s.item_saved(
                        bid,
                        message
                            .map(HistoryId::Message)
                            .unwrap_or(HistoryId::Inbox(inbox)),
                    )?;
                    s.publish_branch_updated(bid, updated)
                } else {
                    s.branch_view(updated)
                };
                Ok((
                    created,
                    TurnReceipt {
                        inbox_id: inbox,
                        message_id: message,
                        branch,
                    },
                ))
            },
        )
        .await
    }

    pub async fn consumed_message(&self, inbox_id: InboxId) -> Result<Option<MessageId>> {
        self.call(move |s| {
            Ok(s.conn
                .prepare_cached("SELECT consumed_by_message_id FROM inbox WHERE id=?")?
                .query_row([inbox_id], |r| r.get(0))?)
        })
        .await
    }

    pub async fn post_external_event(
        &self,
        bid: BranchId,
        input: super::ExternalEventInput,
        principal: String,
        wake: Option<super::WakeDispatch>,
    ) -> Result<(bool, InboxId)> {
        let mut input = input;
        let key = input.idempotency_key.take();
        let payload = super::inbox::event_payload(input)?;
        let check = move |conn: &Connection, actor: &str, payload: &Value| -> Result<()> {
            crate::media::require_workspace_write(conn, actor)?;
            if payload["content"].as_array().is_some_and(|parts| {
                parts.iter().any(|p| {
                    mygo_model::input::media_kind(p).is_some()
                        && p.get("upload_id").is_none()
                        && p.pointer("/source/owner_kind").and_then(Value::as_str)
                            != Some("temp_upload")
                })
            }) {
                crate::media::require_workspace_read(conn, actor)?;
            }
            branch(conn, bid)?;
            Ok(())
        };
        let mut failed = None;
        let payload = if self.presence.has_null_attachments() && payload["content"].is_array() {
            let actor = principal.clone();
            let token = key.clone();
            let (payload, refs) = self
                .call(move |s| {
                    check(&s.conn, &actor, &payload)?;
                    let refs = if super::inbox::event_receipt(
                        &s.conn,
                        bid,
                        &payload,
                        token.as_deref(),
                        &actor,
                    )?
                    .is_none()
                    {
                        crate::media::input_parts(
                            &s.conn,
                            payload["content"].as_array().unwrap(),
                            &actor,
                        )?
                    } else {
                        Vec::new()
                    };
                    Ok((payload, refs))
                })
                .await?;
            failed = self.hydrate_missing(refs).await.err();
            payload
        } else {
            payload
        };
        self.write(
            move |tx| {
                check(tx, &principal, &payload)?;
                // A concurrent request can win while the fetch is in flight.
                if let Some(error) = failed {
                    return super::inbox::event_receipt(
                        tx,
                        bid,
                        &payload,
                        key.as_deref(),
                        &principal,
                    )?
                    .map(Enqueued::Existing)
                    .ok_or(error);
                }
                super::enqueue_input_as(
                    tx,
                    bid,
                    "external_event",
                    &payload,
                    &[],
                    key.as_deref(),
                    &principal,
                )
            },
            move |s, saved| {
                let id = match saved {
                    Enqueued::Created(id) => id,
                    Enqueued::Existing(id) => return Ok((false, id)),
                };
                let ticket = HistoryId::Inbox(id);
                s.item_saved(bid, ticket)?;
                if let Some(dispatch) = wake {
                    s.wake_waiters(bid);
                    s.register_wake(&dispatch, bid, ticket, super::WakeSource::Inbox);
                }
                Ok((true, id))
            },
        )
        .await
    }
}
