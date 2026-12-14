use super::*;
use crate::store::retention;
use mygo_trust::delegation::DelegationContext;
use rusqlite::params;

pub(super) fn media_parts(wire: &Wire) -> Result<Vec<retention::Part>> {
    wire.media
        .iter()
        .map(|m| Ok((blobs::hex_decode_32(&m.blob_hash)?, m.byte_len)))
        .collect()
}

// Fetch only the root before reserving parser memory. Re-read the plan
// (including its expiry and immutable metadata) when the permit is granted.
pub(super) async fn load(db: &Db, pid: PlanId) -> Result<Frozen> {
    if db.presence.has_null_attachments() {
        let missing = db
            .call(move |s| {
                Ok(s.conn
                    .prepare_cached(
                        "SELECT p.segments_blob_hash FROM input_plans p
                 JOIN blobs b ON b.content_hash=p.segments_blob_hash
                 WHERE p.id=? AND b.ready=0
                   AND (p.state='committed' OR (p.state='staged' AND p.expires_at>?))",
                    )?
                    .query_row((pid, mygo_base::utc::now_ms()), |r| r.get(0))
                    .optional()?)
            })
            .await?;
        if let Some(hash) = missing {
            db.hydrate(hash).await?;
        }
    }
    load_local(db, pid).await
}

pub(super) async fn load_local(db: &Db, pid: PlanId) -> Result<Frozen> {
    let permit = DOCUMENT_READERS
        .acquire()
        .await
        .map_err(|_| Error::internal("plan reader stopped"))?;
    let (hash, state, bytes, owner, model, protocol, fp, children, present) = db
        .call(move |s| {
            let mut stmt = s.conn.prepare_cached(
                "SELECT segments_blob_hash,state,expires_at,renderer_version,branch_id,model_id,
                    protocol,deps_fingerprint,segments_byte_len,media_blobs
             FROM input_plans WHERE id=?",
            )?;
            let mut rows = stmt.query([pid])?;
            let r = rows
                .next()?
                .ok_or_else(|| Error::not_found("input plan not found"))?;
            let state: String = r.get(1)?;
            let expires: Option<i64> = r.get(2)?;
            if state == "expired"
                || (state == "staged" && expires.is_none_or(|t| t <= mygo_base::utc::now_ms()))
            {
                return Err(Error::conflict("staged plan expired"));
            }
            if r.get::<_, i64>(3)? != VERSION {
                return Err(Error::conflict("unsupported frozen plan renderer version"));
            }
            let hash = r.get(0)?;
            let len: i64 = r.get(8)?;
            if !(1..=MAX_DOCUMENT_BYTES as i64).contains(&len) {
                return Err(Error::conflict("invalid plan length"));
            }
            Ok((
                hash,
                state,
                len as usize,
                r.get::<_, BranchId>(4)?,
                r.get::<_, ModelId>(5)?,
                r.get::<_, Protocol>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, Vec<u8>>(9)?,
                blobs::blob_present(&s.conn, &hash, Some(len))?,
            ))
        })
        .await?;
    if !present {
        return Err(Error::conflict("plan body unavailable locally"));
    }
    let mut buf = Vec::with_capacity(bytes);
    while buf.len() < bytes {
        let offset = buf.len();
        let chunk = db
            .call(move |s| {
                blobs::read_slice(&s.conn, &hash, offset, (bytes - offset).min(256 * 1024))
            })
            .await?;
        if chunk.is_empty() {
            return Err(Error::conflict("truncated plan segment blob"));
        }
        buf.extend_from_slice(&chunk);
    }
    let doc = blocking(move || {
        let _reader = permit;
        if blake3::hash(&buf).as_bytes() != &hash {
            return Err(Error::conflict("corrupt plan segment blob"));
        }
        let doc: Document = serde_json::from_slice(&buf).map_err(invalid_json)?;
        doc.wire.validate()?;
        if retention::pack(&media_parts(&doc.wire)?)? != children
            || doc.branch_id != owner
            || doc.settings.model_id != model
            || doc.settings.protocol != protocol
            || doc.fingerprint != fp
        {
            return Err(Error::conflict("frozen plan metadata mismatch"));
        }
        if doc.base.inbox.len() > 128
            || doc.media_sources.len() > MAX_MEDIA
            || doc.dependencies.len() > 256
            || doc.base.end < 0
            || doc.base.end as usize > MAX_ROWS
        {
            return Err(Error::conflict("invalid plan source metadata"));
        }
        Ok(Arc::new(doc))
    })
    .await?;
    Ok(Frozen {
        id: pid,
        doc,
        blob: None,
        state: Some(state),
    })
}

pub(super) fn insert_plan(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    frozen: &Frozen,
    media: &MediaInputs,
    expires: Option<i64>,
    now: i64,
) -> Result<()> {
    let d = &frozen.doc;
    let blob = frozen
        .blob
        .as_ref()
        .ok_or_else(|| Error::internal("missing compiled segments"))?;
    let hash = blobs::store_prepared(tx, blob)?;
    let children = retention::pack(&media_parts(&d.wire)?)?;
    tx.prepare_cached(
        "INSERT INTO input_plans(id,branch_id,head_message_id,inbox_ids_json,model_id,
         protocol,renderer_version,segments_blob_hash,segments_byte_len,media_blobs,
         deps_fingerprint,est_input_tokens,state,expires_at,created_at)
         VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
    )?
    .execute(params![
        frozen.id,
        bid,
        d.base.head,
        json!(d.base.inbox),
        d.settings.model_id,
        d.settings.protocol,
        VERSION,
        hash,
        blob.len() as i64,
        children,
        d.fingerprint,
        d.wire.est_tokens() as i64,
        if expires.is_some() {
            "staged"
        } else {
            "committed"
        },
        expires,
        now,
    ])?;
    tx.stage_graph();
    for m in &d.wire.media {
        let r = media.root(m)?;
        blobs::require_ready(tx, &r.hash, r.byte_len)?;
    }
    retention::plan(tx, frozen.id.as_str(), false)?;
    tx.staged.plan_staged |= expires.is_some();
    Ok(())
}

pub(crate) fn expire_staged(tx: &mut DbTx<'_>, now: i64, limit: usize) -> Result<usize> {
    let ids=tx.prepare_cached("SELECT id FROM input_plans WHERE state='staged' AND expires_at<=? ORDER BY expires_at LIMIT ?")?.query_map((now,limit.min(128) as i64),|r|r.get::<_,PlanId>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for id in &ids {
        tx.prepare_cached("UPDATE input_plans SET state='expired' WHERE id=? AND state='staged'")?
            .execute([id])?;
        retention::plan(tx, id.as_str(), true)?;
    }
    if !ids.is_empty() {
        tx.stage_graph();
    }
    Ok(ids.len())
}

pub(super) fn input_authority(
    conn: &rusqlite::Connection,
    bid: BranchId,
    base: &source::Base,
    ceiling: &LocalCapCeiling,
) -> Result<(DelegationContext, BTreeSet<String>)> {
    let mut ctx = (*crate::delegation::current()?).clone();
    let mut contributors = BTreeSet::new();
    use crate::cluster::proofs::{self, Proof};
    for inbox in &base.inbox {
        if !conn.prepare_cached("SELECT 1 FROM inbox WHERE id=? AND branch_id=? AND withdrawn=0 AND consumed_by_message_id IS NULL")?.exists((inbox,bid))? { return Err(Error::conflict("queued input changed")); }
        let (signed, who) = proofs::authority(conn, Proof::Inbox, inbox.as_str(), ceiling)?;
        ctx.intersect(&signed)?;
        contributors.insert(who);
    }
    if let Some(head) = base.head {
        let author = Proof::Message.verify(conn, head.as_str(), ceiling)?;
        if author != ctx.target_node_id {
            ctx.intersect(&crate::store::delegation::remote(
                conn,
                &author,
                &ctx.target_node_id,
                ceiling,
            )?)?;
        }
        let (inbox, run): (Option<InboxId>, Option<RunId>) = conn
            .prepare_cached("SELECT inbox_id,run_id FROM messages WHERE id=?")?
            .query_row([head], |r| Ok((r.get(0)?, r.get(1)?)))?;
        if let Some(id) = inbox {
            ctx.intersect(&proofs::authority(conn, Proof::Inbox, id.as_str(), ceiling)?.0)?;
        }
        if let Some(id) = run {
            ctx.intersect(&proofs::authority(conn, Proof::Run, id.as_str(), ceiling)?.0)?;
        }
    }
    crate::store::delegation::refresh(&mut ctx, conn, ceiling)?;
    ctx.require_exec()?;
    if !ctx.data_scopes.sessions_read || !ctx.data_scopes.sessions_write {
        return Err(Error::forbidden("execution requires workspace access"));
    }
    Ok((ctx, contributors))
}

pub(crate) fn begin_attempt(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    frozen: Frozen,
    ceiling: &LocalCapCeiling,
    principal: &str,
) -> Result<(RunInput, Vec<MessageId>)> {
    let now = mygo_base::utc::now_ms();
    let id = frozen.id;
    let doc = &frozen.doc;
    let existing = if frozen.state.is_some() {
        Some(
            tx.prepare_cached("SELECT branch_id,state,expires_at FROM input_plans WHERE id=?")?
                .query_row([id], |r| {
                    Ok((
                        r.get::<_, BranchId>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<i64>>(2)?,
                    ))
                })?,
        )
    } else {
        None
    };
    if let Some((owner, state, expires)) = &existing {
        if *owner != bid {
            return Err(Error::not_found("plan not found for this branch"));
        }
        if state == "expired" || (state == "staged" && expires.is_some_and(|t| t <= now)) {
            return Err(Error::conflict("staged plan expired"));
        }
        if state == "committed" {
            if frozen.state.as_deref() != Some("committed") {
                return Err(Error::conflict("staged plan was already sent"));
            }
            return retry_with(tx, bid, id, doc, principal, ceiling)
                .map(|input| (input, Vec::new()));
        }
    }
    let media = doc.verify(tx, tx.skill_cache, bid, ceiling)?;
    if existing.is_some() {
        let changed=tx.prepare_cached("UPDATE input_plans SET state='committed',expires_at=NULL WHERE id=? AND state='staged' AND expires_at>?")?.execute((id,now))?;
        if changed != 1 {
            return Err(Error::conflict("staged plan expired or was sent"));
        }
        tx.stage_graph();
    } else {
        insert_plan(tx, bid, &frozen, &media, None, now)?;
    }
    let run = RunId::new()?;
    let (ctx, contributors) = input_authority(tx, bid, &doc.base, ceiling)?;
    ctx.require_exec()?;
    let mut saved = crate::store::consume_inbox(tx, bid, &doc.base.inbox)?;
    if let Some(delta) = &doc.delta {
        let parent = crate::graph::single_head(tx, bid)?;
        let mid = MessageId::new()?;
        let mut body = delta.payload.clone();
        if let Some(parts) = body.get_mut("content") {
            crate::media::bind_parts(tx, parts, crate::principal::LOCAL_PRINCIPAL)?;
        }
        crate::graph::append_prepared(
            tx,
            bid,
            parent,
            crate::graph::NewMessage {
                id: mid,
                inbox_id: None,
                kind: "context_delta",
                payload: &body,
                observations: &delta.observations,
                origins: &[],
                run_id: Some(run),
                turn_id: None,
                send_to_llm: true,
            },
        )?;
        saved.push(mid);
    }
    let targets = crate::cluster::proofs::targets(tx, &ctx, None)?;
    let delegation = json!({"context":ctx,"targets":targets,"principal":principal,"executor_node_id":tx.node_id,"input_principals":contributors});
    let head = saved.last().copied().or(doc.base.head);
    Ok((open(tx, bid, id, doc, run, 1, head, &delegation)?, saved))
}

pub async fn retry(db: &Db, bid: BranchId, pid: PlanId, generation: u64) -> Result<RunInput> {
    let frozen = load(db, pid).await?;
    if frozen.doc.branch_id != bid {
        return Err(Error::not_found("plan not found for this branch"));
    }
    db.hydrate_missing(media_parts(&frozen.doc.wire)?).await?;
    db.write_for_run(
        bid,
        generation,
        move |tx| retry_with(tx, bid, pid, &frozen.doc, "automatic_retry", tx.ceiling),
        |_, v| Ok(v),
    )
    .await
}
fn retry_with(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    pid: PlanId,
    d: &Document,
    principal: &str,
    ceiling: &LocalCapCeiling,
) -> Result<RunInput> {
    let (previous, no, outcome, mut delegation, head): (RunId, i64, String, Value, Option<MessageId>) = tx.prepare_cached(
        "SELECT id,attempt_no,outcome,delegation_json,input_head_message_id FROM runs WHERE branch_id=? AND plan_id=? AND origin_node_id=? AND replica_writer='' ORDER BY attempt_no DESC LIMIT 1"
    )?.query_row((bid, pid, tx.node_id), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))).optional()?.ok_or_else(|| Error::conflict("retry the frozen run on its original executor"))?;
    if !matches!(outcome.as_str(), "unknown" | "error" | "cancelled") {
        return Err(Error::conflict("run is already running or completed"));
    }
    if crate::graph::single_head(tx, bid)? != head {
        return Err(Error::conflict(
            "branch advanced after this attempt; retry would duplicate or overwrite its outputs",
        ));
    }
    let mut ctx = (*crate::delegation::current()?).clone();
    ctx.intersect(
        &crate::cluster::proofs::authority(
            tx,
            crate::cluster::proofs::Proof::Run,
            previous.as_str(),
            ceiling,
        )?
        .0,
    )?;
    crate::store::delegation::refresh(&mut ctx, tx, ceiling)?;
    ctx.require_exec()?;
    delegation["targets"] = json!(crate::cluster::proofs::targets(tx, &ctx, Some(tx.node_id))?);
    delegation["context"] = json!(ctx);
    if let Some(obj) = delegation.as_object_mut() {
        obj.insert("retried_by".into(), json!(principal));
    }
    open(
        tx,
        bid,
        pid,
        d,
        RunId::new()?,
        no.checked_add(1)
            .ok_or_else(|| Error::conflict("attempt counter overflow"))?,
        head,
        &delegation,
    )
}
#[allow(
    clippy::too_many_arguments,
    reason = "bind the frozen plan and its actual committed input head to each attempt"
)]
fn open(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    pid: PlanId,
    d: &Document,
    run: RunId,
    no: i64,
    expected_head: Option<MessageId>,
    delegation: &Value,
) -> Result<RunInput> {
    let now = mygo_base::utc::now_ms();
    let (endpoint, model) = source::transport_fingerprints(tx, d.settings.model_id)?;
    if endpoint != d.settings.endpoint_fingerprint || model != d.settings.model_fingerprint {
        return Err(Error::conflict(
            "frozen provider endpoint or model capabilities changed; compile a new plan",
        ));
    }
    let (url,key,book):(String,Option<String>,_)=tx.prepare_cached("SELECT p.base_url,p.api_key,m.pricing FROM llm_providers p JOIN llm_models m ON m.provider_id=p.id WHERE p.id=? AND m.id=? AND p.protocol=? AND m.model_key=? AND m.archived_at IS NULL AND p.archived_at IS NULL")?.query_row(params![d.settings.provider_id,d.settings.model_id,d.settings.protocol,d.settings.model],|r|Ok((r.get(0)?,r.get(1)?,crate::pricing::compiled_book(r,2)?))).optional()?.ok_or_else(||Error::conflict("frozen plan provider or model is unavailable"))?;
    let pricing = book
        .as_ref()
        .and_then(|b| mygo_model::pricing::snapshot(b, now));
    let head = crate::graph::single_head(tx, bid)?;
    if head != expected_head {
        return Err(Error::conflict(
            "inbox consumption did not produce the sealed input head",
        ));
    }
    let end = crate::store::max_context_position(tx, bid)?;
    tx.prepare_cached("INSERT INTO runs(id,branch_id,plan_id,delegation_json,attempt_no,input_end_position,input_head_message_id,origin_node_id,outcome,model_id,reasoning_effort,cache_ttl,started_at,pricing_snapshot) VALUES(?,?,?,?,?,?,?,?,'running',?,?,?,?,?)")?.execute(params![run,bid,pid,delegation,no,end,head,tx.node_id,d.settings.model_id,d.settings.effort,d.settings.cache_ttl,now,pricing])?;
    crate::cluster::proofs::Proof::Run.sign(tx, run.as_str())?;
    tx.stage_graph();
    Ok(RunInput {
        call_id: run,
        plan_id: pid,
        head,
        model: d.settings.model.clone(),
        provider_id: d.settings.provider_id,
        protocol: d.settings.protocol,
        cache_ttl: d.settings.cache_ttl.clone(),
        base_url: url,
        api_key: key,
        wire: d.wire.clone(),
        prefix_bytes: d.local_prefix_bytes,
    })
}
