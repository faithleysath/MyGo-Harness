use super::*;
use crate::cluster::proofs::{self, Proof};
use crate::graph::pending::{self, Point};
use crate::store::delegation;
use mygo_trust::delegation::DelegationContext;
use rusqlite::params;
use std::collections::HashSet;

impl Retry {
    pub(super) fn check(
        &self,
        conn: &Connection,
        bid: BranchId,
        head: Option<MessageId>,
        end: i64,
        target: &source::Target,
        node: &str,
    ) -> Result<i64> {
        let settings = &target.settings;
        let no=conn.prepare_cached("SELECT attempt_no FROM runs WHERE id=? AND branch_id=? AND origin_node_id=? AND replica_writer=''
            AND outcome='error' AND input_head_message_id=? AND input_end_position=? AND model_id=? AND reasoning_effort IS ? AND cache_ttl IS ?")?
            .query_row(params![self.previous,bid,node,head,end,settings.model_id,settings.effort,settings.cache_ttl],|r|r.get::<_,i64>(0)).optional()?;
        if self.protocol != settings.protocol
            || self.max_output_tokens != settings.max_output_tokens
            || self.modalities != settings.modalities
            || self.provider != settings.provider_id
            || self.model != settings.model
            || self.destination != blake3::hash(settings.protocol.url(&target.url).as_bytes())
        {
            return Err(Error::conflict("retry destination or model changed"));
        }
        no.and_then(|n| n.checked_add(1))
            .ok_or_else(|| Error::conflict("previous attempt no longer matches the current input"))
    }
}

fn require_execution(ctx: &DelegationContext, node: &str) -> Result<()> {
    ctx.require_target(node)?;
    ctx.require_exec()?;
    if !ctx.data_scopes.sessions_read || !ctx.data_scopes.sessions_write {
        return Err(Error::forbidden("execution requires workspace access"));
    }
    Ok(())
}

// The verified worker delegation follows the upload even when the HTTP client
// polls it outside the worker task. Check current grants on each bounded read.
pub(crate) fn check_media_authority(
    s: &crate::store::Store,
    run: RunId,
    mut ctx: DelegationContext,
) -> Result<()> {
    if !s
        .conn
        .prepare_cached(
            "SELECT 1 FROM runs r JOIN local_node n ON n.id=1 AND n.node_id=r.origin_node_id
        WHERE r.id=? AND r.replica_writer='' AND r.outcome='running'
        AND substr(r.origin_sig,1,instr(r.origin_sig,'.')-1)=n.cluster_id",
        )?
        .exists([run])?
    {
        return Err(Error::forbidden("upload attempt no longer active"));
    }
    delegation::refresh(&mut ctx, &s.conn, &s.ceiling)?;
    require_execution(&ctx, &s.local_node_id)
}

// Receipt membership is scoped to a branch and immutable message head.
// Message authors and deliveries, by contrast, belong to the original row.
pub(crate) struct HistoryAuthority {
    context: DelegationContext,
    membership: i64,
    governance: i64,
    last_run: i64,
    last_settlement: i64,
    points: HashSet<Point>,
    messages: HashSet<MessageId>,
}

impl HistoryAuthority {
    fn verify(&self, tx: &DbTx<'_>) -> Result<()> {
        let unchanged = tx
            .prepare_cached("SELECT membership_gen=?1 AND coalesce((SELECT CASE WHEN conflict_digest IS NULL THEN version ELSE -version END FROM cluster_membership WHERE id=1),0)=?2 FROM local_node WHERE id=1")?
            .query_row((self.membership, self.governance), |r| r.get::<_, bool>(0))?;
        if !unchanged {
            return Err(Error::input_changed("execution authority"));
        }
        // Only local insertion order is used. Ignore other branches and any
        // messages appended after an imported head.
        let mut runs = tx.prepare_cached(
            "SELECT branch_id,input_head_message_id FROM runs WHERE rowid>? LIMIT 257",
        )?;
        let mut rows = runs.query([self.last_run])?;
        for i in 0..=256 {
            let Some(row) = rows.next()? else { break };
            if self.points.contains(&(row.get(0)?, row.get(1)?)) {
                return Err(Error::input_changed("execution receipt"));
            }
            if i == 256 {
                // A large unrelated sync batch cannot invalidate this attempt.
                let mut check=tx.prepare_cached("SELECT 1 FROM runs WHERE branch_id=?1 AND input_head_message_id=?2 AND rowid>?3 LIMIT 1")?;
                for &(branch, mid) in &self.points {
                    if check.exists((branch, mid, self.last_run))? {
                        return Err(Error::input_changed("execution receipt"));
                    }
                }
            }
        }
        let mut settlements =
            tx.prepare_cached("SELECT message_id FROM turn_settled WHERE rowid>? LIMIT 257")?;
        let mut rows = settlements.query([self.last_settlement])?;
        for i in 0..=256 {
            let Some(row) = rows.next()? else { break };
            if self.messages.contains(&row.get::<_, MessageId>(0)?) {
                return Err(Error::input_changed("turn settlement"));
            }
            if i == 256 {
                let mut check =
                    tx.prepare_cached("SELECT 1 FROM turn_settled WHERE message_id=? AND rowid>?")?;
                for &mid in &self.messages {
                    if check.exists((mid, self.last_settlement))? {
                        return Err(Error::input_changed("turn settlement"));
                    }
                }
            }
        }
        Ok(())
    }
}

struct Walk {
    history: HistoryAuthority,
    pending: pending::Pending,
    stack: Vec<Point>,
    after: Option<(Point, i64)>,
    runs: HashSet<RunId>,
    deliveries: HashSet<InboxId>,
}

impl Walk {
    fn run(&mut self, s: &crate::store::Store, id: RunId) -> Result<()> {
        if self.runs.insert(id) {
            if self.runs.len() > pending::LIMIT {
                return Err(Error::conflict("too many execution receipts"));
            }
            self.history
                .context
                .intersect(&proofs::authority(&s.conn, Proof::Run, id.as_str(), &s.ceiling)?.0)?;
        }
        Ok(())
    }

    fn page(&mut self, s: &crate::store::Store) -> Result<()> {
        let conn = &s.conn;
        let mut prior = conn.prepare_cached(
            "SELECT rowid,id FROM runs WHERE input_head_message_id=?1
            AND branch_id=?2 AND rowid>?3 AND rowid<=?4 ORDER BY rowid LIMIT 8",
        )?;
        for _ in 0..8 {
            let (point, after) = if let Some(cursor) = self.after.take() {
                cursor
            } else {
                let Some(point @ (branch, mid)) = self.stack.pop() else {
                    break;
                };
                if !self.history.points.insert(point) {
                    continue;
                }
                if self.history.points.len() > pending::LIMIT {
                    return Err(Error::conflict("execution ancestry exceeds budget"));
                }
                let row = pending::link(conn, mid)?;
                if row.settled {
                    continue;
                }
                if let Some(parent) = row.parent {
                    self.stack.push((branch, parent));
                }
                // Only unfinished source prefixes can contribute authority.
                // An import may itself have served as input for a target-side
                // failure even when the imported dialogue was already settled.
                let mut active = true;
                if let Some(source) = row.source {
                    active = self.pending.contributes(conn, source.1, row.original)?;
                    if active {
                        self.stack.push(source);
                    }
                }
                if self.history.messages.insert(mid) && active {
                    let author = Proof::Message.verify(conn, mid.as_str(), &s.ceiling)?;
                    if author != s.local_node_id {
                        self.history.context.intersect(&delegation::remote(
                            conn,
                            &author,
                            &s.local_node_id,
                            &s.ceiling,
                        )?)?;
                    }
                    if row.source.is_none() {
                        let (inbox, run): (Option<InboxId>, Option<RunId>) = conn
                            .prepare_cached("SELECT inbox_id,run_id FROM messages WHERE id=?")?
                            .query_row([mid], |r| Ok((r.get(0)?, r.get(1)?)))?;
                        if let Some(id) = inbox
                            && self.deliveries.insert(id)
                        {
                            self.history.context.intersect(
                                &proofs::authority(conn, Proof::Inbox, id.as_str(), &s.ceiling)?.0,
                            )?;
                        }
                        if let Some(id) = run {
                            self.run(s, id)?;
                        }
                    }
                }
                (point, 0)
            };
            let mut rows = prior.query(params![point.1, point.0, after, self.history.last_run])?;
            let mut count = 0;
            while let Some(row) = rows.next()? {
                self.run(s, row.get(1)?)?;
                count += 1;
                if count == 8 {
                    self.after = Some((point, row.get(0)?));
                }
            }
            if count > 0 {
                break;
            }
        }
        Ok(())
    }
}

pub(super) async fn history_authority(
    db: &Db,
    bid: BranchId,
    base: &source::Base,
) -> Result<HistoryAuthority> {
    let head = base.head;
    let context = (*delegation::current()?).clone();
    let mut walk = db
        .call(move |s| {
            let (membership, governance, last_run, last_settlement) = s
                .conn
                .prepare_cached(
                    "SELECT membership_gen,coalesce((SELECT CASE WHEN conflict_digest IS NULL THEN version ELSE -version END FROM cluster_membership WHERE id=1),0),(SELECT coalesce(max(rowid),0) FROM runs),
            (SELECT coalesce(max(rowid),0) FROM turn_settled) FROM local_node WHERE id=1",
                )?
                .query_row([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
            let mut walk = Walk {
                history: HistoryAuthority {
                    context,
                    membership,
                    governance,
                    last_run,
                    last_settlement,
                    points: HashSet::new(),
                    messages: HashSet::new(),
                },
                stack: head.map(|id| (bid, id)).into_iter().collect(),
                pending: pending::Pending::default(),
                runs: HashSet::new(),
                deliveries: HashSet::new(),
                after: None,
            };
            walk.page(s)?;
            Ok(walk)
        })
        .await?;
    while !walk.stack.is_empty() || walk.after.is_some() {
        walk = db
            .call(move |s| {
                walk.page(s)?;
                Ok(walk)
            })
            .await?;
    }
    // A settlement may arrive after a source lookup but before its own page.
    // Keep those reads in the commit check even when that page now stops early.
    walk.history.messages.extend(walk.pending.dependencies);
    Ok(walk.history)
}

fn authority(
    tx: &DbTx<'_>,
    bid: BranchId,
    sample: &Sample,
    history: HistoryAuthority,
    principal: &str,
) -> Result<(i64, Value)> {
    history.verify(tx)?;
    let mut ctx = history.context;
    let base = &sample.base;
    let (no, mut metadata) = if let Some(prev) = &sample.retry {
        let no = prev.check(tx, bid, base.head, base.end, &sample.target, tx.node_id)?;
        ctx.intersect(&proofs::authority(tx, Proof::Run, prev.previous.as_str(), tx.ceiling)?.0)?;
        let mut metadata: Value = tx
            .prepare_cached("SELECT delegation_json FROM runs WHERE id=?")?
            .query_row([prev.previous], |r| r.get(0))?;
        metadata["retried_by"] = json!("automatic_retry");
        (no, metadata)
    } else {
        let mut contributors = BTreeSet::new();
        for id in &base.inbox {
            let (signed, who) = proofs::authority(tx, Proof::Inbox, id.as_str(), tx.ceiling)?;
            ctx.intersect(&signed)?;
            contributors.insert(who);
        }
        (
            1,
            json!({"principal":principal,"executor_node_id":tx.node_id,"input_principals":contributors}),
        )
    };
    delegation::refresh(&mut ctx, tx, tx.ceiling)?;
    require_execution(&ctx, tx.node_id)?;
    metadata["targets"] = json!(proofs::targets(tx, &ctx, None)?);
    metadata["context"] = json!(ctx);
    Ok((no, metadata))
}

pub(crate) fn begin_attempt(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    (input, history): super::Authorized,
    principal: &str,
) -> Result<(RunInput, Vec<MessageId>)> {
    let Compiled {
        sample,
        wire,
        slots,
        _permit,
    } = input;
    sample.verify(tx, bid, tx.ceiling)?;
    if sample.base.inbox.is_empty() && !crate::store::needs_model(tx, bid)? {
        return Err(Error::input_changed("no pending model input"));
    }
    let (no, metadata) = authority(tx, bid, &sample, history, principal)?;
    let run = RunId::new()?;
    let mut saved = crate::store::consume_inbox(tx, bid, &sample.base.inbox)?;
    if let Some(mut delta) = sample.materials.delta {
        let parent = crate::graph::single_head(tx, bid)?;
        let mid = MessageId::new()?;
        crate::media::bind_parts(
            tx,
            &mut delta.payload["content"],
            crate::principal::LOCAL_PRINCIPAL,
        )
        .map_err(source::source_error)?;
        crate::graph::append_prepared(
            tx,
            bid,
            parent,
            crate::graph::NewMessage {
                id: mid,
                inbox_id: None,
                kind: "context_delta",
                payload: &delta.payload,
                observations: &delta.observations,
                origins: &[],
                run_id: Some(run),
                turn_id: None,
                send_to_llm: true,
            },
        )?;
        saved.push(mid);
    }
    let head = saved
        .last()
        .copied()
        .or(sample.base.head)
        .ok_or_else(|| Error::input_changed("empty input"))?;
    let end = sample.base.end + saved.len() as i64;
    if crate::graph::single_head(tx, bid)? != Some(head)
        || crate::store::max_context_position(tx, bid)? != end
    {
        return Err(Error::conflict("unexpected input after queue delivery"));
    }
    if !slots.is_empty() {
        crate::media::require_workspace_read(tx, crate::principal::LOCAL_PRINCIPAL)?;
    }
    let sources = slots
        .into_iter()
        .map(|(owner, slot, reference)| {
            let id = match owner {
                Owner::History(id) => id,
                Owner::Pending(i) => *saved
                    .get(i)
                    .ok_or_else(|| Error::internal("missing delivery for attachment"))?,
            };
            Ok(super::MessageMedia {
                source: crate::media::BlobSource::message_part(id, slot),
                reference,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let source::Target { settings, url } = sample.target;
    let (key,book):(Option<String>,_)=tx.prepare_cached("SELECT p.api_key,m.pricing FROM provider_catalog p JOIN llm_models m ON m.provider_id=p.id WHERE m.id=?")?
        .query_row([settings.model_id],|r|Ok((r.get(0)?,crate::pricing::compiled_book(r,1)?)))?;
    let now = mygo_base::utc::now_ms();
    let pricing = book
        .as_ref()
        .and_then(|b| mygo_model::pricing::snapshot(b, now));
    tx.prepare_cached("INSERT INTO runs(id,branch_id,delegation_json,attempt_no,input_end_position,input_head_message_id,origin_node_id,
        outcome,model_id,reasoning_effort,cache_ttl,started_at,pricing_snapshot,retry_count)
        VALUES(?,?,?,?,?,?,?,'running',?,?,?,?,?,?)")?.execute(params![run,bid,metadata,no,end,head,tx.node_id,settings.model_id,settings.effort,settings.cache_ttl,now,pricing,no-1])?;
    Proof::Run.sign(tx, run.as_str())?;
    tx.stage_graph();
    let retry = Retry {
        previous: run,
        protocol: settings.protocol,
        modalities: settings.modalities,
        max_output_tokens: settings.max_output_tokens,
        destination: blake3::hash(settings.protocol.url(&url).as_bytes()),
        provider: settings.provider_id,
        model: settings.model.clone(),
        prev_cache_end: settings.prev_cache_end,
    };
    Ok((
        RunInput {
            call_id: run,
            head: Some(head),
            model: settings.model,
            provider_id: settings.provider_id,
            protocol: settings.protocol,
            cache_ttl: settings.cache_ttl,
            base_url: url,
            api_key: key,
            wire,
            sources: Arc::new(sources),
            retry,
        },
        saved,
    ))
}
