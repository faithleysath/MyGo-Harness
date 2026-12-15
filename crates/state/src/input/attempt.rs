use super::*;
use crate::store::delegation;
use mygo_trust::delegation::AccessScope;
use rusqlite::params;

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

// The verified worker delegation follows the upload even when the HTTP client
// polls it outside the worker task. Check current grants on each bounded read.
pub(crate) fn check_media_authority(
    s: &crate::store::Store,
    run: RunId,
    ctx: AccessScope,
) -> Result<()> {
    if !s
        .conn
        .prepare_cached(
            "SELECT 1 FROM runs r JOIN local_node n ON n.id=1 AND n.node_id=r.origin_node_id
        WHERE r.id=? AND r.replica_writer='' AND r.outcome='running'",
        )?
        .exists([run])?
    {
        return Err(Error::forbidden("upload attempt no longer active"));
    }
    delegation::refresh(&ctx, &s.conn)
}

pub(crate) fn begin_attempt(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    input: Compiled,
) -> Result<(RunInput, Vec<MessageId>)> {
    let Compiled {
        sample,
        wire,
        slots,
        _permit,
    } = input;
    sample.verify(tx, bid)?;
    delegation::refresh(delegation::current()?.as_ref(), tx)?;
    if sample.base.inbox.is_empty() && !crate::store::needs_model(tx, bid)? {
        return Err(Error::input_changed("no pending model input"));
    }
    let no = if let Some(prev) = &sample.retry {
        prev.check(
            tx,
            bid,
            sample.base.head,
            sample.base.end,
            &sample.target,
            tx.node_id,
        )?
    } else {
        1
    };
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
        crate::media::require_active_caller(tx, crate::principal::LOCAL_PRINCIPAL)?;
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
    tx.prepare_cached("INSERT INTO runs(id,branch_id,attempt_no,input_end_position,input_head_message_id,origin_node_id,
        outcome,model_id,reasoning_effort,cache_ttl,started_at,pricing_snapshot)
        VALUES(?,?,?,?,?,?,'running',?,?,?,?,?)")?.execute(params![run,bid,no,end,head,tx.node_id,settings.model_id,settings.effort,settings.cache_ttl,now,pricing])?;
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
