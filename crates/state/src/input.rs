//! Sample committed history and the deliverable queue, then compile off the database thread.
mod attempt;
mod replay;
mod source;

pub(crate) use attempt::{begin_attempt, check_media_authority};
pub use replay::ReplayFrame;

use crate::{
    Error, Result, blobs,
    graph::Observation,
    store::{Control, Db, DbTx, RunInput},
};
use mygo_model::input::{MAX_INPUT_BYTES, MAX_MEDIA, MAX_ROWS, Settings, SourceRow};
use mygo_model::wire::{self, MediaInputs, Wire};
use mygo_types::Protocol;
use mygo_types::id::{BranchId, InboxId, MessageId, ModelId, ProviderId, RunId};
use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};
use tokio_util::bytes::Bytes;

static COMPILERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

fn invalid_json(e: serde_json::Error) -> Error {
    Error::conflict(format!("invalid model input: {e}"))
}
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::internal(e.to_string()))?
}

// No request bytes, credentials or inbox contents survive backoff.
#[derive(Clone)]
pub struct Retry {
    previous: RunId,
    protocol: Protocol,
    max_output_tokens: Option<i64>,
    modalities: Value,
    destination: blake3::Hash,
    provider: ProviderId,
    model: String,
    prev_cache_end: Option<i64>,
}

impl RunInput {
    pub fn retry(&self) -> Retry {
        self.retry.clone()
    }
}

enum Owner {
    History(MessageId),
    Pending(usize),
}
// Only the commit path can bind a verified slot to its immutable message.
#[derive(Clone)]
pub(crate) struct MessageMedia {
    source: crate::media::BlobSource,
    reference: mygo_types::ResolvedBlobRef,
}
impl MessageMedia {
    pub(crate) fn into_parts(self) -> (crate::media::BlobSource, mygo_types::ResolvedBlobRef) {
        (self.source, self.reference)
    }
}
struct Part {
    value: Value,
    owner: Owner,
    slot: usize,
}
struct Sample {
    base: source::Base,
    target: source::Target,
    materials: source::Materials,
    retry: Option<Retry>,
}
pub(crate) struct Compiled {
    sample: Sample,
    wire: Arc<Wire>,
    slots: Vec<(Owner, usize, mygo_types::ResolvedBlobRef)>,
    _permit: tokio::sync::SemaphorePermit<'static>,
}

impl Sample {
    fn verify(
        &self,
        conn: &Connection,
        bid: BranchId,
        ceiling: &mygo_trust::acl::LocalCapCeiling,
    ) -> Result<()> {
        let base = &self.base;
        if crate::graph::single_head(conn, bid)? != base.head
            || crate::store::max_context_position(conn, bid)? != base.end
            || !crate::cluster::ledger::branch_complete(conn, bid)?
        {
            return Err(Error::input_changed("history"));
        }
        let mut current = source::target(conn, bid)?;
        if let Some(retry) = &self.retry {
            current.settings.prev_cache_end = retry.prev_cache_end;
        } else if !crate::store::eligible_ids(conn, bid, ceiling)?.starts_with(&base.inbox)
            || source::subscriptions(conn, bid)? != base.subscriptions
        {
            return Err(Error::input_changed("queue or subscriptions"));
        }
        if current != self.target {
            return Err(Error::input_changed("model or destination"));
        }
        if let Some(delta) = &self.materials.delta {
            source::check_sources(conn, delta)?;
        }
        Ok(())
    }
}

fn media_parts(rows: &[SourceRow], history: usize) -> Result<Vec<Part>> {
    let mut seen = BTreeSet::new();
    let mut parts = Vec::new();
    let mut bytes = 0usize;
    for (i, row) in rows.iter().enumerate() {
        bytes = bytes.saturating_add(row.byte_len.max(128));
        if bytes > MAX_INPUT_BYTES {
            return Err(Error::bad("model input exceeds byte budget"));
        }
        for (slot, part) in row.media_parts() {
            let key = part.to_string();
            if key.len() > 8192 {
                return Err(Error::bad("media source exceeds metadata budget"));
            }
            if seen.insert(key) {
                if seen.len() > MAX_MEDIA {
                    return Err(Error::bad("too many input media sources"));
                }
                let owner = if i < history {
                    Owner::History(row.id.parse().map_err(Error::bad)?)
                } else {
                    Owner::Pending(i - history)
                };
                parts.push(Part {
                    value: part.clone(),
                    slot,
                    owner,
                });
            }
        }
    }
    Ok(parts)
}

async fn replenish(db: &Db, missing: BTreeSet<[u8; 32]>) -> Result<()> {
    for hash in missing {
        if let Err(err) = db.hydrate(hash).await {
            // Withdrawal or retirement can drop the last reference during a fetch.
            if !db
                .call(move |s| {
                    Ok(s.conn
                        .prepare_cached("SELECT 1 FROM blobs WHERE content_hash=? AND ref_count>0")?
                        .exists([hash])?)
                })
                .await?
            {
                return Err(Error::input_changed("source released during fetch"));
            }
            return Err(err);
        }
    }
    Ok(())
}

async fn compile(db: &Db, bid: BranchId, retry: Option<Retry>) -> Result<Compiled> {
    let mut tried_skills = false;
    for _ in 0..6 {
        let permit = COMPILERS
            .acquire()
            .await
            .map_err(|_| Error::internal("input compiler stopped"))?;
        let retry = retry.clone();
        let (sample, pending, missing, manifests) = db
            .call(move |s| {
                let conn = &s.conn;
                crate::media::require_workspace_read(conn, crate::principal::LOCAL_PRINCIPAL)?;
                let head = crate::graph::single_head(conn, bid)?;
                if !crate::cluster::ledger::branch_complete(conn, bid)? {
                    return Err(Error::conflict("incomplete branch history"));
                }
                let end = crate::store::max_context_position(conn, bid)?;
                let mut target = source::target(conn, bid)?;
                let (inbox, subscriptions) = if let Some(prev) = &retry {
                    prev.check(conn, bid, head, end, &target, &s.local_node_id)?;
                    target.settings.prev_cache_end = prev.prev_cache_end;
                    (Vec::new(), Vec::new())
                } else {
                    (
                        crate::store::eligible_ids(conn, bid, &s.ceiling)?,
                        source::subscriptions(conn, bid)?,
                    )
                };
                if end < 0 || end as usize + inbox.len() > MAX_ROWS {
                    return Err(Error::bad("model input exceeds message limit"));
                }
                let base = source::Base {
                    head,
                    inbox,
                    end,
                    subscriptions,
                };
                let mut missing = BTreeSet::new();
                let mut manifests = Vec::new();
                let materials = if retry.is_none() {
                    let skills = s.skill_cache.get(conn)?;
                    let materials = source::resources(conn, bid, &base, &skills)?;
                    if !tried_skills && !base.skills_muted() {
                        manifests.clone_from(&skills.missing);
                    }
                    missing.extend(crate::media::missing_resources(conn, &materials.witnesses)?);
                    materials
                } else {
                    source::Materials::default()
                };
                let pending = if missing.is_empty() && manifests.is_empty() {
                    source::pending(conn, bid, &base.inbox)?
                } else {
                    Vec::new()
                };
                Ok((
                    Sample {
                        base,
                        target,
                        materials,
                        retry,
                    },
                    pending,
                    missing,
                    manifests,
                ))
            })
            .await?;
        if !missing.is_empty() || !manifests.is_empty() {
            drop((sample, pending, permit));
            if !manifests.is_empty() {
                tried_skills = true;
                db.fetch_skill_manifests(manifests).await;
            }
            replenish(db, missing).await?;
            continue;
        }
        let history = source::history(db, bid, &sample.base).await?;
        let (rows, parts, sample, permit) = blocking(move || {
            let mut rows = Arc::try_unwrap(history).unwrap_or_else(|h| (*h).clone());
            rows.extend(source::decode_rows(pending)?);
            if let Some(delta) = &sample.materials.delta {
                rows.push(SourceRow::resource_delta(delta.payload.clone())?);
            }
            if rows.len() > MAX_ROWS {
                return Err(Error::bad("model input exceeds message limit"));
            }
            let parts = media_parts(&rows, sample.base.end as usize)?;
            Ok((rows, parts, sample, permit))
        })
        .await?;
        let (parts, media, missing) = if parts.is_empty() {
            (parts, MediaInputs::default(), BTreeSet::new())
        } else {
            db.call(move |s| {
                let (media, missing) = source::media_inputs(&s.conn, &parts)?;
                Ok((parts, media, missing))
            })
            .await?
        };
        if !missing.is_empty() {
            drop((sample, parts, rows, media, permit));
            replenish(db, missing).await?;
            continue;
        }
        return blocking(move || {
            // The renderer emits revision handles. Replay sees the exact stored
            // metadata instead, including escaping and each repeated insertion.
            if sample.materials.delta.is_some() {
                let delta = rows.last().unwrap();
                let mut bytes = rows.iter().map(|row| row.byte_len).sum::<usize>();
                for (_, part) in delta.media_parts() {
                    let r = &media.resolve(part)?.reference;
                    let kind = mygo_model::input::media_kind(part)
                        .ok_or_else(|| Error::internal("invalid rendered media"))?;
                    let stored = crate::media::stored_part(kind, r);
                    bytes = bytes - part.to_string().len() + stored.to_string().len();
                }
                if bytes > MAX_INPUT_BYTES {
                    return Err(Error::bad("model input exceeds byte budget"));
                }
            }
            let wire = wire::compile(
                &sample.target.settings,
                bid,
                &rows,
                &media,
                sample.base.head,
                sample.base.end as usize,
            )?;
            wire.validate()?;
            // Match every wire slot to its exact message and content index, including
            // pending rows whose IDs will only exist after consumption.
            let mut slots: Vec<_> = wire.media.iter().map(|_| None).collect();
            for p in parts {
                let reference = &media.resolve(&p.value)?.reference;
                let r = wire::MediaRef::from(reference);
                if let Some(i) = wire.media.iter().position(|m| *m == r) {
                    slots[i].get_or_insert_with(|| (p.owner, p.slot, reference.clone()));
                }
            }
            let slots = slots
                .into_iter()
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| Error::internal("unbound media slot"))?;
            Ok(Compiled {
                sample,
                wire: Arc::new(wire),
                slots,
                _permit: permit,
            })
        })
        .await;
    }
    Err(Error::conflict(
        "input sources unavailable after repeated fetches",
    ))
}

pub(crate) type Authorized = (Compiled, attempt::HistoryAuthority);

impl Db {
    pub async fn next_input(
        &self,
        bid: BranchId,
        control: &Control,
        retry: Option<Retry>,
        principal: &str,
    ) -> Result<Option<RunInput>> {
        for _ in 0..3 {
            if retry.is_none() && !self.needs_run_input(bid, control).await? {
                return Ok(None);
            }
            let result = tokio::select! {biased;
                _=control.soft.cancelled()=>return Err(Error::conflict("paused")),
                _=control.hard.cancelled()=>return Err(Error::conflict("paused")),
                result=async {
                    let input=compile(self,bid,retry.clone()).await?;
                    let history=attempt::history_authority(self,bid,&input.sample.base).await?;
                    Ok::<Authorized,Error>((input,history))
                }=>result,
            };
            // Once queued, the write must complete even on cancellation so that
            // the caller can settle any attempt it opened.
            let started = match result {
                Ok(compiled) => {
                    self.begin_run_attempt(bid, control, compiled, principal.to_owned())
                        .await
                }
                Err(err) => Err(err),
            };
            match started {
                Err(e) if retry.is_none() && e.is_input_changed() => continue,
                result => return result.map(Some),
            }
        }
        Err(Error::conflict("input kept changing during compilation"))
    }
}

// Charge the encoded body through the last HTTP frame, but never reserve
// response memory for a draft still waiting on another machine.
static XRAY_RESPONSES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(3);
type ResponseSlot = tokio::sync::SemaphorePermit<'static>;
struct XrayBody {
    bytes: Vec<u8>,
    _permit: ResponseSlot,
}
impl AsRef<[u8]> for XrayBody {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
fn xray_slot() -> Result<ResponseSlot> {
    XRAY_RESPONSES.try_acquire().map_err(|_| {
        Error::new(
            ::http::StatusCode::TOO_MANY_REQUESTS,
            "context X-Ray response capacity exhausted".into(),
        )
    })
}

fn require_preview_read(s: &crate::store::Store, actor: &str) -> Result<()> {
    crate::media::require_workspace_read(&s.conn, actor)?;
    if !crate::cluster::gov::self_effective_acl(&s.conn, &s.ceiling)?
        .data
        .sessions_read
    {
        return Err(Error::forbidden("workspace read permission required"));
    }
    Ok(())
}

pub async fn preview(db: &Db, bid: BranchId, actor: String) -> Result<Bytes> {
    let caller = actor.clone();
    db.call(move |s| require_preview_read(s, &caller)).await?;
    for _ in 0..3 {
        let compiled = match compile(db, bid, None).await {
            Err(e) if e.is_input_changed() => continue,
            result => result?,
        };
        let caller = actor.clone();
        let checked = db
            .call(move |s| {
                require_preview_read(s, &caller)?;
                compiled.sample.verify(&s.conn, bid, &s.ceiling)?;
                let book = s
                    .conn
                    .prepare_cached("SELECT pricing FROM llm_models WHERE id=?")?
                    .query_row([compiled.sample.target.settings.model_id], |r| {
                        crate::pricing::compiled_book(r, 0)
                    })?;
                let snapshot = book
                    .as_ref()
                    .and_then(|b| mygo_model::pricing::snapshot(b, mygo_base::utc::now_ms()));
                Ok((compiled, snapshot))
            })
            .await;
        match checked {
            Err(e) if e.is_input_changed() => continue,
            result => return view(result?, bid, xray_slot()?).await,
        }
    }
    Err(Error::conflict("input kept changing during preview"))
}

async fn view(
    (compiled, snapshot): (Compiled, Option<Value>),
    bid: BranchId,
    slot: ResponseSlot,
) -> Result<Bytes> {
    #[derive(Serialize)]
    struct View<'a> {
        branch_id: BranchId,
        head_message_id: Option<MessageId>,
        inbox_ids: &'a [InboxId],
        model_id: ModelId,
        protocol: Protocol,
        est_input_tokens: usize,
        est_input_cost_nano_usd: Option<i64>,
        wire_bytes: usize,
        segments: &'a [wire::Segment],
        media: &'a [wire::MediaRef],
        dependencies: &'a [Observation],
        system_sources: &'a [Value],
        protocol_breakpoints: Vec<usize>,
    }
    blocking(move || {
        let Compiled {
            sample: doc,
            wire,
            _permit,
            ..
        } = compiled;
        let breakpoints = wire
            .segments
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.cache_breakpoint.then_some(i))
            .collect();
        let v = View {
            branch_id: bid,
            head_message_id: doc.base.head,
            inbox_ids: &doc.base.inbox,
            model_id: doc.target.settings.model_id,
            protocol: doc.target.settings.protocol,
            est_input_tokens: wire.est_tokens(),
            est_input_cost_nano_usd: snapshot
                .and_then(|s| mygo_model::pricing::estimate_input(s, wire.est_tokens() as i64)),
            wire_bytes: wire.wire_bytes,
            segments: &wire.segments,
            media: &wire.media,
            dependencies: &doc.materials.witnesses,
            system_sources: &doc.target.settings.system_sources,
            protocol_breakpoints: breakpoints,
        };
        let bytes = serde_json::to_vec(&v).map_err(invalid_json)?;
        Ok(Bytes::from_owner(XrayBody {
            bytes,
            _permit: slot,
        }))
    })
    .await
}
