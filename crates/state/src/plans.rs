//! The immutable, credential-free program that produces one upstream request body.
mod replay;
mod source;
mod storage;

pub use replay::ReplayFrame;

use crate::{
    Error, Result, blobs,
    graph::Observation,
    store::{Db, DbTx, RunInput},
};
use mygo_trust::acl::LocalCapCeiling;
use mygo_types::Protocol;
use mygo_types::id::{BranchId, InboxId, MessageId, ModelId, PlanId, ProviderId, RunId};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};
use tokio_util::bytes::Bytes;

use mygo_model::input::{MAX_INPUT_BYTES, MAX_MEDIA, MAX_ROWS, Settings, SourceRow};
use mygo_model::wire::{self, MediaInputs, Wire};
pub(crate) const MAX_DOCUMENT_BYTES: usize = 40 * 1024 * 1024;
const VERSION: i64 = 1;
const TTL: i64 = 15 * 60 * 1000;
static DOCUMENT_READERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
static COMPILERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

fn invalid_json(e: serde_json::Error) -> Error {
    Error::conflict(format!("invalid frozen input: {e}"))
}
fn digest(value: &impl Serialize) -> Result<String> {
    Ok(
        blake3::hash(&serde_json::to_vec(value).map_err(invalid_json)?)
            .to_hex()
            .to_string(),
    )
}
fn drift(what: &str) -> Error {
    Error::conflict(format!(
        "input dependencies changed: {what}; refresh the preview"
    ))
}
pub fn is_drift(e: &Error) -> bool {
    e.is_conflict() && e.1.starts_with("input dependencies changed:")
}
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::internal(e.to_string()))?
}

#[derive(Serialize, Deserialize)]
struct Document {
    branch_id: BranchId,
    base: source::Base,
    settings: Settings,
    dependencies: Vec<Observation>,
    delta: Option<source::Delta>,
    media_sources: Vec<Value>,
    fingerprint: String,
    local_prefix_bytes: usize,
    #[serde(with = "shared_wire")]
    wire: Arc<Wire>,
}
mod shared_wire {
    use super::*;
    pub(super) fn serialize<S: serde::Serializer>(
        obj: &Arc<Wire>,
        s: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        obj.as_ref().serialize(s)
    }
    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> std::result::Result<Arc<Wire>, D::Error> {
        Wire::deserialize(d).map(Arc::new)
    }
}

const COMPONENTS: [&str; 7] = [
    "branch head",
    "inbox",
    "model configuration",
    "subscriptions",
    "resources and skills",
    "media",
    "cache prefix",
];
fn fingerprint(
    base: &source::Base,
    witness: &[Observation],
    media: &MediaInputs,
) -> Result<String> {
    Ok([
        digest(&(VERSION, base.head, base.end))?,
        digest(&base.inbox)?,
        base.model_stamp.clone(),
        base.subscriptions_stamp.clone(),
        digest(&(&base.skills_stamp, witness))?,
        media.fingerprint(),
        digest(&base.previous)?,
    ]
    .join("."))
}
fn check(expected: &str, actual: &str) -> Result<()> {
    if expected == actual {
        return Ok(());
    }
    let a: Vec<_> = expected.split('.').collect();
    let b: Vec<_> = actual.split('.').collect();
    if a.len() != COMPONENTS.len()
        || a.iter()
            .any(|v| v.len() != 64 || !v.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(Error::bad("invalid preview_fingerprint"));
    }
    let diff: Vec<_> = COMPONENTS
        .iter()
        .enumerate()
        .filter_map(|(i, c)| (a.get(i) != b.get(i)).then_some(*c))
        .collect();
    Err(Error::conflict_details(
        &format!("input dependencies changed: {}", diff.join(", ")),
        serde_json::Map::from_iter([
            ("previous_fingerprint".into(), json!(expected)),
            ("current_fingerprint".into(), json!(actual)),
            ("changed_dependencies".into(), json!(diff)),
        ]),
    ))
}
impl Document {
    fn verify(
        &self,
        conn: &Connection,
        cache: &crate::vfs::SkillCache,
        bid: BranchId,
        ceiling: &LocalCapCeiling,
    ) -> Result<MediaInputs> {
        if self.branch_id != bid {
            return Err(Error::not_found("plan not found for this branch"));
        }
        let current = source::baseline(conn, cache, bid, ceiling)?;
        if current.base.head != self.base.head || current.base.end != self.base.end {
            return Err(drift("branch head"));
        }
        if current.base.inbox != self.base.inbox {
            return Err(drift("inbox"));
        }
        if !source::witnesses_current(conn, &self.dependencies)? {
            return Err(drift("resource revisions, links or comments"));
        }
        let media = source::media_inputs(conn, &self.media_sources).map_err(|err| {
            if err.is_not_found() || err.is_forbidden() || err.is_conflict() {
                drift("media source")
            } else {
                err
            }
        })?;
        check(
            &self.fingerprint,
            &fingerprint(&current.base, &self.dependencies, &media)?,
        )?;
        Ok(media)
    }
}

pub struct Frozen {
    id: PlanId,
    doc: Arc<Document>,
    blob: Option<blobs::PreparedBlob>,
    state: Option<String>,
}

struct Captured {
    permit: tokio::sync::SemaphorePermit<'static>,
    baseline: source::Baseline,
    materials: source::Materials,
    rows: Vec<SourceRow>,
    media: MediaInputs,
    parts: Vec<Value>,
    fingerprint: String,
}
impl Frozen {
    pub fn fingerprint(&self) -> &str {
        &self.doc.fingerprint
    }
    pub(crate) fn verify_for_start(
        &self,
        conn: &crate::store::DbTx<'_>,
        bid: BranchId,
        ceiling: &LocalCapCeiling,
    ) -> Result<()> {
        self.doc
            .verify(conn, conn.skill_cache, bid, ceiling)
            .map(drop)
    }
}
async fn capture_row_media(
    build_rows: impl FnOnce() -> Result<Vec<SourceRow>> + Send + 'static,
) -> Result<(Vec<SourceRow>, Vec<Value>)> {
    blocking(move || {
        let rows = build_rows()?;
        let mut seen = BTreeSet::new();
        let mut parts = Vec::new();
        let mut input_bytes = 0usize;
        for row in &rows {
            input_bytes = input_bytes.saturating_add(row.byte_len.max(128));
            if input_bytes > MAX_INPUT_BYTES {
                return Err(Error::bad("model input exceeds plan byte budget"));
            }
            for part in row.media_parts() {
                let key = part.to_string();
                if key.len() > 8192 {
                    return Err(Error::bad("media source exceeds metadata budget"));
                }
                if seen.insert(key) {
                    if seen.len() > MAX_MEDIA {
                        return Err(Error::bad("too many input media sources"));
                    }
                    parts.push(part.clone());
                }
            }
        }
        Ok((rows, parts))
    })
    .await
}

// Keep large captured inputs bounded. On a miss discard the draft and release
// its slot before any network wait, then capture a fresh, consistent baseline.
async fn capture(db: &Db, bid: BranchId, compare: bool) -> Result<Captured> {
    db.ensure_skills(crate::principal::LOCAL_PRINCIPAL).await?;
    let mut compare = compare;
    for _ in 0..6 {
        let permit = COMPILERS
            .acquire()
            .await
            .map_err(|_| Error::internal("plan compiler stopped"))?;
        let (baseline, materials, pending, missing, previous) = db
            .call(move |s| {
                let base = source::baseline(&s.conn, &s.skill_cache, bid, &s.ceiling)?;
                let materials = source::resources(&s.conn, bid, &base)?;
                let missing =
                    crate::media::missing_resources(&s.conn, &materials.witnesses, false)?;
                let previous = if compare
                    && s.presence.has_null_attachments()
                    && let Some(pid) = base.base.previous
                {
                    s.conn
                        .prepare_cached(
                            "SELECT p.segments_blob_hash FROM input_plans p
                     JOIN blobs b ON b.content_hash=p.segments_blob_hash
                     WHERE p.id=? AND p.state='committed' AND b.ready=0",
                        )?
                        .query_row([pid], |r| r.get(0))
                        .optional()?
                } else {
                    None
                };
                let pending = source::pending(&s.conn, bid, &base.base.inbox)?;
                Ok((base, materials, pending, missing, previous))
            })
            .await?;
        if !missing.is_empty() || previous.is_some() {
            drop((baseline, materials, pending, permit));
            for hash in missing {
                db.hydrate(hash).await?;
            }
            if let Some(hash) = previous {
                // Prefix comparison is optional and must not delay local work indefinitely.
                compare = false;
                let _ =
                    tokio::time::timeout(std::time::Duration::from_secs(2), db.hydrate(hash)).await;
            }
            continue;
        }
        let history = source::history(db, bid, &baseline.base).await?;
        let delta = materials.delta.as_ref().map(|d| d.payload.clone());
        let (rows, parts) = capture_row_media(move || {
            let mut rows = Arc::try_unwrap(history).unwrap_or_else(|h| (*h).clone());
            rows.extend(pending);
            if let Some(payload) = delta {
                rows.push(SourceRow::resource_delta(payload)?);
            }
            Ok(rows)
        })
        .await?;
        let (parts, media, missing) = db
            .call(move |s| {
                let mut missing = BTreeSet::new();
                if s.presence.has_null_attachments() {
                    for part in &parts {
                        let r = crate::media::resolve_replay_part(&s.conn, part)?;
                        if !blobs::blob_present(&s.conn, &r.hash, Some(r.byte_len))? {
                            missing.insert(r.hash);
                        }
                    }
                }
                let media = if missing.is_empty() {
                    Some(source::media_inputs(&s.conn, &parts)?)
                } else {
                    None
                };
                Ok((parts, media, missing))
            })
            .await?;
        let Some(media) = media else {
            drop((rows, parts, materials, baseline, permit));
            for hash in missing {
                db.hydrate(hash).await?;
            }
            continue;
        };
        let fingerprint = fingerprint(&baseline.base, &materials.witnesses, &media)?;
        return Ok(Captured {
            permit,
            baseline,
            materials,
            rows,
            parts,
            media,
            fingerprint,
        });
    }
    Err(drift("resource revisions or media"))
}

// Reconstruct the actual current draft after a rejected transaction. No encoder or hook is
// needed to identify exactly which components changed, including a replacement inbox's media.
pub async fn drift_details(db: &Db, bid: BranchId, prior: &str, err: Error) -> Error {
    if !is_drift(&err) {
        return err;
    }
    match capture(db, bid, false).await {
        Ok(current) => check(prior, &current.fingerprint).err().unwrap_or(err),
        Err(_) => Error::conflict_details(
            &err.1,
            serde_json::Map::from_iter([
                ("previous_fingerprint".into(), json!(prior)),
                ("current_fingerprint".into(), Value::Null),
                ("changed_dependencies".into(), json!(["source unavailable"])),
            ]),
        ),
    }
}
async fn compile(db: &Db, bid: BranchId, preview: bool, expected: Option<&str>) -> Result<Frozen> {
    let Captured {
        permit,
        baseline: base,
        materials,
        rows,
        parts,
        media,
        fingerprint: preview_fp,
    } = capture(db, bid, true).await?;
    if let Some(expected) = expected {
        check(expected, &preview_fp)?;
    }
    let source::Materials {
        witnesses: witness,
        delta,
        ..
    } = materials;
    let prev = if let Some(pid) = base.base.previous {
        storage::load_local(db, pid).await.ok().map(|old| old.doc)
    } else {
        None
    };
    let id = PlanId::new()?;
    let (doc, _permit) = blocking(move || {
        let wire = wire::compile(
            &base.settings,
            bid,
            &rows,
            &media,
            base.base.head,
            base.base.end as usize,
        )?;
        wire.validate()?;
        let prefix = match prev {
            Some(old) => wire.common_prefix(&old.wire)?,
            None => 0,
        };
        Ok((
            Arc::new(Document {
                branch_id: bid,
                base: base.base,
                settings: base.settings,
                delta,
                dependencies: witness,
                media_sources: parts,
                fingerprint: preview_fp,
                local_prefix_bytes: prefix,
                wire: Arc::new(wire),
            }),
            permit,
        ))
    })
    .await?;
    let blob = if preview {
        None
    } else {
        let doc = doc.clone();
        let bytes = blocking(move || {
            let bytes = serde_json::to_vec(&*doc).map_err(invalid_json)?;
            if bytes.len() > MAX_DOCUMENT_BYTES {
                return Err(Error::bad("frozen plan exceeds manifest budget"));
            }
            Ok(Bytes::from(bytes))
        })
        .await?;
        Some(blobs::prepare(bytes).await?)
    };
    Ok(Frozen {
        id,
        doc,
        blob,
        state: None,
    })
}

pub async fn prepare(db: &Db, bid: BranchId, selection: &Selection) -> Result<Frozen> {
    if let Some(pid) = selection.plan_id {
        let frozen = storage::load(db, pid).await?;
        if frozen.doc.branch_id != bid {
            return Err(Error::not_found("plan not found for this branch"));
        }
        if frozen.state.as_deref() == Some("staged") && db.presence.has_null_attachments() {
            db.ensure_skills(crate::principal::LOCAL_PRINCIPAL).await?;
            let doc = frozen.doc.clone();
            let missing = db
                .call(move |s| crate::media::missing_resources(&s.conn, &doc.dependencies, true))
                .await?;
            for hash in missing {
                db.hydrate(hash).await?;
            }
        }
        db.hydrate_missing(storage::media_parts(&frozen.doc.wire)?)
            .await?;
        return Ok(frozen);
    }
    compile(db, bid, false, selection.preview_fingerprint.as_deref()).await
}

#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub plan_id: Option<PlanId>,
    pub preview_fingerprint: Option<String>,
}
impl Selection {
    pub fn reviewed(&self) -> bool {
        self.plan_id.is_some() || self.preview_fingerprint.is_some()
    }
}

pub use storage::retry;
pub(crate) use storage::{begin_attempt, expire_staged};

pub async fn require_read(db: &Db, principal: String) -> Result<()> {
    db.call(move |s| crate::media::require_workspace_read(&s.conn, &principal))
        .await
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

pub async fn preview(db: &Db, bid: BranchId) -> Result<Bytes> {
    for _ in 0..3 {
        let frozen = match compile(db, bid, true, None).await {
            Err(e) if is_drift(&e) => continue,
            x => x?,
        };
        let doc = frozen.doc.clone();
        match db
            .call(move |s| {
                doc.verify(&s.conn, &s.skill_cache, bid, &s.ceiling)
                    .map(drop)
            })
            .await
        {
            Err(e) if is_drift(&e) => continue,
            x => x?,
        };
        return view(frozen.doc, None, bid, None, None, xray_slot()?).await;
    }
    Err(drift("branch changed during preview"))
}

pub async fn stage(db: &Db, bid: BranchId, preview_fingerprint: Option<String>) -> Result<Bytes> {
    let selection = Selection {
        plan_id: None,
        preview_fingerprint,
    };
    for _ in 0..3 {
        let frozen = match prepare(db, bid, &selection).await {
            Err(e) if is_drift(&e) && !selection.reviewed() => continue,
            x => x?,
        };
        // A capacity error must precede the durable insert.
        let slot = xray_slot()?;
        let id = frozen.id;
        let doc = frozen.doc.clone();
        let result = db
            .write(
                move |tx| {
                    let media = frozen.doc.verify(tx, tx.skill_cache, bid, tx.ceiling)?;
                    let now = mygo_base::utc::now_ms();
                    storage::insert_plan(tx, bid, &frozen, &media, Some(now + TTL), now)?;
                    Ok(now + TTL)
                },
                |_, t| Ok(t),
            )
            .await;
        match result {
            Err(e) if is_drift(&e) && !selection.reviewed() => continue,
            Err(e) if is_drift(&e) => {
                drop(slot);
                return Err(drift_details(db, bid, &doc.fingerprint, e).await);
            }
            x => {
                return view(doc, Some((id, "staged".into())), bid, Some(x?), None, slot).await;
            }
        }
    }
    Err(drift("branch changed during freeze"))
}

pub async fn run_plan(db: &Db, rid: RunId) -> Result<PlanId> {
    db.call(move |s| {
        Ok(s.conn
            .prepare_cached("SELECT plan_id FROM runs WHERE id=?")?
            .query_row([rid], |r| r.get(0))?)
    })
    .await
}

pub async fn historical(db: &Db, pid: PlanId, rid: Option<RunId>) -> Result<Bytes> {
    let frozen = storage::load(db, pid).await?;
    let (bid, expires, receipt) = db.call(move |s| {
        let (bid, expires): (BranchId, Option<i64>) = s.conn
            .prepare_cached("SELECT branch_id,expires_at FROM input_plans WHERE id=?")?
            .query_row([pid], |r| Ok((r.get(0)?, r.get(1)?)))?;
        let receipt = s.conn.prepare_cached(
            "SELECT id,attempt_no,outcome,cache_read_tokens,cache_write_tokens,cache_write_1h_tokens,input_uncached_tokens
             FROM runs WHERE plan_id=?1 AND (?2 IS NULL OR id=?2) ORDER BY attempt_no DESC LIMIT 1",
        )?.query_row((pid, rid), |r| {
            Ok(json!({
                "run_id": r.get::<_, RunId>(0)?,
                "attempt_no": r.get::<_, i64>(1)?,
                "outcome": r.get::<_, String>(2)?,
                "cache_read_tokens": r.get::<_, Option<i64>>(3)?,
                "cache_write_tokens": r.get::<_, Option<i64>>(4)?,
                "cache_write_1h_tokens": r.get::<_, Option<i64>>(5)?,
                "input_uncached_tokens": r.get::<_, Option<i64>>(6)?,
            }))
        }).optional()?;
        Ok((bid, expires, receipt))
    }).await?;
    view(
        frozen.doc,
        Some((pid, frozen.state.unwrap_or_default())),
        bid,
        expires,
        receipt,
        xray_slot()?,
    )
    .await
}

async fn view(
    doc: Arc<Document>,
    plan: Option<(PlanId, String)>,
    bid: BranchId,
    expires: Option<i64>,
    receipt: Option<Value>,
    slot: ResponseSlot,
) -> Result<Bytes> {
    #[derive(Serialize)]
    struct View<'a> {
        plan_id: Option<PlanId>,
        state: &'a str,
        branch_id: BranchId,
        head_message_id: Option<MessageId>,
        inbox_ids: &'a [InboxId],
        model_id: ModelId,
        protocol: Protocol,
        renderer_version: i64,
        preview_fingerprint: &'a str,
        expires_at: Option<i64>,
        est_input_tokens: usize,
        wire_bytes: usize,
        segments: &'a [wire::Segment],
        media: &'a [wire::MediaRef],
        dependencies: &'a [Observation],
        system_sources: &'a [Value],
        local_prefix: Value,
        protocol_breakpoints: Vec<usize>,
        upstream_receipt: Option<Value>,
    }
    blocking(move || {
        let breakpoints = doc.wire.segments.iter().enumerate()
            .filter_map(|(i, s)| s.cache_breakpoint.then_some(i)).collect();
        let v = View {
            plan_id: plan.as_ref().map(|p| p.0),
            state: plan.as_ref().map_or("preview", |p| p.1.as_str()),
            branch_id: bid,
            head_message_id: doc.base.head,
            inbox_ids: &doc.base.inbox,
            model_id: doc.settings.model_id,
            protocol: doc.settings.protocol,
            renderer_version: VERSION,
            preview_fingerprint: &doc.fingerprint,
            expires_at: expires,
            est_input_tokens: doc.wire.est_tokens(),
            wire_bytes: doc.wire.wire_bytes,
            segments: &doc.wire.segments,
            media: &doc.wire.media,
            dependencies: &doc.dependencies,
            system_sources: &doc.settings.system_sources,
            local_prefix: json!({"plan_id":doc.base.previous,"proven_bytes":doc.local_prefix_bytes}),
            protocol_breakpoints: breakpoints,
            upstream_receipt: receipt,
        };
        let bytes=serde_json::to_vec(&v).map_err(invalid_json)?;
        Ok(Bytes::from_owner(XrayBody{bytes,_permit:slot}))
    }).await
}
