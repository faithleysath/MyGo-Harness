//! The immutable, credential-free program that produces one upstream request body.
mod source;
mod storage;

use crate::{
    App, Error, Result, blobs,
    cluster::gov::LocalCapCeiling,
    graph::Observation,
    id::{BranchId, InboxId, MessageId, ModelId, PlanId, ProviderId, RunId},
    media::wire::{self, MediaInputs, Wire},
    model::{self, Protocol},
    store::DbTx,
};
use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{StatusCode, header},
    response::Response,
    routing::{get, post},
};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};

pub(super) const MAX_ROWS: usize = 16_384;
pub(super) const MAX_MEDIA: usize = 256;
pub(super) const MAX_INPUT_BYTES: usize = 16 * 1024 * 1024;
const MAX_DOCUMENT_BYTES: usize = 40 * 1024 * 1024;
const VERSION: i64 = 1;
const TTL: i64 = 15 * 60 * 1000;
static DOCUMENT_READERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
static XRAY_RESPONSES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(3);
struct XrayBody {
    bytes: Vec<u8>,
    _permit: tokio::sync::SemaphorePermit<'static>,
}
impl AsRef<[u8]> for XrayBody {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
fn xray_slot() -> Result<tokio::sync::SemaphorePermit<'static>> {
    XRAY_RESPONSES.try_acquire().map_err(|_| {
        Error::new(
            StatusCode::TOO_MANY_REQUESTS,
            "context X-Ray response capacity exhausted".into(),
        )
    })
}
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
pub(crate) fn is_drift(e: &Error) -> bool {
    e.0 == StatusCode::CONFLICT && e.1.starts_with("input dependencies changed:")
}
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::internal(e.to_string()))?
}

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct Settings {
    pub model_id: ModelId,
    pub provider_id: ProviderId,
    pub endpoint_fingerprint: String,
    pub model_fingerprint: String,
    pub protocol: Protocol,
    pub model: String,
    pub effort: Option<String>,
    pub cache_ttl: Option<String>,
    pub max_output_tokens: Option<i64>,
    pub modalities: Value,
    pub system_prompt: String,
    pub system_sources: Vec<Value>,
    pub prev_cache_end: Option<i64>,
}
#[derive(Clone)]
pub(crate) struct SourceRow {
    pub id: String,
    pub kind: String,
    pub origin: Option<String>,
    pub payload: Value,
    pub byte_len: usize,
    pub run_id: Option<RunId>,
    pub send: bool,
}
impl SourceRow {
    pub fn label(kind: &str, source: &str) -> Self {
        Self {
            id: source.into(),
            kind: kind.into(),
            origin: None,
            payload: Value::Null,
            byte_len: 0,
            run_id: None,
            send: true,
        }
    }
    fn resource_delta(payload: Value) -> Result<Self> {
        let byte_len = serde_json::to_vec(&payload).map_err(invalid_json)?.len() + 128;
        Ok(Self {
            payload,
            byte_len,
            ..Self::label("context_delta", "observed_resources")
        })
    }

    pub fn media_parts(&self) -> impl Iterator<Item = &Value> {
        self.payload
            .get(if self.kind == "tool_result" {
                "output"
            } else {
                "content"
            })
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|p| {
                matches!(
                    p["type"].as_str(),
                    Some("image" | "audio" | "video" | "file")
                )
            })
    }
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

const COMPONENTS: [&str; 8] = [
    "branch head",
    "inbox",
    "model configuration",
    "extensions",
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
        base.extensions_stamp.clone(),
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
        bid: BranchId,
        ceiling: &LocalCapCeiling,
    ) -> Result<MediaInputs> {
        if self.branch_id != bid {
            return Err(Error::not_found("plan not found for this branch"));
        }
        let current = source::baseline(conn, bid, ceiling)?;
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
            if matches!(
                err.0,
                StatusCode::NOT_FOUND | StatusCode::FORBIDDEN | StatusCode::CONFLICT
            ) {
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
    fn actual_head(&self, pid: PlanId) -> Result<Option<MessageId>> {
        if self.delta.is_some() {
            Ok(Some(
                format!("msg_{}", pid.suffix())
                    .parse()
                    .map_err(Error::internal)?,
            ))
        } else {
            Ok(self
                .base
                .inbox
                .last()
                .copied()
                .map(crate::store::inbox_message_id)
                .or(self.base.head))
        }
    }
}

pub(crate) struct Frozen {
    pub id: PlanId,
    doc: Arc<Document>,
    blob: Option<blobs::PreparedBlob>,
    state: Option<String>,
}

struct Captured {
    baseline: source::Baseline,
    materials: source::Materials,
    rows: Vec<SourceRow>,
    media: MediaInputs,
    parts: Vec<Value>,
    fingerprint: String,
}
impl Frozen {
    pub(crate) fn fingerprint(&self) -> &str {
        &self.doc.fingerprint
    }
    pub(crate) fn verify_for_start(
        &self,
        conn: &Connection,
        bid: BranchId,
        ceiling: &LocalCapCeiling,
    ) -> Result<()> {
        self.doc.verify(conn, bid, ceiling).map(drop)
    }
}
async fn capture_row_media(
    app: &App,
    build_rows: impl FnOnce() -> Result<Vec<SourceRow>> + Send + 'static,
) -> Result<(Vec<SourceRow>, Vec<Value>, MediaInputs)> {
    let (rows, parts) = blocking(move || {
        let rows = build_rows()?;
        let mut seen = BTreeSet::new();
        let mut parts = Vec::new();
        let mut input_bytes = 0usize;
        for row in &rows {
            input_bytes = input_bytes.saturating_add(row.byte_len.max(128));
            if input_bytes > MAX_INPUT_BYTES {
                return Err(Error::bad(
                    "model input exceeds plan byte budget; checkpoint this branch",
                ));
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
    .await?;
    let (parts, media) = app
        .db
        .call(move |s| {
            let media = source::media_inputs(&s.conn, &parts)?;
            Ok((parts, media))
        })
        .await?;
    Ok((rows, parts, media))
}

async fn capture(app: &App, bid: BranchId) -> Result<Captured> {
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let (baseline, materials, pending) = app
        .db
        .call(move |s| {
            let base = source::baseline(&s.conn, bid, &ceiling)?;
            let materials = source::resources(&s.conn, bid, &base)?;
            let pending = source::pending(&s.conn, bid, &base.base.inbox)?;
            Ok((base, materials, pending))
        })
        .await?;
    let history = source::history(&app.db, bid, &baseline.base).await?;
    let delta = materials.delta.as_ref().map(|d| d.payload.clone());
    let (rows, parts, media) = capture_row_media(app, move || {
        let mut rows = Arc::try_unwrap(history).unwrap_or_else(|h| (*h).clone());
        rows.extend(pending);
        if let Some(payload) = delta {
            rows.push(SourceRow::resource_delta(payload)?);
        }
        Ok(rows)
    })
    .await?;
    let fingerprint = fingerprint(&baseline.base, &materials.witnesses, &media)?;
    Ok(Captured {
        baseline,
        materials,
        rows,
        media,
        parts,
        fingerprint,
    })
}

// Reconstruct the actual current draft after a rejected transaction. No encoder or hook is
// needed to identify exactly which components changed, including a replacement inbox's media.
pub(crate) async fn drift_details(app: &App, bid: BranchId, prior: &str, err: Error) -> Error {
    if !is_drift(&err) {
        return err;
    }
    let Ok(_permit) = COMPILERS.acquire().await else {
        return err;
    };
    match capture(app, bid).await {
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
async fn compile(
    app: &App,
    bid: BranchId,
    preview: bool,
    expected: Option<&str>,
    before_step: bool,
) -> Result<Frozen> {
    let Captured {
        baseline: base,
        mut materials,
        mut rows,
        mut parts,
        mut media,
        fingerprint: preview_fp,
    } = capture(app, bid).await?;
    if let Some(expected) = expected {
        check(expected, &preview_fp)?;
    }
    let authority = if !preview && (base.hooks || !materials.formatters.is_empty()) {
        let frozen_base = base.base.clone();
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        Arc::new(
            app.db
                .call(move |s| {
                    Ok(storage::input_authority(&s.conn, bid, &frozen_base, &ceiling)?.0)
                })
                .await?,
        )
    } else {
        crate::delegation::current()?
    };
    if before_step && !preview && base.hooks {
        crate::delegation::scope(authority.clone(), app.extensions.run_before_step(app, bid))
            .await?;
    }
    let estimated_resource = preview && !materials.formatters.is_empty();
    if !preview && !materials.formatters.is_empty() {
        crate::delegation::scope(authority.clone(), materials.evaluate(app)).await?;
        let delta = materials
            .delta
            .as_ref()
            .ok_or_else(|| Error::internal("missing evaluated formatter delta"))?
            .payload
            .clone();
        (rows, parts, media) = capture_row_media(app, move || {
            let row = rows
                .last_mut()
                .filter(|r| r.kind == "context_delta" && r.id == "observed_resources")
                .ok_or_else(|| Error::internal("missing formatted resource row"))?;
            *row = SourceRow::resource_delta(delta)?;
            Ok(rows)
        })
        .await?;
    }
    let source::Materials {
        witnesses: witness,
        delta,
        ..
    } = materials;
    let fp = fingerprint(&base.base, &witness, &media)?;
    let tail = if !preview && base.hooks {
        crate::delegation::scope(
            authority,
            app.extensions
                .run_transform_context(app, bid, &base.settings.model),
        )
        .await?
    } else {
        None
    };
    let prev = if let Some(pid) = base.base.previous {
        Some(storage::load(app, pid).await?.doc)
    } else {
        None
    };
    let id = PlanId::new()?;
    let doc = blocking(move || {
        let mut wire = wire::compile(
            &base.settings,
            bid,
            &rows,
            &media,
            tail.as_deref(),
            preview && base.hooks,
            base.base.head,
            base.base.end as usize,
        )?;
        if estimated_resource
            && let Some(s) = wire
                .segments
                .iter_mut()
                .find(|s| s.source == "observed_resources")
        {
            s.status = "estimated".into();
            s.reason = Some("workspace extension formatter evaluated when freezing".into());
        }
        wire.validate()?;
        let prefix = match prev {
            Some(old) => wire.common_prefix(&old.wire)?,
            None => 0,
        };
        Ok(Arc::new(Document {
            branch_id: bid,
            base: base.base,
            settings: base.settings,
            delta,
            dependencies: witness,
            media_sources: parts,
            fingerprint: fp,
            local_prefix_bytes: prefix,
            wire: Arc::new(wire),
        }))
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

// Hooks that can enqueue new input run once per logical step. A retry only opens another
// receipt against the original program. A preview never enters either hook path.
pub(crate) async fn prepare(app: &App, bid: BranchId, selection: &Selection) -> Result<Frozen> {
    prepare_step(app, bid, selection, true).await
}
pub(crate) async fn prepare_step(
    app: &App,
    bid: BranchId,
    selection: &Selection,
    before_step: bool,
) -> Result<Frozen> {
    if let Some(pid) = selection.plan_id {
        let frozen = storage::load(app, pid).await?;
        if frozen.state.as_deref() == Some("expired") {
            return Err(Error::conflict("staged plan expired"));
        }
        return Ok(frozen);
    }
    let _permit = COMPILERS
        .acquire()
        .await
        .map_err(|_| Error::internal("plan compiler stopped"))?;
    compile(
        app,
        bid,
        false,
        selection.preview_fingerprint.as_deref(),
        before_step,
    )
    .await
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

pub(crate) use storage::{begin_attempt, expire_staged, retry};

pub(crate) fn routes() -> Router<App> {
    Router::new()
        .route("/branches/{bid}/context-preview", get(preview))
        .route("/branches/{bid}/plans", post(stage))
        .route("/plans/{pid}", get(get_plan))
        .route("/runs/{rid}/plan", get(run_plan))
}

async fn preview(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    principal: crate::media::MediaPrincipal,
) -> Result<Response> {
    app.db
        .call(move |s| blobs::require_workspace_read(&s.conn, &principal.0))
        .await?;
    let slot = xray_slot()?;
    let _permit = COMPILERS
        .acquire()
        .await
        .map_err(|_| Error::internal("plan compiler stopped"))?;
    for _ in 0..3 {
        let frozen = match compile(&app, bid, true, None, false).await {
            Err(e) if is_drift(&e) => continue,
            x => x?,
        };
        let doc = frozen.doc.clone();
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        match app
            .db
            .call(move |s| doc.verify(&s.conn, bid, &ceiling).map(drop))
            .await
        {
            Err(e) if is_drift(&e) => continue,
            x => x?,
        };
        return view(frozen.doc, None, bid, None, None, StatusCode::OK, slot).await;
    }
    Err(drift("branch changed during preview"))
}
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StageBody {
    preview_fingerprint: Option<String>,
}
async fn stage(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    principal: crate::media::MediaPrincipal,
    body: Bytes,
) -> Result<Response> {
    app.db
        .call(move |s| blobs::require_workspace_write(&s.conn, &principal.0))
        .await?;
    let slot = xray_slot()?;
    let req: StageBody = if body.is_empty() {
        Default::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| Error::bad(e.to_string()))?
    };
    let selection = Selection {
        plan_id: None,
        preview_fingerprint: req.preview_fingerprint,
    };
    for round in 0..3 {
        let frozen = match prepare_step(&app, bid, &selection, round == 0).await {
            Err(e) if is_drift(&e) && !selection.reviewed() => continue,
            x => x?,
        };
        let id = frozen.id;
        let doc = frozen.doc.clone();
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let result = app
            .db
            .write(
                move |tx| {
                    let media = frozen.doc.verify(tx, bid, &ceiling)?;
                    let now = crate::utc::now_ms();
                    storage::insert_plan(tx, bid, &frozen, &media, Some(now + TTL), now)?;
                    Ok(now + TTL)
                },
                |_, t| Ok(t),
            )
            .await;
        match result {
            Err(e) if is_drift(&e) && !selection.reviewed() => continue,
            Err(e) if is_drift(&e) => {
                return Err(drift_details(&app, bid, &doc.fingerprint, e).await);
            }
            x => {
                return view(
                    doc,
                    Some((id, "staged".into())),
                    bid,
                    Some(x?),
                    None,
                    StatusCode::CREATED,
                    slot,
                )
                .await;
            }
        }
    }
    Err(drift("branch changed during freeze"))
}
async fn get_plan(
    State(app): State<App>,
    Path(pid): Path<PlanId>,
    principal: crate::media::MediaPrincipal,
) -> Result<Response> {
    app.db
        .call(move |s| blobs::require_workspace_read(&s.conn, &principal.0))
        .await?;
    historical(&app, pid, None).await
}
async fn run_plan(
    State(app): State<App>,
    Path(rid): Path<RunId>,
    principal: crate::media::MediaPrincipal,
) -> Result<Response> {
    app.db
        .call(move |s| blobs::require_workspace_read(&s.conn, &principal.0))
        .await?;
    let pid = app
        .db
        .call(move |s| {
            Ok(s.conn
                .prepare_cached("SELECT plan_id FROM runs WHERE id=?")?
                .query_row([rid], |r| r.get(0))?)
        })
        .await?;
    historical(&app, pid, Some(rid)).await
}
async fn historical(app: &App, pid: PlanId, rid: Option<RunId>) -> Result<Response> {
    let slot = xray_slot()?;
    let frozen = storage::load(app, pid).await?;
    let (bid,expires,receipt)=app.db.call(move|s|{
        let (bid,expires):(BranchId,Option<i64>)=s.conn.prepare_cached("SELECT branch_id,expires_at FROM input_plans WHERE id=?")?.query_row([pid],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let mut st=s.conn.prepare_cached("SELECT id,attempt_no,outcome,cache_read_tokens,cache_write_tokens,cache_write_1h_tokens,input_uncached_tokens FROM runs WHERE plan_id=?1 AND (?2 IS NULL OR id=?2) ORDER BY attempt_no DESC LIMIT 1")?;
        let receipt=st.query_row((pid,rid),|r|Ok(json!({"run_id":r.get::<_,RunId>(0)?,"attempt_no":r.get::<_,i64>(1)?,"outcome":r.get::<_,String>(2)?,"cache_read_tokens":r.get::<_,Option<i64>>(3)?,"cache_write_tokens":r.get::<_,Option<i64>>(4)?,"cache_write_1h_tokens":r.get::<_,Option<i64>>(5)?,"input_uncached_tokens":r.get::<_,Option<i64>>(6)?}))).optional()?;Ok((bid,expires,receipt))
    }).await?;
    view(
        frozen.doc,
        Some((pid, frozen.state.unwrap_or_default())),
        bid,
        expires,
        receipt,
        StatusCode::OK,
        slot,
    )
    .await
}
async fn view(
    doc: Arc<Document>,
    plan: Option<(PlanId, String)>,
    bid: BranchId,
    expires: Option<i64>,
    receipt: Option<Value>,
    status: StatusCode,
    slot: tokio::sync::SemaphorePermit<'static>,
) -> Result<Response> {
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
    let bytes=blocking(move||{
        let breakpoints=doc.wire.segments.iter().enumerate().filter_map(|(i,s)|s.cache_breakpoint.then_some(i)).collect();
        let v=View {plan_id:plan.as_ref().map(|p|p.0),state:plan.as_ref().map_or("preview",|p|p.1.as_str()),branch_id:bid,head_message_id:doc.base.head,inbox_ids:&doc.base.inbox,model_id:doc.settings.model_id,protocol:doc.settings.protocol,renderer_version:VERSION,preview_fingerprint:&doc.fingerprint,expires_at:expires,est_input_tokens:doc.wire.est_tokens(),wire_bytes:doc.wire.wire_bytes,segments:&doc.wire.segments,media:&doc.wire.media,dependencies:&doc.dependencies,system_sources:&doc.settings.system_sources,local_prefix:json!({"plan_id":doc.base.previous,"proven_bytes":doc.local_prefix_bytes}),protocol_breakpoints:breakpoints,upstream_receipt:receipt};
        serde_json::to_vec(&v).map_err(invalid_json)
    }).await?;
    Ok(Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(Bytes::from_owner(XrayBody {
            bytes,
            _permit: slot,
        })))
        .unwrap())
}
