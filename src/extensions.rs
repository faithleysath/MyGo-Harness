pub mod builtin;
pub mod drafts;
pub mod fullstack;
pub mod registry;
pub mod runtime;
pub mod service;
pub mod storage;

use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{
    Router,
    extract::{Path as AxumPath, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use zeroize::Zeroizing;

use crate::{Query, Json, 
    App, Error, Result,
    cluster::gov::GovAction,
    id::SessionId,
    store::{Db, session},
};

use registry::{
    ExtensionManifest, ExtensionSummary, LoadedExtension, decode_file_map, encode_file_value,
    list_extensions, load_extension, resolve_optional_session_extensions,
    resolve_session_extensions, scope_sync_rev, upsert_extension, validate_ext_id,
};
use runtime::{DEFAULT_HOOK_TIMEOUT, ExtRunner, SANDBOX_HEADER};
use service::{ServiceManager, StartServiceSpec};
use storage::{PrivateDbManager, ScratchStore};

#[derive(Clone, Debug, Default)]
pub struct BeforeSettleOutcome {
    pub continue_run: bool,
    pub handoff_node: Option<String>,
}

pub struct ExtensionManager {
    pub scratch: Arc<ScratchStore>,
    pub private_db: Arc<PrivateDbManager>,
    pub services: Arc<ServiceManager>,
    pub runner: Arc<ExtRunner>,
    cron_last_run: Mutex<HashMap<(String, String), Instant>>,
}

impl ExtensionManager {
    pub fn new(data_dir: &Path) -> Self {
        Self {
            scratch: Arc::new(ScratchStore::default()),
            private_db: Arc::new(PrivateDbManager::new(data_dir)),
            services: Arc::new(ServiceManager::default()),
            runner: Arc::new(ExtRunner::default()),
            cron_last_run: Mutex::default(),
        }
    }

    pub async fn init(&self, db: &Db) -> Result<()> {
        db.write(
            |tx| registry::ensure_builtins_seeded(tx),
            |_, ()| Ok(()),
        )
        .await
    }

    pub fn shutdown(&self) {
        self.services.shutdown_all();
    }

    /// Starts the lightweight background cron & managed-service reconciliation loop
    /// honoring `pin_node_id`, deletions, revocations, and tamper fail-closed rules.
    pub fn start_cron_loop(&self, app: App) {
        let cancel = app.stopping.clone();
        app.workers.clone().spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut ticks: u64 = 0;
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        app.extensions.reconcile_services(&app).await;
                        if ticks.is_multiple_of(10) {
                            app.extensions.tick_crons(&app).await;
                        }
                        ticks = ticks.wrapping_add(1);
                    }
                }
            }
        });
    }

    /// Stops any locally running managed child process whose extension was deleted,
    /// disabled, revoked/tampered (including via remote cluster sync), or re-pinned away.
    async fn reconcile_services(&self, app: &App) {
        let active_exts = self.services.active_ext_ids();
        if active_exts.is_empty() {
            return;
        }
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let local_node_id = app.cluster.net.local_node_id().to_owned();
        let Ok(to_stop) = app
            .db
            .call(move |s| {
                let mut stop = Vec::new();
                for eid in active_exts {
                    let keep = match load_extension(&s.conn, &eid, &ceiling)? {
                        Some(ext) => {
                            ext.enabled_default
                                && ext.has_perm("proc.service")
                                && (ext.pin_node_id.is_empty()
                                    || ext.pin_node_id == local_node_id)
                        }
                        None => false,
                    };
                    if !keep {
                        stop.push(eid);
                    }
                }
                Ok(stop)
            })
            .await
        else {
            return;
        };
        for eid in to_stop {
            tracing::info!(ext_id = %eid, "stopping managed services after extension deletion, revocation, or repin");
            self.services.stop_ext(&eid);
            self.runner.reset_ext(&eid);
        }
    }

    async fn tick_crons(&self, app: &App) {
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let local_node_id = app.cluster.net.local_node_id().to_owned();
        let Ok(exts) = app
            .db
            .call(move |s| list_extensions(&s.conn, &ceiling))
            .await
        else {
            return;
        };
        let now = Instant::now();
        for ext in exts {
            if !ext.enabled_default || !ext.has_perm("cron.schedule") || ext.manifest.crons.is_empty()
            {
                continue;
            }
            // Cluster-scoped cron only runs on its pinned node (if pinned); unpinned cluster
            // crons do not auto-run everywhere to avoid multi-node duplicate side effects.
            if ext.scope == "cluster" && ext.pin_node_id != local_node_id {
                continue;
            }
            if !ext.pin_node_id.is_empty() && ext.pin_node_id != local_node_id {
                continue;
            }
            for cron in &ext.manifest.crons {
                let interval = Duration::from_secs(cron.interval_secs.max(10));
                let key = (ext.id.clone(), cron.name.clone());
                let due = {
                    let mut map = self.cron_last_run.lock().unwrap();
                    match map.get(&key) {
                        Some(&last) if now.duration_since(last) < interval => false,
                        _ => {
                            map.insert(key, now);
                            true
                        }
                    }
                };
                if !due {
                    continue;
                }
                let app_c = app.clone();
                let ext_c = ext.clone();
                let cname = cron.name.clone();
                tokio::spawn(async move {
                    let arg = json!({
                        "cron": cname,
                        "timestamp_ms": crate::utc::now_ms(),
                        "node_id": app_c.cluster.net.local_node_id(),
                    });
                    let _ = app_c
                        .extensions
                        .runner
                        .call_hook(&app_c, &ext_c, "on_cron", arg, None, DEFAULT_HOOK_TIMEOUT)
                        .await;
                });
            }
        }
    }

    // ─── L1: codemode node.ext bridge ──────────────────────────────────────────

    pub async fn codemode_list(&self, app: &App, sid: Option<SessionId>) -> Result<Value> {
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let exts = app
            .db
            .call(move |s| resolve_optional_session_extensions(&s.conn, sid, &ceiling))
            .await?;
        let mut out = Vec::new();
        for ext in exts {
            if !ext.has_perm("codemode.module") || ext.manifest.entry.tools.is_none() {
                continue;
            }
            let methods = self
                .runner
                .list_exported_methods(app, &ext)
                .await
                .unwrap_or_default();
            out.push(json!({
                "id": ext.id,
                "name": if ext.manifest.name.is_empty() { &ext.id } else { &ext.manifest.name },
                "version": ext.manifest.version,
                "description": ext.manifest.description,
                "methods": methods,
            }));
        }
        Ok(Value::Array(out))
    }

    pub async fn codemode_describe(
        &self,
        app: &App,
        sid: Option<SessionId>,
        ext_id: &str,
    ) -> Result<Value> {
        let ext = self.find_session_ext(app, sid, ext_id).await?;
        let methods = self
            .runner
            .list_exported_methods(app, &ext)
            .await
            .unwrap_or_default();
        Ok(json!({
            "id": ext.id,
            "name": ext.manifest.name,
            "version": ext.manifest.version,
            "description": ext.manifest.description,
            "permissions": ext.effective_perms.iter().cloned().collect::<Vec<_>>(),
            "methods": methods,
            "config_schema": ext.manifest.config_schema,
            "static_system_prompt": ext.manifest.static_system_prompt,
        }))
    }

    pub async fn codemode_call(
        &self,
        app: &App,
        sid: Option<SessionId>,
        ext_id: &str,
        method: &str,
        args: Vec<Value>,
    ) -> Result<Value> {
        let ext = self.find_session_ext(app, sid, ext_id).await?;
        self.runner.call_tool(app, &ext, method, args, sid).await
    }

    async fn find_session_ext(
        &self,
        app: &App,
        sid: Option<SessionId>,
        ext_id: &str,
    ) -> Result<LoadedExtension> {
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let exts = app
            .db
            .call(move |s| resolve_optional_session_extensions(&s.conn, sid, &ceiling))
            .await?;
        let alt = ext_id.replace('_', "-");
        exts.into_iter()
            .find(|e| e.id == ext_id || e.id == alt)
            .ok_or_else(|| {
                Error(
                    StatusCode::NOT_FOUND,
                    format!("extension '{ext_id}' is not enabled or trusted on this node"),
                )
            })
    }

    // ─── L2: Lifecycle Hooks ───────────────────────────────────────────────────

    async fn run_session_hooks(
        &self,
        app: &App,
        sid: SessionId,
        perm: &str,
        hook: &str,
        extra: Option<(&str, Value)>,
    ) -> Result<Vec<Value>> {
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let (exts, mut hook_ctx) = app
            .db
            .call(move |s| {
                let exts = resolve_session_extensions(&s.conn, sid, &ceiling)?;
                let ctx = build_step_hook_context(&s.conn, sid)?;
                Ok((exts, ctx))
            })
            .await?;
        if let Some((k, v)) = extra {
            hook_ctx[k] = v;
        }
        let mut results = Vec::new();
        for ext in exts {
            if !ext.has_perm(perm) || ext.manifest.entry.hooks.is_none() {
                continue;
            }
            if let Some(res) = self
                .runner
                .call_hook(app, &ext, hook, hook_ctx.clone(), Some(sid), DEFAULT_HOOK_TIMEOUT)
                .await
            {
                results.push(res);
            }
        }
        Ok(results)
    }

    pub async fn run_before_step(&self, app: &App, sid: SessionId) -> Result<()> {
        self.run_session_hooks(app, sid, "hooks.lifecycle", "before_step", None)
            .await?;
        Ok(())
    }

    pub async fn run_transform_context(
        &self,
        app: &App,
        sid: SessionId,
        model_key: &str,
    ) -> Result<Option<Vec<Value>>> {
        let results = self
            .run_session_hooks(
                app,
                sid,
                "hooks.context",
                "transform_context",
                Some(("model", json!(model_key))),
            )
            .await?;
        let mut tail_blocks: Vec<Value> = Vec::new();
        for res in results {
            if let Some(arr) = res.get("ephemeral_tail").and_then(Value::as_array) {
                for blk in arr {
                    if blk.is_object() {
                        tail_blocks.push(blk.clone());
                    } else if let Some(s) = blk.as_str()
                        && !s.trim().is_empty()
                    {
                        tail_blocks.push(json!({ "type": "text", "text": s.trim() }));
                    }
                }
            } else if let Some(s) = res.get("ephemeral_tail").and_then(Value::as_str)
                && !s.trim().is_empty()
            {
                tail_blocks.push(json!({ "type": "text", "text": s.trim() }));
            }
        }
        Ok((!tail_blocks.is_empty()).then_some(tail_blocks))
    }

    pub async fn run_on_context_overflow(
        &self,
        app: &App,
        sid: SessionId,
        error_message: &str,
    ) -> Result<bool> {
        let results = self
            .run_session_hooks(
                app,
                sid,
                "hooks.lifecycle",
                "on_context_overflow",
                Some(("error", json!(error_message))),
            )
            .await?;
        Ok(results
            .iter()
            .any(|res| res.get("retry").and_then(Value::as_bool) == Some(true)))
    }

    pub async fn run_before_settle(&self, app: &App, sid: SessionId) -> Result<BeforeSettleOutcome> {
        let results = self
            .run_session_hooks(app, sid, "hooks.lifecycle", "before_settle", None)
            .await?;
        let mut outcome = BeforeSettleOutcome::default();
        for res in results {
            if res.get("continue_run").and_then(Value::as_bool) == Some(true) {
                outcome.continue_run = true;
            }
            if let Some(node) = res.get("handoff_node").and_then(Value::as_str)
                && !node.trim().is_empty()
            {
                outcome.handoff_node = Some(node.trim().to_owned());
            }
        }
        Ok(outcome)
    }

    pub fn spawn_after_turn(&self, app: App, sid: SessionId, summary: Value) {
        app.workers.clone().spawn(async move {
            let _ = app
                .extensions
                .run_session_hooks(
                    &app,
                    sid,
                    "hooks.lifecycle",
                    "after_turn",
                    Some(("turn", summary)),
                )
                .await;
        });
    }

    pub async fn dispatch_event(
        &self,
        app: &App,
        ext_id: &str,
        event: Value,
    ) -> Result<Value> {
        let ext = load_trusted_ext(app, ext_id, "hooks.lifecycle").await?;
        let Some(hooks_entry) = ext.manifest.entry.hooks.as_deref() else {
            return Err(Error::bad(format!("extension {ext_id} has no hooks entry")));
        };
        let sid_opt = event
            .get("session_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<SessionId>().ok());
        self.runner
            .invoke_raw(
                app,
                &ext,
                hooks_entry,
                "on_event",
                vec![event],
                sid_opt,
                DEFAULT_HOOK_TIMEOUT,
                0,
            )
            .await
    }
}

pub(super) async fn load_ext_or_404(app: &App, ext_id: &str) -> Result<LoadedExtension> {
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let eid = ext_id.to_owned();
    app.db
        .call(move |s| load_extension(&s.conn, &eid, &ceiling))
        .await?
        .ok_or_else(|| Error(StatusCode::NOT_FOUND, "extension not found".into()))
}

pub(super) async fn load_trusted_ext(
    app: &App,
    ext_id: &str,
    perm: &str,
) -> Result<LoadedExtension> {
    let ext = load_ext_or_404(app, ext_id).await?;
    if !ext.is_trusted() {
        return Err(Error::forbidden(format!(
            "extension {ext_id} is not trusted ({:?})",
            ext.trust_status
        )));
    }
    if !ext.has_perm(perm) {
        return Err(Error::forbidden(format!(
            "extension {ext_id} lacks {perm} permission"
        )));
    }
    Ok(ext)
}

fn build_step_hook_context(conn: &rusqlite::Connection, sid: SessionId) -> Result<Value> {
    let sess = session(conn, sid)?;
    let (node_id, node_name): (String, String) = conn.query_row(
        "SELECT node_id, name FROM local_node WHERE id=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let ctx_window: Option<i64> = conn
        .prepare_cached("SELECT context_window_tokens FROM llm_models WHERE id=?1")?
        .query_row([sess.model_id], |r| r.get(0))
        .optional()?
        .flatten();
    let last_input_tokens: Option<i64> = conn
        .prepare_cached(
            "SELECT coalesce(input_uncached_tokens,0)+coalesce(cache_read_tokens,0)+coalesce(cache_write_tokens,0)
             FROM llm_calls WHERE session_id=?1 AND status='succeeded' ORDER BY id DESC LIMIT 1",
        )?
        .query_row([sid], |r| r.get(0))
        .optional()?;
    let active_chars: i64 = conn
        .prepare_cached(
            "SELECT coalesce(sum(
                CASE ac.kind
                  WHEN 'message_item' THEN coalesce(length(i.payload), 0)
                  ELSE coalesce(length(cn.payload), 0)
                END
             ), 0)
             FROM active_context ac
             LEFT JOIN items i ON i.id = ac.item_id AND i.session_id = ac.session_id
             LEFT JOIN context_nodes cn ON cn.id = ac.node_id AND cn.session_id = ac.session_id
             WHERE ac.session_id = ?1",
        )?
        .query_row([sid], |r| r.get(0))?;
    let active_count: i64 = conn
        .prepare_cached("SELECT count(*) FROM active_context WHERE session_id=?1")?
        .query_row([sid], |r| r.get(0))?;

    Ok(json!({
        "session": {
            "id": sess.id,
            "title": sess.title,
            "status": sess.status,
            "model_id": sess.model_id,
            "active_head": sess.active_head,
        },
        "active_head": sess.active_head,
        "execution_node": {
            "node_id": node_id,
            "name": node_name,
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
        },
        "context_pressure": {
            "last_input_tokens": last_input_tokens,
            "estimated_tokens": (active_chars + 3) / 4,
            "active_entries": active_count,
            "context_window_tokens": ctx_window,
        },
    }))
}

/// Checks if an HTTP request originated from inside `codemode` or extension `mygo.request`
/// (`X-Mygo-From-Sandbox: 1`) and rejects privilege escalation with `403 Forbidden`.
pub fn reject_if_sandbox(headers: &HeaderMap) -> Result<()> {
    if headers.contains_key(SANDBOX_HEADER) {
        return Err(Error::forbidden(
            "extension trust approval/revocation cannot be called from inside codemode or an extension sandbox",
        ));
    }
    Ok(())
}

// ─── HTTP Routes ───────────────────────────────────────────────────────────────

pub fn routes() -> Router<App> {
    Router::new()
        .route("/extensions", get(http_list).post(http_install))
        .route(
            "/extensions/{id}",
            get(http_get).patch(http_patch).delete(http_delete),
        )
        .route("/extensions/{id}/approve", post(http_approve))
        .route("/extensions/{id}/revoke", post(http_revoke))
        .route("/extensions/{id}/pin", post(http_pin))
        .route("/extensions/{id}/reset-builtin", post(http_reset_builtin))
        .route("/extensions/{id}/events", post(http_dispatch_event))
        .route("/extensions/{id}/services", get(http_list_services))
        .route(
            "/extensions/{id}/services/{name}/start",
            post(http_start_service),
        )
        .route(
            "/extensions/{id}/services/{name}/stop",
            post(http_stop_service),
        )
        .merge(drafts::routes())
        .merge(fullstack::routes())
}

async fn http_list(State(app): State<App>) -> Result<Json<Vec<ExtensionSummary>>> {
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let list = app
        .db
        .call(move |s| {
            let exts = list_extensions(&s.conn, &ceiling)?;
            Ok(exts.iter().map(ExtensionSummary::from).collect())
        })
        .await?;
    Ok(Json(list))
}

async fn http_get(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let ext = load_ext_or_404(&app, &id).await?;
    let files_json: serde_json::Map<String, Value> = ext
        .files
        .iter()
        .map(|(p, bytes)| (p.clone(), encode_file_value(bytes)))
        .collect();
    let summary = ExtensionSummary::from(&ext);
    let mut val = serde_json::to_value(summary)
        .map_err(|e| Error::internal(format!("serialize extension summary failed: {e}")))?;
    val["manifest"] = serde_json::to_value(&ext.manifest).unwrap_or(Value::Null);
    val["file_contents"] = Value::Object(files_json);
    Ok(Json(val))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InstallExtReq {
    manifest: Value,
    #[serde(default)]
    files: BTreeMap<String, Value>,
    #[serde(default = "default_local_scope")]
    scope: String,
    #[serde(default)]
    enabled_default: Option<bool>,
    #[serde(default)]
    pin_node_id: Option<String>,
    #[serde(default)]
    config: Option<Value>,
}

fn default_local_scope() -> String {
    "local".into()
}

async fn http_install(
    State(app): State<App>,
    Json(req): Json<InstallExtReq>,
) -> Result<(StatusCode, Json<ExtensionSummary>)> {
    let manifest_json = serde_json::to_string(&req.manifest)
        .map_err(|e| Error::bad(format!("invalid manifest JSON: {e}")))?;
    let manifest: ExtensionManifest = serde_json::from_str(&manifest_json)
        .map_err(|e| Error::bad(format!("invalid manifest schema: {e}")))?;
    let files = decode_file_map(&req.files)?;
    let cfg_json = req
        .config
        .map(|v| serde_json::to_string(&v))
        .transpose()
        .map_err(|e| Error::bad(format!("invalid config JSON: {e}")))?;
    let ext_id = manifest.id.clone();
    let ceiling = app.cluster.net.local_cap_ceiling().clone();

    app.extensions.runner.reset_ext(&ext_id);
    let summary = app
        .db
        .write(
            move |tx| {
                upsert_extension(
                    tx,
                    &manifest,
                    &manifest_json,
                    &files,
                    &req.scope,
                    req.enabled_default,
                    req.pin_node_id.as_deref(),
                    cfg_json.as_deref(),
                )?;
                let loaded = load_extension(tx, &ext_id, &ceiling)?
                    .ok_or_else(|| Error::internal("installed extension missing"))?;
                Ok(ExtensionSummary::from(&loaded))
            },
            |s, summary| {
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(summary)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchExtReq {
    #[serde(default)]
    enabled_default: Option<bool>,
    #[serde(default)]
    pin_node_id: Option<String>,
    #[serde(default)]
    config: Option<Value>,
}

async fn http_patch(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<PatchExtReq>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    if let Some(ref c) = req.config
        && !c.is_object()
    {
        return Err(Error::bad("config must be a JSON object"));
    }
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let local_node_id = app.cluster.net.local_node_id().to_owned();
    let stop_if_disabled = req.enabled_default == Some(false);
    let stop_if_repinned = req
        .pin_node_id
        .as_deref()
        .is_some_and(|p| !p.is_empty() && p != local_node_id);

    let eid = id.clone();
    let summary = app
        .db
        .write(
            move |tx| {
                let row: Option<(String, i64, String, String)> = tx
                    .prepare_cached(
                        "SELECT scope, enabled_default, pin_node_id, config_json
                         FROM extensions WHERE id=?1 AND deleted=0",
                    )?
                    .query_row([&eid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                    .optional()?;
                let Some((scope, cur_enabled, cur_pin, cur_cfg)) = row else {
                    return Err(Error(StatusCode::NOT_FOUND, "extension not found".into()));
                };
                let next_enabled = req.enabled_default.unwrap_or(cur_enabled != 0);
                let next_pin = req.pin_node_id.unwrap_or(cur_pin);
                let next_cfg = match req.config {
                    Some(v) => serde_json::to_string(&v).unwrap_or(cur_cfg),
                    None => cur_cfg,
                };
                let ts = tx.tick_hlc()?;
                let rev = scope_sync_rev(tx, &scope)?;
                tx.prepare_cached(
                    "UPDATE extensions SET enabled_default=?2, pin_node_id=?3, config_json=?4, hlc_ts=?5, sync_rev=?6
                     WHERE id=?1",
                )?
                .execute(params![
                    eid,
                    i64::from(next_enabled),
                    next_pin,
                    next_cfg,
                    ts,
                    rev
                ])?;
                if scope == "cluster" {
                    tx.stage_catalog();
                }
                let loaded = load_extension(tx, &eid, &ceiling)?
                    .ok_or_else(|| Error::internal("extension vanished"))?;
                Ok(ExtensionSummary::from(&loaded))
            },
            |s, summary| {
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;

    app.extensions.runner.reset_ext(&id);
    if stop_if_disabled || stop_if_repinned {
        app.extensions.services.stop_ext(&id);
    }
    Ok(Json(summary))
}

#[derive(Deserialize, Default)]
struct DeleteExtQuery {
    #[serde(default)]
    purge_db: bool,
}

async fn http_delete(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<DeleteExtQuery>,
) -> Result<StatusCode> {
    validate_ext_id(&id)?;
    let eid = id.clone();
    let eid_ev = id.clone();
    app.db
        .write(
            move |tx| {
                let scope: Option<String> = tx
                    .prepare_cached("SELECT scope FROM extensions WHERE id=?1 AND deleted=0")?
                    .query_row([&eid], |r| r.get(0))
                    .optional()?;
                let Some(scope) = scope else {
                    return Err(Error(StatusCode::NOT_FOUND, "extension not found".into()));
                };
                let ts = tx.tick_hlc()?;
                let rev = scope_sync_rev(tx, &scope)?;
                tx.prepare_cached(
                    "UPDATE extensions SET deleted=1, hlc_ts=?2, sync_rev=?3 WHERE id=?1",
                )?
                .execute(params![eid, ts, rev])?;
                tx.prepare_cached("DELETE FROM local_ext_trust WHERE ext_id=?1")?
                    .execute([&eid])?;
                if scope == "cluster" {
                    tx.stage_catalog();
                }
                Ok(())
            },
            move |s, ()| {
                s.publish_global("extension.deleted", json!({ "id": eid_ev }));
                Ok(())
            },
        )
        .await?;

    app.extensions.services.stop_ext(&id);
    app.extensions.scratch.clear_ext(&id);
    app.extensions.runner.reset_ext(&id);
    if q.purge_db {
        app.extensions.private_db.remove_db(&id);
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApproveExtReq {
    #[serde(default = "default_local_scope")]
    mode: String,
    #[serde(default)]
    content_hash: Option<String>,
    #[serde(default)]
    permissions: Option<Vec<String>>,
    #[serde(default)]
    admin_passphrase: Option<String>,
}

async fn reload_and_publish_trust(
    app: &App,
    id: &str,
    stop_services: bool,
) -> Result<Json<ExtensionSummary>> {
    if stop_services {
        app.extensions.services.stop_ext(id);
    }
    app.extensions.runner.reset_ext(id);
    let updated = ExtensionSummary::from(&load_ext_or_404(app, id).await?);
    app.streams
        .publish_global("extension.updated", json!({ "id": id, "trust": updated.trust_status }));
    Ok(Json(updated))
}

async fn http_approve(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<ApproveExtReq>,
) -> Result<Json<ExtensionSummary>> {
    reject_if_sandbox(&headers)?;
    validate_ext_id(&id)?;
    let loaded = load_ext_or_404(&app, &id).await?;

    if loaded.content_hash != loaded.actual_hash {
        return Err(Error::conflict(
            "extension files do not match declared content_hash; refusing approval",
        ));
    }
    if let Some(ref want_hash) = req.content_hash
        && want_hash != &loaded.actual_hash
    {
        return Err(Error::conflict(
            "content_hash mismatch: extension changed since review",
        ));
    }
    let perms = req.permissions.unwrap_or_else(|| loaded.manifest.permissions.clone());

    match req.mode.as_str() {
        "local" => {
            let hash = loaded.actual_hash.clone();
            let perms_json = serde_json::to_string(&perms)
                .map_err(|e| Error::bad(format!("invalid permissions: {e}")))?;
            let now = crate::utc::now_ms();
            let eid2 = id.clone();
            app.db
                .write(
                    move |tx| {
                        tx.prepare_cached(
                            "INSERT INTO local_ext_trust(ext_id, content_hash, approved_perms_json, approved_at, approved_by)
                             VALUES(?1, ?2, ?3, ?4, 'local_user')
                             ON CONFLICT(ext_id) DO UPDATE SET
                               content_hash=excluded.content_hash,
                               approved_perms_json=excluded.approved_perms_json,
                               approved_at=excluded.approved_at,
                               approved_by='local_user'",
                        )?
                        .execute(params![eid2, hash, perms_json, now])?;
                        Ok(())
                    },
                    |_, ()| Ok(()),
                )
                .await?;
        }
        "cluster" => {
            let pass = req
                .admin_passphrase
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    Error::bad("admin_passphrase is required for cluster-wide extension approval")
                })?;
            let action = GovAction::ExtApprove {
                ext_id: id.clone(),
                content_hash: loaded.actual_hash.clone(),
                permissions: perms,
            };
            app.cluster
                .sign_admin_gov_action(Zeroizing::new(pass), action)
                .await?;
        }
        _ => return Err(Error::bad("mode must be 'local' or 'cluster'")),
    }

    reload_and_publish_trust(&app, &id, false).await
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RevokeExtReq {
    #[serde(default = "default_local_scope")]
    mode: String,
    #[serde(default)]
    content_hash: Option<String>,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    admin_passphrase: Option<String>,
}

async fn http_revoke(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<RevokeExtReq>,
) -> Result<Json<ExtensionSummary>> {
    reject_if_sandbox(&headers)?;
    validate_ext_id(&id)?;

    match req.mode.as_str() {
        "local" => {
            let eid = id.clone();
            app.db
                .write(
                    move |tx| {
                        tx.prepare_cached("DELETE FROM local_ext_trust WHERE ext_id=?1")?
                            .execute([&eid])?;
                        Ok(())
                    },
                    |_, ()| Ok(()),
                )
                .await?;
        }
        "cluster" => {
            let pass = req
                .admin_passphrase
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    Error::bad("admin_passphrase is required for cluster-wide extension revocation")
                })?;
            let action = GovAction::ExtRevoke {
                ext_id: id.clone(),
                content_hash: req.content_hash,
                reason: req.reason,
            };
            app.cluster
                .sign_admin_gov_action(Zeroizing::new(pass), action)
                .await?;
        }
        _ => return Err(Error::bad("mode must be 'local' or 'cluster'")),
    }

    reload_and_publish_trust(&app, &id, true).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PinExtReq {
    pin_node_id: String,
}

async fn http_pin(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<PinExtReq>,
) -> Result<Json<ExtensionSummary>> {
    http_patch(
        State(app),
        AxumPath(id),
        Json(PatchExtReq {
            enabled_default: None,
            pin_node_id: Some(req.pin_node_id),
            config: None,
        }),
    )
    .await
}

async fn http_reset_builtin(
    State(app): State<App>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<ExtensionSummary>> {
    reject_if_sandbox(&headers)?;
    validate_ext_id(&id)?;
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let eid = id.clone();
    let summary = app
        .db
        .write(
            move |tx| {
                registry::reset_builtin(tx, &eid)?;
                let loaded = load_extension(tx, &eid, &ceiling)?
                    .ok_or_else(|| Error::internal("builtin reset failed"))?;
                Ok(ExtensionSummary::from(&loaded))
            },
            |s, summary| {
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;
    app.extensions.runner.reset_ext(&id);
    Ok(Json(summary))
}

async fn http_dispatch_event(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Json(event): Json<Value>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let res = app.extensions.dispatch_event(&app, &id, event).await?;
    Ok(Json(res))
}

async fn http_list_services(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    Ok(Json(
        serde_json::to_value(app.extensions.services.list(Some(&id))).unwrap_or_else(|_| json!([])),
    ))
}

async fn http_start_service(
    State(app): State<App>,
    AxumPath((id, name)): AxumPath<(String, String)>,
    Json(spec): Json<StartServiceSpec>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let ext = load_trusted_ext(&app, &id, "proc.service").await?;
    let res = app
        .extensions
        .services
        .start(&app, id, &ext.pin_node_id, name, spec)
        .await?;
    Ok(Json(res))
}

async fn http_stop_service(
    State(app): State<App>,
    AxumPath((id, name)): AxumPath<(String, String)>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let stopped = app.extensions.services.stop(&id, &name);
    Ok(Json(json!({ "stopped": stopped })))
}
