pub mod builtin;
mod files;
pub mod fullstack;
mod history;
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
    http::StatusCode,
    routing::{get, post},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use zeroize::Zeroizing;

use crate::{
    App, Error, Json, Query, Result, blobs,
    cluster::gov::GovAction,
    id::{BranchId, EntryId},
    media::{LOCAL_PRINCIPAL, MediaPrincipal},
    store::{Db, branch},
    vfs,
};

use registry::{
    ExtensionSummary, LoadedExtension, check_package_scope, encode_file_value, list_extensions,
    load_extension, resolve_branch_extensions, resolve_optional_branch_extensions,
    upsert_extension, validate_ext_id,
};
use runtime::{DEFAULT_HOOK_TIMEOUT, ExtRunner};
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
    cron_running: crate::cluster::WeakMap<(String, String), tokio::sync::Mutex<()>>,
    cron_last_run: Mutex<HashMap<(String, String), Instant>>,
}

impl ExtensionManager {
    pub fn new(data_dir: &Path) -> Self {
        Self {
            scratch: Arc::new(ScratchStore::default()),
            private_db: Arc::new(PrivateDbManager::new(data_dir)),
            services: Arc::new(ServiceManager::default()),
            runner: Arc::new(ExtRunner::default()),
            cron_running: Default::default(),
            cron_last_run: Mutex::default(),
        }
    }

    pub async fn init(&self, db: &Db) -> Result<()> {
        let packages = files::prepare_builtins().await?;
        db.write(
            move |tx| registry::ensure_builtins_seeded(tx, &packages),
            |_, ()| Ok(()),
        )
        .await
    }

    pub fn shutdown(&self) {
        self.services.shutdown_all();
    }

    /// Returns the node handler's result and the exact extension version that produced it.
    #[allow(
        clippy::too_many_arguments,
        reason = "node actions carry a kind, revision, action and arguments"
    )]
    pub async fn run_node_handler(
        &self,
        app: &App,
        ext_id: &str,
        export_name: &str,
        sub_kind: &str,
        node: &(impl serde::Serialize + Sync),
        action: Option<&str>,
        action_args: Value,
    ) -> Result<(Value, String)> {
        let ext = load_trusted_ext(app, ext_id, "nodes.kind").await?;
        if !ext
            .manifest
            .node_kinds
            .iter()
            .any(|kind| kind.kind == sub_kind)
        {
            return Err(Error::bad("unknown extension node kind"));
        }
        let arg = json!({"kind":sub_kind, "node":node, "action":action, "args":action_args});
        let value = self
            .runner
            .call_node_handler(app, &ext, export_name, vec![arg], Duration::from_secs(20))
            .await?;
        Ok((value, ext.actual_hash))
    }

    /// Starts the lightweight background cron & managed-service reconciliation loop
    /// honoring `pin_node_id`, deletions, revocations, and tamper fail-closed rules.
    pub fn start_cron_loop(&self, app: App) {
        let cancel = app.stopping.clone();
        let scheduler = Arc::new(crate::delegation::DelegationContext::direct(&app));
        app.workers
            .clone()
            .spawn(crate::delegation::scope(scheduler, async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let mut ticks: u64 = 0;
                loop {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        _ = ticker.tick() => {
                            app.extensions.services.reconcile(&app).await;
                            if ticks.is_multiple_of(10) {
                                app.extensions.tick_crons(&app).await;
                            }
                            ticks = ticks.wrapping_add(1);
                        }
                    }
                }
            }));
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
        let mut active = std::collections::HashSet::new();
        for ext in exts {
            if !ext.enabled || !ext.has_perm("cron.schedule") || ext.manifest.crons.is_empty() {
                continue;
            }
            if ext.scope == "cluster" && ext.pin_node_id != local_node_id {
                continue;
            }
            if !ext.pin_node_id.is_empty() && ext.pin_node_id != local_node_id {
                continue;
            }
            for cron in &ext.manifest.crons {
                let interval = Duration::from_secs(cron.interval_secs.max(10));
                let key = (ext.id.clone(), cron.name.clone());
                active.insert(key.clone());
                let due = {
                    let mut map = self.cron_last_run.lock().unwrap();
                    match map.get(&key) {
                        Some(&last) if now.duration_since(last) < interval => false,
                        _ => {
                            map.insert(key.clone(), now);
                            true
                        }
                    }
                };
                if !due {
                    continue;
                }
                let Ok(guard) = self
                    .cron_running
                    .get_or_insert_with(&key, Default::default)
                    .try_lock_owned()
                else {
                    continue;
                };
                let app_c = app.clone();
                let ext_c = ext.clone();
                let cname = cron.name.clone();
                app.workers.spawn(crate::delegation::inherit(async move {
                    let _guard = guard;
                    let arg = json!({
                        "cron": cname,
                        "timestamp_ms": crate::utc::now_ms(),
                        "node_id": app_c.cluster.net.local_node_id(),
                    });
                    tokio::select! {
                        _ = app_c.stopping.cancelled() => {},
                        _ = app_c.extensions.runner.call_hook(&app_c, &ext_c, "on_cron", arg, None, DEFAULT_HOOK_TIMEOUT) => {}
                    }
                }));
            }
        }
        self.cron_last_run
            .lock()
            .unwrap()
            .retain(|key, _| active.contains(key));
    }

    fn clear_crons(&self, id: &str) {
        self.cron_last_run
            .lock()
            .unwrap()
            .retain(|(ext, _), _| ext != id);
    }

    // ─── L1: codemode node.ext bridge ──────────────────────────────────────────

    pub async fn codemode_list(&self, app: &App, bid: Option<BranchId>) -> Result<Value> {
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let exts = app
            .db
            .call(move |s| resolve_optional_branch_extensions(&s.conn, bid, &ceiling))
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
        bid: Option<BranchId>,
        ext_id: &str,
    ) -> Result<Value> {
        let ext = self.find_branch_ext(app, bid, ext_id).await?;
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
        bid: Option<BranchId>,
        ext_id: &str,
        method: &str,
        args: Vec<Value>,
    ) -> Result<Value> {
        let ext = self.find_branch_ext(app, bid, ext_id).await?;
        self.runner.call_tool(app, &ext, method, args, bid).await
    }

    async fn find_branch_ext(
        &self,
        app: &App,
        bid: Option<BranchId>,
        ext_id: &str,
    ) -> Result<LoadedExtension> {
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let exts = app
            .db
            .call(move |s| resolve_optional_branch_extensions(&s.conn, bid, &ceiling))
            .await?;
        let alt = ext_id.replace('_', "-");
        exts.into_iter()
            .find(|e| e.id == ext_id || e.id == alt)
            .ok_or_else(|| {
                Error::new(
                    StatusCode::NOT_FOUND,
                    format!("extension '{ext_id}' is not enabled on this node"),
                )
            })
    }

    // ─── L2: Lifecycle Hooks ───────────────────────────────────────────────────

    async fn run_branch_hooks(
        &self,
        app: &App,
        bid: BranchId,
        perm: &'static str,
        hook: &str,
        extra: Option<(&str, Value)>,
    ) -> Result<Vec<Value>> {
        let ceiling = app.cluster.net.local_cap_ceiling().clone();
        let (exts, mut hook_ctx) = app
            .db
            .call(move |s| {
                let mut exts = resolve_branch_extensions(&s.conn, bid, &ceiling)?;
                exts.retain(|ext| ext.has_perm(perm) && ext.manifest.entry.hooks.is_some());
                let ctx = if exts.is_empty() {
                    Value::Null
                } else {
                    build_step_hook_context(&s.conn, bid, s.has_octet_length)?
                };
                Ok((exts, ctx))
            })
            .await?;
        if let Some((k, v)) = extra {
            hook_ctx[k] = v;
        }
        let mut results = Vec::new();
        for ext in exts {
            if let Some(res) = self
                .runner
                .call_hook(
                    app,
                    &ext,
                    hook,
                    hook_ctx.clone(),
                    Some(bid),
                    DEFAULT_HOOK_TIMEOUT,
                )
                .await
            {
                results.push(res);
            }
        }
        Ok(results)
    }

    pub async fn run_before_step(&self, app: &App, bid: BranchId) -> Result<()> {
        self.run_branch_hooks(app, bid, "hooks.lifecycle", "before_step", None)
            .await?;
        Ok(())
    }

    pub async fn run_transform_context(
        &self,
        app: &App,
        bid: BranchId,
        model_key: &str,
    ) -> Result<Option<Vec<Value>>> {
        let results = self
            .run_branch_hooks(
                app,
                bid,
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
        bid: BranchId,
        error_message: &str,
    ) -> Result<bool> {
        let results = self
            .run_branch_hooks(
                app,
                bid,
                "hooks.lifecycle",
                "on_context_overflow",
                Some(("error", json!(error_message))),
            )
            .await?;
        Ok(results
            .iter()
            .any(|res| res.get("retry").and_then(Value::as_bool) == Some(true)))
    }

    pub async fn run_before_settle(&self, app: &App, bid: BranchId) -> Result<BeforeSettleOutcome> {
        let results = self
            .run_branch_hooks(app, bid, "hooks.lifecycle", "before_settle", None)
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

    pub fn spawn_after_turn(&self, app: App, bid: BranchId, summary: Value) {
        app.workers
            .clone()
            .spawn(crate::delegation::inherit(async move {
                let _ = app
                    .extensions
                    .run_branch_hooks(
                        &app,
                        bid,
                        "hooks.lifecycle",
                        "after_turn",
                        Some(("turn", summary)),
                    )
                    .await;
            }));
    }

    pub async fn dispatch_event(&self, app: &App, ext_id: &str, event: Value) -> Result<Value> {
        let ext = load_trusted_ext(app, ext_id, "hooks.lifecycle").await?;
        let Some(hooks_entry) = ext.manifest.entry.hooks.as_deref() else {
            return Err(Error::bad(format!("extension {ext_id} has no hooks entry")));
        };
        let bid_opt = event
            .get("branch_id")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<BranchId>().ok());
        self.runner
            .invoke_raw(
                app,
                &ext,
                hooks_entry,
                "on_event",
                vec![event],
                bid_opt,
                DEFAULT_HOOK_TIMEOUT,
                0,
            )
            .await
    }
}

async fn load_ext_or_404(app: &App, id: &str) -> Result<LoadedExtension> {
    load_ext_for_reader(app, id, LOCAL_PRINCIPAL).await
}

pub(super) async fn load_ext_for_reader(
    app: &App,
    ext_id: &str,
    principal: &str,
) -> Result<LoadedExtension> {
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let id = ext_id.to_owned();
    let principal = principal.to_owned();
    app.db
        .call(move |s| {
            if principal.starts_with("peer:")
                || crate::delegation::current().is_ok_and(|ctx| ctx.is_remote())
            {
                crate::blobs::require_catalog_read(&s.conn, &principal)?;
                let scope: String = s
                    .conn
                    .prepare_cached("SELECT scope FROM extensions WHERE id=?1 AND deleted=0")?
                    .query_row([&id], |r| r.get(0))
                    .optional()?
                    .ok_or_else(|| Error::not_found("extension not found"))?;
                if scope != "cluster" {
                    return Err(Error::forbidden("extension files are local to this node"));
                }
            }
            load_extension(&s.conn, &id, &ceiling)?
                .ok_or_else(|| Error::not_found("extension not found"))
        })
        .await
}

async fn load_trusted_ext(app: &App, ext_id: &str, perm: &str) -> Result<LoadedExtension> {
    trusted_ext(load_ext_or_404(app, ext_id).await?, perm)
}

fn trusted_ext(ext: LoadedExtension, perm: &str) -> Result<LoadedExtension> {
    if !ext.enabled || !ext.is_trusted() {
        return Err(Error::forbidden(format!(
            "extension {} is disabled or not trusted ({:?})",
            ext.id, ext.trust_status
        )));
    }
    if !ext.has_perm(perm) {
        return Err(Error::forbidden(format!(
            "extension {} lacks {perm} permission",
            ext.id
        )));
    }
    Ok(ext)
}

fn build_step_hook_context(
    conn: &rusqlite::Connection,
    bid: BranchId,
    has_octet_length: bool,
) -> Result<Value> {
    let br = branch(conn, bid)?;
    let (node_id, node_name): (String, String) =
        conn.query_row("SELECT node_id, name FROM local_node WHERE id=1", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    let ctx_window: Option<i64> = conn
        .prepare_cached("SELECT context_window_tokens FROM llm_models WHERE id=?1")?
        .query_row([br.model_id], |r| r.get(0))
        .optional()?
        .flatten();
    let (last_input_tokens, baseline_head, baseline_tokens): (Option<i64>, Option<crate::id::MessageId>, i64) = conn
        .prepare_cached(
            "SELECT coalesce(r.input_uncached_tokens,0)+coalesce(r.cache_read_tokens,0)+coalesce(r.cache_write_tokens,0),
                    p.head_message_id, p.est_input_tokens
             FROM runs r JOIN input_plans p ON p.id=r.plan_id WHERE r.branch_id=?1 AND r.outcome='ok'
             ORDER BY r.started_at DESC, r.id DESC LIMIT 1",
        )?
        .query_row([bid], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?.unwrap_or_default();
    let active_count: i64 = conn
        .prepare_cached("SELECT coalesce(max(position),0) FROM branch_context WHERE branch_id=?1")?
        .query_row([bid], |r| r.get(0))?;
    let baseline: Option<i64> = conn
        .prepare_cached("SELECT position FROM branch_context WHERE branch_id=?1 AND message_id=?2")?
        .query_row(params![bid, baseline_head], |r| r.get(0))
        .optional()?;
    let (sample, sql) = if has_octet_length {
        (128, "SELECT coalesce(sum(octet_length(m.payload_json)),0) FROM branch_context bc
            JOIN messages m ON m.id=bc.message_id WHERE bc.branch_id=?1 AND bc.position>?2 AND m.send_to_llm=1")
    } else {
        (2, "SELECT coalesce(sum(length(CAST(m.payload_json AS BLOB))),0) FROM branch_context bc
            JOIN messages m ON m.id=bc.message_id WHERE bc.branch_id=?1 AND bc.position>?2 AND m.send_to_llm=1")
    };
    let from = baseline
        .unwrap_or(0)
        .max(active_count.saturating_sub(sample));
    let new_bytes: i64 = conn
        .prepare_cached(sql)?
        .query_row(params![bid, from], |r| r.get(0))?;
    let estimated_tokens = baseline.map(|_| baseline_tokens).unwrap_or(0) + (new_bytes + 3) / 4;
    Ok(json!({
        "branch": {
            "id": br.id,
            "title": br.title,
            "status": br.status,
            "model_id": br.model_id,
            "heads": br.heads,
            "head_message_id": br.head_message_id,
        },
        "head_message_id": br.head_message_id,
        "execution_node": {
            "node_id": node_id,
            "name": node_name,
            "os": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
        },
        "context_pressure": {
            "last_input_tokens": last_input_tokens,
            "estimated_tokens": estimated_tokens,
            "partial_estimate": from > baseline.unwrap_or(0),
            "active_entries": active_count,
            "context_window_tokens": ctx_window,
        },
    }))
}

// ─── HTTP Routes ───────────────────────────────────────────────────────────────

pub fn routes() -> Router<App> {
    // The action name is also a valid extension ID for GET, PATCH and DELETE.
    let publish_id = || AxumPath("publish-from-vfs".to_owned());
    Router::new()
        .route("/extensions", get(http_list).post(http_install))
        .route(
            "/extensions/publish-from-vfs",
            post(http_publish_from_vfs)
                .get(move |app, reader| http_get(app, reader, publish_id()))
                .patch(move |app, body| http_patch(app, publish_id(), body))
                .delete(move |app, query| http_delete(app, publish_id(), query)),
        )
        .route(
            "/extensions/{id}",
            get(http_get).patch(http_patch).delete(http_delete),
        )
        .route(
            "/extensions/{id}/files",
            get(http_get_files).put(http_put_files),
        )
        .route("/extensions/{id}/enable", post(http_enable))
        .route("/extensions/{id}/disable", post(http_disable))
        .route("/extensions/{id}/pin", post(http_pin))
        .route("/extensions/{id}/reset", post(http_reset_builtin))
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
        .merge(fullstack::routes())
}

async fn http_list(
    State(app): State<App>,
    principal: MediaPrincipal,
) -> Result<Json<Vec<ExtensionSummary>>> {
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let list = app
        .db
        .call(move |s| {
            crate::blobs::require_catalog_read(&s.conn, &principal.0)?;
            let exts =
                registry::list_packages(&s.conn, &ceiling, principal.0.starts_with("peer:"))?;
            Ok(exts.iter().map(ExtensionSummary::from).collect())
        })
        .await?;
    Ok(Json(list))
}

async fn http_get(
    State(app): State<App>,
    principal: MediaPrincipal,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let ext = load_ext_for_reader(&app, &id, &principal.0).await?;
    let files_json = encoded_files(&app, &ext, &principal.0).await?;
    let summary = ExtensionSummary::from(&ext);
    let mut val = serde_json::to_value(summary)
        .map_err(|e| Error::internal(format!("serialize extension summary failed: {e}")))?;
    val["manifest"] = serde_json::to_value(&ext.manifest).unwrap_or(Value::Null);
    val["file_contents"] = Value::Object(files_json);
    Ok(Json(val))
}

async fn encoded_files(
    app: &App,
    ext: &LoadedExtension,
    principal: &str,
) -> Result<serde_json::Map<String, Value>> {
    let files = ext.read_files(app, principal).await?;
    tokio::task::spawn_blocking(move || {
        files
            .into_iter()
            .map(|(path, bytes)| (path, encode_file_value(&bytes)))
            .collect()
    })
    .await
    .map_err(|e| Error::internal(format!("extension file encoding failed: {e}")))
}

async fn http_get_files(
    State(app): State<App>,
    principal: MediaPrincipal,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let ext = load_ext_for_reader(&app, &id, &principal.0).await?;
    let files_json = encoded_files(&app, &ext, &principal.0).await?;
    Ok(Json(json!({
        "ext_id": ext.id,
        "scope": ext.scope,
        "content_hash": ext.content_hash,
        "enabled": ext.enabled && ext.is_trusted(),
        "auto_attach": ext.auto_attach,
        "is_builtin": ext.is_builtin,
        "has_builtin": builtin::find_builtin(&ext.id).is_some(),
        "manifest": ext.manifest,
        "manifest_json": ext.manifest_json,
        "files": Value::Object(files_json),
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PutFilesReq {
    #[serde(default)]
    manifest: Option<Value>,
    files: BTreeMap<String, Value>,
}

async fn http_put_files(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<PutFilesReq>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    let existing = load_ext_or_404(&app, &id).await?;
    let manifest_json = match req.manifest {
        Some(value) => serde_json::to_string_pretty(&value)
            .map_err(|e| Error::bad(format!("invalid manifest: {e}")))?,
        None => existing.manifest_json.clone(),
    };
    let package = files::Package::from_request(manifest_json, req.files).await?;
    if package.manifest.id != id {
        return Err(Error::bad("manifest.id must match route extension id"));
    }
    let scope = existing.scope.clone();
    let cur_pin = existing.pin_node_id.clone();
    let next_enabled = existing.enabled && package.hash == existing.actual_hash;
    let next_auto_attach = existing.auto_attach;
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let eid = id.clone();

    let summary = app
        .db
        .write(
            move |tx| {
                if !tx
                    .prepare_cached(
                        "SELECT 1 FROM extensions WHERE id=?1 AND deleted=0 AND hlc_ts=?2",
                    )?
                    .exists(params![eid, existing.hlc_ts])?
                {
                    return Err(Error::conflict("extension changed while preparing files"));
                }
                upsert_extension(
                    tx,
                    &package,
                    &scope,
                    Some(next_enabled),
                    Some(next_auto_attach),
                    Some(&cur_pin),
                    None,
                )?;
                if package.hash != existing.actual_hash {
                    tx.execute("DELETE FROM local_ext_trust WHERE ext_id=?1", [&eid])?;
                }
                let loaded = load_extension(tx, &eid, &ceiling)?
                    .ok_or_else(|| Error::internal("extension vanished after file update"))?;
                Ok(ExtensionSummary::from(&loaded))
            },
            |s, summary| {
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;
    app.extensions.runner.reset_ext(&id);
    if !next_enabled {
        app.extensions.services.stop_ext(&id);
    }
    Ok(Json(summary))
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
    enabled: Option<bool>,
    #[serde(default)]
    auto_attach: Option<bool>,
    #[serde(default)]
    pin_node_id: Option<String>,
    #[serde(default)]
    config: Option<Value>,
}

fn default_local_scope() -> String {
    "local".into()
}

fn canonical_manifest(value: &Value) -> Result<String> {
    serde_json::to_string_pretty(value).map_err(|_| Error::bad("invalid extension manifest JSON"))
}

async fn http_install(
    State(app): State<App>,
    Json(req): Json<InstallExtReq>,
) -> Result<(StatusCode, Json<ExtensionSummary>)> {
    let package =
        files::Package::from_request(canonical_manifest(&req.manifest)?, req.files).await?;
    let settings = ExtensionSettings {
        enabled: req.enabled,
        auto_attach: req.auto_attach,
        pin_node_id: req.pin_node_id,
        config: req.config,
    };
    install_package(app, req.scope, settings, move |_| Ok(package)).await
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum PublishFromVfsReq {
    ById { entry_id: EntryId, scope: String },
    ByPath { path: String, scope: String },
}

async fn http_publish_from_vfs(
    State(app): State<App>,
    principal: MediaPrincipal,
    Json(req): Json<PublishFromVfsReq>,
) -> Result<(StatusCode, Json<ExtensionSummary>)> {
    let scope = match &req {
        PublishFromVfsReq::ById { scope, .. } | PublishFromVfsReq::ByPath { scope, .. } => scope,
    };
    install_package(
        app,
        scope.clone(),
        ExtensionSettings::default(),
        move |conn| freeze_vfs_package(conn, &principal.0, req),
    )
    .await
}

// A projected conflict alias can be a perfectly legal literal filename elsewhere. Look up
// the original name under its actual parent and require exactly one live owner.
fn physical_child(conn: &Connection, parent: Option<EntryId>, name: &str) -> Result<EntryId> {
    let mut stmt = conn.prepare_cached(
        "SELECT id FROM entries WHERE parent_id IS ?1 AND name=?2 AND deleted=0 LIMIT 2",
    )?;
    let mut rows = stmt.query(params![parent, name])?;
    let id = rows
        .next()?
        .ok_or_else(|| Error::conflict("package source uses a projected VFS name"))?
        .get(0)?;
    if rows.next()?.is_some() {
        return Err(Error::conflict("package source has colliding VFS names"));
    }
    Ok(id)
}

fn freeze_vfs_package(
    conn: &Connection,
    principal: &str,
    req: PublishFromVfsReq,
) -> Result<files::Package> {
    blobs::require_workspace_read(conn, principal)?;
    let root = match req {
        PublishFromVfsReq::ById { entry_id, .. } => vfs::stat_by_id(conn, entry_id)?,
        PublishFromVfsReq::ByPath { path, .. } => vfs::stat(conn, &path)?,
    }
    .ok_or_else(|| Error::not_found("VFS package directory not found"))?;
    if root.path.split('/').nth(1) == Some("_recovered") {
        return Err(Error::conflict(
            "move the package source out of VFS recovery before publishing",
        ));
    }
    let root_id = root
        .entry_id
        .filter(|_| root.entry_type == "dir")
        .ok_or_else(|| Error::bad("package source must be a physical VFS directory"))?;
    let mut parent = None;
    for name in root.path.split('/').filter(|s| !s.is_empty()) {
        parent = Some(physical_child(conn, parent, name)?);
    }
    if parent != Some(root_id) {
        return Err(Error::conflict("VFS source directory identity mismatch"));
    }

    let prefix = format!("{}/", root.path);
    let entries = vfs::list(conn, &root.path, true)?;
    let mut dirs = HashMap::from([(root.path.as_str(), root_id)]);
    let mut manifest = None;
    let mut files = BTreeMap::new();
    for e in &entries {
        let rel = e
            .path
            .strip_prefix(&prefix)
            .ok_or_else(|| Error::conflict("VFS entry outside the package directory"))?;
        let parent = dirs
            .get(e.parent_dir.as_str())
            .copied()
            .ok_or_else(|| Error::conflict("VFS entry outside the package directory"))?;
        let id = physical_child(conn, Some(parent), &e.name)?;
        if e.parent_id != Some(parent) || e.entry_id != Some(id) {
            return Err(Error::conflict(
                "VFS package entry has a different physical parent or name",
            ));
        }
        if e.entry_type == "dir" {
            dirs.insert(e.path.as_str(), id);
            continue;
        }
        if e.entry_type != "file" {
            return Err(Error::bad(
                "a VFS package may contain only files and directories",
            ));
        }
        let rev = e
            .revision_id
            .filter(|_| e.heads.len() == 1)
            .ok_or_else(|| {
                Error::conflict("each package file must have exactly one revision head")
            })?;
        if !e.local_present {
            return Err(Error::conflict("package file bytes unavailable locally"));
        }
        let source = blobs::resolve_source(conn, &blobs::BlobSource::revision(rev), principal)?;
        if rel == "manifest.json" {
            manifest = Some(
                blobs::read_exact_bounded(conn, &source.hash, files::MAX_MANIFEST_BYTES)?
                    .ok_or_else(|| Error::conflict("package manifest bytes unavailable locally"))?,
            );
        } else {
            if files.len() == files::MAX_FILES {
                return Err(Error::bad("extension package exceeds its file limit"));
            }
            files.insert(
                rel.to_owned(),
                files::PackageFile::Local(files::FileMeta {
                    hash: source.hash,
                    len: source.byte_len as usize,
                }),
            );
        }
    }
    let bytes =
        manifest.ok_or_else(|| Error::bad("package directory requires a manifest.json file"))?;
    let value = serde_json::from_slice(&bytes)
        .map_err(|_| Error::bad("invalid extension manifest JSON"))?;
    files::Package::new(canonical_manifest(&value)?, files)
}

async fn install_package(
    app: App,
    scope: String,
    settings: ExtensionSettings,
    package: impl FnOnce(&Connection) -> Result<files::Package> + Send + 'static,
) -> Result<(StatusCode, Json<ExtensionSummary>)> {
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let summary = app
        .db
        .write(
            move |tx| {
                let mut ctx = (*crate::delegation::current()?).clone();
                ctx.refresh(tx, &ceiling)?;
                if !ctx.data_scopes.catalog_write {
                    return Err(Error::forbidden("extension install requires catalog_write"));
                }
                if settings.config.is_some() && !ctx.data_scopes.secrets_write {
                    return Err(Error::forbidden("extension config requires secrets_write"));
                }
                crate::delegation::sync_with(Some(Arc::new(ctx)), || {
                    if !matches!(scope.as_str(), "local" | "cluster") {
                        return Err(Error::bad("scope must be 'local' or 'cluster'"));
                    }
                    check_package_scope(&scope)?;
                    let package = package(tx)?;
                    let ext_id = &package.manifest.id;
                    let config = settings.config.map(|v| v.to_string());
                    if let Some(previous) = load_extension(tx, ext_id, &ceiling)? {
                        if previous.scope != scope {
                            return Err(Error::conflict(
                                "extension scope cannot change on reinstall",
                            ));
                        }
                        if previous.actual_hash != package.hash {
                            tx.execute("DELETE FROM local_ext_trust WHERE ext_id=?1", [ext_id])?;
                        }
                    }
                    upsert_extension(
                        tx,
                        &package,
                        &scope,
                        Some(false),
                        Some(settings.auto_attach.unwrap_or(package.manifest.auto_attach)),
                        settings.pin_node_id.as_deref(),
                        config.as_deref(),
                    )?;
                    let mut loaded = load_extension(tx, ext_id, &ceiling)?
                        .ok_or_else(|| Error::internal("installed extension missing"))?;
                    if settings.enabled == Some(true) && loaded.is_trusted() {
                        tx.execute("UPDATE extensions SET enabled=1 WHERE id=?1", [ext_id])?;
                        tx.stage_catalog();
                        loaded.enabled = true;
                    }
                    Ok(ExtensionSummary::from(&loaded))
                })
            },
            |s, summary| {
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;
    app.extensions.runner.reset_ext(&summary.id);
    app.extensions.services.stop_ext(&summary.id);
    Ok((StatusCode::CREATED, Json(summary)))
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExtensionSettings {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    auto_attach: Option<bool>,
    #[serde(default)]
    pin_node_id: Option<String>,
    #[serde(default)]
    config: Option<Value>,
}

async fn http_patch(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<ExtensionSettings>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    if req.config.is_some() && !crate::delegation::current()?.data_scopes.secrets_write {
        return Err(Error::forbidden("extension config requires secrets_write"));
    }
    if let Some(ref c) = req.config
        && !c.is_object()
    {
        return Err(Error::bad("config must be a JSON object"));
    }
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let local_node_id = app.cluster.net.local_node_id().to_owned();
    let stop_if_disabled = req.enabled == Some(false);
    let stop_if_repinned = req
        .pin_node_id
        .as_deref()
        .is_some_and(|p| !p.is_empty() && p != local_node_id);

    let eid = id.clone();
    let summary = app
        .db
        .write(
            move |tx| {
                let loaded_pre = load_extension(tx, &eid, &ceiling)?
                    .ok_or_else(|| Error::new(StatusCode::NOT_FOUND, "extension not found".into()))?;
                let scope = loaded_pre.scope.clone();
                let next_enabled = req.enabled.unwrap_or(loaded_pre.enabled);
                let next_auto_attach = req.auto_attach.unwrap_or(loaded_pre.auto_attach);
                let next_pin = req
                    .pin_node_id
                    .unwrap_or_else(|| loaded_pre.pin_node_id.clone());
                let cur_cfg = serde_json::to_string(&loaded_pre.config).unwrap_or_else(|_| "{}".into());
                let changes_config = req.config.is_some();
                let next_cfg = match req.config {
                    Some(v) => serde_json::to_string(&v).unwrap_or(cur_cfg),
                    None => cur_cfg,
                };
                if next_enabled && !loaded_pre.is_trusted() {
                    return Err(Error::forbidden("extension requires explicit approval for this content hash"));
                }
                let ts = tx.tick_hlc()?;
                check_package_scope(&scope)?;
                tx.prepare_cached(
                    "UPDATE extensions SET enabled=?2, auto_attach=?3, pin_node_id=?4, config_json=?5, hlc_ts=?6,
                         config_ts=CASE WHEN ?7 THEN ?6 ELSE config_ts END WHERE id=?1",
                )?
                .execute(params![
                    eid,
                    i64::from(next_enabled),
                    i64::from(next_auto_attach),
                    next_pin,
                    next_cfg,
                    ts,
                    changes_config,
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
        app.extensions.clear_crons(&id);
        app.extensions.services.stop_ext(&id);
    }
    Ok(Json(summary))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct EnableExtReq {
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    content_hash: Option<String>,
    #[serde(default)]
    permissions: Option<Vec<String>>,
    #[serde(default)]
    admin_passphrase: Option<String>,
}

async fn http_enable(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<EnableExtReq>>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let loaded = load_ext_or_404(&app, &id).await?;

    if loaded.content_hash != loaded.actual_hash {
        return Err(Error::conflict(
            "extension files do not match declared content_hash; refusing enable",
        ));
    }
    if let Some(ref want_hash) = req.content_hash
        && want_hash != &loaded.actual_hash
    {
        return Err(Error::conflict(
            "content_hash mismatch: extension changed since review",
        ));
    }
    let mode = req.mode.unwrap_or_else(|| loaded.scope.clone());
    if mode != loaded.scope {
        return Err(Error::forbidden("approval mode must match package scope"));
    }
    if req.content_hash.is_none() && req.permissions.is_none() && loaded.is_trusted() {
        return http_patch(
            State(app),
            AxumPath(id),
            Json(ExtensionSettings {
                enabled: Some(true),
                ..Default::default()
            }),
        )
        .await;
    }
    if req.content_hash.is_none() {
        return Err(Error::bad("approval requires exact content_hash"));
    }
    let perms = req
        .permissions
        .ok_or_else(|| Error::bad("approval requires explicit permissions"))?;
    if perms
        .iter()
        .any(|p| !loaded.manifest.permissions.contains(p))
    {
        return Err(Error::bad("permission was not requested by this package"));
    }
    let reviewed_version = loaded.hlc_ts.clone();

    match mode.as_str() {
        "local" => {
            crate::delegation::current()?.require_local_admin()?;
            let hash = loaded.actual_hash.clone();
            let perms_json = serde_json::to_string(&perms)
                .map_err(|e| Error::bad(format!("invalid permissions: {e}")))?;
            let now = crate::utc::now_ms();
            let eid2 = id.clone();
            let scope = loaded.scope.clone();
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
                        let ts = tx.tick_hlc()?;
                        check_package_scope(&scope)?;
                        if tx.execute("UPDATE extensions SET enabled=1, hlc_ts=?2 WHERE id=?1 AND deleted=0 AND scope='local' AND hlc_ts=?3 AND content_hash=?4",params![eid2,ts,reviewed_version,hash])? != 1 { return Err(Error::conflict("extension changed during approval")); }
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
                    Error::bad("admin_passphrase is required for cluster-wide extension enable")
                })?;
            let action = GovAction::ExtApprove {
                ext_id: id.clone(),
                content_hash: loaded.actual_hash.clone(),
                permissions: perms,
            };
            app.cluster
                .sign_admin_gov_action(Zeroizing::new(pass), action)
                .await?;
            let eid2 = id.clone();
            app.db
                .write(
                    move |tx| {
                        let ts = tx.tick_hlc()?;
                        check_package_scope("cluster")?;
                        if tx.execute("UPDATE extensions SET enabled=1, hlc_ts=?2 WHERE id=?1 AND deleted=0 AND scope='cluster' AND hlc_ts=?3", params![eid2,ts,reviewed_version])? != 1 { return Err(Error::conflict("extension changed during approval")); }
                        tx.stage_catalog();
                        Ok(())
                    },
                    |_, ()| Ok(()),
                )
                .await?;
        }
        _ => return Err(Error::bad("mode must be 'local' or 'cluster'")),
    }

    reload_and_publish_state(&app, &id, false).await
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct DisableExtReq {
    #[serde(default)]
    revoke_cluster: bool,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    admin_passphrase: Option<String>,
}

async fn http_disable(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<DisableExtReq>>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let loaded = load_ext_or_404(&app, &id).await?;

    if req.revoke_cluster {
        let pass = req
            .admin_passphrase
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::bad("admin_passphrase is required to revoke cluster-wide extension trust")
            })?;
        let action = GovAction::ExtRevoke {
            ext_id: id.clone(),
            content_hash: Some(loaded.actual_hash.clone()),
            reason: req.reason,
        };
        app.cluster
            .sign_admin_gov_action(Zeroizing::new(pass), action)
            .await?;
    }

    let eid = id.clone();
    let scope = loaded.scope.clone();
    app.db
        .write(
            move |tx| {
                let ts = tx.tick_hlc()?;
                check_package_scope(&scope)?;
                tx.prepare_cached("UPDATE extensions SET enabled=0, hlc_ts=?2 WHERE id=?1")?
                    .execute(params![eid, ts])?;
                if scope == "cluster" {
                    tx.stage_catalog();
                }
                Ok(())
            },
            |_, ()| Ok(()),
        )
        .await?;

    reload_and_publish_state(&app, &id, true).await
}

async fn reload_and_publish_state(
    app: &App,
    id: &str,
    stop_services: bool,
) -> Result<Json<ExtensionSummary>> {
    if stop_services {
        app.extensions.clear_crons(id);
        app.extensions.services.stop_ext(id);
    }
    app.extensions.runner.reset_ext(id);
    let updated = ExtensionSummary::from(&load_ext_or_404(app, id).await?);
    app.streams.publish_global(
        "extension.updated",
        json!({ "id": id, "enabled": updated.enabled }),
    );
    Ok(Json(updated))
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
                    return Err(Error::new(
                        StatusCode::NOT_FOUND,
                        "extension not found".into(),
                    ));
                };
                let ts = tx.tick_hlc()?;
                check_package_scope(&scope)?;
                tx.prepare_cached("UPDATE extensions SET deleted=1, hlc_ts=?2 WHERE id=?1")?
                    .execute(params![eid, ts])?;
                files::replace_files(tx, &eid, &scope, &ts, &BTreeMap::new())?;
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
    app.extensions.clear_crons(&id);
    app.extensions.scratch.clear_ext(&id);
    app.extensions.runner.reset_ext(&id);
    if q.purge_db {
        let manager = Arc::clone(&app.extensions.private_db);
        tokio::task::spawn_blocking(move || manager.remove_db(&id))
            .await
            .map_err(|e| Error::internal(e.to_string()))??;
    }
    Ok(StatusCode::NO_CONTENT)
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
        Json(ExtensionSettings {
            pin_node_id: Some(req.pin_node_id),
            ..Default::default()
        }),
    )
    .await
}

async fn http_reset_builtin(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let builtin = builtin::find_builtin(&id)
        .ok_or_else(|| Error::bad(format!("{id} is not a built-in extension")))?;
    let package = files::prepare_builtin(builtin).await?;
    let eid = id.clone();
    let summary = app
        .db
        .write(
            move |tx| {
                registry::write_builtin(tx, &package, true)?;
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
    app.extensions.services.stop_ext(&id);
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
        .start(&app, &ext, name, spec)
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
