use crate::native_ops::{HostError, Reply, string};
mod api;
pub use api::routes;
mod publish;

pub mod builtin;
mod files;
pub mod fullstack;
mod history;
pub mod registry;
pub mod runtime;
pub mod service;
pub mod storage;

use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::http::StatusCode;
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

use crate::{
    App, Error, Result,
    id::BranchId,
    principal::LOCAL_PRINCIPAL,
    store::{Db, branch},
};

use registry::{
    LoadedExtension, list_extensions, load_extension, resolve_branch_extensions,
    resolve_optional_branch_extensions,
};
use runtime::{DEFAULT_HOOK_TIMEOUT, ExtRunner};
use service::ServiceManager;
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
        let ceiling = app.cluster.local.ceiling.clone();
        let local_node_id = app.cluster.local.node_id.clone();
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
                        "node_id": app_c.cluster.local.node_id.as_str(),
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
        let ceiling = app.cluster.local.ceiling.clone();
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
        let ceiling = app.cluster.local.ceiling.clone();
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
        let ceiling = app.cluster.local.ceiling.clone();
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
                (hooks_entry, "on_event"),
                vec![event],
                bid_opt,
                DEFAULT_HOOK_TIMEOUT,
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
    let ceiling = app.cluster.local.ceiling.clone();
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

pub(crate) async fn execute_ext_op(
    app: &crate::App,
    bid: Option<crate::id::BranchId>,
    op: &str,
    args: &Value,
) -> std::result::Result<Reply, HostError> {
    match op {
        "ext.list" => {
            let val = app
                .extensions
                .codemode_list(app, bid)
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(val))
        }
        "ext.describe" => {
            let id = string(args, "id")?;
            let val = app
                .extensions
                .codemode_describe(app, bid, id)
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(val))
        }
        "ext.call" => {
            let id = string(args, "id")?;
            let method = string(args, "method")?;
            let call_args = args
                .get("args")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let val = app
                .extensions
                .codemode_call(app, bid, id, method, call_args)
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(val))
        }
        _ => Err(format!("unknown extension operation {op}").into()),
    }
}
