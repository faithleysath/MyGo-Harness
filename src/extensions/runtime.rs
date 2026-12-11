mod bytecode;
use bytecode::{CompiledExt, MAX_BYTECODE_CACHE_ENTRIES, bootstrap_bytecode};
mod host;
use host::{ExtHostContext, dispatch_host_op};

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use rquickjs::{Context, Ctx, Function, Runtime, Value as JsValue};
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::{App, Error, Result, id::BranchId};

use super::registry::LoadedExtension;

pub const DEFAULT_HOOK_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_TOOL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_CONCURRENT_EXT_CALLS: usize = 16;
const EXT_JS_MEMORY_LIMIT: usize = 32 * 1024 * 1024;
const EXT_JS_STACK_LIMIT: usize = 1024 * 1024;
const CIRCUIT_FAILURE_THRESHOLD: u32 = 3;
const CIRCUIT_OPEN_SECS: u64 = 120;
const MAX_RECURSION_DEPTH: u8 = 4;

#[derive(Default)]
struct CircuitState {
    consecutive_failures: u32,
    open_until: Option<Instant>,
}

type BytecodeCacheMap = HashMap<(String, String), Arc<CompiledExt>>;

pub struct ExtRunner {
    semaphore: Arc<Semaphore>,
    breaker: Mutex<HashMap<(String, String), CircuitState>>,
    methods_cache: Mutex<HashMap<(String, String), Vec<String>>>,
    bytecode_cache: Arc<Mutex<BytecodeCacheMap>>,
}

impl Default for ExtRunner {
    fn default() -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_EXT_CALLS)),
            breaker: Mutex::default(),
            methods_cache: Mutex::default(),
            bytecode_cache: Arc::default(),
        }
    }
}

impl ExtRunner {
    pub fn reset_ext(&self, ext_id: &str) {
        self.breaker
            .lock()
            .unwrap()
            .retain(|(eid, _), _| eid != ext_id);
        self.methods_cache
            .lock()
            .unwrap()
            .retain(|(eid, _), _| eid != ext_id);
        self.bytecode_cache
            .lock()
            .unwrap()
            .retain(|(eid, _), _| eid != ext_id);
    }

    pub fn is_circuit_open(&self, ext_id: &str, hook: &str) -> bool {
        let map = self.breaker.lock().unwrap();
        let Some(st) = map.get(&(ext_id.to_owned(), hook.to_owned())) else {
            return false;
        };
        st.open_until.is_some_and(|until| Instant::now() < until)
    }

    fn record_success(&self, ext_id: &str, hook: &str) {
        let mut map = self.breaker.lock().unwrap();
        map.remove(&(ext_id.to_owned(), hook.to_owned()));
    }

    fn record_failure(
        &self,
        app: &App,
        bid: Option<BranchId>,
        ext_id: &str,
        hook: &str,
        err: &str,
    ) {
        let tripped = {
            let mut map = self.breaker.lock().unwrap();
            let entry = map.entry((ext_id.to_owned(), hook.to_owned())).or_default();
            entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
            if entry.consecutive_failures >= CIRCUIT_FAILURE_THRESHOLD {
                entry.open_until = Some(Instant::now() + Duration::from_secs(CIRCUIT_OPEN_SECS));
                true
            } else {
                false
            }
        };
        tracing::warn!(ext_id = %ext_id, hook = %hook, tripped, error = %err, "extension execution failed");
        if tripped {
            let notice = json!({
                "ext_id": ext_id,
                "hook": hook,
                "error": err,
                "open_secs": CIRCUIT_OPEN_SECS,
            });
            app.streams
                .publish_global("extension.circuit_open", notice.clone());
            if let Some(b) = bid {
                app.streams
                    .publish_branch(b, "extension.circuit_open", notice);
            }
        }
    }

    pub async fn list_exported_methods(
        &self,
        app: &App,
        ext: &LoadedExtension,
    ) -> Result<Vec<String>> {
        let Some(entry_path) = ext.manifest.entry.tools.as_deref() else {
            return Ok(Vec::new());
        };
        let key = (ext.id.clone(), ext.content_hash.clone());
        if let Some(cached) = self.methods_cache.lock().unwrap().get(&key).cloned() {
            return Ok(cached);
        }
        let val = self
            .invoke_raw(
                app,
                ext,
                (entry_path, "__list_exports__"),
                vec![],
                None,
                Duration::from_secs(2),
            )
            .await?;
        let names: Vec<String> = val
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        self.methods_cache
            .lock()
            .unwrap()
            .insert(key, names.clone());
        Ok(names)
    }

    pub async fn call_hook(
        &self,
        app: &App,
        ext: &LoadedExtension,
        hook_name: &str,
        arg: Value,
        bid: Option<BranchId>,
        timeout: Duration,
    ) -> Option<Value> {
        let entry_path = ext.manifest.entry.hooks.as_deref()?;
        if !ext.files.contains_key(entry_path) {
            return None;
        }
        if self.is_circuit_open(&ext.id, hook_name) {
            return None;
        }
        match self
            .invoke_raw(app, ext, (entry_path, hook_name), vec![arg], bid, timeout)
            .await
        {
            Ok(v) => {
                self.record_success(&ext.id, hook_name);
                if v.is_null() { None } else { Some(v) }
            }
            Err(e) => {
                self.record_failure(app, bid, &ext.id, hook_name, &e.1);
                None
            }
        }
    }

    pub async fn call_tool(
        &self,
        app: &App,
        ext: &LoadedExtension,
        method: &str,
        args: Vec<Value>,
        bid: Option<BranchId>,
    ) -> Result<Value> {
        let entry_path = ext
            .manifest
            .entry
            .tools
            .as_deref()
            .ok_or_else(|| Error::bad(format!("extension {} has no tools entry", ext.id)))?;
        if !ext.has_perm("codemode.module") {
            return Err(Error::forbidden(format!(
                "extension {} lacks codemode.module permission",
                ext.id
            )));
        }
        self.invoke_raw(
            app,
            ext,
            (entry_path, method),
            args,
            bid,
            DEFAULT_TOOL_TIMEOUT,
        )
        .await
    }

    pub async fn call_route(
        &self,
        app: &App,
        ext: &LoadedExtension,
        req_obj: Value,
        timeout: Duration,
    ) -> Result<Value> {
        let entry_path = ext
            .manifest
            .entry
            .routes
            .as_deref()
            .ok_or_else(|| Error::bad(format!("extension {} has no routes entry", ext.id)))?;
        if !ext.has_perm("http.routes") {
            return Err(Error::forbidden(format!(
                "extension {} lacks http.routes permission",
                ext.id
            )));
        }
        self.invoke_raw(
            app,
            ext,
            (entry_path, "handle"),
            vec![req_obj],
            None,
            timeout,
        )
        .await
    }

    pub async fn call_node_handler(
        &self,
        app: &App,
        ext: &LoadedExtension,
        export_name: &str,
        args: Vec<Value>,
        timeout: Duration,
    ) -> Result<Value> {
        let entry_path = ext
            .manifest
            .entry
            .nodes
            .as_deref()
            .or(ext.manifest.entry.hooks.as_deref())
            .ok_or_else(|| Error::bad(format!("extension {} has no nodes entry", ext.id)))?;
        if !ext.has_perm("nodes.kind") {
            return Err(Error::forbidden(format!(
                "extension {} lacks nodes.kind permission",
                ext.id
            )));
        }
        self.invoke_raw(app, ext, (entry_path, export_name), args, None, timeout)
            .await
    }

    pub async fn invoke_raw(
        &self,
        app: &App,
        ext: &LoadedExtension,
        (entry_path, export_name): (&str, &str),
        args: Vec<Value>,
        bid: Option<BranchId>,
        timeout: Duration,
    ) -> Result<Value> {
        let parent = crate::delegation::current()?;
        let depth = parent.recursion_depth;
        if depth >= MAX_RECURSION_DEPTH {
            return Err(Error::bad("extension recursion depth limit exceeded"));
        }
        if !ext.is_trusted() {
            return Err(Error::forbidden(format!(
                "extension {} is not trusted ({:?})",
                ext.id, ext.trust_status
            )));
        }

        parent.require_cap(crate::cluster::gov::CapPrimitive::Ext)?;
        let caps = crate::extensions::registry::extension_caps(ext);
        let mut perms: Vec<_> = ext.effective_perms.iter().cloned().collect();
        perms.sort_unstable();
        let delegated = parent
            .narrow(
                crate::delegation::ActorKind::Extension {
                    ext_id: ext.id.clone(),
                    content_hash: ext.actual_hash.clone(),
                    approved_perms: perms,
                },
                &caps,
                Some(crate::utc::now_ms() + timeout.as_millis() as i64),
            )?
            .checked(app)
            .await?;
        let timeout = Duration::from_millis(
            delegated
                .deadline_ms
                .unwrap()
                .saturating_sub(crate::utc::now_ms())
                .max(0) as u64,
        );
        let deadline = Instant::now() + timeout;
        let _permit = if depth > 0 {
            self.semaphore.clone().try_acquire_owned().map_err(|_| {
                Error::new(
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "extension worker pool busy".into(),
                )
            })?
        } else {
            tokio::time::timeout(timeout, self.semaphore.clone().acquire_owned())
                .await
                .map_err(|_| Error::internal("extension worker pool timed out"))?
                .map_err(|_| Error::internal("extension worker pool closed"))?
        };

        let (nid, name) = app.cluster.presence.local_node_identity();
        let meta_json = serde_json::to_string(&json!({
            "id": ext.id,
            "config": if delegated.data_scopes.secrets_read {&ext.config} else {&Value::Null},
            "node": {
                "node_id": nid,
                "name": name,
                "os": std::env::consts::OS,
                "arch": std::env::consts::ARCH,
            },
            "branch_id": bid.map(|b| b.to_string()),
        }))
        .map_err(|e| Error::internal(format!("serialize ext meta failed: {e}")))?;
        let args_json = serde_json::to_string(&args)
            .map_err(|e| Error::bad(format!("serialize ext args failed: {e}")))?;

        let cache_key = (ext.id.clone(), ext.content_hash.clone());
        let cached_compiled = self.bytecode_cache.lock().unwrap().get(&cache_key).cloned();
        let source_files = if cached_compiled.is_none() {
            tokio::time::timeout(
                deadline.saturating_duration_since(Instant::now()),
                ext.read_files(app, &format!("ext:{}", ext.id)),
            )
            .await
            .map_err(|_| Error::conflict("extension file read timed out"))??
        } else {
            BTreeMap::new()
        };
        let bytecode_cache = Arc::clone(&self.bytecode_cache);
        let entry_path = entry_path.to_owned();
        let export_name = export_name.to_owned();
        let host_ctx = Arc::new(ExtHostContext {
            app: app.clone(),
            ext: ext.clone(),
            bid,
            scratch: Arc::clone(&app.extensions.scratch),
            private_db: Arc::clone(&app.extensions.private_db),
            delegation: delegated,
        });
        let handle = tokio::runtime::Handle::current();
        let cancel = app.stopping.clone();

        tokio::task::spawn_blocking(move || -> Result<Value> {
            let _permit = _permit;
            let rt = Runtime::new()
                .map_err(|e| Error::internal(format!("QuickJS runtime init failed: {e}")))?;
            rt.set_memory_limit(EXT_JS_MEMORY_LIMIT);
            rt.set_max_stack_size(EXT_JS_STACK_LIMIT);
            let cancel_flag = cancel.clone();
            rt.set_interrupt_handler(Some(Box::new(move || {
                Instant::now() >= deadline || cancel_flag.is_cancelled()
            })));

            let ctx = Context::full(&rt)
                .map_err(|e| Error::internal(format!("QuickJS context init failed: {e}")))?;

            ctx.with(|ctx| -> Result<()> {
                let compiled = match cached_compiled {
                    Some(c) => c,
                    None => {
                        let c = Arc::new(CompiledExt::compile(&ctx, &source_files));
                        let mut map = bytecode_cache.lock().unwrap();
                        if map.len() >= MAX_BYTECODE_CACHE_ENTRIES {
                            map.clear();
                        }
                        map.insert(cache_key, Arc::clone(&c));
                        c
                    }
                };

                let host_c = Arc::clone(&host_ctx);
                let handle_c = handle.clone();
                let host_fn =
                    Function::new(ctx.clone(), move |op: String, args_str: String| -> String {
                        let args_val: Value =
                            serde_json::from_str(&args_str).unwrap_or_else(|_| json!({}));
                        let remain = deadline.saturating_duration_since(Instant::now());
                        if remain.is_zero() {
                            return json!({ "__ext_err": "extension execution timed out" })
                                .to_string();
                        }
                        let res = handle_c.block_on(async {
                            tokio::time::timeout(remain, async {
                                let current = host_c.delegation.checked(&host_c.app).await?;
                                crate::delegation::scope(
                                    Arc::new(current),
                                    dispatch_host_op(&host_c, &op, args_val),
                                )
                                .await
                            })
                            .await
                        });
                        match res {
                            Ok(Ok(val)) => json!({ "ok": val }).to_string(),
                            Ok(Err(e)) => json!({ "__ext_err": e.1 }).to_string(),
                            Err(_) => {
                                json!({ "__ext_err": "extension host call timed out" }).to_string()
                            }
                        }
                    })
                    .map_err(|e| Error::internal(format!("bind __ext_host failed: {e}")))?;

                let compiled_has = Arc::clone(&compiled);
                let has_file_fn = Function::new(ctx.clone(), move |path: String| -> bool {
                    compiled_has.has_file(&path)
                })
                .map_err(|e| Error::internal(format!("bind __ext_has_file failed: {e}")))?;

                let compiled_json = Arc::clone(&compiled);
                let load_json_fn = Function::new(ctx.clone(), move |path: String| -> String {
                    compiled_json
                        .json_files
                        .get(&path)
                        .cloned()
                        .unwrap_or_else(|| "null".to_owned())
                })
                .map_err(|e| Error::internal(format!("bind __ext_load_json failed: {e}")))?;

                let compiled_js = Arc::clone(&compiled);
                let load_js_fn = {
                    fn bind<'js>(
                        ctx: &Ctx<'js>,
                        compiled_js: Arc<CompiledExt>,
                    ) -> rquickjs::Result<Function<'js>> {
                        Function::new(
                            ctx.clone(),
                            move |ctx: Ctx<'js>, path: String| -> rquickjs::Result<JsValue<'js>> {
                                match compiled_js.js_modules.get(&path) {
                                    Some(Ok(bc)) => crate::js_runtime::load_factory(&ctx, bc)
                                        .map(Function::into_value),
                                    Some(Err(msg)) => {
                                        let exc =
                                            rquickjs::Exception::from_message(ctx.clone(), msg)?;
                                        Err(ctx.throw(exc.into_value()))
                                    }
                                    None => {
                                        let exc = rquickjs::Exception::from_message(
                                            ctx.clone(),
                                            &format!("extension file not found: {path}"),
                                        )?;
                                        Err(ctx.throw(exc.into_value()))
                                    }
                                }
                            },
                        )
                    }
                    bind(&ctx, compiled_js)
                }
                .map_err(|e| Error::internal(format!("bind __ext_load_js failed: {e}")))?;

                let globals = ctx.globals();
                globals
                    .set("__ext_host", host_fn)
                    .map_err(|e| Error::internal(format!("set __ext_host failed: {e}")))?;
                globals
                    .set("__ext_has_file", has_file_fn)
                    .map_err(|e| Error::internal(format!("set __ext_has_file failed: {e}")))?;
                globals
                    .set("__ext_load_json", load_json_fn)
                    .map_err(|e| Error::internal(format!("set __ext_load_json failed: {e}")))?;
                globals
                    .set("__ext_load_js", load_js_fn)
                    .map_err(|e| Error::internal(format!("set __ext_load_js failed: {e}")))?;

                let boot_bc = bootstrap_bytecode(&ctx)?;
                let bootstrap = crate::js_runtime::load_factory(&ctx, boot_bc).map_err(|e| {
                    Error::internal(format!(
                        "ext bootstrap load failed: {}",
                        crate::js_runtime::describe(&ctx, e)
                    ))
                })?;
                let _: JsValue = bootstrap.call((meta_json,)).map_err(|e| {
                    Error::internal(format!(
                        "ext bootstrap init failed: {}",
                        crate::js_runtime::describe(&ctx, e)
                    ))
                })?;

                let invoke: Function = globals
                    .get("__ext_invoke")
                    .map_err(|e| Error::internal(format!("missing __ext_invoke: {e}")))?;
                let _: JsValue =
                    invoke
                        .call((entry_path, export_name, args_json))
                        .map_err(|e| {
                            Error::internal(format!(
                                "ext invoke failed: {}",
                                crate::js_runtime::describe(&ctx, e)
                            ))
                        })?;
                Ok(())
            })?;

            // Pump microtask / Promise jobs OUTSIDE `ctx.with` so `rquickjs`'s internal RefCell
            // is never double-borrowed.
            loop {
                let done = ctx.with(|c| c.globals().get::<_, bool>("__ext_done").unwrap_or(false));
                if done {
                    break;
                }
                if Instant::now() >= deadline {
                    return Err(Error::internal("extension execution timed out"));
                }
                if cancel.is_cancelled() {
                    return Err(Error::conflict("daemon stopping"));
                }
                match rt.execute_pending_job() {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(e) => {
                        return Err(Error::bad(format!("extension job error: {e:?}")));
                    }
                }
            }

            ctx.with(|ctx| -> Result<Value> {
                if let Ok(Some(err_str)) = ctx.globals().get::<_, Option<String>>("__ext_error") {
                    return Err(Error::bad(format!("extension error: {err_str}")));
                }
                if !ctx.globals().get::<_, bool>("__ext_done").unwrap_or(false) {
                    return Err(Error::bad("extension promise remained unresolved"));
                }
                let raw: Option<String> = ctx.globals().get("__ext_result").unwrap_or(None);
                match raw {
                    Some(s) => serde_json::from_str(&s).map_err(|e| {
                        Error::internal(format!("invalid extension JSON result: {e}"))
                    }),
                    None => Ok(Value::Null),
                }
            })
        })
        .await
        .map_err(|e| Error::internal(format!("extension blocking task panicked: {e}")))?
    }
}
