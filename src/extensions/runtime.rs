use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use axum::{
    body::Body,
    http::{HeaderName, HeaderValue, Method, Request, header},
};
use rquickjs::{Context, Ctx, Function, Runtime, Value as JsValue};
use rusqlite::{OptionalExtension, params};
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tower::ServiceExt;

use crate::{
    App, Error, Result,
    id::{ContextNodeId, ItemId, SessionId},
    store::session,
};

use super::{
    registry::LoadedExtension,
    service::StartServiceSpec,
    storage::{self, PrivateDbManager, ScratchStore},
};

pub const DEFAULT_HOOK_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_TOOL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_CONCURRENT_EXT_CALLS: usize = 16;
const EXT_JS_MEMORY_LIMIT: usize = 32 * 1024 * 1024;
const EXT_JS_STACK_LIMIT: usize = 1024 * 1024;
const CIRCUIT_FAILURE_THRESHOLD: u32 = 3;
const CIRCUIT_OPEN_SECS: u64 = 120;
const MAX_RECURSION_DEPTH: u8 = 4;

pub const SANDBOX_HEADER: &str = "x-mygo-from-sandbox";

const EXT_BOOTSTRAP_JS: &str = r#"
(function(metaJson) {
  const meta = JSON.parse(metaJson);
  const moduleCache = Object.create(null);

  function callHost(op, args) {
    try {
      const raw = __ext_host(op, JSON.stringify(args === undefined ? {} : args));
      const parsed = JSON.parse(raw);
      if (parsed && parsed.__ext_err) {
        return Promise.reject(new Error(String(parsed.__ext_err)));
      }
      return Promise.resolve(parsed ? parsed.ok : null);
    } catch (e) {
      return Promise.reject(e instanceof Error ? e : new Error(String(e)));
    }
  }

  function resolvePath(baseDir, rel) {
    let p = String(rel || '');
    if (p.startsWith('./')) p = (baseDir ? baseDir + '/' : '') + p.slice(2);
    else if (p.startsWith('../')) {
      const parts = (baseDir ? baseDir.split('/') : []);
      for (const seg of p.split('/')) {
        if (seg === '..') parts.pop();
        else if (seg && seg !== '.') parts.push(seg);
      }
      p = parts.join('/');
    }
    if (__ext_has_file(p)) return p;
    if (__ext_has_file(p + '.js')) return p + '.js';
    if (__ext_has_file(p + '.json')) return p + '.json';
    return null;
  }

  function loadModule(path) {
    if (Object.prototype.hasOwnProperty.call(moduleCache, path)) {
      return moduleCache[path].exports;
    }
    if (!__ext_has_file(path)) {
      throw new Error('extension file not found: ' + path);
    }
    const mod = { exports: {} };
    moduleCache[path] = mod;
    if (path.endsWith('.json')) {
      mod.exports = JSON.parse(__ext_load_json(path));
      return mod.exports;
    }
    const idx = path.lastIndexOf('/');
    const dir = idx >= 0 ? path.slice(0, idx) : '';
    const localRequire = (rel) => {
      const resolved = resolvePath(dir, rel);
      if (!resolved) throw new Error('cannot resolve module: ' + rel);
      return loadModule(resolved);
    };
    const fn = __ext_load_js(path);
    fn(mod, mod.exports, localRequire, globalThis.ext);
    return mod.exports;
  }

  const extObj = Object.freeze({
    id: meta.id,
    config: meta.config || {},
    node: Object.freeze(meta.node || {}),
    log(level, msg) {
      return callHost('log', { level: String(level || 'info'), message: String(msg ?? '') });
    },
    scratch: Object.freeze({
      get(key) { return callHost('scratch.get', { key: String(key) }); },
      set(key, value) { return callHost('scratch.set', { key: String(key), value }); },
      delete(key) { return callHost('scratch.delete', { key: String(key) }); },
    }),
    kv: Object.freeze({
      get(key) { return callHost('kv.get', { key: String(key) }); },
      set(key, value) { return callHost('kv.set', { key: String(key), value }); },
      delete(key) { return callHost('kv.delete', { key: String(key) }); },
      list(prefix) { return callHost('kv.list', { prefix: prefix ?? null }); },
    }),
    db: Object.freeze({
      exec(sql, params) { return callHost('db.exec', { sql: String(sql), params: Array.isArray(params) ? params : [] }); },
      query(sql, params) { return callHost('db.query', { sql: String(sql), params: Array.isArray(params) ? params : [] }); },
    }),
    session: Object.freeze({
      id: meta.session_id || null,
      readNodes(opts) { return callHost('session.readNodes', opts || {}); },
      readCustomNodes(customType) { return callHost('session.readCustomNodes', { custom_type: customType ?? null }); },
      readHistory(opts) { return callHost('session.readHistory', opts || {}); },
      writeCheckpoint(opts) { return callHost('session.writeCheckpoint', opts || {}); },
      writeCustom(opts) { return callHost('session.writeCustom', opts || {}); },
      emitEvent(opts) { return callHost('session.emitEvent', opts || {}); },
    }),
    mygo: Object.freeze({
      request(path, opts) {
        const cfg = typeof path === 'string' ? Object.assign({}, opts || {}, { path }) : (path || {});
        return callHost('mygo.request', cfg);
      },
    }),
    service: Object.freeze({
      start(name, spec) { return callHost('service.start', { name: String(name), spec: spec || {} }); },
      stop(name) { return callHost('service.stop', { name: String(name) }); },
      status(name) { return callHost('service.status', { name: name ?? null }); },
      send(name, payload) { return callHost('service.send', { name: String(name), payload }); },
    }),
  });

  globalThis.ext = extObj;
  globalThis.__ext_load = loadModule;
  globalThis.__ext_result = undefined;
  globalThis.__ext_done = false;
  globalThis.__ext_error = null;

  globalThis.__ext_invoke = function(entryPath, exportName, argsJson) {
    try {
      const mod = loadModule(entryPath);
      const args = JSON.parse(argsJson);
      if (exportName === '__list_exports__') {
        const names = Object.keys(mod || {}).filter((k) => typeof mod[k] === 'function');
        globalThis.__ext_result = JSON.stringify(names);
        globalThis.__ext_done = true;
        return;
      }
      const fn = mod && typeof mod[exportName] === 'function'
        ? mod[exportName]
        : (exportName === 'default' && typeof mod === 'function' ? mod : null);
      if (!fn) {
        globalThis.__ext_result = JSON.stringify(null);
        globalThis.__ext_done = true;
        return;
      }
      Promise.resolve(fn.apply(null, args)).then(
        (val) => {
          globalThis.__ext_result = JSON.stringify(val === undefined ? null : val);
          globalThis.__ext_done = true;
        },
        (err) => {
          const msg = err && err.message ? String(err.message) : String(err);
          globalThis.__ext_error = err && err.stack ? `${msg}\n${err.stack}` : msg;
          globalThis.__ext_done = true;
        }
      );
    } catch (err) {
      const msg = err && err.message ? String(err.message) : String(err);
      globalThis.__ext_error = err && err.stack ? `${msg}\n${err.stack}` : msg;
      globalThis.__ext_done = true;
    }
  };
})
"#;

pub(crate) fn normalize_esm_to_cjs(src: &str) -> String {
    fn ident_prefix(s: &str) -> Option<(&str, &str)> {
        let end = s
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'$')
            .count();
        (end > 0).then(|| s.split_at(end))
    }
    let mut out = String::with_capacity(src.len() + 64);
    for (idx, line) in src.split('\n').enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        let trimmed = line.trim_start();
        if let Some(after_export) = trimmed
            .strip_prefix("export")
            .filter(|s| s.starts_with(char::is_whitespace))
        {
            let rest = after_export.trim_start();
            if let Some(after_def) = rest
                .strip_prefix("default")
                .filter(|s| s.starts_with(char::is_whitespace))
            {
                out.push_str("module.exports = ");
                out.push_str(after_def.trim_start());
                continue;
            }
            if let Some(after_async) = rest
                .strip_prefix("async")
                .filter(|s| s.starts_with(char::is_whitespace))
                && let Some(after_fn) = after_async
                    .trim_start()
                    .strip_prefix("function")
                    .filter(|s| s.starts_with(char::is_whitespace))
                && let Some((name, tail)) = ident_prefix(after_fn.trim_start())
            {
                out.push_str("exports.");
                out.push_str(name);
                out.push_str(" = async function ");
                out.push_str(name);
                out.push_str(tail);
                continue;
            }
            if let Some(after_fn) = rest
                .strip_prefix("function")
                .filter(|s| s.starts_with(char::is_whitespace))
                && let Some((name, tail)) = ident_prefix(after_fn.trim_start())
            {
                out.push_str("exports.");
                out.push_str(name);
                out.push_str(" = function ");
                out.push_str(name);
                out.push_str(tail);
                continue;
            }
            let mut rewritten_var = false;
            for kw in ["const", "let", "var"] {
                if let Some(after_kw) = rest
                    .strip_prefix(kw)
                    .filter(|s| s.starts_with(char::is_whitespace))
                    && let Some((name, tail)) = ident_prefix(after_kw.trim_start())
                    && let Some(after_eq) = tail.trim_start().strip_prefix('=')
                {
                    out.push_str("exports.");
                    out.push_str(name);
                    out.push_str(" =");
                    out.push_str(after_eq);
                    rewritten_var = true;
                    break;
                }
            }
            if rewritten_var {
                continue;
            }
        }
        out.push_str(line);
    }
    out
}

const MAX_BYTECODE_CACHE_ENTRIES: usize = 32;

struct CompiledExt {
    js_modules: HashMap<String, std::result::Result<Box<[u8]>, String>>,
    json_files: HashMap<String, String>,
}

impl CompiledExt {
    fn compile(ctx: &Ctx<'_>, files: &BTreeMap<String, Vec<u8>>) -> Self {
        let mut js_modules = HashMap::new();
        let mut json_files = HashMap::new();
        for (path, bytes) in files {
            let Ok(text) = std::str::from_utf8(bytes) else {
                continue;
            };
            if path.ends_with(".json") {
                json_files.insert(path.clone(), text.to_owned());
            } else if !path.starts_with("ui/") {
                let normalized = normalize_esm_to_cjs(text);
                let wrapped = format!("(function(module,exports,require,ext){{\n{normalized}\n}})");
                let compiled = crate::codemode::vm::compile_factory_with(ctx, &wrapped, false)
                    .map_err(|e| format_js_err(ctx, e));
                js_modules.insert(path.clone(), compiled);
            }
        }
        Self {
            js_modules,
            json_files,
        }
    }

    fn has_file(&self, path: &str) -> bool {
        self.js_modules.contains_key(path) || self.json_files.contains_key(path)
    }
}

fn bootstrap_bytecode(ctx: &Ctx<'_>) -> Result<&'static [u8]> {
    static CACHE: OnceLock<std::result::Result<Box<[u8]>, String>> = OnceLock::new();
    CACHE
        .get_or_init(|| {
            crate::codemode::vm::compile_factory(ctx, EXT_BOOTSTRAP_JS)
                .map_err(|e| format_js_err(ctx, e))
        })
        .as_deref()
        .map_err(|e| Error::internal(format!("ext bootstrap compile failed: {e}")))
}

#[derive(Default)]
struct CircuitState {
    consecutive_failures: u32,
    open_until: Option<Instant>,
}

pub struct ExtRunner {
    semaphore: Arc<Semaphore>,
    breaker: Mutex<HashMap<(String, String), CircuitState>>,
    methods_cache: Mutex<HashMap<(String, String), Vec<String>>>,
    bytecode_cache: Arc<Mutex<HashMap<(String, String), Arc<CompiledExt>>>>,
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
        {
            let mut b = self.breaker.lock().unwrap();
            b.retain(|(eid, _), _| eid != ext_id);
        }
        {
            let mut c = self.methods_cache.lock().unwrap();
            c.retain(|(eid, _), _| eid != ext_id);
        }
        {
            let mut bc = self.bytecode_cache.lock().unwrap();
            bc.retain(|(eid, _), _| eid != ext_id);
        }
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

    fn record_failure(&self, app: &App, sid: Option<SessionId>, ext_id: &str, hook: &str, err: &str) {
        let tripped = {
            let mut map = self.breaker.lock().unwrap();
            let entry = map
                .entry((ext_id.to_owned(), hook.to_owned()))
                .or_default();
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
            app.streams.publish_global("extension.circuit_open", notice.clone());
            if let Some(s) = sid {
                app.streams.publish_session(s, "extension.circuit_open", notice);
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
                entry_path,
                "__list_exports__",
                vec![],
                None,
                Duration::from_secs(2),
                0,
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
        self.methods_cache.lock().unwrap().insert(key, names.clone());
        Ok(names)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn call_hook(
        &self,
        app: &App,
        ext: &LoadedExtension,
        hook_name: &str,
        arg: Value,
        sid: Option<SessionId>,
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
            .invoke_raw(app, ext, entry_path, hook_name, vec![arg], sid, timeout, 0)
            .await
        {
            Ok(v) => {
                self.record_success(&ext.id, hook_name);
                if v.is_null() { None } else { Some(v) }
            }
            Err(e) => {
                self.record_failure(app, sid, &ext.id, hook_name, &e.1);
                None
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn call_tool(
        &self,
        app: &App,
        ext: &LoadedExtension,
        method: &str,
        args: Vec<Value>,
        sid: Option<SessionId>,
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
            entry_path,
            method,
            args,
            sid,
            DEFAULT_TOOL_TIMEOUT,
            0,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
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
        self.invoke_raw(app, ext, entry_path, "handle", vec![req_obj], None, timeout, 0)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn invoke_raw(
        &self,
        app: &App,
        ext: &LoadedExtension,
        entry_path: &str,
        export_name: &str,
        args: Vec<Value>,
        sid: Option<SessionId>,
        timeout: Duration,
        depth: u8,
    ) -> Result<Value> {
        if depth >= MAX_RECURSION_DEPTH {
            return Err(Error::bad("extension recursion depth limit exceeded"));
        }
        if !ext.is_trusted() {
            return Err(Error::forbidden(format!(
                "extension {} is not trusted ({:?})",
                ext.id, ext.trust_status
            )));
        }

        let _permit = tokio::time::timeout(timeout, self.semaphore.clone().acquire_owned())
            .await
            .map_err(|_| Error::internal("extension worker pool timed out"))?
            .map_err(|_| Error::internal("extension worker pool closed"))?;

        let (nid, name) = app.cluster.presence.local_node_identity();
        let meta_json = serde_json::to_string(&json!({
            "id": ext.id,
            "config": ext.config,
            "node": {
                "node_id": nid,
                "name": name,
                "os": std::env::consts::OS,
                "arch": std::env::consts::ARCH,
            },
            "session_id": sid.map(|s| s.to_string()),
        }))
        .map_err(|e| Error::internal(format!("serialize ext meta failed: {e}")))?;
        let args_json = serde_json::to_string(&args)
            .map_err(|e| Error::bad(format!("serialize ext args failed: {e}")))?;

        let cache_key = (ext.id.clone(), ext.content_hash.clone());
        let cached_compiled = self.bytecode_cache.lock().unwrap().get(&cache_key).cloned();
        let bytecode_cache = Arc::clone(&self.bytecode_cache);
        let entry_path = entry_path.to_owned();
        let export_name = export_name.to_owned();
        let host_ctx = Arc::new(ExtHostContext {
            app: app.clone(),
            ext: ext.clone(),
            sid,
            scratch: Arc::clone(&app.extensions.scratch),
            private_db: Arc::clone(&app.extensions.private_db),
            depth,
        });
        let handle = tokio::runtime::Handle::current();
        let cancel = app.stopping.clone();
        let deadline = Instant::now() + timeout;

        tokio::task::spawn_blocking(move || -> Result<Value> {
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
                        let c = Arc::new(CompiledExt::compile(&ctx, &host_ctx.ext.files));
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
                let host_fn = Function::new(ctx.clone(), move |op: String, args_str: String| -> String {
                    let args_val: Value =
                        serde_json::from_str(&args_str).unwrap_or_else(|_| json!({}));
                    let remain = deadline.saturating_duration_since(Instant::now());
                    if remain.is_zero() {
                        return json!({ "__ext_err": "extension execution timed out" }).to_string();
                    }
                    let res = handle_c.block_on(async {
                        tokio::time::timeout(remain, dispatch_host_op(&host_c, &op, args_val)).await
                    });
                    match res {
                        Ok(Ok(val)) => json!({ "ok": val }).to_string(),
                        Ok(Err(e)) => json!({ "__ext_err": e.1 }).to_string(),
                        Err(_) => json!({ "__ext_err": "extension host call timed out" }).to_string(),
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
                                    Some(Ok(bc)) => crate::codemode::vm::load_factory(&ctx, bc)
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
                let bootstrap = crate::codemode::vm::load_factory(&ctx, boot_bc).map_err(|e| {
                    Error::internal(format!(
                        "ext bootstrap load failed: {}",
                        format_js_err(&ctx, e)
                    ))
                })?;
                let _: JsValue = bootstrap
                    .call((meta_json,))
                    .map_err(|e| Error::internal(format!("ext bootstrap init failed: {}", format_js_err(&ctx, e))))?;

                let invoke: Function = globals
                    .get("__ext_invoke")
                    .map_err(|e| Error::internal(format!("missing __ext_invoke: {e}")))?;
                let _: JsValue = invoke
                    .call((entry_path, export_name, args_json))
                    .map_err(|e| Error::internal(format!("ext invoke failed: {}", format_js_err(&ctx, e))))?;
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
                    Some(s) => serde_json::from_str(&s)
                        .map_err(|e| Error::internal(format!("invalid extension JSON result: {e}"))),
                    None => Ok(Value::Null),
                }
            })
        })
        .await
        .map_err(|e| Error::internal(format!("extension blocking task panicked: {e}")))?
    }
}

fn format_js_err(ctx: &Ctx<'_>, err: rquickjs::Error) -> String {
    if matches!(err, rquickjs::Error::Exception) {
        let caught = ctx.catch();
        if let Some(exc) = caught.as_exception() {
            let msg = exc.message().unwrap_or_default();
            if let Some(stack) = exc.stack() {
                return format!("{msg}\n{stack}");
            }
            return msg;
        }
        return format!("{caught:?}");
    }
    err.to_string()
}

struct ExtHostContext {
    app: App,
    ext: LoadedExtension,
    sid: Option<SessionId>,
    scratch: Arc<ScratchStore>,
    private_db: Arc<PrivateDbManager>,
    #[allow(dead_code)]
    depth: u8,
}

impl ExtHostContext {
    fn require_perm(&self, perm: &str) -> Result<()> {
        if self.ext.has_perm(perm) {
            Ok(())
        } else {
            Err(Error::forbidden(format!(
                "extension {} lacks required permission '{perm}'",
                self.ext.id
            )))
        }
    }

    fn resolve_sid(&self, args: &Value) -> Result<SessionId> {
        if let Some(s) = args.get("session_id").and_then(Value::as_str) {
            return s
                .parse::<SessionId>()
                .map_err(|_| Error::bad("invalid session_id"));
        }
        self.sid
            .ok_or_else(|| Error::bad("session_id is required outside a session context"))
    }
}

async fn dispatch_host_op(ctx: &ExtHostContext, op: &str, args: Value) -> Result<Value> {
    match op {
        "log" => {
            let level = args.get("level").and_then(Value::as_str).unwrap_or("info");
            let msg = args.get("message").and_then(Value::as_str).unwrap_or("");
            match level {
                "error" => tracing::error!(ext_id = %ctx.ext.id, "{msg}"),
                "warn" => tracing::warn!(ext_id = %ctx.ext.id, "{msg}"),
                "debug" => tracing::debug!(ext_id = %ctx.ext.id, "{msg}"),
                _ => tracing::info!(ext_id = %ctx.ext.id, "{msg}"),
            }
            Ok(Value::Null)
        }
        "scratch.get" => {
            let sid = ctx.resolve_sid(&args)?;
            let key = args
                .get("key")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("scratch.get requires key"))?;
            Ok(ctx.scratch.get(sid, &ctx.ext.id, key).unwrap_or(Value::Null))
        }
        "scratch.set" => {
            let sid = ctx.resolve_sid(&args)?;
            let key = args
                .get("key")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("scratch.set requires key"))?
                .to_owned();
            let val = args.get("value").cloned().unwrap_or(Value::Null);
            ctx.scratch.set(sid, &ctx.ext.id, key, val)?;
            Ok(Value::Bool(true))
        }
        "scratch.delete" => {
            let sid = ctx.resolve_sid(&args)?;
            let key = args
                .get("key")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("scratch.delete requires key"))?;
            ctx.scratch.delete(sid, &ctx.ext.id, key);
            Ok(Value::Bool(true))
        }
        "kv.get" => {
            ctx.require_perm("storage.kv")?;
            let key = args
                .get("key")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("kv.get requires key"))?
                .to_owned();
            Ok(storage::kv_get(&ctx.app.db, ctx.ext.id.clone(), key)
                .await?
                .unwrap_or(Value::Null))
        }
        "kv.set" => {
            ctx.require_perm("storage.kv")?;
            let key = args
                .get("key")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("kv.set requires key"))?
                .to_owned();
            let val = args.get("value").cloned().unwrap_or(Value::Null);
            storage::kv_set(&ctx.app.db, ctx.ext.id.clone(), key, val).await?;
            Ok(Value::Bool(true))
        }
        "kv.delete" => {
            ctx.require_perm("storage.kv")?;
            let key = args
                .get("key")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("kv.delete requires key"))?
                .to_owned();
            storage::kv_delete(&ctx.app.db, ctx.ext.id.clone(), key).await?;
            Ok(Value::Bool(true))
        }
        "kv.list" => {
            ctx.require_perm("storage.kv")?;
            let prefix = args
                .get("prefix")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let pairs = storage::kv_list(&ctx.app.db, ctx.ext.id.clone(), prefix).await?;
            Ok(Value::Array(
                pairs
                    .into_iter()
                    .map(|(k, v)| json!({ "key": k, "value": v }))
                    .collect(),
            ))
        }
        "db.exec" => {
            ctx.require_perm("storage.db")?;
            let sql = args
                .get("sql")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("db.exec requires sql"))?
                .to_owned();
            let params_json = args
                .get("params")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            ctx.private_db.exec(ctx.ext.id.clone(), sql, params_json).await
        }
        "db.query" => {
            ctx.require_perm("storage.db")?;
            let sql = args
                .get("sql")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("db.query requires sql"))?
                .to_owned();
            let params_json = args
                .get("params")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let rows = ctx
                .private_db
                .query(ctx.ext.id.clone(), sql, params_json)
                .await?;
            Ok(Value::Array(rows))
        }
        "session.readNodes" => {
            ctx.require_perm("session.read_raw")?;
            let sid = ctx.resolve_sid(&args)?;
            let include_covered = args
                .get("include_covered")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let head_override = args
                .get("head_id")
                .and_then(Value::as_str)
                .map(|s| s.parse::<ContextNodeId>())
                .transpose()
                .map_err(|_| Error::bad("invalid head_id"))?;
            ctx.app
                .db
                .call(move |s| read_branch_nodes_light(&s.conn, sid, head_override, include_covered))
                .await
        }
        "session.readCustomNodes" => {
            ctx.require_perm("session.read_raw")?;
            let sid = ctx.resolve_sid(&args)?;
            let custom_type = args
                .get("custom_type")
                .and_then(Value::as_str)
                .map(str::to_owned);
            ctx.app
                .db
                .call(move |s| read_custom_nodes_light(&s.conn, sid, custom_type.as_deref()))
                .await
        }
        "session.readHistory" => {
            ctx.require_perm("session.read_raw")?;
            let sid = ctx.resolve_sid(&args)?;
            let ids: Vec<String> = args
                .get("ids")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let q = args.get("q").and_then(Value::as_str).map(str::to_owned);
            let kinds: Vec<String> = args
                .get("kinds")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(50)
                .clamp(1, 200) as usize;
            let all_branches = args
                .get("all_branches")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            ctx.app
                .db
                .call(move |s| {
                    read_history_light(&s.conn, sid, &ids, q.as_deref(), &kinds, limit, all_branches)
                })
                .await
        }
        "session.writeCheckpoint" => {
            ctx.require_perm("session.write_checkpoint")?;
            let sid = ctx.resolve_sid(&args)?;
            let summary = args
                .get("summary")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("writeCheckpoint requires summary string"))?
                .to_owned();
            let kept_from = args
                .get("kept_from_node_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let tokens_before = args.get("tokens_before").and_then(Value::as_i64);
            let metadata = args.get("metadata").cloned().unwrap_or_else(|| json!({}));
            let explicit_parent = args
                .get("parent_id")
                .and_then(Value::as_str)
                .map(|s| s.parse::<ContextNodeId>())
                .transpose()
                .map_err(|_| Error::bad("invalid parent_id"))?;
            let ext_id = ctx.ext.id.clone();

            let nid = ctx
                .app
                .db
                .write(
                    move |tx| {
                        let sess = session(tx, sid)?;
                        let parent = explicit_parent.or(sess.active_head);
                        let parent_ids: Vec<ContextNodeId> = parent.into_iter().collect();
                        let mut payload = json!({
                            "ext_id": ext_id,
                            "summary": summary,
                            "metadata": metadata,
                        });
                        if let Some(k) = kept_from {
                            payload["kept_from_node_id"] = json!(k);
                        }
                        if let Some(tb) = tokens_before {
                            payload["tokens_before"] = json!(tb);
                        }
                        let nid = crate::graph::insert_graph_node(
                            tx,
                            sid,
                            "checkpoint",
                            &parent_ids,
                            &payload,
                            true,
                            true,
                            None,
                        )?;
                        Ok((nid, session(tx, sid)?))
                    },
                    move |s, (nid, updated)| {
                        // Do NOT bump `reset_gen` here: appending a checkpoint onto the current
                        // active branch does not supersede in-flight codemode tasks on this branch.
                        let view = s.bump_view_rev(sid);
                        s.streams
                            .publish_session(sid, "session.reset", json!({ "view": view }));
                        s.streams.publish_session(
                            sid,
                            "graph.updated",
                            json!({ "view": view, "node_id": nid, "kind": "checkpoint" }),
                        );
                        let sv = s.session_view(updated);
                        let data = json!(sv);
                        s.streams.publish_session(sid, "session.updated", data.clone());
                        s.publish_global("session.updated", data);
                        Ok(nid)
                    },
                )
                .await?;
            Ok(json!({ "id": nid }))
        }
        "session.writeCustom" => {
            ctx.require_perm("session.write_custom")?;
            let sid = ctx.resolve_sid(&args)?;
            let custom_type = args
                .get("custom_type")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("writeCustom requires custom_type"))?
                .to_owned();
            let data = args.get("data").cloned().unwrap_or_else(|| json!({}));
            let canvas_visible = args
                .get("canvas_visible")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let explicit_parent = args
                .get("parent_id")
                .and_then(Value::as_str)
                .map(|s| s.parse::<ContextNodeId>())
                .transpose()
                .map_err(|_| Error::bad("invalid parent_id"))?;
            let ext_id = ctx.ext.id.clone();

            let nid = ctx
                .app
                .db
                .write(
                    move |tx| {
                        let sess = session(tx, sid)?;
                        let parent = explicit_parent.or(sess.active_head);
                        let parent_ids: Vec<ContextNodeId> = parent.into_iter().collect();
                        let payload = json!({
                            "ext_id": ext_id,
                            "custom_type": custom_type,
                            "data": data,
                            "canvas_visible": canvas_visible,
                        });
                        // Attach onto active_head; custom nodes never alter active_context LLM
                        // items (zero Prompt Cache impact) while remaining strictly branch-scoped.
                        let nid = crate::graph::insert_graph_node(
                            tx,
                            sid,
                            "custom",
                            &parent_ids,
                            &payload,
                            false,
                            explicit_parent.is_none(),
                            None,
                        )?;
                        Ok(nid)
                    },
                    move |s, nid| {
                        if canvas_visible {
                            s.streams.publish_session(
                                sid,
                                "graph.updated",
                                json!({ "node_id": nid, "kind": "custom" }),
                            );
                        }
                        Ok(nid)
                    },
                )
                .await?;
            Ok(json!({ "id": nid }))
        }
        "session.emitEvent" => {
            ctx.require_perm("session.emit_event")?;
            let sid = ctx.resolve_sid(&args)?;
            let source = args
                .get("source")
                .and_then(Value::as_str)
                .unwrap_or(&ctx.ext.id)
                .to_owned();
            let event_type = args
                .get("event_type")
                .and_then(Value::as_str)
                .unwrap_or("event")
                .to_owned();
            let group_key = args
                .get("group_key")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let metadata = args.get("metadata").cloned().unwrap_or_else(|| json!({}));
            let wake = args.get("wake").and_then(Value::as_bool).unwrap_or(true);
            let idem = args
                .get("idempotency_key")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let content = match args.get("content") {
                Some(Value::String(s)) => json!([{ "type": "text", "text": s }]),
                Some(Value::Array(arr)) => Value::Array(arr.clone()),
                _ => json!([{ "type": "text", "text": "" }]),
            };
            let input = crate::store::ExternalEventInput {
                source,
                event_type,
                group_key,
                notify: true,
                metadata: Some(metadata),
                content,
                idempotency_key: idem,
            };
            let app_for_wake = ctx.app.clone();
            let id = ctx
                .app
                .db
                .write(
                    move |tx| crate::store::insert_external_event(tx, sid, input),
                    move |s, outcome| {
                        let id = match outcome {
                            crate::store::Enqueued::Created(id) => {
                                s.item_saved(sid, id)?;
                                if wake {
                                    s.wake_waiters(sid);
                                    if !s.closing
                                        && !s.active.contains_key(&sid)
                                        && s.presence.remote_owner(sid).is_none()
                                        && session(&s.conn, sid)
                                            .is_ok_and(|cur| cur.status == crate::store::SessionStatus::Idle)
                                    {
                                        if let Some(pending) = s.pending_wakes.get_mut(&sid) {
                                            pending.again = true;
                                        } else {
                                            s.pending_wakes.insert(
                                                sid,
                                                crate::store::PendingWake {
                                                    ticket: id,
                                                    again: false,
                                                },
                                            );
                                            app_for_wake.wake(sid, id);
                                        }
                                    }
                                }
                                id
                            }
                            crate::store::Enqueued::Existing(id) => id,
                        };
                        Ok(id)
                    },
                )
                .await?;
            Ok(json!({ "id": id }))
        }
        "mygo.request" => {
            ctx.require_perm("mygo.api")?;
            let path = args
                .get("path")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("mygo.request requires path"))?;
            if !path.starts_with('/') {
                return Err(Error::bad("mygo.request path must start with '/'"));
            }
            let method_str = args
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or("GET")
                .to_ascii_uppercase();
            let method: Method = method_str
                .parse()
                .map_err(|_| Error::bad(format!("invalid HTTP method: {method_str}")))?;
            let router = ctx
                .app
                .internal_router
                .upgrade()
                .ok_or_else(|| Error::internal("internal router unavailable"))?;
            let mut builder = Request::builder().method(method).uri(path);
            // Mark request as coming from sandbox/extension so anti-privilege-escalation checks block self-approval!
            builder = builder.header(SANDBOX_HEADER, "1");
            if let Some(hdrs) = args.get("headers").and_then(Value::as_object) {
                for (k, v) in hdrs {
                    if k.eq_ignore_ascii_case(SANDBOX_HEADER) {
                        continue;
                    }
                    if let (Ok(hn), Some(vs)) = (HeaderName::from_bytes(k.as_bytes()), v.as_str())
                        && let Ok(hv) = HeaderValue::from_str(vs)
                    {
                        builder = builder.header(hn, hv);
                    }
                }
            }
            let body_bytes = match args.get("body") {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::String(s)) => s.as_bytes().to_vec(),
                Some(other) => {
                    builder = builder.header(header::CONTENT_TYPE, "application/json");
                    serde_json::to_vec(other)
                        .map_err(|e| Error::bad(format!("serialize request body failed: {e}")))?
                }
            };
            let req = builder
                .body(Body::from(body_bytes))
                .map_err(|e| Error::bad(format!("invalid internal request: {e}")))?;
            let resp = router
                .as_ref()
                .clone()
                .oneshot(req)
                .await
                .unwrap_or_else(|e| match e {});
            let status = resp.status().as_u16();
            let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
                .await
                .map_err(|e| Error::internal(format!("read internal response failed: {e}")))?;
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let body_val = serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text));
            Ok(json!({
                "status": status,
                "ok": (200..300).contains(&status),
                "body": body_val,
            }))
        }
        "service.start" => {
            ctx.require_perm("proc.service")?;
            let name = args
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("service.start requires name"))?
                .to_owned();
            let spec: StartServiceSpec = serde_json::from_value(
                args.get("spec").cloned().unwrap_or_else(|| json!({})),
            )
            .map_err(|e| Error::bad(format!("invalid service spec: {e}")))?;
            ctx.app
                .extensions
                .services
                .start(&ctx.app, ctx.ext.id.clone(), &ctx.ext.pin_node_id, name, spec)
                .await
        }
        "service.stop" => {
            ctx.require_perm("proc.service")?;
            let name = args
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("service.stop requires name"))?;
            let stopped = ctx.app.extensions.services.stop(&ctx.ext.id, name);
            Ok(json!({ "stopped": stopped }))
        }
        "service.status" => {
            ctx.require_perm("proc.service")?;
            if let Some(name) = args.get("name").and_then(Value::as_str) {
                Ok(serde_json::to_value(ctx.app.extensions.services.status(&ctx.ext.id, name))
                    .unwrap_or(Value::Null))
            } else {
                Ok(serde_json::to_value(ctx.app.extensions.services.list(Some(&ctx.ext.id)))
                    .unwrap_or_else(|_| json!([])))
            }
        }
        "service.send" => {
            ctx.require_perm("proc.service")?;
            let name = args
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::bad("service.send requires name"))?;
            let payload = args.get("payload").cloned().unwrap_or(Value::Null);
            ctx.app
                .extensions
                .services
                .send(&ctx.ext.id, name, payload)
                .await?;
            Ok(json!({ "sent": true }))
        }
        _ => Err(Error::bad(format!("unknown extension host op: {op}"))),
    }
}

/// Loads attachment metadata (id -> (mime_type, byte_len)) for a session without reading blob bytes.
fn load_attachment_meta(
    conn: &rusqlite::Connection,
    sid: SessionId,
) -> Result<HashMap<String, (String, i64)>> {
    let mut map = HashMap::new();
    let mut stmt = conn.prepare_cached(
        "SELECT a.id, a.mime_type, a.byte_len
         FROM attachments a
         JOIN item_attachments ia ON ia.attachment_id = a.id
         WHERE ia.session_id = ?1",
    )?;
    let mut rows = stmt.query([sid])?;
    while let Some(r) = rows.next()? {
        map.insert(r.get::<_, String>(0)?, (r.get::<_, String>(1)?, r.get::<_, i64>(2)?));
    }
    Ok(map)
}

/// Enriches attachment references inside a payload JSON with `{ attachment_id, mime_type, byte_len }`
/// while guaranteeing zero binary data is passed into QuickJS.
fn enrich_light_payload(val: &mut Value, meta: &HashMap<String, (String, i64)>) {
    match val {
        Value::Array(arr) => {
            for item in arr {
                enrich_light_payload(item, meta);
            }
        }
        Value::Object(map) => {
            if let Some(aid) = map.get("attachment_id").and_then(Value::as_str)
                && let Some((mime, len)) = meta.get(aid)
            {
                map.insert("mime_type".into(), json!(mime));
                map.insert("byte_len".into(), json!(len));
            }
            for (_, v) in map.iter_mut() {
                enrich_light_payload(v, meta);
            }
        }
        _ => {}
    }
}

/// Walks the active (or specified) branch in topological primary-parent-first order and returns
/// lightweight JSON node descriptors (zero binary blobs) for extensions like `compaction`.
fn read_branch_nodes_light(
    conn: &rusqlite::Connection,
    sid: SessionId,
    head_override: Option<ContextNodeId>,
    include_covered: bool,
) -> Result<Value> {
    let sess = session(conn, sid)?;
    let Some(head_id) = head_override.or(sess.active_head) else {
        return Ok(Value::Array(vec![]));
    };
    let att_meta = load_attachment_meta(conn, sid)?;

    if !include_covered {
        let Some(proj) = crate::graph::project_branch(conn, sid, head_id)? else {
            return Ok(Value::Array(vec![]));
        };
        let mut out = Vec::with_capacity(proj.entries.len());
        for entry in proj.entries {
            let nid = entry.node_id();
            if let Some(row) = load_single_light_node(conn, sid, nid, &att_meta)? {
                out.push(row);
            }
        }
        return Ok(Value::Array(out));
    }

    // Full topological order along ancestors of `head_id` including nodes covered by prior checkpoints.
    let topo = crate::graph::branch_ancestor_topo(conn, sid, head_id)?;
    let mut out = Vec::with_capacity(topo.len());
    for nid in topo {
        if let Some(row) = load_single_light_node(conn, sid, nid, &att_meta)? {
            out.push(row);
        }
    }
    Ok(Value::Array(out))
}

fn load_single_light_node(
    conn: &rusqlite::Connection,
    sid: SessionId,
    nid: ContextNodeId,
    att_meta: &HashMap<String, (String, i64)>,
) -> Result<Option<Value>> {
    let row: Option<(String, Option<ItemId>, Option<String>, String)> = conn
        .prepare_cached(
            "SELECT kind, item_id, turn_group_id, payload
             FROM context_nodes WHERE id=?1 AND session_id=?2",
        )?
        .query_row(params![nid, sid], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .optional()?;
    let Some((kind, item_id, turn_group_id, node_payload_str)) = row else {
        return Ok(None);
    };
    if kind == "message_item"
        && let Some(iid) = item_id
    {
        let item_row: Option<(String, Value, Option<ItemId>)> = conn
            .prepare_cached(
                "SELECT kind, payload, codemode_call_item_id FROM items WHERE id=?1 AND session_id=?2",
            )?
            .query_row(params![iid, sid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?;
        if let Some((ikind, mut payload, cm_call)) = item_row {
            enrich_light_payload(&mut payload, att_meta);
            return Ok(Some(json!({
                "node_id": nid,
                "kind": "message_item",
                "item_id": iid,
                "item_kind": ikind,
                "turn_group_id": turn_group_id,
                "codemode_call_item_id": cm_call,
                "created_at": iid.timestamp_ms(),
                "payload": payload,
            })));
        }
    }
    let mut payload: Value = serde_json::from_str(&node_payload_str).unwrap_or_else(|_| json!({}));
    enrich_light_payload(&mut payload, att_meta);
    Ok(Some(json!({
        "node_id": nid,
        "kind": kind,
        "item_id": Value::Null,
        "item_kind": Value::Null,
        "turn_group_id": turn_group_id,
        "created_at": nid.timestamp_ms(),
        "payload": payload,
    })))
}

fn read_custom_nodes_light(
    conn: &rusqlite::Connection,
    sid: SessionId,
    custom_type: Option<&str>,
) -> Result<Value> {
    let sess = session(conn, sid)?;
    let Some(head_id) = sess.active_head else {
        return Ok(Value::Array(vec![]));
    };
    let Some(proj) = crate::graph::project_branch(conn, sid, head_id)? else {
        return Ok(Value::Array(vec![]));
    };
    let mut out = Vec::new();
    let mut stmt = conn.prepare_cached(
        "SELECT payload FROM context_nodes WHERE id=?1 AND session_id=?2 AND kind='custom'",
    )?;
    for nid in proj.custom_nodes {
        if let Some(raw) = stmt
            .query_row(params![nid, sid], |r| r.get::<_, String>(0))
            .optional()?
        {
            let payload: Value = serde_json::from_str(&raw).unwrap_or_else(|_| json!({}));
            if let Some(want) = custom_type
                && payload.get("custom_type").and_then(Value::as_str) != Some(want)
            {
                continue;
            }
            out.push(json!({
                "node_id": nid,
                "created_at": nid.timestamp_ms(),
                "payload": payload,
            }));
        }
    }
    Ok(Value::Array(out))
}

fn read_history_light(
    conn: &rusqlite::Connection,
    sid: SessionId,
    ids: &[String],
    q: Option<&str>,
    kinds: &[String],
    limit: usize,
    all_branches: bool,
) -> Result<Value> {
    let att_meta = load_attachment_meta(conn, sid)?;
    let q_lower = q.map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty());

    let mut out = Vec::new();
    if !ids.is_empty() {
        let mut stmt = conn.prepare_cached(
            "SELECT id, kind, payload, codemode_call_item_id FROM items WHERE session_id=?1 AND id=?2",
        )?;
        for id_str in ids.iter().take(limit) {
            if let Ok(iid) = id_str.parse::<ItemId>()
                && let Some((id, kind, mut payload, cm)) = stmt
                    .query_row(params![sid, iid], |r| {
                        Ok((
                            r.get::<_, ItemId>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, Value>(2)?,
                            r.get::<_, Option<ItemId>>(3)?,
                        ))
                    })
                    .optional()?
            {
                enrich_light_payload(&mut payload, &att_meta);
                out.push(format_history_row(id, kind, payload, cm, &att_meta));
            }
        }
        return Ok(Value::Array(out));
    }

    let sql = if all_branches {
        "SELECT id, kind, payload, codemode_call_item_id FROM items WHERE session_id=?1 ORDER BY id DESC"
    } else {
        "SELECT i.id, i.kind, i.payload, i.codemode_call_item_id
         FROM active_context ac
         JOIN items i ON i.id = ac.item_id AND i.session_id = ac.session_id
         WHERE ac.session_id = ?1
         ORDER BY ac.position DESC"
    };
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = stmt.query([sid])?;
    while let Some(r) = rows.next()? {
        let id: ItemId = r.get(0)?;
        let kind: String = r.get(1)?;
        if !kinds.is_empty() && !kinds.iter().any(|k| k == &kind) {
            continue;
        }
        let mut payload: Value = r.get(2)?;
        if let Some(ref needle) = q_lower {
            let hay = payload.to_string().to_ascii_lowercase();
            if !hay.contains(needle) {
                continue;
            }
        }
        let cm: Option<ItemId> = r.get(3)?;
        enrich_light_payload(&mut payload, &att_meta);
        out.push(format_history_row(id, kind, payload, cm, &att_meta));
        if out.len() >= limit {
            break;
        }
    }
    out.reverse();
    Ok(Value::Array(out))
}

fn format_history_row(
    id: ItemId,
    kind: String,
    payload: Value,
    cm: Option<ItemId>,
    att_meta: &HashMap<String, (String, i64)>,
) -> Value {
    let mut att_ids = std::collections::HashSet::new();
    crate::cluster::ledger::collect_attachment_ids_from_value(&payload, &mut att_ids);
    let attachments: Vec<Value> = att_ids
        .into_iter()
        .map(|aid| {
            let (mime, len) = att_meta
                .get(aid.as_str())
                .cloned()
                .unwrap_or_else(|| (String::new(), 0));
            json!({ "attachment_id": aid, "mime_type": mime, "byte_len": len })
        })
        .collect();
    let mut obj = Map::new();
    obj.insert("id".into(), json!(id));
    obj.insert("kind".into(), json!(kind));
    obj.insert("created_at".into(), json!(id.timestamp_ms()));
    obj.insert("codemode_call_item_id".into(), json!(cm));
    obj.insert("payload".into(), payload);
    obj.insert("attachments".into(), Value::Array(attachments));
    Value::Object(obj)
}
