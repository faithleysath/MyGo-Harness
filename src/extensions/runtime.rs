use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use axum::{
    body::Body,
    http::{HeaderName, HeaderValue, Method, Request, header},
};
use rquickjs::{Context, Ctx, Function, Runtime, Value as JsValue};
use rusqlite::OptionalExtension;
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tower::ServiceExt;

use crate::{
    App, Error, Result,
    id::{BranchId, CommitId, ItemId},
    store::branch,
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
    branch: Object.freeze({
      id: meta.branch_id || null,
      readCommits(opts) { return callHost('branch.readCommits', opts || {}); },
      readCustomCommits(customType) { return callHost('branch.readCustomCommits', { custom_type: customType ?? null }); },
      readHistory(opts) { return callHost('branch.readHistory', opts || {}); },
      writeCheckpoint(opts) { return callHost('branch.writeCheckpoint', opts || {}); },
      writeCustom(opts) { return callHost('branch.writeCustom', opts || {}); },
      emitEvent(opts) { return callHost('branch.emitEvent', opts || {}); },
    }),
    mygo: Object.freeze({
      request(path, opts) {
        const cfg = typeof path === 'string' ? Object.assign({}, opts || {}, { path }) : (path || {});
        return callHost('mygo.request', cfg);
      },
    }),
    http: Object.freeze({
      request(url, opts) {
        const cfg = typeof url === 'string' ? Object.assign({}, opts || {}, { url }) : (url || {});
        return callHost('http.request', cfg);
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
                    .map_err(|e| crate::codemode::vm::describe(ctx, e));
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
                .map_err(|e| crate::codemode::vm::describe(ctx, e))
        })
        .as_deref()
        .map_err(|e| Error::internal(format!("ext bootstrap compile failed: {e}")))
}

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
        self.methods_cache
            .lock()
            .unwrap()
            .insert(key, names.clone());
        Ok(names)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "extension hook invocation passes app, extension, hook name, payload, and timeout explicitly"
    )]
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
            .invoke_raw(app, ext, entry_path, hook_name, vec![arg], bid, timeout, 0)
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

    #[allow(
        clippy::too_many_arguments,
        reason = "extension tool invocation passes app, extension, tool name, args, and context explicitly"
    )]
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
            entry_path,
            method,
            args,
            bid,
            DEFAULT_TOOL_TIMEOUT,
            0,
        )
        .await
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "extension HTTP route invocation passes app, extension, method, path, and request payload explicitly"
    )]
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
            entry_path,
            "handle",
            vec![req_obj],
            None,
            timeout,
            0,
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
        self.invoke_raw(app, ext, entry_path, export_name, args, None, timeout, 0)
            .await
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "low-level QuickJS invocation entrypoint forwarding all runtime execution parameters"
    )]
    pub async fn invoke_raw(
        &self,
        app: &App,
        ext: &LoadedExtension,
        entry_path: &str,
        export_name: &str,
        args: Vec<Value>,
        bid: Option<BranchId>,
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
            "branch_id": bid.map(|b| b.to_string()),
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
            bid,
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
                            tokio::time::timeout(remain, dispatch_host_op(&host_c, &op, args_val))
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
                        crate::codemode::vm::describe(&ctx, e)
                    ))
                })?;
                let _: JsValue = bootstrap.call((meta_json,)).map_err(|e| {
                    Error::internal(format!(
                        "ext bootstrap init failed: {}",
                        crate::codemode::vm::describe(&ctx, e)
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
                                crate::codemode::vm::describe(&ctx, e)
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

struct ExtHostContext {
    app: App,
    ext: LoadedExtension,
    bid: Option<BranchId>,
    scratch: Arc<ScratchStore>,
    private_db: Arc<PrivateDbManager>,
    #[allow(
        dead_code,
        reason = "tracked in host context for re-entrant extension invocation depth limiting"
    )]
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

    fn resolve_bid(&self, args: &Value) -> Result<BranchId> {
        if let Some(s) = args.get("branch_id").and_then(Value::as_str) {
            return s.parse().map_err(|_| Error::bad("invalid branch_id"));
        }
        self.bid
            .ok_or_else(|| Error::bad("branch_id is required outside a branch context"))
    }
}

fn req_str<'a>(args: &'a Value, field: &str, op: &str) -> Result<&'a str> {
    args.get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| Error::bad(format!("{op} requires {field}")))
}

fn opt_str_vec(args: &Value, field: &str) -> Vec<String> {
    args.get(field)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

fn opt_commit_id(args: &Value, field: &str) -> Result<Option<CommitId>> {
    args.get(field)
        .and_then(Value::as_str)
        .map(|s| s.parse::<CommitId>())
        .transpose()
        .map_err(|_| Error::bad(format!("invalid {field}")))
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
        op if op.starts_with("scratch.") || op.starts_with("kv.") || op.starts_with("db.") => {
            dispatch_storage_op(ctx, op, args).await
        }
        op if op.starts_with("branch.") => dispatch_branch_op(ctx, op, args).await,
        "mygo.request" => dispatch_mygo_request(ctx, args).await,
        "http.request" => dispatch_ext_http_request(ctx, args).await,
        op if op.starts_with("service.") => dispatch_service_op(ctx, op, args).await,
        _ => Err(Error::bad(format!("unknown extension host op: {op}"))),
    }
}

#[inline(never)]
async fn dispatch_storage_op(ctx: &ExtHostContext, op: &str, args: Value) -> Result<Value> {
    match op {
        "scratch.get" => {
            let bid = ctx.resolve_bid(&args)?;
            let key = req_str(&args, "key", op)?;
            Ok(ctx
                .scratch
                .get(bid, &ctx.ext.id, key)
                .unwrap_or(Value::Null))
        }
        "scratch.set" => {
            let bid = ctx.resolve_bid(&args)?;
            let key = req_str(&args, "key", op)?.to_owned();
            let val = args.get("value").cloned().unwrap_or(Value::Null);
            ctx.scratch.set(bid, &ctx.ext.id, key, val)?;
            Ok(Value::Bool(true))
        }
        "scratch.delete" => {
            let bid = ctx.resolve_bid(&args)?;
            ctx.scratch
                .delete(bid, &ctx.ext.id, req_str(&args, "key", op)?);
            Ok(Value::Bool(true))
        }
        "kv.get" | "kv.set" | "kv.delete" | "kv.list" => {
            ctx.require_perm("storage.kv")?;
            let ext_id = ctx.ext.id.clone();
            match op {
                "kv.get" => {
                    let key = req_str(&args, "key", op)?.to_owned();
                    Ok(storage::kv_get(&ctx.app.db, ext_id, key)
                        .await?
                        .unwrap_or(Value::Null))
                }
                "kv.set" => {
                    let key = req_str(&args, "key", op)?.to_owned();
                    let val = args.get("value").cloned().unwrap_or(Value::Null);
                    storage::kv_set(&ctx.app.db, ext_id, key, val).await?;
                    Ok(Value::Bool(true))
                }
                "kv.delete" => {
                    let key = req_str(&args, "key", op)?.to_owned();
                    storage::kv_delete(&ctx.app.db, ext_id, key).await?;
                    Ok(Value::Bool(true))
                }
                _ => {
                    let prefix = args
                        .get("prefix")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let pairs = storage::kv_list(&ctx.app.db, ext_id, prefix).await?;
                    Ok(Value::Array(
                        pairs
                            .into_iter()
                            .map(|(k, v)| json!({ "key": k, "value": v }))
                            .collect(),
                    ))
                }
            }
        }
        "db.exec" | "db.query" => {
            ctx.require_perm("storage.db")?;
            let sql = req_str(&args, "sql", op)?.to_owned();
            let params_json = args
                .get("params")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if op == "db.exec" {
                ctx.private_db
                    .exec(ctx.ext.id.clone(), sql, params_json)
                    .await
            } else {
                Ok(Value::Array(
                    ctx.private_db
                        .query(ctx.ext.id.clone(), sql, params_json)
                        .await?,
                ))
            }
        }
        _ => Err(Error::bad(format!("unknown extension host op: {op}"))),
    }
}

#[inline(never)]
async fn dispatch_branch_op(ctx: &ExtHostContext, op: &str, args: Value) -> Result<Value> {
    let bid = ctx.resolve_bid(&args)?;
    match op {
        "branch.readCommits" => {
            ctx.require_perm("branch.read_raw")?;
            let include_covered = args
                .get("include_covered")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let head_override = opt_commit_id(&args, "head_id")?;
            ctx.app
                .db
                .call(move |s| {
                    read_branch_commits_light(&s.conn, bid, head_override, include_covered)
                })
                .await
        }
        "branch.readCustomCommits" => {
            ctx.require_perm("branch.read_raw")?;
            let custom_type = args
                .get("custom_type")
                .and_then(Value::as_str)
                .map(str::to_owned);
            ctx.app
                .db
                .call(move |s| read_custom_commits_light(&s.conn, bid, custom_type.as_deref()))
                .await
        }
        "branch.readHistory" => {
            ctx.require_perm("branch.read_raw")?;
            let ids = opt_str_vec(&args, "ids");
            let kinds = opt_str_vec(&args, "kinds");
            let q = args.get("q").and_then(Value::as_str).map(str::to_owned);
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(50)
                .clamp(1, 200) as usize;
            let all_branches = args
                .get("all_branches")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            ctx.app
                .db
                .call(move |s| {
                    read_history_light(
                        &s.conn,
                        bid,
                        &ids,
                        q.as_deref(),
                        &kinds,
                        limit,
                        all_branches,
                    )
                })
                .await
        }
        "branch.writeCheckpoint" => {
            ctx.require_perm("branch.write_checkpoint")?;
            let summary = req_str(&args, "summary", "writeCheckpoint")?.to_owned();
            let kept_from = args
                .get("kept_from_commit_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let tokens_before = args.get("tokens_before").and_then(Value::as_i64);
            let metadata = args.get("metadata").cloned().unwrap_or_else(|| json!({}));
            let explicit_parent = opt_commit_id(&args, "parent_id")?;
            let ext_id = ctx.ext.id.clone();

            let cid = ctx
                .app
                .db
                .write(
                    move |tx| {
                        let parent_ids: Vec<_> = explicit_parent
                            .or(branch(tx, bid)?.head_commit_id)
                            .into_iter()
                            .collect();
                        let mut payload =
                            json!({ "ext_id": ext_id, "summary": summary, "metadata": metadata });
                        if let Some(k) = kept_from {
                            payload["kept_from_commit_id"] = json!(k);
                        }
                        if let Some(tb) = tokens_before {
                            payload["tokens_before"] = json!(tb);
                        }
                        let cid = crate::graph::insert_commit(
                            tx,
                            "checkpoint",
                            &parent_ids,
                            &payload,
                            true,
                            Some(bid),
                            None,
                        )?;
                        Ok((cid, branch(tx, bid)?))
                    },
                    move |s, (cid, updated)| {
                        let view = s.bump_view_rev(bid);
                        s.streams
                            .publish_branch(bid, "branch.reset", json!({ "view": view }));
                        s.publish_global(
                            "graph.changed",
                            json!({ "branch_id": bid, "commit_id": cid, "kind": "checkpoint" }),
                        );
                        s.publish_branch_updated(bid, updated);
                        Ok(cid)
                    },
                )
                .await?;
            Ok(json!({ "id": cid }))
        }
        "branch.writeCustom" => {
            ctx.require_perm("branch.write_custom")?;
            let custom_type = req_str(&args, "custom_type", "writeCustom")?.to_owned();
            let data = args.get("data").cloned().unwrap_or_else(|| json!({}));
            let canvas_visible = args
                .get("canvas_visible")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let explicit_parent = opt_commit_id(&args, "parent_id")?;
            let ext_id = ctx.ext.id.clone();

            let cid = ctx
                .app
                .db
                .write(
                    move |tx| {
                        let parent_ids: Vec<_> = explicit_parent
                            .or(branch(tx, bid)?.head_commit_id)
                            .into_iter()
                            .collect();
                        let payload = json!({
                            "ext_id": ext_id,
                            "custom_type": custom_type,
                            "data": data,
                            "canvas_visible": canvas_visible,
                        });
                        crate::graph::insert_commit(
                            tx,
                            "custom",
                            &parent_ids,
                            &payload,
                            false,
                            explicit_parent.is_none().then_some(bid),
                            None,
                        )
                    },
                    move |s, cid| {
                        if canvas_visible {
                            s.publish_global(
                                "graph.changed",
                                json!({ "branch_id": bid, "commit_id": cid, "kind": "custom" }),
                            );
                        }
                        Ok(cid)
                    },
                )
                .await?;
            Ok(json!({ "id": cid }))
        }
        "branch.emitEvent" => {
            ctx.require_perm("branch.emit_event")?;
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
            let idempotency_key = args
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
                idempotency_key,
            };
            let app_for_wake = ctx.app.clone();
            let id = ctx
                .app
                .db
                .write(
                    move |tx| crate::store::insert_external_event(tx, bid, input),
                    move |s, outcome| {
                        let id = match outcome {
                            crate::store::Enqueued::Created(id) => {
                                s.item_saved(bid, id)?;
                                if wake {
                                    s.wake_waiters(bid);
                                    if !s.closing
                                        && !s.active.contains_key(&bid)
                                        && s.presence.remote_owner(bid).is_none()
                                        && branch(&s.conn, bid).is_ok_and(|cur| {
                                            cur.status == crate::store::BranchStatus::Idle
                                        })
                                    {
                                        if let Some(pending) = s.pending_wakes.get_mut(&bid) {
                                            pending.again = true;
                                        } else {
                                            s.pending_wakes.insert(
                                                bid,
                                                crate::store::PendingWake {
                                                    ticket: id,
                                                    again: false,
                                                },
                                            );
                                            app_for_wake.wake(bid, id);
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
        _ => Err(Error::bad(format!("unknown extension host op: {op}"))),
    }
}

#[inline(never)]
async fn dispatch_ext_http_request(ctx: &ExtHostContext, args: Value) -> Result<Value> {
    ctx.require_perm("http.outbound")?;
    let url = req_str(&args, "url", "http.request")?;
    if !url.starts_with("https://") && !url.starts_with("http://") {
        return Err(Error::bad("http.request url must start with http:// or https://"));
    }
    let method_str = args
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("GET")
        .to_ascii_uppercase();
    let method: reqwest::Method = method_str
        .parse()
        .map_err(|_| Error::bad(format!("invalid HTTP method: {method_str}")))?;
    let timeout_ms = args
        .get("timeout_ms")
        .and_then(Value::as_u64)
        .unwrap_or(15_000)
        .clamp(500, 30_000);

    let mut req = ctx
        .app
        .client
        .request(method, url)
        .timeout(Duration::from_millis(timeout_ms));
    if let Some(headers) = args.get("headers").and_then(Value::as_object) {
        for (k, v) in headers {
            if let Some(sv) = v.as_str() {
                req = req.header(k.as_str(), sv);
            }
        }
    }
    if let Some(body) = args.get("body")
        && !body.is_null()
    {
        if let Some(s) = body.as_str() {
            req = req.body(s.to_owned());
        } else {
            let encoded = serde_json::to_string(body)
                .map_err(|e| Error::bad(format!("serialize http body failed: {e}")))?;
            req = req
                .header("content-type", "application/json")
                .body(encoded);
        }
    }
    let resp = req
        .send()
        .await
        .map_err(|e| Error::bad(format!("http.request failed: {e}")))?;
    let status = resp.status().as_u16();
    let ok = resp.status().is_success();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| Error::bad(format!("http.request body read failed: {e}")))?;
    if bytes.len() > 2 * 1024 * 1024 {
        return Err(Error::bad("http.request response exceeds 2 MiB"));
    }
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let parsed_json = serde_json::from_str::<Value>(&text).ok();
    Ok(json!({
        "status": status,
        "ok": ok,
        "text": text,
        "json": parsed_json,
    }))
}

#[inline(never)]
async fn dispatch_mygo_request(ctx: &ExtHostContext, args: Value) -> Result<Value> {
    ctx.require_perm("mygo.api")?;
    let path = req_str(&args, "path", "mygo.request")?;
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
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(SANDBOX_HEADER, "1");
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
    Ok(json!({ "status": status, "ok": (200..300).contains(&status), "body": body_val }))
}

#[inline(never)]
async fn dispatch_service_op(ctx: &ExtHostContext, op: &str, args: Value) -> Result<Value> {
    ctx.require_perm("proc.service")?;
    let services = &ctx.app.extensions.services;
    match op {
        "service.start" => {
            let name = req_str(&args, "name", op)?.to_owned();
            let spec: StartServiceSpec =
                serde_json::from_value(args.get("spec").cloned().unwrap_or_else(|| json!({})))
                    .map_err(|e| Error::bad(format!("invalid service spec: {e}")))?;
            services
                .start(
                    &ctx.app,
                    ctx.ext.id.clone(),
                    &ctx.ext.pin_node_id,
                    name,
                    spec,
                )
                .await
        }
        "service.stop" => {
            let stopped = services.stop(&ctx.ext.id, req_str(&args, "name", op)?);
            Ok(json!({ "stopped": stopped }))
        }
        "service.status" => {
            if let Some(name) = args.get("name").and_then(Value::as_str) {
                Ok(serde_json::to_value(services.status(&ctx.ext.id, name)).unwrap_or(Value::Null))
            } else {
                Ok(serde_json::to_value(services.list(Some(&ctx.ext.id)))
                    .unwrap_or_else(|_| json!([])))
            }
        }
        "service.send" => {
            let payload = args.get("payload").cloned().unwrap_or(Value::Null);
            services
                .send(&ctx.ext.id, req_str(&args, "name", op)?, payload)
                .await?;
            Ok(json!({ "sent": true }))
        }
        _ => Err(Error::bad(format!("unknown extension host op: {op}"))),
    }
}

/// Loads attachment metadata `(mime_type, byte_len)` for referenced attachment IDs without reading blob bytes.
fn load_attachment_meta_for(
    conn: &rusqlite::Connection,
    ids: &HashSet<crate::id::AttachmentId>,
) -> Result<HashMap<String, (String, i64)>> {
    let mut map = HashMap::new();
    if ids.is_empty() {
        return Ok(map);
    }
    let mut stmt =
        conn.prepare_cached("SELECT mime_type, byte_len FROM attachments WHERE id=?1")?;
    for aid in ids {
        if let Some((mime, len)) = stmt
            .query_row([aid], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
            .optional()?
        {
            map.insert(aid.to_string(), (mime, len));
        }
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

/// Walks the branch in topological primary-parent-first order and returns lightweight JSON
/// commit descriptors (zero binary blobs) for extensions like `compaction`.
fn read_branch_commits_light(
    conn: &rusqlite::Connection,
    bid: BranchId,
    head_override: Option<CommitId>,
    include_covered: bool,
) -> Result<Value> {
    let br = branch(conn, bid)?;
    let Some(head_id) = head_override.or(br.head_commit_id) else {
        return Ok(Value::Array(vec![]));
    };

    let commit_ids: Vec<CommitId> = if !include_covered {
        let Some(proj) = crate::graph::project_branch(conn, head_id)? else {
            return Ok(Value::Array(vec![]));
        };
        proj.entries.into_iter().map(|e| e.commit_id()).collect()
    } else {
        crate::graph::branch_ancestor_topo(conn, head_id)?
    };
    let mut out = Vec::with_capacity(commit_ids.len());
    for cid in commit_ids {
        if let Some(row) = load_single_light_commit(conn, cid)? {
            out.push(row);
        }
    }
    Ok(Value::Array(out))
}

fn load_single_light_commit(conn: &rusqlite::Connection, cid: CommitId) -> Result<Option<Value>> {
    let row: Option<(String, Option<ItemId>, Option<String>, String)> = conn
        .prepare_cached("SELECT kind, item_id, turn_id, payload FROM commits WHERE id=?1")?
        .query_row([cid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .optional()?;
    let Some((kind, item_id, turn_id, payload_str)) = row else {
        return Ok(None);
    };
    if kind == "message_item"
        && let Some(iid) = item_id
    {
        let item_row: Option<(String, Value, Option<ItemId>)> = conn
            .prepare_cached("SELECT kind, payload, codemode_call_item_id FROM items WHERE id=?1")?
            .query_row([iid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?;
        if let Some((ikind, mut payload, cm_call)) = item_row {
            let mut att_ids = HashSet::new();
            crate::cluster::ledger::collect_attachment_ids_from_value(&payload, &mut att_ids);
            let att_meta = load_attachment_meta_for(conn, &att_ids)?;
            enrich_light_payload(&mut payload, &att_meta);
            return Ok(Some(json!({
                "commit_id": cid,
                "kind": "message_item",
                "item_id": iid,
                "item_kind": ikind,
                "turn_id": turn_id,
                "codemode_call_item_id": cm_call,
                "created_at": iid.timestamp_ms(),
                "payload": payload,
            })));
        }
    }
    let mut payload: Value = serde_json::from_str(&payload_str).unwrap_or_else(|_| json!({}));
    let mut att_ids = HashSet::new();
    crate::cluster::ledger::collect_attachment_ids_from_value(&payload, &mut att_ids);
    let att_meta = load_attachment_meta_for(conn, &att_ids)?;
    enrich_light_payload(&mut payload, &att_meta);
    Ok(Some(json!({
        "commit_id": cid,
        "kind": kind,
        "item_id": Value::Null,
        "item_kind": Value::Null,
        "turn_id": turn_id,
        "created_at": cid.timestamp_ms(),
        "payload": payload,
    })))
}

fn read_custom_commits_light(
    conn: &rusqlite::Connection,
    bid: BranchId,
    custom_type: Option<&str>,
) -> Result<Value> {
    let br = branch(conn, bid)?;
    let Some(head_id) = br.head_commit_id else {
        return Ok(Value::Array(vec![]));
    };
    let Some(proj) = crate::graph::project_branch(conn, head_id)? else {
        return Ok(Value::Array(vec![]));
    };
    let mut out = Vec::new();
    let mut stmt =
        conn.prepare_cached("SELECT payload FROM commits WHERE id=?1 AND kind='custom'")?;
    for cid in proj.custom_commits {
        if let Some(raw) = stmt
            .query_row([cid], |r| r.get::<_, String>(0))
            .optional()?
        {
            let payload: Value = serde_json::from_str(&raw).unwrap_or_else(|_| json!({}));
            if let Some(want) = custom_type
                && payload.get("custom_type").and_then(Value::as_str) != Some(want)
            {
                continue;
            }
            out.push(json!({
                "commit_id": cid,
                "created_at": cid.timestamp_ms(),
                "payload": payload,
            }));
        }
    }
    Ok(Value::Array(out))
}

fn read_history_light(
    conn: &rusqlite::Connection,
    bid: BranchId,
    ids: &[String],
    q: Option<&str>,
    kinds: &[String],
    limit: usize,
    all_branches: bool,
) -> Result<Value> {
    let q_lower = q
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());

    let mut out = Vec::new();
    if !ids.is_empty() {
        let mut stmt = conn.prepare_cached(
            "SELECT id, kind, payload, codemode_call_item_id FROM items WHERE id=?1",
        )?;
        for id_str in ids.iter().take(limit) {
            if let Ok(iid) = id_str.parse::<ItemId>()
                && let Some((id, kind, mut payload, cm)) = stmt
                    .query_row([iid], |r| {
                        Ok((
                            r.get::<_, ItemId>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, Value>(2)?,
                            r.get::<_, Option<ItemId>>(3)?,
                        ))
                    })
                    .optional()?
            {
                let mut att_ids = HashSet::new();
                crate::cluster::ledger::collect_attachment_ids_from_value(&payload, &mut att_ids);
                let att_meta = load_attachment_meta_for(conn, &att_ids)?;
                enrich_light_payload(&mut payload, &att_meta);
                out.push(format_history_row(id, kind, payload, cm, &att_meta));
            }
        }
        return Ok(Value::Array(out));
    }

    let sql = if all_branches {
        "SELECT id, kind, payload, codemode_call_item_id FROM items ORDER BY id DESC"
    } else {
        "SELECT i.id, i.kind, i.payload, i.codemode_call_item_id
         FROM branch_context bc
         JOIN items i ON i.id = bc.item_id
         WHERE bc.branch_id = ?1
         ORDER BY bc.position DESC"
    };
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = if all_branches {
        stmt.query([])?
    } else {
        stmt.query([bid])?
    };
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
        let mut att_ids = HashSet::new();
        crate::cluster::ledger::collect_attachment_ids_from_value(&payload, &mut att_ids);
        let att_meta = load_attachment_meta_for(conn, &att_ids)?;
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
    let mut att_ids = HashSet::new();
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
