use crate::{Error, Result};
use axum::body::Bytes;
use rquickjs::Ctx;
use std::{
    collections::{BTreeMap, HashMap},
    sync::OnceLock,
};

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
      readMessages(opts) { return callHost('branch.readMessages', opts || {}); },
      readCustomMessages(customType, opts) { return callHost('branch.readCustomMessages', { ...opts, custom_type: customType ?? null }); },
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

fn normalize_esm_to_cjs(src: &str) -> String {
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

pub(super) const MAX_BYTECODE_CACHE_ENTRIES: usize = 32;

pub(super) struct CompiledExt {
    pub(super) js_modules: HashMap<String, std::result::Result<Box<[u8]>, String>>,
    pub(super) json_files: HashMap<String, String>,
}

impl CompiledExt {
    pub(super) fn compile(ctx: &Ctx<'_>, files: &BTreeMap<String, Bytes>) -> Self {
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
                let compiled = crate::js_runtime::compile_factory_with(ctx, &wrapped, false)
                    .map_err(|e| crate::js_runtime::describe(ctx, e));
                js_modules.insert(path.clone(), compiled);
            }
        }
        Self {
            js_modules,
            json_files,
        }
    }

    pub(super) fn has_file(&self, path: &str) -> bool {
        self.js_modules.contains_key(path) || self.json_files.contains_key(path)
    }
}

pub(super) fn bootstrap_bytecode(ctx: &Ctx<'_>) -> Result<&'static [u8]> {
    static CACHE: OnceLock<std::result::Result<Box<[u8]>, String>> = OnceLock::new();
    CACHE
        .get_or_init(|| {
            crate::js_runtime::compile_factory(ctx, EXT_BOOTSTRAP_JS)
                .map_err(|e| crate::js_runtime::describe(ctx, e))
        })
        .as_deref()
        .map_err(|e| Error::internal(format!("ext bootstrap compile failed: {e}")))
}
