use mygo_state::{Error::Invalid, Result, valid_type};
use serde_json::Value as V;
use std::collections::BTreeSet;

pub fn adapter(source: &str, event: V) -> Option<V> {
    use rquickjs::{Context, Function, Module, Runtime};
    let rt = Runtime::new().ok()?;
    rt.set_memory_limit(16 << 20);
    rt.set_max_stack_size(512 << 10);
    let started = std::time::Instant::now();
    rt.set_interrupt_handler(Some(Box::new(move || started.elapsed().as_millis() > 500)));
    let context = Context::full(&rt).ok()?;
    context.with(|ctx| {
        let (module, promise) = Module::declare(ctx.clone(), "backend.js", source)
            .ok()?
            .eval()
            .ok()?;
        promise.finish::<()>().ok()?;
        let driver: Function = module.get("driver").ok()?;
        let arg = ctx.json_parse(event.to_string()).ok()?;
        let out: rquickjs::Value = driver.call((arg,)).ok()?;
        let raw = ctx.json_stringify(out).ok()??.to_string().ok()?;
        serde_json::from_str(&raw).ok()
    })
}
pub fn parse(id: &str, text: &str) -> Result<V> {
    let m: V = serde_json::from_str(text).map_err(|_| Invalid)?;
    if m["id"] != id || m["version"].as_str().is_none_or(str::is_empty) {
        return Err(Invalid);
    }
    if m.get("backend").is_some_and(|v| v != "backend.js") {
        return Err(Invalid);
    }
    if let Some(ui) = m.get("ui") {
        let mut files = BTreeSet::new();
        let assets = ui
            .get("assets")
            .map(|a| a.as_array().ok_or(Invalid))
            .transpose()?;
        for file in std::iter::once(&ui["entry"]).chain(assets.into_iter().flatten()) {
            let path = file.as_str().ok_or(Invalid)?;
            if !path.starts_with("ui/")
                || path.len() > 256
                || path.split('/').any(|p| {
                    matches!(p, "" | "." | "..")
                        || !p
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
                })
                || !files.insert(path)
                || files.len() > 128
            {
                return Err(Invalid);
            }
        }
    }
    for (key, field) in [("types", "local_type"), ("drivers", "id")] {
        let mut names = BTreeSet::new();
        if let Some(entries) = m.get(key) {
            for e in entries.as_array().ok_or(Invalid)? {
                let name = e[field].as_str().ok_or(Invalid)?;
                if !valid_type(&format!("{id}/{name}")) || !names.insert(name) {
                    return Err(Invalid);
                }
                if key == "drivers"
                    && (e["adapter"] != "backend.js#driver"
                        || ["resume", "steer", "soft_pause"]
                            .iter()
                            .any(|k| !e["capabilities"][k].is_boolean()))
                {
                    return Err(Invalid);
                }
                if key == "types" {
                    if !matches!(e["kind"].as_str(), Some("file" | "stream" | "dir")) {
                        return Err(Invalid);
                    }
                    let mut actions = BTreeSet::new();
                    if let Some(a) = e.get("actions") {
                        for item in a.as_array().ok_or(Invalid)? {
                            let n = item["name"].as_str().ok_or(Invalid)?;
                            if item.get("params_schema").is_some_and(|s| {
                                !s.is_object() || s.get("type").is_some_and(|t| t != "object")
                            }) {
                                return Err(Invalid);
                            }
                            if n.starts_with("annotations.")
                                || n.starts_with("events.")
                                || n.is_empty()
                                || !actions.insert(n)
                            {
                                return Err(Invalid);
                            }
                        }
                    }
                    if let Some(arr) = e.get("annotation_anchors") {
                        for kind in arr.as_array().ok_or(Invalid)? {
                            if !valid_type(&format!("{id}/{}", kind.as_str().ok_or(Invalid)?)) {
                                return Err(Invalid);
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(m)
}
