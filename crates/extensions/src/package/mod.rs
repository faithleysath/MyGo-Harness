use mygo_state::{Error::Invalid, Result, valid_type};
use serde_json::Value as V;
use std::collections::BTreeSet;

pub fn parse(id: &str, text: &str) -> Result<V> {
    let m: V = serde_json::from_str(text).map_err(|_| Invalid)?;
    if m["id"] != id || m["version"].as_str().is_none_or(str::is_empty) {
        return Err(Invalid);
    }
    for (key, field) in [("types", "local_type"), ("drivers", "id")] {
        let mut names = BTreeSet::new();
        if let Some(entries) = m.get(key) {
            for e in entries.as_array().ok_or(Invalid)? {
                let name = e[field].as_str().ok_or(Invalid)?;
                if !valid_type(&format!("{id}/{name}")) || !names.insert(name) {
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
                            if n.starts_with("annotations.") || n.is_empty() || !actions.insert(n) {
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
