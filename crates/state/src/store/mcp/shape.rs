use serde_json::{Map, Value};
use std::collections::{BTreeSet, HashMap};

const MAX_RENDERED_CHARS: usize = 4 * 1024;

fn is_field_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 40 {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_alphabetic() || first == b'_' || first == b'$') {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
}

fn format_prop_name(out: &mut String, name: &str) {
    if is_field_name(name) {
        out.push_str(name);
    } else if let Ok(quoted) = serde_json::to_string(name) {
        out.push_str(&quoted);
    } else {
        out.push_str("\"?\"");
    }
}

const UNSUPPORTED_SCHEMA_KEYWORDS: &[&str] =
    &["if", "then", "else", "allOf", "not", "patternProperties"];

/// Render a JSON Schema subset as a compact single-line TypeScript type.
/// Returns `None` when the schema uses unsupported combinators so callers can fall back to raw JSON Schema.
pub fn render_json_schema_ts(schema: &Value) -> Option<String> {
    let root = schema.as_object()?;
    let mut defs: HashMap<String, &Map<String, Value>> = HashMap::new();
    for group in ["$defs", "definitions"] {
        if let Some(val) = root.get(group) {
            let map = val.as_object()?;
            for (name, def) in map {
                defs.insert(format!("{group}/{name}"), def.as_object()?);
            }
        }
    }
    let mut visiting = BTreeSet::new();
    let rendered = render_schema_node(schema, &defs, &mut visiting, 0)?;
    if rendered.len() > MAX_RENDERED_CHARS {
        None
    } else {
        Some(rendered)
    }
}

fn render_schema_node(
    schema: &Value,
    defs: &HashMap<String, &Map<String, Value>>,
    visiting: &mut BTreeSet<String>,
    depth: usize,
) -> Option<String> {
    if depth > 12 {
        return None;
    }
    let obj = schema.as_object()?;
    if UNSUPPORTED_SCHEMA_KEYWORDS
        .iter()
        .any(|k| obj.contains_key(*k))
    {
        return None;
    }
    if let Some(ref_str) = obj.get("$ref").and_then(Value::as_str) {
        let rest = ref_str.strip_prefix("#/")?;
        let (group, raw_name) = rest.split_once('/')?;
        if !matches!(group, "$defs" | "definitions") || raw_name.contains('/') {
            return None;
        }
        let decoded = raw_name.replace("~1", "/").replace("~0", "~");
        let key = format!("{group}/{decoded}");
        let target = defs.get(&key)?;
        if !visiting.insert(key.clone()) {
            return Some("unknown".into());
        }
        let res = render_schema_node(&Value::Object((*target).clone()), defs, visiting, depth + 1);
        visiting.remove(&key);
        return res;
    }
    if let Some(c) = obj.get("const") {
        return render_literal(c);
    }
    if let Some(values) = obj.get("enum").and_then(Value::as_array) {
        if values.is_empty() {
            return None;
        }
        let parts: Option<Vec<String>> = values.iter().map(render_literal).collect();
        return Some(parts?.join(" | "));
    }
    if let Some(variants) = obj
        .get("anyOf")
        .or_else(|| obj.get("oneOf"))
        .and_then(Value::as_array)
    {
        if variants.is_empty() {
            return None;
        }
        let mut parts = Vec::with_capacity(variants.len());
        for v in variants {
            parts.push(render_schema_node(v, defs, visiting, depth + 1)?);
        }
        return Some(parts.join(" | "));
    }
    let is_object =
        obj.get("type").and_then(Value::as_str) == Some("object") || obj.contains_key("properties");
    if is_object {
        let Some(props_val) = obj.get("properties") else {
            return match obj.get("additionalProperties") {
                Some(Value::Bool(false)) => Some("{}".into()),
                Some(Value::Object(_)) => {
                    let v = render_schema_node(
                        obj.get("additionalProperties")?,
                        defs,
                        visiting,
                        depth + 1,
                    )?;
                    Some(format!("Record<string, {v}>"))
                }
                _ => Some("Record<string, unknown>".into()),
            };
        };
        let props = props_val.as_object()?;
        if props.is_empty() {
            return Some("{}".into());
        }
        let required: BTreeSet<&str> = obj
            .get("required")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let mut keys: Vec<&str> = props.keys().map(String::as_str).collect();
        keys.sort_unstable();
        let mut parts = Vec::with_capacity(keys.len());
        for key in keys {
            let rendered = render_schema_node(&props[key], defs, visiting, depth + 1)?;
            let mut entry = String::new();
            format_prop_name(&mut entry, key);
            if !required.contains(key) {
                entry.push('?');
            }
            entry.push_str(": ");
            entry.push_str(&rendered);
            parts.push(entry);
        }
        return Some(format!("{{ {} }}", parts.join("; ")));
    }
    if obj.get("type").and_then(Value::as_str) == Some("array") {
        let item = match obj.get("items") {
            None => "unknown".to_owned(),
            Some(it) => render_schema_node(it, defs, visiting, depth + 1)?,
        };
        return Some(if item.contains(" | ") {
            format!("({item})[]")
        } else {
            format!("{item}[]")
        });
    }
    if let Some(types) = obj.get("type").and_then(Value::as_array) {
        let parts: Option<Vec<&'static str>> = types
            .iter()
            .map(|t| t.as_str().and_then(render_primitive_type))
            .collect();
        return Some(parts?.join(" | "));
    }
    if let Some(t) = obj.get("type").and_then(Value::as_str) {
        return render_primitive_type(t).map(str::to_owned);
    }
    Some("unknown".into())
}

fn render_primitive_type(kind: &str) -> Option<&'static str> {
    match kind {
        "string" => Some("string"),
        "number" | "integer" => Some("number"),
        "boolean" => Some("boolean"),
        "null" => Some("null"),
        "object" => Some("Record<string, unknown>"),
        "array" => Some("unknown[]"),
        _ => None,
    }
}

fn render_literal(val: &Value) -> Option<String> {
    match val {
        Value::Null => Some("null".into()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) => serde_json::to_string(s).ok(),
        _ => None,
    }
}
