use crate::id::McpServerId;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};

const MAX_DEPTH: usize = 6;
const MAX_ARRAY_SAMPLE: usize = 5;
const MAX_OBJECT_KEYS: usize = 40;
const MAX_UNION: usize = 4;
const MAX_NODES_PER_CALL: usize = 1000;
const MAX_JSON_TEXT_BYTES: usize = 256 * 1024;
const MAX_RENDERED_CHARS: usize = 4 * 1024;
const MAX_SERVERS: usize = 64;
const MAX_TOOLS_PER_SERVER: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Shape {
    Null,
    Boolean,
    Number,
    String,
    Array(Box<Shape>),
    Object {
        properties: BTreeMap<String, Shape>,
        required: BTreeSet<String>,
    },
    Map(Box<Shape>),
    Union(Vec<Shape>),
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OutputSource {
    StructuredContent,
    JsonText,
}

impl OutputSource {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::StructuredContent => "structuredContent",
            Self::JsonText => "jsonText",
        }
    }
}

#[derive(Clone, Debug)]
struct ObservedEntry {
    source: OutputSource,
    shape: Shape,
    rendered: String,
    fingerprint: Option<[u8; 32]>,
}

#[derive(Default)]
struct ServerShapes {
    revision: i64,
    tools: HashMap<String, ObservedEntry>,
    fingerprints: HashMap<String, [u8; 32]>,
}

/// Bounded in-memory cache of observed output shapes for MCP tools that omit `outputSchema`.
/// Only field names and broad JSON types are retained; values are never stored.
#[derive(Default)]
pub(super) struct ObservedCache {
    servers: HashMap<McpServerId, ServerShapes>,
}

impl ObservedCache {
    pub(super) fn forget_server(&mut self, id: McpServerId) {
        self.servers.remove(&id);
    }

    pub(super) fn record_tool_result(
        &mut self,
        server_id: McpServerId,
        revision: i64,
        tool_name: &str,
        reply_value: &Value,
    ) {
        let Some((source, shape)) = extract_result_shape(reply_value) else {
            return;
        };
        if matches!(shape, Shape::Unknown) {
            return;
        }
        if !self.servers.contains_key(&server_id)
            && self.servers.len() >= MAX_SERVERS
            && let Some(&victim) = self.servers.keys().next()
        {
            self.servers.remove(&victim);
        }
        let server = self.servers.entry(server_id).or_default();
        if server.revision != revision {
            server.revision = revision;
            server.tools.clear();
            server.fingerprints.clear();
        }
        if !server.tools.contains_key(tool_name) && server.tools.len() >= MAX_TOOLS_PER_SERVER {
            return;
        }
        let known_fp = server.fingerprints.get(tool_name).copied();
        let next_shape = match server.tools.get(tool_name) {
            Some(prev) if prev.source == source && prev.fingerprint == known_fp => {
                merge_shapes(prev.shape.clone(), shape)
            }
            _ => shape,
        };
        if matches!(next_shape, Shape::Unknown) {
            server.tools.remove(tool_name);
            return;
        }
        let rendered = render_shape(&next_shape);
        server.tools.insert(
            tool_name.to_owned(),
            ObservedEntry {
                source,
                shape: next_shape,
                rendered,
                fingerprint: known_fp,
            },
        );
    }

    /// Sync the tool's definition fingerprint during `tools/list` and return any still-valid
    /// observed output shape as `(source, rendered_ts)`.
    pub(super) fn lookup_for_tool(
        &mut self,
        server_id: McpServerId,
        revision: i64,
        tool_name: &str,
        fingerprint: [u8; 32],
    ) -> Option<(&'static str, String)> {
        if !self.servers.contains_key(&server_id) && self.servers.len() >= MAX_SERVERS {
            return None;
        }
        let server = self.servers.entry(server_id).or_default();
        if server.revision != revision {
            server.revision = revision;
            server.tools.clear();
            server.fingerprints.clear();
        }
        if server.fingerprints.len() < MAX_TOOLS_PER_SERVER
            || server.fingerprints.contains_key(tool_name)
        {
            server
                .fingerprints
                .insert(tool_name.to_owned(), fingerprint);
        }
        let entry = server.tools.get_mut(tool_name)?;
        match entry.fingerprint {
            Some(fp) if fp != fingerprint => {
                server.tools.remove(tool_name);
                None
            }
            Some(_) => Some((entry.source.as_str(), entry.rendered.clone())),
            None => {
                entry.fingerprint = Some(fingerprint);
                Some((entry.source.as_str(), entry.rendered.clone()))
            }
        }
    }
}

pub(super) fn tool_fingerprint(
    description: Option<&str>,
    input_schema: &Map<String, Value>,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    if let Some(desc) = description {
        hasher.update(desc.as_bytes());
    }
    hasher.update(&[0]);
    hash_canonical_map(&mut hasher, input_schema);
    *hasher.finalize().as_bytes()
}

fn hash_canonical_value(hasher: &mut blake3::Hasher, value: &Value) {
    match value {
        Value::Null => {
            hasher.update(b"N");
        }
        Value::Bool(b) => {
            hasher.update(if *b { b"T" } else { b"F" });
        }
        Value::Number(n) => {
            hasher.update(b"D");
            hasher.update(n.to_string().as_bytes());
            hasher.update(&[0]);
        }
        Value::String(s) => {
            hasher.update(b"S");
            hasher.update(&(s.len() as u64).to_le_bytes());
            hasher.update(s.as_bytes());
        }
        Value::Array(arr) => {
            hasher.update(b"A");
            hasher.update(&(arr.len() as u64).to_le_bytes());
            for item in arr {
                hash_canonical_value(hasher, item);
            }
        }
        Value::Object(map) => hash_canonical_map(hasher, map),
    }
}

fn hash_canonical_map(hasher: &mut blake3::Hasher, map: &Map<String, Value>) {
    let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
    keys.sort_unstable();
    hasher.update(b"O");
    hasher.update(&(keys.len() as u64).to_le_bytes());
    for key in keys {
        hasher.update(&(key.len() as u64).to_le_bytes());
        hasher.update(key.as_bytes());
        hash_canonical_value(hasher, &map[key]);
    }
}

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

fn extract_result_shape(reply_value: &Value) -> Option<(OutputSource, Shape)> {
    if reply_value.get("isError").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    if let Some(structured) = reply_value
        .get("structuredContent")
        .filter(|v| !v.is_null())
    {
        let mut budget = MAX_NODES_PER_CALL;
        return Some((
            OutputSource::StructuredContent,
            infer_shape(structured, 0, &mut budget),
        ));
    }
    let blocks = reply_value.get("content").and_then(Value::as_array)?;
    if blocks.len() != 1 {
        return None;
    }
    let block = &blocks[0];
    if block.get("type").and_then(Value::as_str) != Some("text") {
        return None;
    }
    let text = block.get("text").and_then(Value::as_str)?.trim();
    if text.len() > MAX_JSON_TEXT_BYTES || !(text.starts_with('{') || text.starts_with('[')) {
        return None;
    }
    let parsed: Value = serde_json::from_str(text).ok()?;
    let mut budget = MAX_NODES_PER_CALL;
    Some((OutputSource::JsonText, infer_shape(&parsed, 0, &mut budget)))
}

fn infer_shape(value: &Value, depth: usize, budget: &mut usize) -> Shape {
    if *budget == 0 || depth > MAX_DEPTH {
        return Shape::Unknown;
    }
    *budget -= 1;
    match value {
        Value::Null => Shape::Null,
        Value::Bool(_) => Shape::Boolean,
        Value::Number(_) => Shape::Number,
        Value::String(_) => Shape::String,
        Value::Array(items) => {
            if items.is_empty() {
                return Shape::Array(Box::new(Shape::Unknown));
            }
            let mut elem: Option<Shape> = None;
            for item in items.iter().take(MAX_ARRAY_SAMPLE) {
                let s = infer_shape(item, depth + 1, budget);
                elem = Some(match elem {
                    None => s,
                    Some(prev) => merge_shapes(prev, s),
                });
            }
            Shape::Array(Box::new(elem.unwrap_or(Shape::Unknown)))
        }
        Value::Object(map) => {
            if map.is_empty() {
                return Shape::Object {
                    properties: BTreeMap::new(),
                    required: BTreeSet::new(),
                };
            }
            let is_record = map.len() > MAX_OBJECT_KEYS || !map.keys().all(|k| is_field_name(k));
            if is_record {
                let mut val_shape: Option<Shape> = None;
                for v in map.values().take(MAX_OBJECT_KEYS) {
                    let s = infer_shape(v, depth + 1, budget);
                    val_shape = Some(match val_shape {
                        None => s,
                        Some(prev) => merge_shapes(prev, s),
                    });
                }
                Shape::Map(Box::new(val_shape.unwrap_or(Shape::Unknown)))
            } else {
                let mut properties = BTreeMap::new();
                let mut required = BTreeSet::new();
                for (k, v) in map {
                    let s = infer_shape(v, depth + 1, budget);
                    properties.insert(k.clone(), s);
                    required.insert(k.clone());
                }
                Shape::Object {
                    properties,
                    required,
                }
            }
        }
    }
}

fn fold_object_to_map(properties: BTreeMap<String, Shape>, extra: Option<Shape>) -> Shape {
    let mut val = extra;
    for s in properties.into_values() {
        val = Some(match val {
            None => s,
            Some(prev) => merge_shapes(prev, s),
        });
    }
    Shape::Map(Box::new(val.unwrap_or(Shape::Unknown)))
}

fn merge_shapes(a: Shape, b: Shape) -> Shape {
    if a == b {
        return a;
    }
    if matches!(a, Shape::Unknown) || matches!(b, Shape::Unknown) {
        return Shape::Unknown;
    }
    match (a, b) {
        (Shape::Array(x), Shape::Array(y)) => Shape::Array(Box::new(merge_shapes(*x, *y))),
        (
            Shape::Object {
                properties: mut p1,
                required: r1,
            },
            Shape::Object {
                properties: p2,
                required: r2,
            },
        ) => {
            let required: BTreeSet<String> = r1.intersection(&r2).cloned().collect();
            for (k, v) in p2 {
                match p1.remove(&k) {
                    Some(existing) => {
                        p1.insert(k, merge_shapes(existing, v));
                    }
                    None => {
                        p1.insert(k, v);
                    }
                }
            }
            if p1.len() > MAX_OBJECT_KEYS {
                fold_object_to_map(p1, None)
            } else {
                Shape::Object {
                    properties: p1,
                    required,
                }
            }
        }
        (Shape::Map(v1), Shape::Map(v2)) => Shape::Map(Box::new(merge_shapes(*v1, *v2))),
        (Shape::Object { properties, .. }, Shape::Map(v))
        | (Shape::Map(v), Shape::Object { properties, .. }) => {
            fold_object_to_map(properties, Some(*v))
        }
        (a, b) => {
            let mut variants = Vec::new();
            push_union_variant(&mut variants, a);
            push_union_variant(&mut variants, b);
            if variants.len() > MAX_UNION {
                Shape::Unknown
            } else if variants.len() == 1 {
                variants.pop().unwrap()
            } else {
                Shape::Union(variants)
            }
        }
    }
}

fn push_union_variant(variants: &mut Vec<Shape>, shape: Shape) {
    match shape {
        Shape::Union(inner) => {
            for item in inner {
                push_union_variant(variants, item);
            }
        }
        Shape::Array(elem) => {
            if let Some(pos) = variants.iter().position(|v| matches!(v, Shape::Array(_))) {
                let prev = variants.remove(pos);
                variants.insert(pos, merge_shapes(prev, Shape::Array(elem)));
            } else {
                variants.push(Shape::Array(elem));
            }
        }
        Shape::Object { .. } | Shape::Map(_) => {
            if let Some(pos) = variants
                .iter()
                .position(|v| matches!(v, Shape::Object { .. } | Shape::Map(_)))
            {
                let prev = variants.remove(pos);
                variants.insert(pos, merge_shapes(prev, shape));
            } else {
                variants.push(shape);
            }
        }
        other => {
            if !variants.contains(&other) {
                variants.push(other);
            }
        }
    }
}

fn render_shape(shape: &Shape) -> String {
    let mut out = String::new();
    write_shape(&mut out, shape);
    if out.len() > MAX_RENDERED_CHARS {
        let cut = out.floor_char_boundary(MAX_RENDERED_CHARS.saturating_sub(10));
        out.truncate(cut);
        out.push_str(" /* ... */");
    }
    out
}

fn write_shape(out: &mut String, shape: &Shape) {
    if out.len() > MAX_RENDERED_CHARS {
        return;
    }
    match shape {
        Shape::Null => out.push_str("null"),
        Shape::Boolean => out.push_str("boolean"),
        Shape::Number => out.push_str("number"),
        Shape::String => out.push_str("string"),
        Shape::Unknown => out.push_str("unknown"),
        Shape::Array(inner) => {
            let wrap = matches!(inner.as_ref(), Shape::Union(_));
            if wrap {
                out.push('(');
            }
            write_shape(out, inner);
            if wrap {
                out.push(')');
            }
            out.push_str("[]");
        }
        Shape::Map(val) => {
            out.push_str("Record<string, ");
            write_shape(out, val);
            out.push('>');
        }
        Shape::Object {
            properties,
            required,
        } => {
            if properties.is_empty() {
                out.push_str("{}");
                return;
            }
            out.push_str("{ ");
            for (i, (k, v)) in properties.iter().enumerate() {
                if i > 0 {
                    out.push_str("; ");
                }
                format_prop_name(out, k);
                if !required.contains(k) {
                    out.push('?');
                }
                out.push_str(": ");
                write_shape(out, v);
                if out.len() > MAX_RENDERED_CHARS {
                    break;
                }
            }
            out.push_str(" }");
        }
        Shape::Union(variants) => {
            for (i, v) in variants.iter().enumerate() {
                if i > 0 {
                    out.push_str(" | ");
                }
                write_shape(out, v);
            }
        }
    }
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
pub(super) fn render_json_schema_ts(schema: &Value) -> Option<String> {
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
