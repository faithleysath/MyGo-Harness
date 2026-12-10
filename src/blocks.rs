use std::collections::{BTreeMap, HashMap, HashSet};

use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::{
    App, Error, Json, Query, Result, blobs,
    cluster::ledger::{GRAPH_MUT_SCOPE, GRAPH_SCOPE, next_catalog_rev, next_origin_seq},
    id::{BlockCommentId, BlockId, BranchId, CommitId, PointerId},
    store::DbTx,
    vfs,
};

pub const TOP_BLOCK_KINDS: &[&str] = &["canvas", "doc", "artifact", "file"];
pub const SUB_BLOCK_KINDS: &[&str] = &[
    "paragraph",
    "heading",
    "code",
    "quote",
    "callout",
    "list_item",
    "todo",
    "divider",
    "embed",
];

pub fn validate_block_kind(kind: &str) -> Result<()> {
    if TOP_BLOCK_KINDS.contains(&kind) || SUB_BLOCK_KINDS.contains(&kind) {
        return Ok(());
    }
    if let Some((ext_id, sub)) = parse_plugin_kind(kind)
        && !ext_id.is_empty()
        && !sub.is_empty()
        && ext_id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        && sub
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Ok(());
    }
    Err(Error::bad(format!(
        "unsupported block kind '{kind}' (expected canvas, doc, artifact, file, doc sub-block, or ext:<ext_id>:<kind>)"
    )))
}

pub fn parse_plugin_kind(kind: &str) -> Option<(&str, &str)> {
    let rest = kind.strip_prefix("ext:")?;
    rest.split_once(':')
}

pub fn default_size_for_kind(kind: &str) -> (f64, f64) {
    match kind {
        "artifact" => (440.0, 340.0),
        "doc" => (360.0, 260.0),
        "file" => (340.0, 240.0),
        "canvas" => (280.0, 160.0),
        _ => (340.0, 220.0),
    }
}

// =============================================================================
// Fractional Indexing (`order_key`) for CRDT-friendly Ordered Sub-Blocks
// =============================================================================

const ORDER_DIGITS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

fn digit_idx(b: u8) -> usize {
    match b {
        b'0'..=b'9' => (b - b'0') as usize,
        b'A'..=b'Z' => (b - b'A') as usize + 10,
        b'a'..=b'z' => (b - b'a') as usize + 36,
        _ => 0,
    }
}

/// Generates a lexicographically ordered key strictly between `before` and `after`.
pub fn order_between(before: Option<&str>, after: Option<&str>) -> String {
    let lo = before.filter(|s| !s.is_empty()).unwrap_or("");
    let hi = after.filter(|s| !s.is_empty()).unwrap_or("");
    let lo_bytes = lo.as_bytes();
    let hi_bytes = hi.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    loop {
        let a = if i < lo_bytes.len() {
            digit_idx(lo_bytes[i])
        } else {
            0
        };
        let b = if !hi_bytes.is_empty() && i < hi_bytes.len() {
            digit_idx(hi_bytes[i])
        } else {
            62
        };
        if b > a + 1 {
            let mid = (a + b) / 2;
            out.push(ORDER_DIGITS[mid]);
            return String::from_utf8(out).unwrap_or_else(|_| "V".into());
        }
        out.push(ORDER_DIGITS[a]);
        i += 1;
        if i > 64 {
            out.push(b'V');
            return String::from_utf8(out).unwrap_or_else(|_| "V".into());
        }
    }
}

// =============================================================================
// Public View Types
// =============================================================================

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlacementView {
    pub canvas_id: String,
    pub target_kind: String,
    pub target_id: String,
    pub x: f64,
    pub y: f64,
    pub w: f64,
    pub h: f64,
    pub collapsed: bool,
    pub color: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BlockView {
    pub id: BlockId,
    pub kind: String,
    pub parent_id: Option<BlockId>,
    pub order_key: String,
    pub title: String,
    pub props: Value,
    pub blob_hash: Option<String>,
    pub vfs_path: Option<String>,
    pub content_hash: String,
    pub open_comment_count: usize,
    pub total_comment_count: usize,
    pub child_count: usize,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CanvasTreeItem {
    pub id: BlockId,
    pub parent_id: Option<BlockId>,
    pub order_key: String,
    pub title: String,
    pub branch_count: usize,
    pub child_canvas_count: usize,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BlockCommentView {
    pub id: BlockCommentId,
    pub block_id: BlockId,
    pub author: String,
    pub anchor: Value,
    pub body: String,
    pub status: String,
    pub reply: String,
    pub resolved_by_commit_id: Option<CommitId>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CanvasLinkView {
    pub canvas_id: String,
    pub from_id: String,
    pub to_id: String,
    pub label: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BlockKindDescriptor {
    pub kind: String,
    pub label: String,
    pub icon: String,
    pub color: String,
    pub builtin: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ext_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub card_ui: Option<String>,
    pub default_w: f64,
    pub default_h: f64,
    pub schema: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PointerView {
    pub id: PointerId,
    pub commit_id: CommitId,
    pub direction: String,
    pub target_block_id: BlockId,
    pub target_kind: String,
    pub target_title: String,
    pub snapshot_hash: String,
    pub comments_hash: String,
    pub watch_muted: bool,
    pub live_hash: Option<String>,
    pub live_comments_hash: Option<String>,
    pub stale: bool,
    pub target_deleted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_payload: Option<Value>,
}

// =============================================================================
// Block Content Hashing & Default Canvas
// =============================================================================

pub fn compute_block_row_hash(
    kind: &str,
    title: &str,
    props_json: &str,
    blob_hash: Option<&[u8]>,
    vfs_path: Option<&str>,
) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"mygo-block-v1\0");
    h.update(kind.as_bytes());
    h.update(b"\0");
    h.update(title.as_bytes());
    h.update(b"\0");
    h.update(props_json.as_bytes());
    h.update(b"\0");
    if let Some(bh) = blob_hash {
        h.update(bh);
    }
    h.update(b"\0");
    if let Some(vp) = vfs_path {
        h.update(vp.as_bytes());
    }
    h.finalize().to_hex().to_string()
}

/// Computes the authoritative live content hash for any block (including doc children or live VFS files).
pub fn compute_live_block_hash(conn: &Connection, id: BlockId) -> Result<Option<String>> {
    struct LiveBlockMeta {
        kind: String,
        title: String,
        props_json: String,
        blob_hash: Option<Vec<u8>>,
        vfs_path: Option<String>,
    }
    let row = conn
        .prepare_cached(
            "SELECT kind, title, props_json, blob_hash, vfs_path FROM blocks WHERE id=?1 AND deleted=0",
        )?
        .query_row([id], |r| {
            Ok(LiveBlockMeta {
                kind: r.get(0)?,
                title: r.get(1)?,
                props_json: r.get(2)?,
                blob_hash: r.get(3)?,
                vfs_path: r.get(4)?,
            })
        })
        .optional()?;
    let Some(LiveBlockMeta {
        kind,
        title,
        props_json,
        blob_hash,
        vfs_path,
    }) = row
    else {
        return Ok(None);
    };
    let mut h = blake3::Hasher::new();
    h.update(b"mygo-live-block-v1\0");
    h.update(kind.as_bytes());
    h.update(b"\0");
    h.update(title.as_bytes());
    h.update(b"\0");
    h.update(props_json.as_bytes());
    h.update(b"\0");

    match kind.as_str() {
        "artifact" => {
            let dir = vfs_path
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("/artifacts/{id}"));
            let fp = vfs::subtree_fingerprint(conn, &dir)?;
            h.update(fp.as_bytes());
        }
        "file" => {
            // If linked to an active VFS path, reflect live VFS content hash; otherwise fall back to stored blob_hash.
            let active_vfs_hash = match vfs_path.as_deref() {
                Some(vp) => vfs::stat(conn, vp)?.and_then(|e| e.content_hash),
                None => None,
            };
            if let Some(vh) = active_vfs_hash {
                h.update(b"vfs:");
                h.update(vh.as_bytes());
            } else if let Some(bh) = blob_hash.as_deref() {
                h.update(b"blob:");
                h.update(blobs::hex_encode(bh).as_bytes());
            }
        }
        "doc" => {
            let mut stmt = conn.prepare_cached(
                "SELECT id, kind, title, props_json, blob_hash, vfs_path
                 FROM blocks WHERE parent_id=?1 AND deleted=0
                 ORDER BY order_key ASC, id ASC",
            )?;
            let mut rows = stmt.query([id])?;
            while let Some(r) = rows.next()? {
                let cid: BlockId = r.get(0)?;
                let ck: String = r.get(1)?;
                let ct: String = r.get(2)?;
                let cp: String = r.get(3)?;
                let cb: Option<Vec<u8>> = r.get(4)?;
                let cv: Option<String> = r.get(5)?;
                h.update(cid.as_str().as_bytes());
                h.update(b"\0");
                h.update(ck.as_bytes());
                h.update(b"\0");
                h.update(ct.as_bytes());
                h.update(b"\0");
                h.update(cp.as_bytes());
                h.update(b"\0");
                if let Some(b) = cb.as_deref() {
                    h.update(b);
                }
                h.update(b"\0");
                if let Some(v) = cv.as_deref() {
                    h.update(v.as_bytes());
                }
                h.update(b"\0");
            }
        }
        _ => {
            if let Some(bh) = blob_hash.as_deref() {
                h.update(bh);
            }
            if let Some(vp) = vfs_path.as_deref() {
                h.update(vp.as_bytes());
            }
        }
    }
    Ok(Some(h.finalize().to_hex().to_string()))
}

pub fn recompute_and_store_block_hash(tx: &mut DbTx<'_>, id: BlockId) -> Result<String> {
    let prev: Option<String> = tx
        .prepare_cached("SELECT content_hash FROM blocks WHERE id=?1 AND deleted=0")?
        .query_row([id], |r| r.get(0))
        .optional()?;
    let hash = compute_live_block_hash(tx.conn, id)?.unwrap_or_default();
    if prev.as_deref() != Some(hash.as_str()) {
        let now = crate::utc::now_ms();
        let srev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE blocks SET content_hash=?2, updated_at=max(updated_at,?3), sync_rev=?4 WHERE id=?1",
        )?
        .execute(params![id, &hash, now, srev])?;
    }
    Ok(hash)
}

/// Ensures at least one active root canvas block exists and returns its ID.
pub fn ensure_default_canvas(tx: &mut DbTx<'_>) -> Result<BlockId> {
    let existing: Option<BlockId> = tx
        .prepare_cached(
            "SELECT id FROM blocks WHERE kind='canvas' AND parent_id IS NULL AND deleted=0
             ORDER BY order_key ASC, created_at ASC, id ASC LIMIT 1",
        )?
        .query_row([], |r| r.get(0))
        .optional()?;
    if let Some(id) = existing {
        return Ok(id);
    }
    let b = create_block(
        tx,
        CreateBlockParams {
            kind: "canvas".into(),
            title: "Main Canvas".into(),
            parent_id: None,
            after_id: None,
            before_id: None,
            props: json!({}),
            markdown: None,
            children: Vec::new(),
            file_bytes: None,
            blob_hash: None,
            filename: None,
            mime_type: None,
            vfs_path: None,
            files: BTreeMap::new(),
            layout: None,
            branch_id: None,
        },
    )?;
    Ok(b.id)
}

// =============================================================================
// Markdown <-> Fine-grained Notion Doc Sub-Blocks
// =============================================================================

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SubBlockSpec {
    #[serde(default)]
    pub id: Option<BlockId>,
    pub kind: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub props: Value,
    #[serde(default)]
    pub blob_hash: Option<String>,
    #[serde(default)]
    pub vfs_path: Option<String>,
}

pub fn parse_markdown_to_sub_blocks(md: &str) -> Vec<SubBlockSpec> {
    let mut out = Vec::new();
    let lines: Vec<&str> = md.lines().collect();
    let mut i = 0usize;
    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim();
        if trimmed.is_empty() {
            i += 1;
            continue;
        }
        // Fenced code block
        if let Some(rest) = trimmed.strip_prefix("```") {
            let lang = rest.trim().to_owned();
            let mut body = Vec::new();
            i += 1;
            while i < lines.len() && !lines[i].trim().starts_with("```") {
                body.push(lines[i]);
                i += 1;
            }
            if i < lines.len() {
                i += 1;
            }
            out.push(SubBlockSpec {
                id: None,
                kind: "code".into(),
                title: String::new(),
                props: json!({ "language": lang, "text": body.join("\n") }),
                blob_hash: None,
                vfs_path: None,
            });
            continue;
        }
        // Horizontal rule
        if trimmed == "---" || trimmed == "***" || trimmed == "___" {
            out.push(SubBlockSpec {
                id: None,
                kind: "divider".into(),
                title: String::new(),
                props: json!({}),
                blob_hash: None,
                vfs_path: None,
            });
            i += 1;
            continue;
        }
        // Heading
        if trimmed.starts_with('#') {
            let level = trimmed.bytes().take_while(|&b| b == b'#').count();
            if (1..=6).contains(&level)
                && trimmed.as_bytes().get(level) == Some(&b' ')
            {
                let text = trimmed[level + 1..].trim();
                out.push(SubBlockSpec {
                    id: None,
                    kind: "heading".into(),
                    title: String::new(),
                    props: json!({ "level": level.min(3), "text": text }),
                    blob_hash: None,
                    vfs_path: None,
                });
                i += 1;
                continue;
            }
        }
        // Standalone embed line: ![caption](uri)
        if trimmed.starts_with("![")
            && trimmed.ends_with(')')
            && let Some((alt_part, uri_part)) = trimmed[2..trimmed.len() - 1].split_once("](")
            && !alt_part.contains(']')
        {
            let uri = uri_part.trim();
            let blob_h = uri
                .strip_prefix("blob://")
                .and_then(|s| s.split(['?', '#']).next())
                .map(|s| s.strip_prefix("blake3_").unwrap_or(s).to_owned())
                .or_else(|| {
                    uri.split_once("#blob=")
                        .map(|(_, b)| b.split(['&', '?']).next().unwrap_or(b))
                        .map(|s| s.strip_prefix("blake3_").unwrap_or(s).to_owned())
                });
            let vfs_p = uri
                .strip_prefix("vfs://")
                .and_then(|s| s.split(['?', '#']).next())
                .map(str::to_owned);
            out.push(SubBlockSpec {
                id: None,
                kind: "embed".into(),
                title: alt_part.to_owned(),
                props: json!({ "caption": alt_part, "uri": uri }),
                blob_hash: blob_h,
                vfs_path: vfs_p,
            });
            i += 1;
            continue;
        }
        // Todo item: - [ ] or - [x]
        if let Some(rest) = trimmed
            .strip_prefix("- [ ] ")
            .or_else(|| trimmed.strip_prefix("* [ ] "))
        {
            out.push(SubBlockSpec {
                id: None,
                kind: "todo".into(),
                title: String::new(),
                props: json!({ "checked": false, "text": rest }),
                blob_hash: None,
                vfs_path: None,
            });
            i += 1;
            continue;
        }
        if let Some(rest) = trimmed
            .strip_prefix("- [x] ")
            .or_else(|| trimmed.strip_prefix("- [X] "))
            .or_else(|| trimmed.strip_prefix("* [x] "))
        {
            out.push(SubBlockSpec {
                id: None,
                kind: "todo".into(),
                title: String::new(),
                props: json!({ "checked": true, "text": rest }),
                blob_hash: None,
                vfs_path: None,
            });
            i += 1;
            continue;
        }
        // Unordered list item
        if let Some(rest) = trimmed
            .strip_prefix("- ")
            .or_else(|| trimmed.strip_prefix("* "))
        {
            out.push(SubBlockSpec {
                id: None,
                kind: "list_item".into(),
                title: String::new(),
                props: json!({ "style": "bullet", "text": rest }),
                blob_hash: None,
                vfs_path: None,
            });
            i += 1;
            continue;
        }
        // Ordered list item
        if let Some(dot_pos) = trimmed.find(". ")
            && dot_pos > 0
            && dot_pos <= 4
            && trimmed[..dot_pos].bytes().all(|b| b.is_ascii_digit())
        {
            out.push(SubBlockSpec {
                id: None,
                kind: "list_item".into(),
                title: String::new(),
                props: json!({ "style": "numbered", "text": &trimmed[dot_pos + 2..] }),
                blob_hash: None,
                vfs_path: None,
            });
            i += 1;
            continue;
        }
        // Blockquote
        if let Some(rest) = trimmed.strip_prefix("> ") {
            let mut q = vec![rest];
            i += 1;
            while i < lines.len() {
                if let Some(more) = lines[i].trim().strip_prefix("> ") {
                    q.push(more);
                    i += 1;
                } else {
                    break;
                }
            }
            out.push(SubBlockSpec {
                id: None,
                kind: "quote".into(),
                title: String::new(),
                props: json!({ "text": q.join("\n") }),
                blob_hash: None,
                vfs_path: None,
            });
            continue;
        }
        // Paragraph (group consecutive plain lines)
        let mut para = vec![line];
        i += 1;
        while i < lines.len() {
            let next = lines[i].trim();
            if next.is_empty()
                || next.starts_with('#')
                || next.starts_with("```")
                || next.starts_with("- ")
                || next.starts_with("* ")
                || next.starts_with("> ")
                || next.starts_with("![")
                || next == "---"
            {
                break;
            }
            para.push(lines[i]);
            i += 1;
        }
        out.push(SubBlockSpec {
            id: None,
            kind: "paragraph".into(),
            title: String::new(),
            props: json!({ "text": para.join("\n") }),
            blob_hash: None,
            vfs_path: None,
        });
    }
    out
}

pub fn render_sub_block_markdown(b: &BlockView) -> String {
    let text = b.props.get("text").and_then(Value::as_str).unwrap_or("");
    match b.kind.as_str() {
        "heading" => {
            let lvl = b
                .props
                .get("level")
                .and_then(Value::as_u64)
                .unwrap_or(2)
                .clamp(1, 6) as usize;
            format!("{} {}", "#".repeat(lvl), text)
        }
        "code" => {
            let lang = b
                .props
                .get("language")
                .and_then(Value::as_str)
                .unwrap_or("");
            format!("```{lang}\n{text}\n```")
        }
        "quote" => text
            .lines()
            .map(|l| format!("> {l}"))
            .collect::<Vec<_>>()
            .join("\n"),
        "callout" => {
            let icon = b.props.get("icon").and_then(Value::as_str).unwrap_or("💡");
            format!("> {icon} {text}")
        }
        "list_item" => {
            if b.props.get("style").and_then(Value::as_str) == Some("numbered") {
                format!("1. {text}")
            } else {
                format!("- {text}")
            }
        }
        "todo" => {
            let checked = b
                .props
                .get("checked")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            format!("- [{}] {text}", if checked { "x" } else { " " })
        }
        "divider" => "---".into(),
        "embed" => {
            let cap = b
                .props
                .get("caption")
                .and_then(Value::as_str)
                .unwrap_or(&b.title);
            let uri = b.props.get("uri").and_then(Value::as_str).unwrap_or("");
            format!("![{cap}]({uri})")
        }
        "file" => {
            let fname = b
                .props
                .get("filename")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(&b.title);
            if let Some(vp) = b.vfs_path.as_deref() {
                format!("![{fname}](vfs://{vp})")
            } else if let Some(bh) = b.blob_hash.as_deref() {
                format!("![{fname}](blob://{bh})")
            } else {
                format!("[file: {fname}]")
            }
        }
        _ => text.to_owned(),
    }
}

pub fn render_sub_block_markdown_checked(conn: &Connection, b: &BlockView) -> String {
    if b.kind == "embed" {
        let cap = b
            .props
            .get("caption")
            .and_then(Value::as_str)
            .unwrap_or(&b.title);
        let raw_uri = b.props.get("uri").and_then(Value::as_str).unwrap_or("");
        // If embed references a vfs:// file that was deleted, gracefully fall back to blob://{blob_hash}
        if let Some(vp) = raw_uri
            .strip_prefix("vfs://")
            .map(|s| s.split(['?', '#']).next().unwrap_or(s))
            .or(b.vfs_path.as_deref())
        {
            let vfs_alive = vfs::stat(conn, vp)
                .ok()
                .flatten()
                .is_some_and(|e| e.entry_type == "file");
            if !vfs_alive
                && let Some(bh) = b.blob_hash.as_deref()
            {
                return format!("![{cap}](blob://{bh})");
            }
        }
        return format!("![{cap}]({raw_uri})");
    }
    if b.kind == "file" {
        let fname = b
            .props
            .get("filename")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&b.title);
        if let Some(vp) = b.vfs_path.as_deref()
            && vfs::stat(conn, vp)
                .ok()
                .flatten()
                .is_some_and(|e| e.entry_type == "file")
        {
            return format!("![{fname}](vfs://{vp})");
        }
        if let Some(bh) = b.blob_hash.as_deref() {
            return format!("![{fname}](blob://{bh})");
        }
        return format!("[file: {fname}]");
    }
    render_sub_block_markdown(b)
}

pub fn render_doc_markdown(conn: &Connection, doc_id: BlockId) -> Result<String> {
    let children = list_blocks(conn, Some(Some(doc_id)), None, None, false, true)?;
    let parts: Vec<String> = children
        .iter()
        .map(|b| render_sub_block_markdown_checked(conn, b))
        .collect();
    Ok(parts.join("\n\n"))
}

// =============================================================================
// Starter Artifact Files (kept lightweight & clean)
// =============================================================================

fn starter_artifact_files(artifact_type: &str, title: &str) -> (String, BTreeMap<String, String>) {
    let safe_title = if title.trim().is_empty() {
        "Untitled Artifact"
    } else {
        title.trim()
    };
    let mut files = BTreeMap::new();
    match artifact_type {
        "slides" => {
            let deck = json!({
                "title": safe_title,
                "theme": "modern",
                "slides": [
                    {
                        "id": "s1",
                        "title": safe_title,
                        "subtitle": "Pin anchored comments on any slide or ask your Agent to iterate.",
                        "bullets": [
                            "Stored in unified SQLite blobs + VFS",
                            "Live preview + anchored collaboration",
                            "Manual milestone snapshots & zero-copy Fork"
                        ]
                    }
                ]
            });
            files.insert(
                "deck.json".into(),
                serde_json::to_string_pretty(&deck).unwrap_or_else(|_| "{}".into()),
            );
            ("deck.json".into(), files)
        }
        "markdown" => {
            files.insert(
                "README.md".into(),
                format!("# {safe_title}\n\nStart writing or leave anchored comments.\n"),
            );
            ("README.md".into(), files)
        }
        "svg" => {
            files.insert(
                "diagram.svg".into(),
                format!(
                    "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 640 360\" width=\"100%\" height=\"100%\">\n  <rect width=\"640\" height=\"360\" rx=\"16\" fill=\"#0f172a\"/>\n  <text x=\"320\" y=\"185\" text-anchor=\"middle\" fill=\"#f8fafc\" font-family=\"system-ui,sans-serif\" font-size=\"24\" font-weight=\"600\">{}</text>\n</svg>\n",
                    safe_title.replace('&', "&amp;").replace('<', "&lt;")
                ),
            );
            ("diagram.svg".into(), files)
        }
        _ => {
            let escaped = safe_title
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;");
            files.insert(
                "index.html".into(),
                format!(
                    "<!doctype html>\n<html lang=\"en\">\n<head>\n  <meta charset=\"utf-8\">\n  <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\n  <title>{escaped}</title>\n  <style>\n    * {{ box-sizing: border-box; }}\n    body {{ margin: 0; min-height: 100vh; display: grid; place-items: center; font-family: -apple-system, BlinkMacSystemFont, 'Inter', sans-serif; background: #f8fafc; color: #0f172a; padding: 28px; }}\n    .card {{ max-width: 560px; width: 100%; background: #fff; border-radius: 16px; padding: 28px 32px; box-shadow: 0 12px 32px rgba(15,23,42,.08); border: 1px solid rgba(15,23,42,.08); }}\n    h1 {{ margin: 0 0 10px; font-size: 24px; }}\n    p {{ margin: 0; color: #475569; line-height: 1.6; font-size: 14px; }}\n  </style>\n</head>\n<body>\n  <main class=\"card\">\n    <h1>{escaped}</h1>\n    <p>Live Artifact block backed by distributed VFS. Pin anchored comments or ask your Agent to refine it.</p>\n  </main>\n</body>\n</html>\n"
                ),
            );
            ("index.html".into(), files)
        }
    }
}

// =============================================================================
// Block CRUD & Tree Operations
// =============================================================================

fn row_to_block_view(r: &rusqlite::Row<'_>) -> rusqlite::Result<BlockView> {
    let props_raw: String = r.get(5)?;
    let props = serde_json::from_str::<Value>(&props_raw).unwrap_or_else(|_| json!({}));
    let blob_raw: Option<Vec<u8>> = r.get(6)?;
    Ok(BlockView {
        id: r.get(0)?,
        kind: r.get(1)?,
        parent_id: r.get(2)?,
        order_key: r.get(3)?,
        title: r.get(4)?,
        props,
        blob_hash: blob_raw.map(|b| blobs::hex_encode(&b)),
        vfs_path: r.get(7)?,
        content_hash: r.get(8)?,
        open_comment_count: 0,
        total_comment_count: 0,
        child_count: 0,
        created_at: r.get(9)?,
        updated_at: r.get(10)?,
    })
}

pub fn get_block(conn: &Connection, id: BlockId) -> Result<BlockView> {
    let mut b = conn
        .prepare_cached(
            "SELECT id, kind, parent_id, order_key, title, props_json, blob_hash, vfs_path, content_hash, created_at, updated_at
             FROM blocks WHERE id=?1 AND deleted=0",
        )?
        .query_row([id], row_to_block_view)
        .optional()?
        .ok_or_else(|| Error::not_found(format!("block not found: {id}")))?;
    let (open_cnt, total_cnt): (i64, i64) = conn
        .prepare_cached(
            "SELECT coalesce(sum(CASE WHEN status='open' THEN 1 ELSE 0 END), 0), count(*)
             FROM block_comments WHERE block_id=?1 AND deleted=0",
        )?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let child_cnt: i64 = conn
        .prepare_cached("SELECT count(*) FROM blocks WHERE parent_id=?1 AND deleted=0")?
        .query_row([id], |r| r.get(0))?;
    b.open_comment_count = open_cnt.max(0) as usize;
    b.total_comment_count = total_cnt.max(0) as usize;
    b.child_count = child_cnt.max(0) as usize;
    if let Some(live_h) = compute_live_block_hash(conn, id)? {
        b.content_hash = live_h;
    }
    Ok(b)
}

/// Lists blocks filtered by optional `parent_filter`:
/// - `None`: all blocks across all parents
/// - `Some(None)`: root blocks (`parent_id IS NULL`)
/// - `Some(Some(pid))`: direct children of `pid` (or recursive subtree when `recursive = true`)
pub fn list_blocks(
    conn: &Connection,
    parent_filter: Option<Option<BlockId>>,
    kind_filter: Option<&str>,
    query_filter: Option<&str>,
    recursive: bool,
    include_sub_blocks: bool,
) -> Result<Vec<BlockView>> {
    let mut comment_counts: HashMap<BlockId, (usize, usize)> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT block_id,
                    coalesce(sum(CASE WHEN status='open' THEN 1 ELSE 0 END), 0),
                    count(*)
             FROM block_comments WHERE deleted=0 GROUP BY block_id",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let bid: BlockId = r.get(0)?;
            comment_counts.insert(
                bid,
                (
                    r.get::<_, i64>(1)?.max(0) as usize,
                    r.get::<_, i64>(2)?.max(0) as usize,
                ),
            );
        }
    }
    let mut child_counts: HashMap<BlockId, usize> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT parent_id, count(*) FROM blocks
             WHERE deleted=0 AND parent_id IS NOT NULL GROUP BY parent_id",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            child_counts.insert(r.get(0)?, r.get::<_, i64>(1)?.max(0) as usize);
        }
    }

    let mut all = Vec::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT id, kind, parent_id, order_key, title, props_json, blob_hash, vfs_path, content_hash, created_at, updated_at
             FROM blocks WHERE deleted=0
             ORDER BY order_key ASC, created_at ASC, id ASC",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let mut b = row_to_block_view(r)?;
            if let Some(&(o, t)) = comment_counts.get(&b.id) {
                b.open_comment_count = o;
                b.total_comment_count = t;
            }
            if let Some(&c) = child_counts.get(&b.id) {
                b.child_count = c;
            }
            all.push(b);
        }
    }

    let allowed_ids: Option<HashSet<BlockId>> = match (parent_filter, recursive) {
        (Some(Some(root)), true) => {
            let mut children_map: HashMap<BlockId, Vec<BlockId>> = HashMap::new();
            for b in &all {
                if let Some(pid) = b.parent_id {
                    children_map.entry(pid).or_default().push(b.id);
                }
            }
            let mut set = HashSet::new();
            let mut stack = vec![root];
            while let Some(cur) = stack.pop() {
                if let Some(kids) = children_map.get(&cur) {
                    for &k in kids {
                        if set.insert(k) {
                            stack.push(k);
                        }
                    }
                }
            }
            Some(set)
        }
        _ => None,
    };

    let needle = query_filter
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty());

    let mut out = Vec::new();
    for b in all {
        if let Some(ref set) = allowed_ids {
            if !set.contains(&b.id) {
                continue;
            }
        } else if let Some(pf) = parent_filter
            && b.parent_id != pf
        {
            continue;
        }
        if let Some(kf) = kind_filter
            && !kf.is_empty()
            && b.kind != kf
        {
            continue;
        }
        if !include_sub_blocks
            && kind_filter.is_none_or(|kf| !SUB_BLOCK_KINDS.contains(&kf))
            && SUB_BLOCK_KINDS.contains(&b.kind.as_str())
        {
            continue;
        }
        if let Some(ref q) = needle {
            let hay = format!(
                "{} {} {} {} {}",
                b.id,
                b.kind,
                b.title,
                b.vfs_path.as_deref().unwrap_or(""),
                b.props
            )
            .to_lowercase();
            if !hay.contains(q) {
                continue;
            }
        }
        out.push(b);
    }
    Ok(out)
}

pub fn list_canvas_tree(conn: &Connection) -> Result<Vec<CanvasTreeItem>> {
    let mut branch_counts: HashMap<String, usize> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT canvas_id, count(*) FROM branches WHERE deleted=0 GROUP BY canvas_id",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            branch_counts.insert(r.get(0)?, r.get::<_, i64>(1)?.max(0) as usize);
        }
    }
    let mut sub_counts: HashMap<BlockId, usize> = HashMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT parent_id, count(*) FROM blocks
             WHERE kind='canvas' AND deleted=0 AND parent_id IS NOT NULL GROUP BY parent_id",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            sub_counts.insert(r.get(0)?, r.get::<_, i64>(1)?.max(0) as usize);
        }
    }
    let mut stmt = conn.prepare_cached(
        "SELECT id, parent_id, order_key, title, created_at, updated_at
         FROM blocks WHERE kind='canvas' AND deleted=0
         ORDER BY order_key ASC, created_at ASC, id ASC",
    )?;
    let rows = stmt
        .query_map([], |r| {
            let id: BlockId = r.get(0)?;
            Ok(CanvasTreeItem {
                id,
                parent_id: r.get(1)?,
                order_key: r.get(2)?,
                title: r.get(3)?,
                branch_count: branch_counts.get(id.as_str()).copied().unwrap_or(0),
                child_canvas_count: sub_counts.get(&id).copied().unwrap_or(0),
                created_at: r.get(4)?,
                updated_at: r.get(5)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn resolve_order_key_for_parent(
    conn: &Connection,
    parent_id: Option<BlockId>,
    after_id: Option<BlockId>,
    before_id: Option<BlockId>,
) -> Result<String> {
    let siblings: Vec<(BlockId, String)> = match parent_id {
        Some(pid) => conn
            .prepare_cached(
                "SELECT id, order_key FROM blocks WHERE parent_id=?1 AND deleted=0
                 ORDER BY order_key ASC, id ASC",
            )?
            .query_map([pid], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?,
        None => conn
            .prepare_cached(
                "SELECT id, order_key FROM blocks WHERE parent_id IS NULL AND deleted=0
                 ORDER BY order_key ASC, id ASC",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?,
    };
    if let Some(aid) = after_id
        && let Some(idx) = siblings.iter().position(|(id, _)| *id == aid)
    {
        let lo = Some(siblings[idx].1.as_str());
        let hi = siblings.get(idx + 1).map(|(_, k)| k.as_str());
        return Ok(order_between(lo, hi));
    }
    if let Some(bid) = before_id
        && let Some(idx) = siblings.iter().position(|(id, _)| *id == bid)
    {
        let lo = if idx > 0 {
            Some(siblings[idx - 1].1.as_str())
        } else {
            None
        };
        let hi = Some(siblings[idx].1.as_str());
        return Ok(order_between(lo, hi));
    }
    let last = siblings.last().map(|(_, k)| k.as_str());
    Ok(order_between(last, None))
}

#[derive(Clone, Debug, Default)]
pub struct PlacementInput {
    pub x: Option<f64>,
    pub y: Option<f64>,
    pub w: Option<f64>,
    pub h: Option<f64>,
    pub collapsed: Option<bool>,
    pub color: Option<String>,
}

pub struct CreateBlockParams {
    pub kind: String,
    pub title: String,
    pub parent_id: Option<BlockId>,
    pub after_id: Option<BlockId>,
    pub before_id: Option<BlockId>,
    pub props: Value,
    pub markdown: Option<String>,
    pub children: Vec<SubBlockSpec>,
    pub file_bytes: Option<Vec<u8>>,
    pub blob_hash: Option<String>,
    pub filename: Option<String>,
    pub mime_type: Option<String>,
    pub vfs_path: Option<String>,
    pub files: BTreeMap<String, String>,
    pub layout: Option<PlacementInput>,
    pub branch_id: Option<BranchId>,
}

pub fn create_block(tx: &mut DbTx<'_>, params_in: CreateBlockParams) -> Result<BlockView> {
    create_block_inner(tx, params_in, true, None)
}

fn create_block_inner(
    tx: &mut DbTx<'_>,
    params_in: CreateBlockParams,
    init_artifact: bool,
    explicit_order_key: Option<String>,
) -> Result<BlockView> {
    validate_block_kind(&params_in.kind)?;
    let id = BlockId::new()?;
    let now = crate::utc::now_ms();
    let order_key = match explicit_order_key {
        Some(k) => k,
        None => resolve_order_key_for_parent(
            tx.conn,
            params_in.parent_id,
            params_in.after_id,
            params_in.before_id,
        )?,
    };

    let mut props_obj = match params_in.props {
        Value::Object(m) => m,
        _ => Map::new(),
    };
    let mut blob_hash_bytes: Option<[u8; 32]> = None;
    let mut vfs_path_opt: Option<String> = match params_in.vfs_path {
        Some(ref p) if !p.trim().is_empty() => Some(vfs::normalize_path(p)?),
        _ => None,
    };
    let mut initial_artifact_files = params_in.files;

    if params_in.kind == "artifact" {
        let dir = vfs_path_opt
            .clone()
            .unwrap_or_else(|| format!("/artifacts/{id}"));
        let art_type = props_obj
            .get("artifact_type")
            .and_then(Value::as_str)
            .unwrap_or("html")
            .to_owned();
        props_obj.insert("artifact_type".into(), json!(art_type));
        props_obj.insert("vfs_dir".into(), json!(dir));
        vfs_path_opt = Some(dir);
        if init_artifact {
            if initial_artifact_files.is_empty() {
                let (entry, starter) = starter_artifact_files(&art_type, &params_in.title);
                props_obj
                    .entry("entry".to_owned())
                    .or_insert_with(|| json!(entry));
                initial_artifact_files = starter;
            } else if !props_obj.contains_key("entry") {
                let default_entry = if initial_artifact_files.contains_key("index.html") {
                    "index.html".to_owned()
                } else if initial_artifact_files.contains_key("deck.json") {
                    "deck.json".to_owned()
                } else if initial_artifact_files.contains_key("README.md") {
                    "README.md".to_owned()
                } else {
                    initial_artifact_files
                        .keys()
                        .next()
                        .cloned()
                        .unwrap_or_else(|| "index.html".into())
                };
                props_obj.insert("entry".into(), json!(default_entry));
            }
        }
    } else if params_in.kind == "file" {
        let fname = params_in
            .filename
            .clone()
            .or_else(|| {
                props_obj
                    .get("filename")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .or_else(|| vfs_path_opt.as_deref().map(vfs::base_name))
            .unwrap_or_else(|| {
                if params_in.title.trim().is_empty() {
                    "untitled.txt".into()
                } else {
                    params_in.title.trim().to_owned()
                }
            });
        let mime = params_in
            .mime_type
            .clone()
            .or_else(|| {
                props_obj
                    .get("mime_type")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| vfs::guess_mime(&fname).to_owned());

        if let Some(bytes) = params_in.file_bytes {
            let h = blobs::store_bytes(tx.conn, &bytes)?;
            blob_hash_bytes = Some(h);
            props_obj.insert("byte_len".into(), json!(bytes.len()));
            if let Some(ref vp) = vfs_path_opt {
                vfs::write_file_from_hash(tx, vp, &h, bytes.len() as i64, Some(&mime))?;
            }
        } else if let Some(ref hex) = params_in.blob_hash {
            let h = blobs::hex_decode_32(hex)?;
            blob_hash_bytes = Some(h);
            if let Some((_, len)) = blobs::lookup_blob_meta(tx.conn, &h)? {
                props_obj.insert("byte_len".into(), json!(len));
                if let Some(ref vp) = vfs_path_opt {
                    vfs::write_file_from_hash(tx, vp, &h, len as i64, Some(&mime))?;
                }
            }
        } else if let Some(ref vp) = vfs_path_opt
            && let Some(info) = vfs::stat(tx.conn, vp)?
            && let Some(hex) = info.content_hash.as_deref()
            && let Ok(h) = blobs::hex_decode_32(hex)
        {
            blob_hash_bytes = Some(h);
            props_obj.insert("byte_len".into(), json!(info.byte_len));
            props_obj.insert("mime_type".into(), json!(info.mime_type));
        } else {
            // Starter CSV / TSV if mime is tabular and no data provided
            if mime.starts_with("text/csv") {
                let starter = b"Item,Status,Notes\n,,\n";
                let h = blobs::store_bytes(tx.conn, starter)?;
                blob_hash_bytes = Some(h);
                props_obj.insert("byte_len".into(), json!(starter.len()));
                if let Some(ref vp) = vfs_path_opt {
                    vfs::write_file_from_hash(tx, vp, &h, starter.len() as i64, Some(&mime))?;
                }
            } else if mime.starts_with("text/tab-separated-values") || mime.starts_with("text/tsv") {
                let starter = b"Item\tStatus\tNotes\n\t\t\n";
                let h = blobs::store_bytes(tx.conn, starter)?;
                blob_hash_bytes = Some(h);
                props_obj.insert("byte_len".into(), json!(starter.len()));
                if let Some(ref vp) = vfs_path_opt {
                    vfs::write_file_from_hash(tx, vp, &h, starter.len() as i64, Some(&mime))?;
                }
            }
        }
        props_obj
            .entry("filename".to_owned())
            .or_insert_with(|| json!(fname));
        props_obj
            .entry("mime_type".to_owned())
            .or_insert_with(|| json!(mime));
    } else {
        if params_in.kind == "embed" && vfs_path_opt.is_none()
            && let Some(uri) = props_obj.get("uri").and_then(Value::as_str)
            && let Some(raw_vp) = uri.strip_prefix("vfs://").and_then(|s| s.split(['?', '#']).next())
            && !raw_vp.trim().is_empty()
            && let Ok(norm) = vfs::normalize_path(raw_vp)
        {
            vfs_path_opt = Some(norm);
        }
        if let Some(ref hex) = params_in.blob_hash
            && let Ok(h) = blobs::hex_decode_32(hex)
        {
            blob_hash_bytes = Some(h);
        } else if params_in.kind == "embed"
            && let Some(ref vp) = vfs_path_opt
            && let Ok(Some(info)) = vfs::stat(tx.conn, vp)
            && info.entry_type == "file"
            && let Some(hex) = info.content_hash.as_deref()
            && let Ok(h) = blobs::hex_decode_32(hex)
        {
            blob_hash_bytes = Some(h);
        }
    }

    let title = if params_in.title.trim().is_empty() && params_in.kind == "file" {
        props_obj
            .get("filename")
            .and_then(Value::as_str)
            .unwrap_or("File")
            .to_owned()
    } else {
        params_in.title.trim().to_owned()
    };

    let props_json =
        serde_json::to_string(&Value::Object(props_obj)).map_err(|e| Error::bad(e.to_string()))?;
    let initial_hash = compute_block_row_hash(
        &params_in.kind,
        &title,
        &props_json,
        blob_hash_bytes.as_ref().map(|b| b.as_slice()),
        vfs_path_opt.as_deref(),
    );
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO blocks(
            id, kind, parent_id, parent_ts, order_key, order_ts,
            title, title_ts, props_json, props_ts, blob_hash, vfs_path, content_hash,
            created_at, updated_at, deleted, deleted_ts, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?4,?6,?4,?7,?4,?8,?9,?10,?11,?11,0,'',?12)",
    )?
    .execute(params![
        id,
        &params_in.kind,
        params_in.parent_id,
        &ts,
        &order_key,
        &title,
        &props_json,
        blob_hash_bytes.as_ref().map(|b| b.as_slice()),
        vfs_path_opt.as_deref(),
        &initial_hash,
        now,
        srev
    ])?;

    if params_in.kind == "artifact" && init_artifact {
        let dir = vfs_path_opt
            .as_deref()
            .unwrap_or("")
            .to_owned();
        vfs::mkdir(tx, &dir)?;
        for (rel, text) in &initial_artifact_files {
            let clean = rel.trim_start_matches('/');
            let full = vfs::normalize_path(&format!("{dir}/{clean}"))?;
            vfs::write_file(tx, &full, text.as_bytes(), None)?;
        }
        vfs::create_snapshot(tx, &dir, None, params_in.branch_id, "Initial version")?;
    }

    // Create initial sub-blocks if this is a doc with markdown or explicit children
    if params_in.kind == "doc" {
        let specs = if !params_in.children.is_empty() {
            params_in.children
        } else if let Some(ref md) = params_in.markdown {
            parse_markdown_to_sub_blocks(md)
        } else {
            Vec::new()
        };
        for spec in specs {
            create_block(
                tx,
                CreateBlockParams {
                    kind: spec.kind,
                    title: spec.title,
                    parent_id: Some(id),
                    after_id: None,
                    before_id: None,
                    props: spec.props,
                    markdown: None,
                    children: Vec::new(),
                    file_bytes: None,
                    blob_hash: spec.blob_hash,
                    filename: None,
                    mime_type: None,
                    vfs_path: spec.vfs_path,
                    files: BTreeMap::new(),
                    layout: None,
                    branch_id: params_in.branch_id,
                },
            )?;
        }
        recompute_and_store_block_hash(tx, id)?;
    }

    // If parent is a canvas, ensure this block has a placement on that canvas
    if let Some(pid) = params_in.parent_id {
        let parent_kind: Option<String> = tx
            .prepare_cached("SELECT kind FROM blocks WHERE id=?1 AND deleted=0")?
            .query_row([pid], |r| r.get(0))
            .optional()?;
        if parent_kind.as_deref() == Some("canvas") {
            let (def_w, def_h) = default_size_for_kind(&params_in.kind);
            let pl = params_in.layout.unwrap_or_default();
            let (auto_x, auto_y) = if let (Some(x), Some(y)) = (pl.x, pl.y) {
                (x, y)
            } else {
                auto_place_coords(tx.conn, pid.as_str(), def_w, def_h)?
            };
            upsert_placement(
                tx,
                pid.as_str(),
                "block",
                id.as_str(),
                auto_x,
                auto_y,
                Some(pl.w.unwrap_or(def_w)),
                Some(pl.h.unwrap_or(def_h)),
                pl.collapsed,
                pl.color.as_deref(),
            )?;
        } else if parent_kind.as_deref() == Some("doc") {
            recompute_and_store_block_hash(tx, pid)?;
        }
    }

    tx.stage_catalog();
    get_block(tx.conn, id)
}

#[derive(Default)]
pub struct UpdateBlockParams {
    pub title: Option<String>,
    pub props: Option<Value>,
    pub markdown: Option<String>,
    pub children: Option<Vec<SubBlockSpec>>,
    pub file_bytes: Option<Vec<u8>>,
    pub blob_hash: Option<String>,
    pub mime_type: Option<String>,
    pub vfs_path: Option<Option<String>>,
}

pub fn update_block(
    tx: &mut DbTx<'_>,
    id: BlockId,
    patch_in: UpdateBlockParams,
) -> Result<BlockView> {
    let cur = get_block(tx.conn, id)?;
    let now = crate::utc::now_ms();
    let mut changed = false;

    if let Some(title) = patch_in.title {
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE blocks SET title=?2, title_ts=?3, updated_at=?4, sync_rev=?5
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![id, title.trim(), &ts, now, srev])?;
        changed = true;
    }

    let mut merged_props = cur.props.as_object().cloned().unwrap_or_default();
    let mut props_dirty = false;
    if let Some(p) = patch_in.props {
        if !p.is_object() {
            return Err(Error::bad("block props must be a JSON object"));
        }
        if let Value::Object(obj) = p {
            for (k, v) in obj {
                merged_props.insert(k, v);
            }
            props_dirty = true;
        }
    }
    if let Some(ref mime) = patch_in.mime_type {
        merged_props.insert("mime_type".into(), json!(mime));
        props_dirty = true;
    }

    let mut next_vfs_path = cur.vfs_path.clone();
    let mut vfs_changed = false;
    if let Some(vp_opt) = patch_in.vfs_path {
        next_vfs_path = match vp_opt {
            Some(ref s) if !s.trim().is_empty() => Some(vfs::normalize_path(s)?),
            _ => None,
        };
        vfs_changed = true;
    }

    let mut next_blob_hash: Option<[u8; 32]> = cur
        .blob_hash
        .as_deref()
        .and_then(|h| blobs::hex_decode_32(h).ok());
    let mut blob_changed = false;
    if let Some(bytes) = patch_in.file_bytes {
        let h = blobs::store_bytes(tx.conn, &bytes)?;
        next_blob_hash = Some(h);
        merged_props.insert("byte_len".into(), json!(bytes.len()));
        props_dirty = true;
        blob_changed = true;
        if let Some(ref vp) = next_vfs_path {
            let mime = merged_props.get("mime_type").and_then(Value::as_str);
            vfs::write_file_from_hash(tx, vp, &h, bytes.len() as i64, mime)?;
        }
    } else if let Some(ref hex) = patch_in.blob_hash {
        let h = blobs::hex_decode_32(hex)?;
        next_blob_hash = Some(h);
        blob_changed = true;
        if let Some((_, len)) = blobs::lookup_blob_meta(tx.conn, &h)? {
            merged_props.insert("byte_len".into(), json!(len));
            props_dirty = true;
            if let Some(ref vp) = next_vfs_path {
                let mime = merged_props.get("mime_type").and_then(Value::as_str);
                vfs::write_file_from_hash(tx, vp, &h, len as i64, mime)?;
            }
        }
    } else if vfs_changed
        && let Some(ref vp) = next_vfs_path
        && let Some(h) = next_blob_hash
        && let Some((_, len)) = blobs::lookup_blob_meta(tx.conn, &h)?
    {
        // Linking an existing blob-backed block to a VFS path writes its bytes into VFS (zero-copy via hash).
        let mime = merged_props.get("mime_type").and_then(Value::as_str);
        vfs::write_file_from_hash(tx, vp, &h, len as i64, mime)?;
    }

    if props_dirty || blob_changed || vfs_changed {
        let encoded = serde_json::to_string(&Value::Object(merged_props))
            .map_err(|e| Error::bad(e.to_string()))?;
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE blocks
             SET props_json=?2, props_ts=?3, blob_hash=?4, vfs_path=?5, updated_at=?6, sync_rev=?7
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![
            id,
            &encoded,
            &ts,
            next_blob_hash.as_ref().map(|b| b.as_slice()),
            next_vfs_path.as_deref(),
            now,
            srev
        ])?;
        changed = true;
    }

    // Replace child sub-blocks cleanly when updating a doc via structured `children` or `markdown`
    let next_children: Option<Vec<SubBlockSpec>> = if cur.kind == "doc" {
        if let Some(specs) = patch_in.children {
            Some(specs)
        } else {
            patch_in
                .markdown
                .as_deref()
                .map(parse_markdown_to_sub_blocks)
        }
    } else {
        None
    };
    if let Some(specs) = next_children {
        // Stable ID-preserving diff update: match by explicit `spec.id` (same kind), then
        // positional same-kind fallback, then content-equal unclaimed fallback. `blocks.kind`
        // remains immutable — a kind change replaces the sub-block with a fresh ID.
        let old_children = list_blocks(tx.conn, Some(Some(id)), None, None, false, true)?;
        let old_by_id: HashMap<BlockId, usize> = old_children
            .iter()
            .enumerate()
            .map(|(i, b)| (b.id, i))
            .collect();
        let mut claimed = vec![false; old_children.len()];
        let mut matched: Vec<Option<usize>> = vec![None; specs.len()];

        // Pass 1: explicit spec.id with matching kind
        for (si, spec) in specs.iter().enumerate() {
            if let Some(sid) = spec.id
                && let Some(&oi) = old_by_id.get(&sid)
                && !claimed[oi]
                && old_children[oi].kind == spec.kind
            {
                claimed[oi] = true;
                matched[si] = Some(oi);
            }
        }
        // Pass 2: exact content match for unclaimed same-kind specs (preserves IDs on top-insert in Markdown!)
        for (si, spec) in specs.iter().enumerate() {
            if matched[si].is_some() || spec.id.is_some() {
                continue;
            }
            let norm_props = if spec.props.is_object() {
                &spec.props
            } else {
                &Value::Null
            };
            if let Some(oi) = old_children.iter().enumerate().position(|(i, old)| {
                !claimed[i]
                    && old.kind == spec.kind
                    && old.title == spec.title.trim()
                    && (norm_props.is_object() && &old.props == norm_props
                        || (!norm_props.is_object() && old.props == json!({})))
            }) {
                claimed[oi] = true;
                matched[si] = Some(oi);
            }
        }
        // Pass 3: positional same-kind fallback
        for (si, spec) in specs.iter().enumerate() {
            if matched[si].is_some() {
                continue;
            }
            if si < old_children.len() && !claimed[si] && old_children[si].kind == spec.kind {
                claimed[si] = true;
                matched[si] = Some(si);
            }
        }

        let mut prev_order: Option<String> = None;
        let mut any_child_changed = false;

        for (si, spec) in specs.into_iter().enumerate() {
            validate_block_kind(&spec.kind)?;
            let norm_props = if spec.props.is_object() {
                spec.props
            } else {
                json!({})
            };
            let mut vfs_opt = match spec.vfs_path.as_deref() {
                Some(vp) if !vp.trim().is_empty() => Some(vfs::normalize_path(vp)?),
                _ => None,
            };
            if spec.kind == "embed"
                && vfs_opt.is_none()
                && let Some(uri) = norm_props.get("uri").and_then(Value::as_str)
                && let Some(raw_vp) =
                    uri.strip_prefix("vfs://").and_then(|s| s.split(['?', '#']).next())
                && !raw_vp.trim().is_empty()
                && let Ok(norm) = vfs::normalize_path(raw_vp)
            {
                vfs_opt = Some(norm);
            }

            // Look ahead for the next matched old child whose order_key is strictly after prev_order
            let next_anchor: Option<&str> = matched[si + 1..]
                .iter()
                .flatten()
                .map(|&oi| old_children[oi].order_key.as_str())
                .find(|k| prev_order.as_deref().is_none_or(|p| p < *k));

            if let Some(oi) = matched[si] {
                let old = &old_children[oi];
                let mut blob_bytes = match spec.blob_hash.as_deref() {
                    Some(h) if !h.trim().is_empty() => Some(blobs::hex_decode_32(h)?),
                    _ => None,
                };
                if blob_bytes.is_none() && spec.kind == "embed" {
                    if let Some(ref vp) = vfs_opt
                        && let Ok(Some(info)) = vfs::stat(tx.conn, vp)
                        && info.entry_type == "file"
                        && let Some(hex) = info.content_hash.as_deref()
                        && let Ok(h) = blobs::hex_decode_32(hex)
                    {
                        blob_bytes = Some(h);
                    } else if old.vfs_path == vfs_opt
                        && let Some(ref old_h) = old.blob_hash
                        && let Ok(h) = blobs::hex_decode_32(old_h)
                    {
                        // Preserve frozen blob_hash fallback if the VFS file was deleted
                        blob_bytes = Some(h);
                    }
                }
                let norm_blob_hex = blob_bytes.as_ref().map(|b| blobs::hex_encode(b));

                let can_keep_order = prev_order
                    .as_deref()
                    .is_none_or(|p| p < old.order_key.as_str())
                    && next_anchor.is_none_or(|hi| old.order_key.as_str() < hi);
                let next_order = if can_keep_order {
                    old.order_key.clone()
                } else {
                    order_between(prev_order.as_deref(), next_anchor)
                };
                prev_order = Some(next_order.clone());

                let clean_title = spec.title.trim();
                let need_update = old.title != clean_title
                    || old.props != norm_props
                    || old.blob_hash != norm_blob_hex
                    || old.vfs_path != vfs_opt
                    || old.order_key != next_order;
                if need_update {
                    let encoded_props = serde_json::to_string(&norm_props)
                        .map_err(|e| Error::bad(e.to_string()))?;
                    let ts = tx.tick_hlc()?;
                    let srev = next_catalog_rev(tx.conn)?;
                    tx.prepare_cached(
                        "UPDATE blocks
                         SET title=?2, title_ts=?3, props_json=?4, props_ts=?3,
                             blob_hash=?5, vfs_path=?6, order_key=?7, order_ts=?3,
                             updated_at=?8, sync_rev=?9
                         WHERE id=?1 AND deleted=0",
                    )?
                    .execute(params![
                        old.id,
                        clean_title,
                        &ts,
                        &encoded_props,
                        blob_bytes.as_ref().map(|b| b.as_slice()),
                        vfs_opt.as_deref(),
                        &next_order,
                        now,
                        srev
                    ])?;
                    recompute_and_store_block_hash(tx, old.id)?;
                    any_child_changed = true;
                }
            } else {
                let next_order = order_between(prev_order.as_deref(), next_anchor);
                prev_order = Some(next_order.clone());
                create_block_inner(
                    tx,
                    CreateBlockParams {
                        kind: spec.kind,
                        title: spec.title,
                        parent_id: Some(id),
                        after_id: None,
                        before_id: None,
                        props: norm_props,
                        markdown: None,
                        children: Vec::new(),
                        file_bytes: None,
                        blob_hash: spec.blob_hash,
                        filename: None,
                        mime_type: None,
                        vfs_path: vfs_opt,
                        files: BTreeMap::new(),
                        layout: None,
                        branch_id: None,
                    },
                    true,
                    Some(next_order),
                )?;
                any_child_changed = true;
            }
        }
        // Soft-delete any unclaimed old sub-blocks
        for (oi, old) in old_children.into_iter().enumerate() {
            if !claimed[oi] {
                delete_block(tx, old.id)?;
                any_child_changed = true;
            }
        }
        if any_child_changed {
            changed = true;
        }
    }

    if changed {
        recompute_and_store_block_hash(tx, id)?;
        if let Some(pid) = cur.parent_id {
            let pkind: Option<String> = tx
                .prepare_cached("SELECT kind FROM blocks WHERE id=?1 AND deleted=0")?
                .query_row([pid], |r| r.get(0))
                .optional()?;
            if pkind.as_deref() == Some("doc") {
                recompute_and_store_block_hash(tx, pid)?;
            }
        }
        tx.stage_catalog();
    }
    get_block(tx.conn, id)
}

pub fn move_block(
    tx: &mut DbTx<'_>,
    id: BlockId,
    new_parent_id: Option<Option<BlockId>>,
    after_id: Option<BlockId>,
    before_id: Option<BlockId>,
) -> Result<BlockView> {
    let cur = get_block(tx.conn, id)?;
    let target_parent = new_parent_id.unwrap_or(cur.parent_id);
    if target_parent == Some(id) {
        return Err(Error::bad("cannot move a block into itself"));
    }
    // Cycle guard when reparenting
    if let Some(mut p) = target_parent {
        for _ in 0..64 {
            if p == id {
                return Err(Error::bad("reparenting would create a cycle"));
            }
            let next: Option<BlockId> = tx
                .prepare_cached("SELECT parent_id FROM blocks WHERE id=?1 AND deleted=0")?
                .query_row([p], |r| r.get(0))
                .optional()?
                .flatten();
            let Some(np) = next else { break };
            p = np;
        }
    }
    let next_order = resolve_order_key_for_parent(tx.conn, target_parent, after_id, before_id)?;
    let ts = tx.tick_hlc()?;
    let now = crate::utc::now_ms();
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "UPDATE blocks
         SET parent_id=?2, parent_ts=?3, order_key=?4, order_ts=?3, updated_at=?5, sync_rev=?6
         WHERE id=?1 AND deleted=0",
    )?
    .execute(params![id, target_parent, &ts, &next_order, now, srev])?;

    if let Some(old_p) = cur.parent_id {
        let _ = recompute_and_store_block_hash(tx, old_p);
    }
    if let Some(new_p) = target_parent {
        let _ = recompute_and_store_block_hash(tx, new_p);
    }
    tx.stage_catalog();
    get_block(tx.conn, id)
}

pub fn append_markdown_to_doc(
    tx: &mut DbTx<'_>,
    doc_id: BlockId,
    markdown: &str,
    after_id: Option<BlockId>,
) -> Result<Vec<BlockView>> {
    let doc = get_block(tx.conn, doc_id)?;
    if doc.kind != "doc" {
        return Err(Error::bad("append_markdown requires a 'doc' block"));
    }
    let mut created = Vec::new();
    let mut cursor = after_id;
    for spec in parse_markdown_to_sub_blocks(markdown) {
        let b = create_block(
            tx,
            CreateBlockParams {
                kind: spec.kind,
                title: spec.title,
                parent_id: Some(doc_id),
                after_id: cursor,
                before_id: None,
                props: spec.props,
                markdown: None,
                children: Vec::new(),
                file_bytes: None,
                blob_hash: spec.blob_hash,
                filename: None,
                mime_type: None,
                vfs_path: spec.vfs_path,
                files: BTreeMap::new(),
                layout: None,
                branch_id: None,
            },
        )?;
        cursor = Some(b.id);
        created.push(b);
    }
    recompute_and_store_block_hash(tx, doc_id)?;
    tx.stage_catalog();
    Ok(created)
}

pub fn delete_block(tx: &mut DbTx<'_>, id: BlockId) -> Result<bool> {
    let cur = get_block(tx.conn, id).ok();
    let Some(root_blk) = cur else {
        return Ok(false);
    };

    if root_blk.kind == "canvas" && root_blk.parent_id.is_none() {
        return Err(Error::conflict("cannot delete the root canvas"));
    }

    // Recursively collect the full descendant subtree (sub-canvases, docs, files, doc sub-blocks).
    let mut subtree: Vec<(BlockId, String, Option<String>)> =
        vec![(root_blk.id, root_blk.kind.clone(), root_blk.vfs_path.clone())];
    let mut cursor = 0usize;
    while cursor < subtree.len() {
        let parent_id = subtree[cursor].0;
        cursor += 1;
        let mut stmt = tx.prepare_cached(
            "SELECT id, kind, vfs_path FROM blocks WHERE parent_id=?1 AND deleted=0",
        )?;
        let mut rows = stmt.query([parent_id])?;
        while let Some(r) = rows.next()? {
            let cid: BlockId = r.get(0)?;
            let ckind: String = r.get(1)?;
            let cvfs: Option<String> = r.get(2)?;
            if !subtree.iter().any(|(x, _, _)| *x == cid) {
                subtree.push((cid, ckind, cvfs));
            }
        }
    }

    let deleted_canvases: Vec<BlockId> = subtree
        .iter()
        .filter(|(_, k, _)| k == "canvas")
        .map(|(bid, _, _)| *bid)
        .collect();
    if !deleted_canvases.is_empty() {
        let total_canvases: i64 = tx
            .prepare_cached("SELECT count(*) FROM blocks WHERE kind='canvas' AND deleted=0")?
            .query_row([], |r| r.get(0))?;
        if total_canvases <= deleted_canvases.len() as i64 {
            return Err(Error::conflict("cannot delete the last active canvas"));
        }
    }

    let now = crate::utc::now_ms();
    if !deleted_canvases.is_empty() {
        let fallback_canvas = match root_blk.parent_id {
            Some(pid) => pid,
            None => ensure_default_canvas(tx)?,
        };
        for cid in &deleted_canvases {
            let ts = tx.tick_hlc()?;
            let srev = next_catalog_rev(tx.conn)?;
            tx.prepare_cached(
                "UPDATE branches
                 SET canvas_id=?2, canvas_ts=?3, updated_at=max(updated_at,?4), sync_rev=?5
                 WHERE canvas_id=?1 AND deleted=0",
            )?
            .execute(params![
                cid.as_str(),
                fallback_canvas.as_str(),
                &ts,
                now,
                srev
            ])?;
        }
    }

    let mut any_deleted = false;
    for (bid, kind, vfs_path) in &subtree {
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        let n = tx
            .prepare_cached(
                "UPDATE blocks SET deleted=1, deleted_ts=?2, updated_at=?3, sync_rev=?4
                 WHERE id=?1 AND deleted=0",
            )?
            .execute(params![bid, &ts, now, srev])?;
        if n == 0 {
            continue;
        }
        any_deleted = true;

        // Soft-delete placements referencing this block (or hosted inside this canvas)
        let pts = tx.tick_hlc()?;
        let prev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE canvas_placements SET deleted=1, hlc_ts=?2, sync_rev=?3
             WHERE ((target_kind='block' AND target_id=?1) OR canvas_id=?1) AND deleted=0",
        )?
        .execute(params![bid.as_str(), &pts, prev])?;

        // Soft-delete freeform canvas links touching this block or canvas
        let lts = tx.tick_hlc()?;
        let lrev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE canvas_links SET deleted=1, hlc_ts=?2, sync_rev=?3
             WHERE (from_id=?1 OR to_id=?1 OR canvas_id=?1) AND deleted=0",
        )?
        .execute(params![bid.as_str(), &lts, lrev])?;

        // Soft-delete comments attached to this block
        let cts = tx.tick_hlc()?;
        let crev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE block_comments SET deleted=1, updated_at=?2, hlc_ts=?3, sync_rev=?4
             WHERE block_id=?1 AND deleted=0",
        )?
        .execute(params![bid, now, &cts, crev])?;

        // Clean up artifact VFS directory if this was an artifact block
        if kind == "artifact" {
            let art_dir = vfs_path
                .clone()
                .unwrap_or_else(|| format!("/artifacts/{bid}"));
            if art_dir.starts_with("/artifacts/") {
                let _ = vfs::remove(tx, &art_dir, true);
            }
        }
    }

    if any_deleted {
        if let Some(pid) = root_blk.parent_id {
            let _ = recompute_and_store_block_hash(tx, pid);
        }
        tx.stage_catalog();
    }
    Ok(any_deleted)
}

pub fn fork_block(
    tx: &mut DbTx<'_>,
    src_id: BlockId,
    title: Option<String>,
    parent_id: Option<BlockId>,
    branch_id: Option<BranchId>,
    copy_comments: bool,
) -> Result<BlockView> {
    let src = get_block(tx.conn, src_id)?;
    let new_title = title
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("{} (Variant)", src.title));
    let target_parent = parent_id.or(src.parent_id);

    let mut new_props = src.props.as_object().cloned().unwrap_or_default();
    new_props.insert("forked_from".into(), json!(src_id));
    let src_vfs_dir = src.vfs_path.clone();

    // For `file` blocks, snapshot the live VFS blob hash (falling back to stored blob_hash) and
    // detach `vfs_path` so the forked variant never aliases or overwrites the source's VFS path.
    let mut resolved_blob_hash = src.blob_hash.clone();
    if src.kind == "file"
        && let Some(ref vp) = src.vfs_path
        && let Ok(Some(info)) = vfs::stat(tx.conn, vp)
        && info.entry_type == "file"
        && let Some(ref live_h) = info.content_hash
    {
        resolved_blob_hash = Some(live_h.clone());
        new_props.insert("byte_len".into(), json!(info.byte_len));
        new_props.insert("mime_type".into(), json!(info.mime_type));
    }

    // Place forked variant side-by-side next to the source card on the canvas when a source placement exists.
    let side_layout: Option<PlacementInput> = target_parent.and_then(|cid| {
        tx.conn
            .prepare_cached(
                "SELECT x, y, w, h, color FROM canvas_placements
                 WHERE canvas_id=?1 AND target_kind='block' AND target_id=?2 AND deleted=0",
            )
            .ok()?
            .query_row(params![cid.as_str(), src_id.as_str()], |r| {
                let x: f64 = r.get(0)?;
                let y: f64 = r.get(1)?;
                let w: f64 = r.get(2)?;
                let h: f64 = r.get(3)?;
                let color: String = r.get(4)?;
                Ok(PlacementInput {
                    x: Some(x + w + 36.0),
                    y: Some(y),
                    w: Some(w),
                    h: Some(h),
                    collapsed: Some(false),
                    color: if color.is_empty() { None } else { Some(color) },
                })
            })
            .optional()
            .ok()
            .flatten()
    });

    let new_block = create_block_inner(
        tx,
        CreateBlockParams {
            kind: src.kind.clone(),
            title: new_title,
            parent_id: target_parent,
            after_id: None,
            before_id: None,
            props: Value::Object(new_props),
            markdown: None,
            children: Vec::new(),
            file_bytes: None,
            blob_hash: resolved_blob_hash,
            filename: None,
            mime_type: None,
            vfs_path: if src.kind == "artifact" || src.kind == "file" {
                None
            } else {
                src.vfs_path.clone()
            },
            files: BTreeMap::new(),
            layout: side_layout,
            branch_id,
        },
        src.kind != "artifact",
        None,
    )?;

    let mut child_id_map: HashMap<BlockId, BlockId> = HashMap::new();
    if src.kind == "artifact" {
        let src_dir = src_vfs_dir.unwrap_or_else(|| format!("/artifacts/{src_id}"));
        let dst_dir = format!("/artifacts/{}", new_block.id);
        if vfs::stat(tx.conn, &src_dir)?.is_some() {
            let _ = vfs::remove(tx, &dst_dir, true);
            vfs::copy_tree(tx, &src_dir, &dst_dir)?;
            vfs::create_snapshot(
                tx,
                &dst_dir,
                None,
                branch_id,
                &format!("Forked from {}", src.title),
            )?;
        } else {
            vfs::mkdir(tx, &dst_dir)?;
            vfs::create_snapshot(
                tx,
                &dst_dir,
                None,
                branch_id,
                &format!("Forked from {}", src.title),
            )?;
        }
        recompute_and_store_block_hash(tx, new_block.id)?;
    } else if src.kind == "doc" {
        let children = list_blocks(tx.conn, Some(Some(src_id)), None, None, false, true)?;
        for child in children {
            let old_cid = child.id;
            let new_child = create_block(
                tx,
                CreateBlockParams {
                    kind: child.kind,
                    title: child.title,
                    parent_id: Some(new_block.id),
                    after_id: None,
                    before_id: None,
                    props: child.props,
                    markdown: None,
                    children: Vec::new(),
                    file_bytes: None,
                    blob_hash: child.blob_hash,
                    filename: None,
                    mime_type: None,
                    vfs_path: child.vfs_path,
                    files: BTreeMap::new(),
                    layout: None,
                    branch_id,
                },
            )?;
            child_id_map.insert(old_cid, new_child.id);
        }
        recompute_and_store_block_hash(tx, new_block.id)?;
    }

    if copy_comments {
        for c in list_comments(tx.conn, src_id, Some("open"))? {
            let mut anchor = c.anchor;
            if let Some(obj) = anchor.as_object_mut() {
                for key in ["sub_block_id", "block_id"] {
                    if let Some(s) = obj.get(key).and_then(Value::as_str)
                        && let Ok(parsed) = s.parse::<BlockId>()
                    {
                        if let Some(&mapped) = child_id_map.get(&parsed) {
                            obj.insert(key.into(), json!(mapped));
                        } else if parsed == src_id {
                            obj.insert(key.into(), json!(new_block.id));
                        }
                    }
                }
            }
            add_comment(tx, new_block.id, &c.author, anchor, &c.body)?;
        }
        for (&old_cid, &new_cid) in &child_id_map {
            for c in list_comments(tx.conn, old_cid, Some("open"))? {
                let mut anchor = c.anchor;
                if let Some(obj) = anchor.as_object_mut() {
                    for key in ["sub_block_id", "block_id"] {
                        if let Some(s) = obj.get(key).and_then(Value::as_str)
                            && let Ok(parsed) = s.parse::<BlockId>()
                        {
                            if let Some(&mapped) = child_id_map.get(&parsed) {
                                obj.insert(key.into(), json!(mapped));
                            } else if parsed == src_id {
                                obj.insert(key.into(), json!(new_block.id));
                            }
                        }
                    }
                }
                add_comment(tx, new_cid, &c.author, anchor, &c.body)?;
            }
        }
    }
    get_block(tx.conn, new_block.id)
}

/// Reads bytes for a `file` block: prefers live `vfs_path` if active, falls back to `blob_hash`.
pub fn read_file_block_bytes(conn: &Connection, id: BlockId) -> Result<(String, String, Vec<u8>)> {
    let b = get_block(conn, id)?;
    let fname = b
        .props
        .get("filename")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&b.title)
        .to_owned();
    let fallback_mime = b
        .props
        .get("mime_type")
        .and_then(Value::as_str)
        .unwrap_or("application/octet-stream")
        .to_owned();
    if let Some(ref vp) = b.vfs_path
        && let Ok((info, bytes)) = vfs::read_file(conn, vp)
    {
        return Ok((info.name, info.mime_type, bytes));
    }
    if let Some(ref hex) = b.blob_hash {
        let h = blobs::hex_decode_32(hex)?;
        if let Some(bytes) = blobs::read_bytes(conn, &h)? {
            return Ok((fname, fallback_mime, bytes));
        }
        return Err(Error::conflict(format!(
            "file block {id} blob bytes unavailable locally"
        )));
    }
    Err(Error::not_found(format!("file block {id} has no content")))
}

pub async fn ensure_and_read_file_block(
    app: &App,
    id: BlockId,
) -> Result<(String, String, Vec<u8>)> {
    let meta = app.db.call(move |s| get_block(&s.conn, id)).await?;
    if let Some(ref vp) = meta.vfs_path
        && let Ok((info, bytes)) = vfs::ensure_and_read_file(app, vp).await
    {
        return Ok((info.name, info.mime_type, bytes));
    }
    if let Some(ref hex) = meta.blob_hash {
        let h = blobs::hex_decode_32(hex)?;
        let len = meta.props.get("byte_len").and_then(Value::as_i64);
        app.cluster.ensure_blob_data(h, len).await?;
    }
    app.db
        .call(move |s| read_file_block_bytes(&s.conn, id))
        .await
}

// =============================================================================
// Unified Spatial Placements (`canvas_placements`)
// =============================================================================

fn auto_place_coords(conn: &Connection, canvas_id: &str, w: f64, h: f64) -> Result<(f64, f64)> {
    let count: i64 = conn
        .prepare_cached(
            "SELECT count(*) FROM canvas_placements WHERE canvas_id=?1 AND target_kind='block' AND deleted=0",
        )?
        .query_row([canvas_id], |r| r.get(0))?;
    let col = (count % 3) as f64;
    let row = (count / 3) as f64;
    Ok((-460.0 - col * (w.max(320.0) + 48.0), 80.0 + row * (h.max(220.0) + 48.0)))
}

#[allow(
    clippy::too_many_arguments,
    reason = "canvas placement upsert takes explicit coordinates, dimensions, and visual flags"
)]
pub fn upsert_placement(
    tx: &mut DbTx<'_>,
    canvas_id: &str,
    target_kind: &str,
    target_id: &str,
    x: f64,
    y: f64,
    w: Option<f64>,
    h: Option<f64>,
    collapsed: Option<bool>,
    color: Option<&str>,
) -> Result<()> {
    if !matches!(target_kind, "block" | "turn" | "commit") {
        return Err(Error::bad("invalid placement target_kind"));
    }
    let cur: Option<(f64, f64, bool, String)> = tx
        .prepare_cached(
            "SELECT w, h, collapsed, color FROM canvas_placements
             WHERE canvas_id=?1 AND target_kind=?2 AND target_id=?3",
        )?
        .query_row(params![canvas_id, target_kind, target_id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0, r.get(3)?))
        })
        .optional()?;
    let (cw, ch, ccol, ccolor) = cur.unwrap_or((320.0, 220.0, false, String::new()));
    let nw = w.unwrap_or(cw).clamp(160.0, 2400.0);
    let nh = h.unwrap_or(ch).clamp(80.0, 2400.0);
    let ncol = collapsed.unwrap_or(ccol);
    let ncolor = color.unwrap_or(&ccolor);
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO canvas_placements(
            canvas_id, target_kind, target_id, x, y, w, h, collapsed, color, deleted, hlc_ts, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,0,?10,?11)
         ON CONFLICT(canvas_id, target_kind, target_id) DO UPDATE SET
            x=excluded.x, y=excluded.y, w=excluded.w, h=excluded.h,
            collapsed=excluded.collapsed, color=excluded.color,
            deleted=0, hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        canvas_id,
        target_kind,
        target_id,
        x,
        y,
        nw,
        nh,
        i64::from(ncol),
        ncolor,
        &ts,
        srev
    ])?;
    tx.stage_catalog();
    Ok(())
}

pub fn list_placements(conn: &Connection, canvas_id: Option<&str>) -> Result<Vec<PlacementView>> {
    let mut out = Vec::new();
    match canvas_id {
        Some(cid) => {
            let mut stmt = conn.prepare_cached(
                "SELECT canvas_id, target_kind, target_id, x, y, w, h, collapsed, color
                 FROM canvas_placements WHERE canvas_id=?1 AND deleted=0",
            )?;
            let rows = stmt
                .query_map([cid], |r| {
                    Ok(PlacementView {
                        canvas_id: r.get(0)?,
                        target_kind: r.get(1)?,
                        target_id: r.get(2)?,
                        x: r.get(3)?,
                        y: r.get(4)?,
                        w: r.get(5)?,
                        h: r.get(6)?,
                        collapsed: r.get::<_, i64>(7)? != 0,
                        color: r.get(8)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            out.extend(rows);
        }
        None => {
            let mut stmt = conn.prepare_cached(
                "SELECT canvas_id, target_kind, target_id, x, y, w, h, collapsed, color
                 FROM canvas_placements WHERE deleted=0",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(PlacementView {
                        canvas_id: r.get(0)?,
                        target_kind: r.get(1)?,
                        target_id: r.get(2)?,
                        x: r.get(3)?,
                        y: r.get(4)?,
                        w: r.get(5)?,
                        h: r.get(6)?,
                        collapsed: r.get::<_, i64>(7)? != 0,
                        color: r.get(8)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            out.extend(rows);
        }
    }
    Ok(out)
}

pub fn get_block_placement(
    conn: &Connection,
    canvas_id: &str,
    block_id: BlockId,
) -> Result<Option<PlacementView>> {
    Ok(conn
        .prepare_cached(
            "SELECT canvas_id, target_kind, target_id, x, y, w, h, collapsed, color
             FROM canvas_placements
             WHERE canvas_id=?1 AND target_kind='block' AND target_id=?2 AND deleted=0",
        )?
        .query_row(params![canvas_id, block_id.as_str()], |r| {
            Ok(PlacementView {
                canvas_id: r.get(0)?,
                target_kind: r.get(1)?,
                target_id: r.get(2)?,
                x: r.get(3)?,
                y: r.get(4)?,
                w: r.get(5)?,
                h: r.get(6)?,
                collapsed: r.get::<_, i64>(7)? != 0,
                color: r.get(8)?,
            })
        })
        .optional()?)
}

// =============================================================================
// Anchored Comments (`block_comments`)
// =============================================================================

pub fn list_comments(
    conn: &Connection,
    block_id: BlockId,
    status_filter: Option<&str>,
) -> Result<Vec<BlockCommentView>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, block_id, author, anchor_json, body, status, reply, resolved_by_commit_id, created_at, updated_at
         FROM block_comments
         WHERE block_id=?1 AND deleted=0
         ORDER BY created_at ASC, id ASC",
    )?;
    let mut rows = stmt.query([block_id])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        let status: String = r.get(5)?;
        if let Some(sf) = status_filter
            && !sf.is_empty()
            && status != sf
        {
            continue;
        }
        let anchor_raw: String = r.get(3)?;
        let anchor = serde_json::from_str::<Value>(&anchor_raw).unwrap_or_else(|_| json!({}));
        out.push(BlockCommentView {
            id: r.get(0)?,
            block_id: r.get(1)?,
            author: r.get(2)?,
            anchor,
            body: r.get(4)?,
            status,
            reply: r.get(6)?,
            resolved_by_commit_id: r.get(7)?,
            created_at: r.get(8)?,
            updated_at: r.get(9)?,
        });
    }
    Ok(out)
}

pub fn get_comment(conn: &Connection, cid: BlockCommentId) -> Result<BlockCommentView> {
    conn.prepare_cached(
        "SELECT id, block_id, author, anchor_json, body, status, reply, resolved_by_commit_id, created_at, updated_at
         FROM block_comments WHERE id=?1 AND deleted=0",
    )?
    .query_row([cid], |r| {
        let anchor_raw: String = r.get(3)?;
        let anchor = serde_json::from_str::<Value>(&anchor_raw).unwrap_or_else(|_| json!({}));
        Ok(BlockCommentView {
            id: r.get(0)?,
            block_id: r.get(1)?,
            author: r.get(2)?,
            anchor,
            body: r.get(4)?,
            status: r.get(5)?,
            reply: r.get(6)?,
            resolved_by_commit_id: r.get(7)?,
            created_at: r.get(8)?,
            updated_at: r.get(9)?,
        })
    })
    .optional()?
    .ok_or_else(|| Error::not_found(format!("comment not found: {cid}")))
}

pub fn add_comment(
    tx: &mut DbTx<'_>,
    block_id: BlockId,
    author: &str,
    anchor: Value,
    body: &str,
) -> Result<BlockCommentView> {
    let _ = get_block(tx.conn, block_id)?;
    let trimmed = body.trim();
    if trimmed.is_empty() || trimmed.len() > 32 * 1024 {
        return Err(Error::bad("comment body must be nonempty and <= 32 KiB"));
    }
    let anchor_obj = if anchor.is_object() {
        anchor
    } else {
        json!({})
    };
    let anchor_json = serde_json::to_string(&anchor_obj).map_err(|e| Error::bad(e.to_string()))?;
    let cid = BlockCommentId::new()?;
    let now = crate::utc::now_ms();
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    let author_clean = if author.trim().is_empty() {
        "user"
    } else {
        author.trim()
    };
    tx.prepare_cached(
        "INSERT INTO block_comments(
            id, block_id, author, anchor_json, body, status, reply,
            resolved_by_commit_id, created_at, updated_at, deleted, hlc_ts, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,'open','',NULL,?6,?6,0,?7,?8)",
    )?
    .execute(params![
        cid,
        block_id,
        author_clean,
        &anchor_json,
        trimmed,
        now,
        &ts,
        srev
    ])?;
    tx.stage_catalog();
    get_comment(tx.conn, cid)
}

pub fn patch_comment(
    tx: &mut DbTx<'_>,
    cid: BlockCommentId,
    body: Option<String>,
    status: Option<String>,
    reply: Option<String>,
    resolved_by_commit_id: Option<CommitId>,
) -> Result<BlockCommentView> {
    let cur = get_comment(tx.conn, cid)?;
    let next_body = body
        .map(|b| b.trim().to_owned())
        .filter(|b| !b.is_empty())
        .unwrap_or(cur.body);
    let next_status = match status.as_deref() {
        Some("open") => "open".to_owned(),
        Some("resolved") => "resolved".to_owned(),
        Some(other) => return Err(Error::bad(format!("invalid comment status: {other}"))),
        None => cur.status,
    };
    let next_reply = reply.unwrap_or(cur.reply);
    let next_commit = resolved_by_commit_id.or(cur.resolved_by_commit_id);
    let now = crate::utc::now_ms();
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "UPDATE block_comments
         SET body=?2, status=?3, reply=?4, resolved_by_commit_id=?5, updated_at=?6, hlc_ts=?7, sync_rev=?8
         WHERE id=?1 AND deleted=0",
    )?
    .execute(params![
        cid,
        &next_body,
        &next_status,
        &next_reply,
        next_commit,
        now,
        &ts,
        srev
    ])?;
    tx.stage_catalog();
    get_comment(tx.conn, cid)
}

pub fn delete_comment(tx: &mut DbTx<'_>, cid: BlockCommentId) -> Result<Option<BlockId>> {
    let cur = get_comment(tx.conn, cid).ok();
    let Some(c) = cur else {
        return Ok(None);
    };
    let now = crate::utc::now_ms();
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "UPDATE block_comments SET deleted=1, updated_at=?2, hlc_ts=?3, sync_rev=?4 WHERE id=?1",
    )?
    .execute(params![cid, now, &ts, srev])?;
    tx.stage_catalog();
    Ok(Some(c.block_id))
}

pub fn comments_fingerprint(comments: &[BlockCommentView]) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"mygo-comments-v2\0");
    for c in comments {
        h.update(c.id.as_str().as_bytes());
        h.update(b"\0");
        h.update(c.status.as_bytes());
        h.update(b"\0");
        h.update(c.body.as_bytes());
        h.update(b"\0");
        h.update(c.reply.as_bytes());
        h.update(b"\0");
    }
    h.finalize().to_hex().to_string()
}

// =============================================================================
// Freeform Visual Links (`canvas_links`)
// =============================================================================

pub fn list_canvas_links(conn: &Connection, canvas_id: Option<&str>) -> Result<Vec<CanvasLinkView>> {
    match canvas_id {
        Some(cid) => {
            let mut stmt = conn.prepare_cached(
                "SELECT canvas_id, from_id, to_id, label FROM canvas_links
                 WHERE canvas_id=?1 AND deleted=0 ORDER BY from_id, to_id",
            )?;
            let rows = stmt
                .query_map([cid], |r| {
                    Ok(CanvasLinkView {
                        canvas_id: r.get(0)?,
                        from_id: r.get(1)?,
                        to_id: r.get(2)?,
                        label: r.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        }
        None => {
            let mut stmt = conn.prepare_cached(
                "SELECT canvas_id, from_id, to_id, label FROM canvas_links
                 WHERE deleted=0 ORDER BY canvas_id, from_id, to_id",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(CanvasLinkView {
                        canvas_id: r.get(0)?,
                        from_id: r.get(1)?,
                        to_id: r.get(2)?,
                        label: r.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        }
    }
}

pub fn put_canvas_link(
    tx: &mut DbTx<'_>,
    canvas_id: &str,
    from_id: &str,
    to_id: &str,
    label: &str,
) -> Result<()> {
    if canvas_id.trim().is_empty()
        || from_id.trim().is_empty()
        || to_id.trim().is_empty()
        || from_id == to_id
    {
        return Err(Error::bad(
            "canvas_id, from_id, and to_id must be valid distinct nonempty IDs",
        ));
    }
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO canvas_links(canvas_id, from_id, to_id, label, deleted, hlc_ts, sync_rev)
         VALUES(?1,?2,?3,?4,0,?5,?6)
         ON CONFLICT(canvas_id, from_id, to_id) DO UPDATE SET
            label=excluded.label, deleted=0, hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        canvas_id.trim(),
        from_id.trim(),
        to_id.trim(),
        label.trim(),
        &ts,
        srev
    ])?;
    tx.stage_catalog();
    Ok(())
}

pub fn delete_canvas_link(
    tx: &mut DbTx<'_>,
    canvas_id: &str,
    from_id: &str,
    to_id: &str,
) -> Result<bool> {
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    let n = tx
        .prepare_cached(
            "UPDATE canvas_links SET deleted=1, hlc_ts=?4, sync_rev=?5
             WHERE canvas_id=?1 AND from_id=?2 AND to_id=?3 AND deleted=0",
        )?
        .execute(params![
            canvas_id.trim(),
            from_id.trim(),
            to_id.trim(),
            &ts,
            srev
        ])?;
    if n > 0 {
        tx.stage_catalog();
    }
    Ok(n > 0)
}

// =============================================================================
// One-Shot Context Pointers (`context_pointers`) & Frozen Snapshots
// =============================================================================

fn truncate_str(s: &str, max_chars: usize) -> String {
    let mut it = s.chars();
    let out: String = it.by_ref().take(max_chars).collect();
    if it.next().is_some() {
        format!("{out}\n...(truncated; read latest via blocks.get / vfs.read)")
    } else {
        out
    }
}

pub fn format_comments_block(comments: &[BlockCommentView]) -> String {
    if comments.is_empty() {
        return String::new();
    }
    let mut out = String::from("\nOpen anchored comments:\n");
    for (idx, c) in comments.iter().enumerate() {
        let anchor_str = if c.anchor.as_object().is_some_and(|m| !m.is_empty()) {
            let mut bits = Vec::new();
            if let Some(s) = c.anchor.get("selector").and_then(Value::as_str)
                && !s.is_empty()
            {
                bits.push(format!("selector={s}"));
            }
            if let Some(s) = c.anchor.get("quote").and_then(Value::as_str)
                && !s.is_empty()
            {
                bits.push(format!("quote=\"{}\"", truncate_str(s, 80)));
            }
            if let Some(sl) = c.anchor.get("slide").and_then(Value::as_i64) {
                bits.push(format!("slide={sl}"));
            }
            if let Some(ln) = c.anchor.get("line").and_then(Value::as_i64) {
                bits.push(format!("line={ln}"));
            }
            if bits.is_empty() {
                serde_json::to_string(&c.anchor).unwrap_or_default()
            } else {
                bits.join(", ")
            }
        } else {
            "general".into()
        };
        out.push_str(&format!(
            "{}. [comment_id={} author={} anchor=({})] {}\n",
            idx + 1,
            c.id,
            c.author,
            anchor_str,
            c.body
        ));
    }
    out
}

/// Builds a frozen immutable JSON snapshot payload for a live Block (used by `context_pointers` and `context_snapshot` commits).
pub fn build_block_snapshot_payload(
    conn: &Connection,
    block_id: BlockId,
    ptr_id: PointerId,
    custom_text: Option<String>,
) -> Result<(Value, String, String)> {
    let block = get_block(conn, block_id)?;
    let open_comments = list_comments(conn, block_id, Some("open"))?;
    let c_hash = comments_fingerprint(&open_comments);
    let live_hash = compute_live_block_hash(conn, block_id)?.unwrap_or_else(|| block.content_hash.clone());
    let vfs_path = block.vfs_path.clone();

    let snapshot_text = if let Some(txt) = custom_text.filter(|s| !s.trim().is_empty()) {
        let mut s = txt;
        s.push_str(&format_comments_block(&open_comments));
        s
    } else {
        match block.kind.as_str() {
            "doc" => {
                let md = render_doc_markdown(conn, block_id)?;
                format!(
                    "# {}\n{}{}",
                    block.title,
                    truncate_str(&md, 16_000),
                    format_comments_block(&open_comments)
                )
            }
            "artifact" => {
                let dir = vfs_path
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("/artifacts/{block_id}"));
                let entry = block
                    .props
                    .get("entry")
                    .and_then(Value::as_str)
                    .unwrap_or("index.html");
                let art_type = block
                    .props
                    .get("artifact_type")
                    .and_then(Value::as_str)
                    .unwrap_or("html");
                let mut body = format!(
                    "Artifact \"{}\" (type={}, vfs_dir={}, entry={})\n",
                    block.title, art_type, dir, entry
                );
                let files = vfs::list(conn, &dir, true).unwrap_or_default();
                let file_list: Vec<String> = files
                    .iter()
                    .filter(|f| f.entry_type == "file")
                    .map(|f| format!("- {} ({} bytes)", f.path, f.byte_len))
                    .collect();
                if !file_list.is_empty() {
                    body.push_str("Files in VFS:\n");
                    body.push_str(&file_list.join("\n"));
                    body.push('\n');
                }
                let entry_path = format!(
                    "{}/{}",
                    dir.trim_end_matches('/'),
                    entry.trim_start_matches('/')
                );
                if let Ok((_, bytes)) = vfs::read_file(conn, &entry_path)
                    && let Ok(text) = std::str::from_utf8(&bytes)
                {
                    body.push_str(&format!(
                        "\n--- {} ---\n{}\n",
                        entry_path,
                        truncate_str(text, 12_000)
                    ));
                }
                body.push_str(&format_comments_block(&open_comments));
                body
            }
            "file" => {
                let fname = block
                    .props
                    .get("filename")
                    .and_then(Value::as_str)
                    .unwrap_or(&block.title);
                let mime = block
                    .props
                    .get("mime_type")
                    .and_then(Value::as_str)
                    .unwrap_or("application/octet-stream");
                let byte_len = block
                    .props
                    .get("byte_len")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let mut body = format!(
                    "File \"{fname}\" (mime={mime}, bytes={byte_len}{})",
                    vfs_path
                        .as_deref()
                        .map(|p| format!(", vfs_path={p}"))
                        .unwrap_or_default()
                );
                if (mime.starts_with("text/") || mime.contains("json") || mime.contains("xml"))
                    && let Ok((_, _, bytes)) = read_file_block_bytes(conn, block_id)
                    && let Ok(text) = std::str::from_utf8(&bytes)
                {
                    body.push_str(&format!("\n\n{}", truncate_str(text, 12_000)));
                }
                body.push_str(&format_comments_block(&open_comments));
                body
            }
            "canvas" => {
                let kids = list_blocks(conn, Some(Some(block_id)), None, None, false, false)?;
                let mut body = format!("Canvas \"{}\" ({} child blocks)\n", block.title, kids.len());
                for k in kids.iter().take(40) {
                    body.push_str(&format!("- [{} {}] {}\n", k.kind, k.id, k.title));
                }
                body.push_str(&format_comments_block(&open_comments));
                body
            }
            _ => {
                let data_pretty =
                    serde_json::to_string_pretty(&block.props).unwrap_or_else(|_| "{}".into());
                format!(
                    "Block \"{}\" (kind={})\n```json\n{}\n```{}",
                    block.title,
                    block.kind,
                    truncate_str(&data_pretty, 12_000),
                    format_comments_block(&open_comments)
                )
            }
        }
    };

    let short_hash = &live_hash[..live_hash.len().min(12)];
    let mut content_blocks = vec![json!({
        "type": "text",
        "text": format!(
            "<block_pointer ptr=\"{}\" block_id=\"{}\" kind=\"{}\" title=\"{}\" hash=\"{}\"{}>\n{}\n</block_pointer>",
            ptr_id,
            block.id,
            block.kind,
            block.title.replace('"', "'"),
            short_hash,
            vfs_path
                .as_deref()
                .map(|d| format!(" vfs_path=\"{d}\""))
                .unwrap_or_default(),
            snapshot_text.trim()
        )
    })];

    // Collect all referenced blob hashes for GC pinning (so frozen pointer assets survive VFS/doc edits).
    let mut pinned_blobs: Vec<String> = Vec::new();
    let mut resolved_block_blob = block.blob_hash.clone();

    // If a file block holds image/audio/video bytes, prefer live VFS file over cached `block.blob_hash`.
    if block.kind == "file" {
        let (live_hash_opt, live_mime, live_fname) = if let Some(ref vp) = vfs_path
            && let Ok(Some(info)) = vfs::stat(conn, vp)
            && info.entry_type == "file"
            && info.content_hash.is_some()
        {
            (info.content_hash, info.mime_type, info.name)
        } else {
            (
                block.blob_hash.clone(),
                block
                    .props
                    .get("mime_type")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned(),
                block
                    .props
                    .get("filename")
                    .and_then(Value::as_str)
                    .unwrap_or(&block.title)
                    .to_owned(),
            )
        };
        if let Some(ref bhash) = live_hash_opt {
            resolved_block_blob = Some(bhash.clone());
            if !pinned_blobs.contains(bhash) {
                pinned_blobs.push(bhash.clone());
            }
            let media_kind = if live_mime.starts_with("image/") {
                Some("image")
            } else if live_mime.starts_with("audio/") {
                Some("audio")
            } else if live_mime.starts_with("video/") {
                Some("video")
            } else {
                None
            };
            if let Some(mk) = media_kind {
                content_blocks.push(json!({
                    "type": mk,
                    "blob_hash": bhash,
                    "mime_type": live_mime,
                    "filename": live_fname,
                    "vfs_path": vfs_path,
                }));
            }
        }
    }

    // Also extract embedded image/audio/video sub-blocks inside `doc` blocks (inline vision capped at 6,
    // while ALL referenced blobs are recorded in `pinned_blobs` for GC retention).
    if block.kind == "doc" {
        let children = list_blocks(conn, Some(Some(block.id)), None, None, false, true)?;
        let mut added = 0usize;
        for ch in children {
            if ch.kind != "embed" && ch.kind != "file" {
                continue;
            }
            let raw_uri = ch.props.get("uri").and_then(Value::as_str).unwrap_or("");
            let vp_opt = ch.vfs_path.clone().or_else(|| {
                raw_uri
                    .strip_prefix("vfs://")
                    .map(|s| s.split(['?', '#']).next().unwrap_or(s).to_owned())
            });
            let (resolved_hash, resolved_mime, resolved_fname) = if let Some(ref vp) = vp_opt
                && let Ok(Some(info)) = vfs::stat(conn, vp)
                && info.entry_type == "file"
                && info.content_hash.is_some()
            {
                (info.content_hash, info.mime_type, info.name)
            } else if let Some(ref bh) = ch.blob_hash {
                let fname = ch
                    .props
                    .get("caption")
                    .or_else(|| ch.props.get("filename"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&ch.title)
                    .to_owned();
                let mime = ch
                    .props
                    .get("mime_type")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| vfs::guess_mime(&fname).to_owned());
                (Some(bh.clone()), mime, fname)
            } else {
                (None, String::new(), String::new())
            };
            let Some(bhash) = resolved_hash else {
                continue;
            };
            if !pinned_blobs.contains(&bhash) {
                pinned_blobs.push(bhash.clone());
            }
            if added >= 6 {
                continue;
            }
            let media_kind = if resolved_mime.starts_with("image/") {
                Some("image")
            } else if resolved_mime.starts_with("audio/") {
                Some("audio")
            } else if resolved_mime.starts_with("video/") {
                Some("video")
            } else {
                None
            };
            if let Some(mk) = media_kind {
                content_blocks.push(json!({
                    "type": mk,
                    "blob_hash": bhash,
                    "mime_type": resolved_mime,
                    "filename": resolved_fname,
                    "vfs_path": vp_opt,
                }));
                added += 1;
            }
        }
    }

    let payload = json!({
        "snapshot_type": "block_pointer",
        "pointer_id": ptr_id,
        "block_id": block.id,
        "kind": block.kind,
        "title": block.title,
        "snapshot_hash": live_hash,
        "comments_hash": c_hash,
        "open_comment_count": open_comments.len(),
        "vfs_path": vfs_path,
        "blob_hash": resolved_block_blob,
        "pinned_blobs": pinned_blobs,
        "content": content_blocks,
    });
    Ok((payload, live_hash, c_hash))
}

#[allow(
    clippy::too_many_arguments,
    reason = "one-shot pointer creation binds commit, direction, target block, and immutable snapshot together"
)]
pub fn insert_context_pointer(
    tx: &mut DbTx<'_>,
    ptr_id: PointerId,
    commit_id: CommitId,
    direction: &str,
    block_id: BlockId,
    target_kind: &str,
    target_title: &str,
    snapshot_payload: &Value,
    snapshot_hash: &str,
    comments_hash: &str,
    watch_muted: bool,
) -> Result<()> {
    let seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
    let encoded =
        serde_json::to_string(snapshot_payload).map_err(|e| Error::internal(e.to_string()))?;
    let watch_ts = if watch_muted {
        tx.tick_hlc()?
    } else {
        String::new()
    };
    tx.prepare_cached(
        "INSERT INTO context_pointers(
            id, commit_id, direction, target_block_id, target_kind, target_title,
            snapshot_payload, snapshot_hash, comments_hash,
            watch_muted, watch_ts, origin_node_id, origin_seq, mut_node_id, mut_seq
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,'',0)",
    )?
    .execute(params![
        ptr_id,
        commit_id,
        direction,
        block_id,
        target_kind,
        target_title,
        &encoded,
        snapshot_hash,
        comments_hash,
        i64::from(watch_muted),
        &watch_ts,
        tx.node_id,
        seq
    ])?;
    // Also record causal observation on this commit so `branch_observations` is 100% derived!
    record_commit_observation(
        tx,
        commit_id,
        "block",
        block_id.as_str(),
        snapshot_hash,
        comments_hash,
        &json!({ "pointer_id": ptr_id, "direction": direction }),
    )?;
    tx.stage_graph();
    Ok(())
}

pub fn record_commit_observation(
    tx: &mut DbTx<'_>,
    commit_id: CommitId,
    scope: &str,
    target_key: &str,
    seen_hash: &str,
    comments_hash: &str,
    meta: &Value,
) -> Result<()> {
    // Strictly append-only per (commit_id, scope, target_key): never overwrite an existing
    // GRAPH_SCOPE origin_seq or cluster graph sync's gapless sequence verification will deadlock.
    let exists: bool = tx
        .prepare_cached(
            "SELECT EXISTS(
                SELECT 1 FROM commit_observations
                WHERE commit_id=?1 AND scope=?2 AND target_key=?3
             )",
        )?
        .query_row(params![commit_id, scope, target_key], |r| r.get(0))?;
    if exists {
        return Ok(());
    }
    let seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
    let meta_json = serde_json::to_string(meta).unwrap_or_else(|_| "{}".into());
    tx.prepare_cached(
        "INSERT INTO commit_observations(
            commit_id, scope, target_key, seen_hash, comments_hash, meta_json, origin_node_id, origin_seq
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
         ON CONFLICT(commit_id, scope, target_key) DO NOTHING",
    )?
    .execute(params![
        commit_id,
        scope,
        target_key,
        seen_hash,
        comments_hash,
        &meta_json,
        tx.node_id,
        seq
    ])?;
    tx.stage_graph();
    Ok(())
}

pub fn set_pointer_muted(tx: &mut DbTx<'_>, ptr_id: PointerId, muted: bool) -> Result<PointerView> {
    let ts = tx.tick_hlc()?;
    let mseq = next_origin_seq(tx, GRAPH_MUT_SCOPE, tx.node_id)?;
    let changed = tx
        .prepare_cached(
            "UPDATE context_pointers
             SET watch_muted=?2, watch_ts=?3, mut_node_id=?4, mut_seq=?5
             WHERE id=?1",
        )?
        .execute(params![ptr_id, i64::from(muted), &ts, tx.node_id, mseq])?;
    if changed == 0 {
        return Err(Error::not_found(format!("pointer not found: {ptr_id}")));
    }
    // Immediately re-materialize branch_observations for active branches so mute takes effect without waiting for head advance.
    let branch_heads: Vec<(BranchId, CommitId)> = {
        let mut st = tx.prepare_cached(
            "SELECT id, head_commit_id FROM branches WHERE deleted=0 AND head_commit_id IS NOT NULL",
        )?;
        let mut rows = st.query([])?;
        let mut out = Vec::new();
        while let Some(r) = rows.next()? {
            out.push((r.get(0)?, r.get(1)?));
        }
        out
    };
    for (bid, head) in branch_heads {
        let _ = crate::graph::rematerialize_branch_observations(tx.conn, bid, head);
    }
    tx.stage_graph();
    get_pointer(tx.conn, ptr_id, true)
}

/// Looks up the latest frozen pointer snapshot for a block (used when old chat messages render a deleted `block://`).
pub fn get_latest_pointer_for_block(
    conn: &Connection,
    block_id: BlockId,
) -> Result<Option<PointerView>> {
    let ptr_id: Option<PointerId> = conn
        .prepare_cached(
            "SELECT id FROM context_pointers
             WHERE target_block_id=?1
             ORDER BY id DESC
             LIMIT 1",
        )?
        .query_row([block_id], |r| r.get(0))
        .optional()?;
    match ptr_id {
        Some(pid) => Ok(Some(get_pointer(conn, pid, true)?)),
        None => Ok(None),
    }
}

pub fn get_pointer(
    conn: &Connection,
    ptr_id: PointerId,
    include_payload: bool,
) -> Result<PointerView> {
    struct PointerRow {
        id: PointerId,
        commit_id: CommitId,
        direction: String,
        target_block_id: BlockId,
        target_kind: String,
        target_title: String,
        raw_payload: String,
        snapshot_hash: String,
        comments_hash: String,
        watch_muted: bool,
    }
    let row = conn
        .prepare_cached(
            "SELECT id, commit_id, direction, target_block_id, target_kind, target_title,
                    snapshot_payload, snapshot_hash, comments_hash, watch_muted
             FROM context_pointers WHERE id=?1",
        )?
        .query_row([ptr_id], |r| {
            Ok(PointerRow {
                id: r.get(0)?,
                commit_id: r.get(1)?,
                direction: r.get(2)?,
                target_block_id: r.get(3)?,
                target_kind: r.get(4)?,
                target_title: r.get(5)?,
                raw_payload: r.get(6)?,
                snapshot_hash: r.get(7)?,
                comments_hash: r.get(8)?,
                watch_muted: r.get::<_, i64>(9)? != 0,
            })
        })
        .optional()?;
    let Some(PointerRow {
        id,
        commit_id,
        direction,
        target_block_id,
        target_kind,
        target_title,
        raw_payload,
        snapshot_hash,
        comments_hash,
        watch_muted,
    }) = row
    else {
        return Err(Error::not_found(format!("pointer not found: {ptr_id}")));
    };
    let live_hash = compute_live_block_hash(conn, target_block_id)?;
    let target_deleted = live_hash.is_none();
    let live_comments_hash = if !target_deleted {
        let open = list_comments(conn, target_block_id, Some("open"))?;
        Some(comments_fingerprint(&open))
    } else {
        None
    };
    let stale = !target_deleted
        && (live_hash.as_deref() != Some(snapshot_hash.as_str())
            || live_comments_hash.as_deref() != Some(comments_hash.as_str()));
    let snapshot_payload = if include_payload {
        serde_json::from_str::<Value>(&raw_payload).ok()
    } else {
        None
    };
    Ok(PointerView {
        id,
        commit_id,
        direction,
        target_block_id,
        target_kind,
        target_title,
        snapshot_hash,
        comments_hash,
        watch_muted,
        live_hash,
        live_comments_hash,
        stale,
        target_deleted,
        snapshot_payload,
    })
}

/// Scans Markdown text for `block://blk_...` references (used to auto-create output pointers on assistant replies).
pub fn extract_markdown_block_ids(text: &str) -> Vec<BlockId> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut rest = text;
    while let Some(pos) = rest.find("block://") {
        let after = &rest[pos + "block://".len()..];
        let token: String = after
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if let Ok(bid) = token.parse::<BlockId>()
            && seen.insert(bid)
        {
            out.push(bid);
        }
        rest = after;
    }
    out
}

/// Lists built-in (4 orthogonal kinds) + enabled trusted plugin Block Kinds.
pub fn list_block_kinds(
    conn: &Connection,
    ceiling: &crate::cluster::gov::LocalCapCeiling,
) -> Result<Vec<BlockKindDescriptor>> {
    let mut kinds = vec![
        BlockKindDescriptor {
            kind: "canvas".into(),
            label: "Sub-Canvas".into(),
            icon: "layout".into(),
            color: "#6366f1".into(),
            builtin: true,
            ext_id: None,
            card_ui: None,
            default_w: 280.0,
            default_h: 160.0,
            schema: json!({}),
        },
        BlockKindDescriptor {
            kind: "doc".into(),
            label: "Document".into(),
            icon: "file-text".into(),
            color: "#3b82f6".into(),
            builtin: true,
            ext_id: None,
            card_ui: None,
            default_w: 360.0,
            default_h: 260.0,
            schema: json!({ "fields": [{ "key": "markdown", "type": "markdown", "label": "Content" }] }),
        },
        BlockKindDescriptor {
            kind: "artifact".into(),
            label: "Artifact".into(),
            icon: "sparkles".into(),
            color: "#8b5cf6".into(),
            builtin: true,
            ext_id: None,
            card_ui: None,
            default_w: 440.0,
            default_h: 340.0,
            schema: json!({
                "fields": [
                    { "key": "artifact_type", "type": "select", "label": "Type", "options": ["html", "slides", "markdown", "svg"] }
                ]
            }),
        },
        BlockKindDescriptor {
            kind: "file".into(),
            label: "File / CSV / TSV / Media".into(),
            icon: "paperclip".into(),
            color: "#10b981".into(),
            builtin: true,
            ext_id: None,
            card_ui: None,
            default_w: 340.0,
            default_h: 240.0,
            schema: json!({}),
        },
    ];

    if let Ok(exts) = crate::extensions::registry::list_extensions(conn, ceiling) {
        for ext in exts {
            if !ext.enabled || !ext.is_trusted() || !ext.has_perm("nodes.kind") {
                continue;
            }
            for nk in &ext.manifest.node_kinds {
                let full_kind = format!("ext:{}:{}", ext.id, nk.kind);
                kinds.push(BlockKindDescriptor {
                    kind: full_kind,
                    label: nk.label.clone(),
                    icon: nk.icon.clone().unwrap_or_else(|| "box".into()),
                    color: nk.color.clone().unwrap_or_else(|| "#f59e0b".into()),
                    builtin: false,
                    ext_id: Some(ext.id.clone()),
                    card_ui: nk.card_ui.clone(),
                    default_w: nk.default_w.unwrap_or(340.0),
                    default_h: nk.default_h.unwrap_or(220.0),
                    schema: nk.schema.clone(),
                });
            }
        }
    }
    Ok(kinds)
}

// =============================================================================
// HTTP Routes (`/blocks/*`, `/canvas/placements`, `/canvas/links`, `/pointers/*`)
// =============================================================================

pub fn routes() -> Router<App> {
    Router::new()
        .route("/blocks", get(api_list_blocks).post(api_create_block))
        .route("/blocks/kinds", get(api_list_block_kinds))
        .route("/blocks/canvases", get(api_list_canvases))
        .route(
            "/blocks/{id}",
            get(api_get_block)
                .patch(api_patch_block)
                .delete(api_delete_block),
        )
        .route("/blocks/{id}/move", post(api_move_block))
        .route(
            "/blocks/{id}/append-markdown",
            post(api_append_markdown),
        )
        .route("/blocks/{id}/fork", post(api_fork_block))
        .route("/blocks/{id}/file", get(api_get_block_file))
        .route(
            "/blocks/{id}/comments",
            get(api_list_comments).post(api_add_comment),
        )
        .route(
            "/blocks/comments/{cid}",
            patch(api_patch_comment).delete(api_delete_comment),
        )
        .route("/blocks/{id}/refresh", post(api_refresh_plugin_block))
        .route("/blocks/{id}/action", post(api_plugin_block_action))
        .route(
            "/canvas/placements",
            get(api_list_placements).patch(api_patch_placements),
        )
        .route(
            "/canvas/links",
            get(api_list_links)
                .put(api_put_link)
                .delete(api_delete_link),
        )
        .route(
            "/pointers/by-block/{block_id}",
            get(api_get_latest_pointer_by_block),
        )
        .route(
            "/pointers/{ptr_id}",
            get(api_get_pointer).patch(api_patch_pointer),
        )
}

#[derive(Deserialize, Default)]
struct ListBlocksQuery {
    #[serde(default)]
    parent_id: Option<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    q: Option<String>,
    #[serde(default)]
    recursive: bool,
    #[serde(default)]
    include_sub_blocks: Option<bool>,
}

async fn api_list_blocks(
    State(app): State<App>,
    Query(q): Query<ListBlocksQuery>,
) -> Result<Json<Value>> {
    let parent_filter = match q.parent_id.as_deref() {
        None => None,
        Some("") | Some("null") | Some("root") => Some(None),
        Some(raw) => Some(Some(
            raw.parse::<BlockId>()
                .map_err(|e| Error::bad(format!("invalid parent_id: {e}")))?,
        )),
    };
    let include_sub = q
        .include_sub_blocks
        .unwrap_or_else(|| q.recursive || matches!(parent_filter, Some(Some(_))));
    let blocks = app
        .db
        .call(move |s| {
            list_blocks(
                &s.conn,
                parent_filter,
                q.kind.as_deref(),
                q.q.as_deref(),
                q.recursive,
                include_sub,
            )
        })
        .await?;
    Ok(Json(json!({ "blocks": blocks })))
}

async fn api_list_block_kinds(State(app): State<App>) -> Result<Json<Value>> {
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let kinds = app.db.call(move |s| list_block_kinds(&s.conn, &ceiling)).await?;
    Ok(Json(json!({ "kinds": kinds })))
}

async fn api_list_canvases(State(app): State<App>) -> Result<Json<Value>> {
    let canvases = app
        .db
        .write(
            |tx| {
                let _ = ensure_default_canvas(tx)?;
                list_canvas_tree(tx.conn)
            },
            |_, list| Ok(list),
        )
        .await?;
    Ok(Json(json!({ "canvases": canvases })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LayoutReq {
    #[serde(default)]
    x: Option<f64>,
    #[serde(default)]
    y: Option<f64>,
    #[serde(default)]
    w: Option<f64>,
    #[serde(default)]
    h: Option<f64>,
    #[serde(default)]
    collapsed: Option<bool>,
    #[serde(default)]
    color: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateBlockReq {
    kind: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    parent_id: Option<BlockId>,
    #[serde(default)]
    after_id: Option<BlockId>,
    #[serde(default)]
    before_id: Option<BlockId>,
    #[serde(default = "default_empty_obj")]
    props: Value,
    #[serde(default)]
    markdown: Option<String>,
    #[serde(default)]
    children: Vec<SubBlockSpec>,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    content_base64: Option<String>,
    #[serde(default)]
    blob_hash: Option<String>,
    #[serde(default)]
    filename: Option<String>,
    #[serde(default)]
    mime_type: Option<String>,
    #[serde(default)]
    vfs_path: Option<String>,
    #[serde(default)]
    files: BTreeMap<String, String>,
    #[serde(default)]
    layout: Option<LayoutReq>,
    #[serde(default)]
    branch_id: Option<BranchId>,
}

fn default_empty_obj() -> Value {
    json!({})
}

async fn api_create_block(
    State(app): State<App>,
    Json(req): Json<CreateBlockReq>,
) -> Result<(StatusCode, Json<BlockView>)> {
    let file_bytes = if let Some(b64) = req.content_base64 {
        Some(
            BASE64_STANDARD
                .decode(b64.trim())
                .map_err(|_| Error::bad("invalid content_base64"))?,
        )
    } else {
        req.content.map(String::into_bytes)
    };
    let layout = req.layout.map(|l| PlacementInput {
        x: l.x,
        y: l.y,
        w: l.w,
        h: l.h,
        collapsed: l.collapsed,
        color: l.color,
    });
    let block = app
        .db
        .write(
            move |tx| {
                create_block(
                    tx,
                    CreateBlockParams {
                        kind: req.kind,
                        title: req.title,
                        parent_id: req.parent_id,
                        after_id: req.after_id,
                        before_id: req.before_id,
                        props: req.props,
                        markdown: req.markdown,
                        children: req.children,
                        file_bytes,
                        blob_hash: req.blob_hash,
                        filename: req.filename,
                        mime_type: req.mime_type,
                        vfs_path: req.vfs_path,
                        files: req.files,
                        layout,
                        branch_id: req.branch_id,
                    },
                )
            },
            |s, block| {
                s.publish_global(
                    "block.created",
                    json!({ "block_id": block.id, "kind": &block.kind, "parent_id": block.parent_id }),
                );
                Ok(block)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(block)))
}

async fn api_get_block(State(app): State<App>, Path(id): Path<BlockId>) -> Result<Json<Value>> {
    let resp = app
        .db
        .call(move |s| {
            let block = get_block(&s.conn, id)?;
            let children = list_blocks(&s.conn, Some(Some(id)), None, None, false, true)?;
            let comments = list_comments(&s.conn, id, None)?;
            let placement = match block.parent_id {
                Some(pid) => get_block_placement(&s.conn, pid.as_str(), id)?,
                None => None,
            };
            let (vfs_files, snapshots) = if block.kind == "artifact" {
                let dir = block
                    .vfs_path
                    .clone()
                    .unwrap_or_else(|| format!("/artifacts/{id}"));
                let files = vfs::list(&s.conn, &dir, true).unwrap_or_default();
                let snaps = vfs::list_snapshots(&s.conn, &dir).unwrap_or_default();
                (files, snaps)
            } else if let Some(ref vp) = block.vfs_path {
                let snaps = vfs::list_snapshots(&s.conn, vp).unwrap_or_default();
                (Vec::new(), snaps)
            } else {
                (Vec::new(), Vec::new())
            };
            let markdown = if block.kind == "doc" {
                Some(render_doc_markdown(&s.conn, id)?)
            } else {
                None
            };
            Ok(json!({
                "block": block,
                "children": children,
                "markdown": markdown,
                "comments": comments,
                "placement": placement,
                "files": vfs_files,
                "snapshots": snapshots,
            }))
        })
        .await?;
    Ok(Json(resp))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchBlockReq {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    props: Option<Value>,
    #[serde(default)]
    markdown: Option<String>,
    #[serde(default)]
    children: Option<Vec<SubBlockSpec>>,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    content_base64: Option<String>,
    #[serde(default)]
    blob_hash: Option<String>,
    #[serde(default)]
    mime_type: Option<String>,
    #[serde(default)]
    vfs_path: Option<Option<String>>,
}

async fn api_patch_block(
    State(app): State<App>,
    Path(id): Path<BlockId>,
    Json(req): Json<PatchBlockReq>,
) -> Result<Json<BlockView>> {
    let file_bytes = if let Some(b64) = req.content_base64 {
        Some(
            BASE64_STANDARD
                .decode(b64.trim())
                .map_err(|_| Error::bad("invalid content_base64"))?,
        )
    } else {
        req.content.map(String::into_bytes)
    };
    let block = app
        .db
        .write(
            move |tx| {
                update_block(
                    tx,
                    id,
                    UpdateBlockParams {
                        title: req.title,
                        props: req.props,
                        markdown: req.markdown,
                        children: req.children,
                        file_bytes,
                        blob_hash: req.blob_hash,
                        mime_type: req.mime_type,
                        vfs_path: req.vfs_path,
                    },
                )
            },
            |s, block| {
                s.publish_global(
                    "block.updated",
                    json!({ "block_id": block.id, "content_hash": &block.content_hash }),
                );
                Ok(block)
            },
        )
        .await?;
    Ok(Json(block))
}

async fn api_delete_block(
    State(app): State<App>,
    Path(id): Path<BlockId>,
) -> Result<impl IntoResponse> {
    app.db
        .write(
            move |tx| delete_block(tx, id),
            move |s, deleted| {
                if deleted {
                    s.publish_global("block.deleted", json!({ "block_id": id }));
                }
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveBlockReq {
    #[serde(default)]
    parent_id: Option<Option<BlockId>>,
    #[serde(default)]
    after_id: Option<BlockId>,
    #[serde(default)]
    before_id: Option<BlockId>,
}

async fn api_move_block(
    State(app): State<App>,
    Path(id): Path<BlockId>,
    Json(req): Json<MoveBlockReq>,
) -> Result<Json<BlockView>> {
    let block = app
        .db
        .write(
            move |tx| move_block(tx, id, req.parent_id, req.after_id, req.before_id),
            |s, block| {
                s.publish_global(
                    "block.updated",
                    json!({ "block_id": block.id, "parent_id": block.parent_id }),
                );
                Ok(block)
            },
        )
        .await?;
    Ok(Json(block))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppendMarkdownReq {
    markdown: String,
    #[serde(default)]
    after_id: Option<BlockId>,
}

async fn api_append_markdown(
    State(app): State<App>,
    Path(id): Path<BlockId>,
    Json(req): Json<AppendMarkdownReq>,
) -> Result<Json<Value>> {
    let created = app
        .db
        .write(
            move |tx| append_markdown_to_doc(tx, id, &req.markdown, req.after_id),
            move |s, list| {
                s.publish_global("block.updated", json!({ "block_id": id }));
                Ok(list)
            },
        )
        .await?;
    Ok(Json(json!({ "blocks": created })))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ForkBlockReq {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    parent_id: Option<BlockId>,
    #[serde(default)]
    branch_id: Option<BranchId>,
    #[serde(default = "default_true_val")]
    copy_comments: bool,
}

fn default_true_val() -> bool {
    true
}

async fn api_fork_block(
    State(app): State<App>,
    Path(id): Path<BlockId>,
    body: axum::body::Bytes,
) -> Result<(StatusCode, Json<BlockView>)> {
    let req: ForkBlockReq = if body.is_empty() {
        ForkBlockReq::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| Error::bad(e.to_string()))?
    };
    let forked = app
        .db
        .write(
            move |tx| {
                fork_block(
                    tx,
                    id,
                    req.title,
                    req.parent_id,
                    req.branch_id,
                    req.copy_comments,
                )
            },
            |s, block| {
                s.publish_global(
                    "block.created",
                    json!({ "block_id": block.id, "kind": &block.kind }),
                );
                Ok(block)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(forked)))
}

async fn api_get_block_file(
    State(app): State<App>,
    Path(id): Path<BlockId>,
) -> Result<Response> {
    let meta = app.db.call(move |s| get_block(&s.conn, id)).await?;
    let fallback_fname = meta
        .props
        .get("filename")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&meta.title)
        .to_owned();
    let fallback_mime = meta
        .props
        .get("mime_type")
        .and_then(Value::as_str)
        .unwrap_or("application/octet-stream")
        .to_owned();

    // Prefer live VFS file hash if present, else fall back to retained block blob_hash — then stream via blob_open!
    let resolved = app
        .db
        .call({
            let vfs_path = meta.vfs_path.clone();
            let blob_hash = meta.blob_hash.clone();
            let byte_len = meta.props.get("byte_len").and_then(Value::as_i64);
            let fallback_fname = fallback_fname.clone();
            let fallback_mime = fallback_mime.clone();
            move |s| {
                if let Some(ref vp) = vfs_path
                    && let Ok(Some(info)) = vfs::stat(&s.conn, vp)
                    && info.entry_type == "file"
                    && let Some(hex) = info.content_hash.as_deref()
                {
                    let h = blobs::hex_decode_32(hex)?;
                    return Ok((info.name, info.mime_type, h, Some(info.byte_len)));
                }
                if let Some(ref hex) = blob_hash {
                    let h = blobs::hex_decode_32(hex)?;
                    return Ok((fallback_fname, fallback_mime, h, byte_len));
                }
                Err(Error::not_found(format!("file block {id} has no content")))
            }
        })
        .await?;
    let (fname, mime, hash, hint_len) = resolved;
    app.cluster.ensure_blob_data(hash, hint_len).await?;
    let total_len = app
        .db
        .call(move |s| {
            blobs::lookup_blob_meta(&s.conn, &hash)?
                .map(|(_, len)| len)
                .ok_or_else(|| Error::not_found("file block blob not found"))
        })
        .await?;
    let mut res = blobs::stream_blob_http_response(
        app.db,
        hash,
        total_len,
        &mime,
        "no-cache",
        None,
    );
    let safe_name = fname.replace(['"', '\r', '\n', '\\'], "_");
    if let Ok(v) = HeaderValue::from_str(&format!("inline; filename=\"{safe_name}\"")) {
        res.headers_mut().insert(header::CONTENT_DISPOSITION, v);
    }
    Ok(res)
}

#[derive(Deserialize, Default)]
struct ListCommentsQuery {
    #[serde(default)]
    status: Option<String>,
}

async fn api_list_comments(
    State(app): State<App>,
    Path(id): Path<BlockId>,
    Query(q): Query<ListCommentsQuery>,
) -> Result<Json<Value>> {
    let comments = app
        .db
        .call(move |s| list_comments(&s.conn, id, q.status.as_deref()))
        .await?;
    Ok(Json(json!({ "comments": comments })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AddCommentReq {
    #[serde(default)]
    author: String,
    #[serde(default = "default_empty_obj")]
    anchor: Value,
    body: String,
}

async fn api_add_comment(
    State(app): State<App>,
    Path(id): Path<BlockId>,
    Json(req): Json<AddCommentReq>,
) -> Result<(StatusCode, Json<BlockCommentView>)> {
    let c = app
        .db
        .write(
            move |tx| add_comment(tx, id, &req.author, req.anchor, &req.body),
            |s, c| {
                s.publish_global(
                    "block.updated",
                    json!({ "block_id": c.block_id, "comment_id": c.id }),
                );
                Ok(c)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(c)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchCommentReq {
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    reply: Option<String>,
    #[serde(default)]
    resolved_by_commit_id: Option<CommitId>,
}

async fn api_patch_comment(
    State(app): State<App>,
    Path(cid): Path<BlockCommentId>,
    Json(req): Json<PatchCommentReq>,
) -> Result<Json<BlockCommentView>> {
    let c = app
        .db
        .write(
            move |tx| {
                patch_comment(
                    tx,
                    cid,
                    req.body,
                    req.status,
                    req.reply,
                    req.resolved_by_commit_id,
                )
            },
            |s, c| {
                s.publish_global(
                    "block.updated",
                    json!({ "block_id": c.block_id, "comment_id": c.id }),
                );
                Ok(c)
            },
        )
        .await?;
    Ok(Json(c))
}

async fn api_delete_comment(
    State(app): State<App>,
    Path(cid): Path<BlockCommentId>,
) -> Result<impl IntoResponse> {
    app.db
        .write(
            move |tx| delete_comment(tx, cid),
            |s, bid_opt| {
                if let Some(bid) = bid_opt {
                    s.publish_global("block.updated", json!({ "block_id": bid }));
                }
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn api_refresh_plugin_block(
    State(app): State<App>,
    Path(id): Path<BlockId>,
) -> Result<Json<BlockView>> {
    let block = app.db.call(move |s| get_block(&s.conn, id)).await?;
    let Some((ext_id, sub_kind)) = parse_plugin_kind(&block.kind) else {
        return Err(Error::bad("refresh is only supported on plugin block kinds"));
    };
    let res = app
        .extensions
        .run_block_handler(&app, ext_id, "refresh_node", sub_kind, &block, None, Value::Null)
        .await?;
    let title = res
        .get("title")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let props = res
        .get("data")
        .or_else(|| res.get("props"))
        .filter(|v| v.is_object())
        .cloned();
    if title.is_some() || props.is_some() {
        let updated = app
            .db
            .write(
                move |tx| {
                    update_block(
                        tx,
                        id,
                        UpdateBlockParams {
                            title,
                            props,
                            ..Default::default()
                        },
                    )
                },
                |s, b| {
                    s.publish_global(
                        "block.updated",
                        json!({ "block_id": b.id, "content_hash": &b.content_hash }),
                    );
                    Ok(b)
                },
            )
            .await?;
        return Ok(Json(updated));
    }
    Ok(Json(block))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PluginBlockActionReq {
    action: String,
    #[serde(default)]
    args: Value,
}

async fn api_plugin_block_action(
    State(app): State<App>,
    Path(id): Path<BlockId>,
    Json(req): Json<PluginBlockActionReq>,
) -> Result<Json<Value>> {
    let block = app.db.call(move |s| get_block(&s.conn, id)).await?;
    let Some((ext_id, sub_kind)) = parse_plugin_kind(&block.kind) else {
        return Err(Error::bad("action is only supported on plugin block kinds"));
    };
    let res = app
        .extensions
        .run_block_handler(
            &app,
            ext_id,
            "handle_action",
            sub_kind,
            &block,
            Some(&req.action),
            req.args,
        )
        .await?;
    if let Some(patch) = res.get("patch").and_then(Value::as_object) {
        let title = patch
            .get("title")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let props = patch
            .get("data")
            .or_else(|| patch.get("props"))
            .filter(|v| v.is_object())
            .cloned();
        if title.is_some() || props.is_some() {
            let _ = app
                .db
                .write(
                    move |tx| {
                        update_block(
                            tx,
                            id,
                            UpdateBlockParams {
                                title,
                                props,
                                ..Default::default()
                            },
                        )
                    },
                    |s, b| {
                        s.publish_global(
                            "block.updated",
                            json!({ "block_id": b.id, "content_hash": &b.content_hash }),
                        );
                        Ok(b)
                    },
                )
                .await?;
        }
    }
    Ok(Json(res))
}

#[derive(Deserialize, Default)]
struct CanvasFilterQuery {
    #[serde(default)]
    canvas_id: Option<String>,
}

async fn api_list_placements(
    State(app): State<App>,
    Query(q): Query<CanvasFilterQuery>,
) -> Result<Json<Value>> {
    let placements = app
        .db
        .call(move |s| list_placements(&s.conn, q.canvas_id.as_deref()))
        .await?;
    Ok(Json(json!({ "placements": placements })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlacementPatchItem {
    canvas_id: String,
    target_kind: String,
    target_id: String,
    x: f64,
    y: f64,
    #[serde(default)]
    w: Option<f64>,
    #[serde(default)]
    h: Option<f64>,
    #[serde(default)]
    collapsed: Option<bool>,
    #[serde(default)]
    color: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchPlacementsReq {
    placements: Vec<PlacementPatchItem>,
}

async fn api_patch_placements(
    State(app): State<App>,
    Json(req): Json<PatchPlacementsReq>,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                for p in req.placements {
                    upsert_placement(
                        tx,
                        &p.canvas_id,
                        &p.target_kind,
                        &p.target_id,
                        p.x,
                        p.y,
                        p.w,
                        p.h,
                        p.collapsed,
                        p.color.as_deref(),
                    )?;
                }
                Ok(())
            },
            |s, ()| {
                s.publish_global("canvas.placements_updated", json!({}));
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn api_list_links(
    State(app): State<App>,
    Query(q): Query<CanvasFilterQuery>,
) -> Result<Json<Value>> {
    let links = app
        .db
        .call(move |s| list_canvas_links(&s.conn, q.canvas_id.as_deref()))
        .await?;
    Ok(Json(json!({ "links": links })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CanvasLinkReq {
    canvas_id: String,
    from_id: String,
    to_id: String,
    #[serde(default)]
    label: String,
}

async fn api_put_link(
    State(app): State<App>,
    Json(req): Json<CanvasLinkReq>,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| put_canvas_link(tx, &req.canvas_id, &req.from_id, &req.to_id, &req.label),
            |s, ()| {
                s.publish_global("canvas.links_updated", json!({}));
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn api_delete_link(
    State(app): State<App>,
    Json(req): Json<CanvasLinkReq>,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| delete_canvas_link(tx, &req.canvas_id, &req.from_id, &req.to_id),
            |s, deleted| {
                if deleted {
                    s.publish_global("canvas.links_updated", json!({}));
                }
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn api_get_latest_pointer_by_block(
    State(app): State<App>,
    Path(block_id): Path<BlockId>,
) -> Result<Json<PointerView>> {
    let view = app
        .db
        .call(move |s| {
            get_latest_pointer_for_block(&s.conn, block_id)?
                .ok_or_else(|| Error::not_found(format!("no frozen pointer snapshot for {block_id}")))
        })
        .await?;
    Ok(Json(view))
}

async fn api_get_pointer(
    State(app): State<App>,
    Path(ptr_id): Path<PointerId>,
) -> Result<Json<PointerView>> {
    let view = app
        .db
        .call(move |s| get_pointer(&s.conn, ptr_id, true))
        .await?;
    Ok(Json(view))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchPointerReq {
    watch_muted: bool,
}

async fn api_patch_pointer(
    State(app): State<App>,
    Path(ptr_id): Path<PointerId>,
    Json(req): Json<PatchPointerReq>,
) -> Result<Json<PointerView>> {
    let view = app
        .db
        .write(
            move |tx| set_pointer_muted(tx, ptr_id, req.watch_muted),
            |s, view| {
                s.publish_global(
                    "graph.changed",
                    json!({ "pointer_id": view.id, "watch_muted": view.watch_muted }),
                );
                Ok(view)
            },
        )
        .await?;
    Ok(Json(view))
}
