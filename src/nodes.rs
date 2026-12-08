use std::collections::{BTreeMap, HashSet};

use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, patch, post},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::{
    App, Error, Json, Query, Result,
    cluster::ledger::next_catalog_rev,
    id::{ArtifactSnapshotId, BranchId, CanvasNodeId, CommitId, NodeCommentId},
    store::DbTx,
    vfs,
};

pub const BUILTIN_NODE_KINDS: &[&str] = &["note", "artifact", "attachment", "table"];

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeLayout {
    pub x: f64,
    pub y: f64,
    pub w: f64,
    pub h: f64,
    pub collapsed: bool,
    pub color: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CanvasNodeView {
    pub id: CanvasNodeId,
    pub kind: String,
    pub title: String,
    pub data: Value,
    pub rev: i64,
    pub layout: NodeLayout,
    pub open_comment_count: usize,
    pub total_comment_count: usize,
    pub snapshot_count: usize,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeCommentView {
    pub id: NodeCommentId,
    pub node_id: CanvasNodeId,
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
pub struct ArtifactSnapshotEntry {
    pub path: String,
    pub mime_type: String,
    pub content_hash: String,
    pub byte_len: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ArtifactSnapshotView {
    pub id: ArtifactSnapshotId,
    pub node_id: CanvasNodeId,
    pub version: i64,
    pub commit_id: Option<CommitId>,
    pub branch_id: Option<BranchId>,
    pub label: String,
    pub files: Vec<ArtifactSnapshotEntry>,
    pub created_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CanvasLinkView {
    pub from_id: String,
    pub to_id: String,
    pub label: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeKindDescriptor {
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

pub fn validate_node_kind(kind: &str) -> Result<()> {
    if BUILTIN_NODE_KINDS.contains(&kind) {
        return Ok(());
    }
    if let Some(rest) = kind.strip_prefix("ext:")
        && let Some((ext_id, sub)) = rest.split_once(':')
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
        "unsupported canvas node kind '{kind}' (expected note, artifact, attachment, table, or ext:<ext_id>:<kind>)"
    )))
}

pub fn default_size_for_kind(kind: &str) -> (f64, f64) {
    match kind {
        "artifact" => (420.0, 320.0),
        "table" => (420.0, 260.0),
        "attachment" => (300.0, 220.0),
        _ => (320.0, 220.0),
    }
}

pub fn parse_plugin_kind(kind: &str) -> Option<(&str, &str)> {
    let rest = kind.strip_prefix("ext:")?;
    rest.split_once(':')
}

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
                        "subtitle": "Click Pin Comment to annotate any slide, or ask the Agent to iterate.",
                        "bullets": [
                            "Stored in distributed SQLite VFS",
                            "Live preview + anchored collaboration",
                            "Version snapshots & A/B parallel branching"
                        ]
                    },
                    {
                        "id": "s2",
                        "title": "Key Takeaways",
                        "subtitle": "Slide 2",
                        "bullets": [
                            "Edit JSON or HTML directly in Split Code mode",
                            "Wire this card into any QA branch on the canvas"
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
                format!("# {safe_title}\n\nStart writing or leave anchored comments for your Agent to refine this document.\n"),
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
                    "<!doctype html>\n<html lang=\"en\">\n<head>\n  <meta charset=\"utf-8\">\n  <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\n  <title>{escaped}</title>\n  <style>\n    * {{ box-sizing: border-box; }}\n    body {{\n      margin: 0; min-height: 100vh; display: grid; place-items: center;\n      font-family: -apple-system, BlinkMacSystemFont, 'Inter', sans-serif;\n      background: linear-gradient(135deg, #f8fafc 0%, #eef2ff 100%);\n      color: #0f172a; padding: 28px;\n    }}\n    .card {{\n      max-width: 560px; width: 100%; background: #fff; border-radius: 16px;\n      padding: 28px 32px; box-shadow: 0 12px 32px rgba(15,23,42,.08);\n      border: 1px solid rgba(15,23,42,.08);\n    }}\n    .badge {{\n      display: inline-block; font-size: 11px; font-weight: 600; letter-spacing: .04em;\n      text-transform: uppercase; color: #4f46e5; background: #eef2ff;\n      padding: 4px 10px; border-radius: 999px; margin-bottom: 12px;\n    }}\n    h1 {{ margin: 0 0 10px; font-size: 24px; line-height: 1.25; }}\n    p {{ margin: 0; color: #475569; line-height: 1.6; font-size: 14px; }}\n  </style>\n</head>\n<body>\n  <main class=\"card\">\n    <span class=\"badge\">Live Artifact</span>\n    <h1>{escaped}</h1>\n    <p>Open the Workbench to pin comments on any element, edit code live, inspect version snapshots, or fork an A/B branch.</p>\n  </main>\n</body>\n</html>\n"
                ),
            );
            ("index.html".into(), files)
        }
    }
}

pub fn get_node(conn: &Connection, id: CanvasNodeId) -> Result<CanvasNodeView> {
    let row = conn
        .prepare_cached(
            "SELECT id, kind, title, data_json, rev, x, y, w, h, collapsed, color, created_at, updated_at
             FROM canvas_nodes WHERE id=?1 AND deleted=0",
        )?
        .query_row([id], |r| {
            let data_raw: String = r.get(3)?;
            let data = serde_json::from_str::<Value>(&data_raw).unwrap_or_else(|_| json!({}));
            Ok(CanvasNodeView {
                id: r.get(0)?,
                kind: r.get(1)?,
                title: r.get(2)?,
                data,
                rev: r.get(4)?,
                layout: NodeLayout {
                    x: r.get(5)?,
                    y: r.get(6)?,
                    w: r.get(7)?,
                    h: r.get(8)?,
                    collapsed: r.get::<_, i64>(9)? != 0,
                    color: r.get(10)?,
                },
                open_comment_count: 0,
                total_comment_count: 0,
                snapshot_count: 0,
                created_at: r.get(11)?,
                updated_at: r.get(12)?,
            })
        })
        .optional()?
        .ok_or_else(|| Error::not_found(format!("canvas node not found: {id}")))?;
    let mut node = row;
    let (open_cnt, total_cnt): (i64, i64) = conn
        .prepare_cached(
            "SELECT coalesce(sum(CASE WHEN status='open' THEN 1 ELSE 0 END), 0), count(*)
             FROM node_comments WHERE node_id=?1 AND deleted=0",
        )?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let snap_cnt: i64 = conn
        .prepare_cached("SELECT count(*) FROM artifact_snapshots WHERE node_id=?1")?
        .query_row([id], |r| r.get(0))?;
    node.open_comment_count = open_cnt.max(0) as usize;
    node.total_comment_count = total_cnt.max(0) as usize;
    node.snapshot_count = snap_cnt.max(0) as usize;
    Ok(node)
}

pub fn list_nodes(
    conn: &Connection,
    kind_filter: Option<&str>,
    query_filter: Option<&str>,
) -> Result<Vec<CanvasNodeView>> {
    let mut comment_counts: BTreeMap<CanvasNodeId, (usize, usize)> = BTreeMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT node_id,
                    coalesce(sum(CASE WHEN status='open' THEN 1 ELSE 0 END), 0),
                    count(*)
             FROM node_comments
             WHERE deleted=0
             GROUP BY node_id",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let nid: CanvasNodeId = r.get(0)?;
            let open_c: i64 = r.get(1)?;
            let tot_c: i64 = r.get(2)?;
            comment_counts.insert(nid, (open_c.max(0) as usize, tot_c.max(0) as usize));
        }
    }
    let mut snap_counts: BTreeMap<CanvasNodeId, usize> = BTreeMap::new();
    {
        let mut stmt = conn
            .prepare_cached("SELECT node_id, count(*) FROM artifact_snapshots GROUP BY node_id")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let nid: CanvasNodeId = r.get(0)?;
            let cnt: i64 = r.get(1)?;
            snap_counts.insert(nid, cnt.max(0) as usize);
        }
    }

    let needle = query_filter
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty());
    let mut stmt = conn.prepare_cached(
        "SELECT id, kind, title, data_json, rev, x, y, w, h, collapsed, color, created_at, updated_at
         FROM canvas_nodes
         WHERE deleted=0
         ORDER BY created_at ASC, id ASC",
    )?;
    let mut rows = stmt.query([])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        let id: CanvasNodeId = r.get(0)?;
        let kind: String = r.get(1)?;
        if let Some(kf) = kind_filter
            && !kf.is_empty()
            && kind != kf
        {
            continue;
        }
        let title: String = r.get(2)?;
        let data_raw: String = r.get(3)?;
        if let Some(ref q) = needle {
            let hay = format!("{} {} {} {}", id, kind, title, data_raw).to_lowercase();
            if !hay.contains(q) {
                continue;
            }
        }
        let data = serde_json::from_str::<Value>(&data_raw).unwrap_or_else(|_| json!({}));
        let (open_comment_count, total_comment_count) =
            comment_counts.get(&id).copied().unwrap_or((0, 0));
        let snapshot_count = snap_counts.get(&id).copied().unwrap_or(0);
        out.push(CanvasNodeView {
            id,
            kind,
            title,
            data,
            rev: r.get(4)?,
            layout: NodeLayout {
                x: r.get(5)?,
                y: r.get(6)?,
                w: r.get(7)?,
                h: r.get(8)?,
                collapsed: r.get::<_, i64>(9)? != 0,
                color: r.get(10)?,
            },
            open_comment_count,
            total_comment_count,
            snapshot_count,
            created_at: r.get(11)?,
            updated_at: r.get(12)?,
        });
    }
    Ok(out)
}

pub struct CreateNodeParams {
    pub kind: String,
    pub title: String,
    pub data: Value,
    pub x: Option<f64>,
    pub y: Option<f64>,
    pub w: Option<f64>,
    pub h: Option<f64>,
    pub color: Option<String>,
    pub files: BTreeMap<String, String>,
    pub branch_id: Option<BranchId>,
}

pub fn create_node(tx: &mut DbTx<'_>, params_in: CreateNodeParams) -> Result<CanvasNodeView> {
    validate_node_kind(&params_in.kind)?;
    let id = CanvasNodeId::new()?;
    let now = crate::utc::now_ms();
    let (def_w, def_h) = default_size_for_kind(&params_in.kind);
    let x = params_in.x.unwrap_or(0.0);
    let y = params_in.y.unwrap_or(0.0);
    let w = params_in.w.unwrap_or(def_w).clamp(180.0, 2400.0);
    let h = params_in.h.unwrap_or(def_h).clamp(100.0, 2400.0);
    let color = params_in.color.unwrap_or_default();

    let mut data_obj = match params_in.data {
        Value::Object(m) => m,
        _ => Map::new(),
    };
    let mut initial_files = params_in.files;
    if params_in.kind == "artifact" {
        let vfs_dir = format!("/artifacts/{id}");
        let art_type = data_obj
            .get("artifact_type")
            .and_then(Value::as_str)
            .unwrap_or("html")
            .to_owned();
        data_obj.insert("vfs_dir".into(), json!(vfs_dir));
        data_obj.insert("artifact_type".into(), json!(art_type));
        if let Some(bid) = params_in.branch_id {
            data_obj.insert("branch_id".into(), json!(bid));
        }
        if initial_files.is_empty() {
            let (entry, starter) = starter_artifact_files(&art_type, &params_in.title);
            data_obj
                .entry("entry".to_owned())
                .or_insert_with(|| json!(entry));
            initial_files = starter;
        } else if !data_obj.contains_key("entry") {
            let default_entry = if initial_files.contains_key("index.html") {
                "index.html".to_owned()
            } else if initial_files.contains_key("deck.json") {
                "deck.json".to_owned()
            } else if initial_files.contains_key("README.md") {
                "README.md".to_owned()
            } else {
                initial_files
                    .keys()
                    .next()
                    .cloned()
                    .unwrap_or_else(|| "index.html".into())
            };
            data_obj.insert("entry".into(), json!(default_entry));
        }
    } else if params_in.kind == "note" {
        data_obj
            .entry("markdown".to_owned())
            .or_insert_with(|| json!(""));
    } else if params_in.kind == "table" {
        data_obj.entry("columns".to_owned()).or_insert_with(|| {
            json!([
                { "id": "c1", "name": "Item", "type": "text" },
                { "id": "c2", "name": "Status", "type": "text" },
                { "id": "c3", "name": "Notes", "type": "text" }
            ])
        });
        data_obj.entry("rows".to_owned()).or_insert_with(|| {
            json!([
                { "id": "r1", "cells": { "c1": "", "c2": "", "c3": "" } }
            ])
        });
    }

    let data_json =
        serde_json::to_string(&Value::Object(data_obj)).map_err(|e| Error::bad(e.to_string()))?;
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO canvas_nodes(
            id, kind, title, title_ts, data_json, data_ts, rev,
            x, y, w, h, collapsed, color, layout_ts,
            created_at, updated_at, deleted, deleted_ts, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?4,1,?6,?7,?8,?9,0,?10,?4,?11,?11,0,'',?12)",
    )?
    .execute(params![
        id,
        &params_in.kind,
        params_in.title.trim(),
        &ts,
        &data_json,
        x,
        y,
        w,
        h,
        &color,
        now,
        srev
    ])?;

    if params_in.kind == "artifact" {
        let vfs_dir = format!("/artifacts/{id}");
        vfs::mkdir(tx, &vfs_dir)?;
        for (rel, text) in &initial_files {
            let clean = rel.trim_start_matches('/');
            let full = vfs::normalize_path(&format!("{vfs_dir}/{clean}"))?;
            vfs::write_file(tx, &full, text.as_bytes(), None)?;
        }
        create_artifact_snapshot(tx, id, None, params_in.branch_id, "Initial version")?;
    }
    tx.stage_catalog();
    get_node(tx.conn, id)
}

pub struct UpdateNodeParams {
    pub title: Option<String>,
    pub data: Option<Value>,
    pub x: Option<f64>,
    pub y: Option<f64>,
    pub w: Option<f64>,
    pub h: Option<f64>,
    pub collapsed: Option<bool>,
    pub color: Option<String>,
}

pub fn update_node(
    tx: &mut DbTx<'_>,
    id: CanvasNodeId,
    patch_in: UpdateNodeParams,
) -> Result<CanvasNodeView> {
    let cur = get_node(tx.conn, id)?;
    let now = crate::utc::now_ms();
    let mut changed = false;

    if let Some(title) = patch_in.title {
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE canvas_nodes
             SET title=?2, title_ts=?3, rev=rev+1, updated_at=?4, sync_rev=?5
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![id, title.trim(), &ts, now, srev])?;
        changed = true;
    }

    if let Some(data) = patch_in.data {
        if !data.is_object() {
            return Err(Error::bad("node data must be a JSON object"));
        }
        // Merge top-level keys into existing data object so partial updates don't clobber vfs_dir
        let mut merged = cur.data.as_object().cloned().unwrap_or_default();
        if let Value::Object(obj) = data {
            for (k, v) in obj {
                merged.insert(k, v);
            }
        }
        let encoded =
            serde_json::to_string(&Value::Object(merged)).map_err(|e| Error::bad(e.to_string()))?;
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE canvas_nodes
             SET data_json=?2, data_ts=?3, rev=rev+1, updated_at=?4, sync_rev=?5
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![id, &encoded, &ts, now, srev])?;
        changed = true;
    }

    if patch_in.x.is_some()
        || patch_in.y.is_some()
        || patch_in.w.is_some()
        || patch_in.h.is_some()
        || patch_in.collapsed.is_some()
        || patch_in.color.is_some()
    {
        let x = patch_in.x.unwrap_or(cur.layout.x);
        let y = patch_in.y.unwrap_or(cur.layout.y);
        let w = patch_in.w.unwrap_or(cur.layout.w).clamp(180.0, 2400.0);
        let h = patch_in.h.unwrap_or(cur.layout.h).clamp(100.0, 2400.0);
        let collapsed = if patch_in.collapsed.unwrap_or(cur.layout.collapsed) {
            1
        } else {
            0
        };
        let color = patch_in.color.unwrap_or(cur.layout.color);
        let ts = tx.tick_hlc()?;
        let srev = next_catalog_rev(tx.conn)?;
        // Layout updates deliberately do NOT increment `rev` so dragging never triggers LLM delta notices!
        tx.prepare_cached(
            "UPDATE canvas_nodes
             SET x=?2, y=?3, w=?4, h=?5, collapsed=?6, color=?7, layout_ts=?8, sync_rev=?9
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![id, x, y, w, h, collapsed, &color, &ts, srev])?;
        changed = true;
    }

    if changed {
        tx.stage_catalog();
    }
    get_node(tx.conn, id)
}

pub fn delete_node(tx: &mut DbTx<'_>, id: CanvasNodeId) -> Result<bool> {
    let now = crate::utc::now_ms();
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    let n = tx
        .prepare_cached(
            "UPDATE canvas_nodes
             SET deleted=1, deleted_ts=?2, updated_at=?3, sync_rev=?4
             WHERE id=?1 AND deleted=0",
        )?
        .execute(params![id, &ts, now, srev])?;
    if n > 0 {
        // Also soft-delete freeform canvas links attached to this node
        let lts = tx.tick_hlc()?;
        let lsrev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "UPDATE canvas_links SET deleted=1, hlc_ts=?2, sync_rev=?3
             WHERE (from_id=?1 OR to_id=?1) AND deleted=0",
        )?
        .execute(params![id.as_str(), &lts, lsrev])?;
        tx.stage_catalog();
    }
    Ok(n > 0)
}

// =============================================================================
// Anchored Comments (`node_comments`)
// =============================================================================

pub fn list_comments(
    conn: &Connection,
    node_id: CanvasNodeId,
    status_filter: Option<&str>,
) -> Result<Vec<NodeCommentView>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, node_id, author, anchor_json, body, status, reply, resolved_by_commit_id, created_at, updated_at
         FROM node_comments
         WHERE node_id=?1 AND deleted=0
         ORDER BY created_at ASC, id ASC",
    )?;
    let mut rows = stmt.query([node_id])?;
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
        out.push(NodeCommentView {
            id: r.get(0)?,
            node_id: r.get(1)?,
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

pub fn get_comment(conn: &Connection, cid: NodeCommentId) -> Result<NodeCommentView> {
    conn.prepare_cached(
        "SELECT id, node_id, author, anchor_json, body, status, reply, resolved_by_commit_id, created_at, updated_at
         FROM node_comments WHERE id=?1 AND deleted=0",
    )?
    .query_row([cid], |r| {
        let anchor_raw: String = r.get(3)?;
        let anchor = serde_json::from_str::<Value>(&anchor_raw).unwrap_or_else(|_| json!({}));
        Ok(NodeCommentView {
            id: r.get(0)?,
            node_id: r.get(1)?,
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
    node_id: CanvasNodeId,
    author: &str,
    anchor: Value,
    body: &str,
) -> Result<NodeCommentView> {
    let _ = get_node(tx.conn, node_id)?;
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
    let cid = NodeCommentId::new()?;
    let now = crate::utc::now_ms();
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    let author_clean = if author.trim().is_empty() {
        "user"
    } else {
        author.trim()
    };
    tx.prepare_cached(
        "INSERT INTO node_comments(
            id, node_id, author, anchor_json, body, status, reply,
            resolved_by_commit_id, created_at, updated_at, deleted, hlc_ts, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,'open','',NULL,?6,?6,0,?7,?8)",
    )?
    .execute(params![
        cid,
        node_id,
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
    cid: NodeCommentId,
    body: Option<String>,
    status: Option<String>,
    reply: Option<String>,
    resolved_by_commit_id: Option<CommitId>,
) -> Result<NodeCommentView> {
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
        "UPDATE node_comments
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

pub fn delete_comment(tx: &mut DbTx<'_>, cid: NodeCommentId) -> Result<Option<CanvasNodeId>> {
    let cur = get_comment(tx.conn, cid).ok();
    let Some(c) = cur else {
        return Ok(None);
    };
    let now = crate::utc::now_ms();
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "UPDATE node_comments SET deleted=1, updated_at=?2, hlc_ts=?3, sync_rev=?4 WHERE id=?1",
    )?
    .execute(params![cid, now, &ts, srev])?;
    tx.stage_catalog();
    Ok(Some(c.node_id))
}

pub fn comments_fingerprint(comments: &[NodeCommentView]) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"mygo-comments-v1\0");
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
// Artifact Version Snapshots & Instant Copy-on-Write Fork
// =============================================================================

pub fn create_artifact_snapshot(
    tx: &mut DbTx<'_>,
    node_id: CanvasNodeId,
    commit_id: Option<CommitId>,
    branch_id: Option<BranchId>,
    label: &str,
) -> Result<ArtifactSnapshotView> {
    let node = get_node(tx.conn, node_id)?;
    let vfs_dir = node
        .data
        .get("vfs_dir")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("/artifacts/{node_id}"));
    let prefix = format!("{}/", vfs_dir.trim_end_matches('/'));
    let entries = vfs::list(tx.conn, &vfs_dir, true)?;
    let mut manifest = Vec::new();
    for e in entries {
        if e.entry_type != "file" {
            continue;
        }
        let Some(hash) = e.content_hash else {
            continue;
        };
        let rel = e.path.strip_prefix(&prefix).unwrap_or(&e.name).to_owned();
        manifest.push(ArtifactSnapshotEntry {
            path: rel,
            mime_type: e.mime_type,
            content_hash: hash,
            byte_len: e.byte_len,
        });
    }
    manifest.sort_by(|a, b| a.path.cmp(&b.path));

    let next_ver: i64 = tx
        .prepare_cached(
            "SELECT coalesce(max(version), 0) + 1 FROM artifact_snapshots WHERE node_id=?1",
        )?
        .query_row([node_id], |r| r.get(0))?;
    let snap_id = ArtifactSnapshotId::new()?;
    let now = crate::utc::now_ms();
    let srev = next_catalog_rev(tx.conn)?;
    let manifest_json =
        serde_json::to_string(&manifest).map_err(|e| Error::internal(e.to_string()))?;
    tx.prepare_cached(
        "INSERT INTO artifact_snapshots(
            id, node_id, version, commit_id, branch_id, label, manifest_json, created_at, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
    )?
    .execute(params![
        snap_id,
        node_id,
        next_ver,
        commit_id,
        branch_id,
        label.trim(),
        &manifest_json,
        now,
        srev
    ])?;
    tx.stage_catalog();
    Ok(ArtifactSnapshotView {
        id: snap_id,
        node_id,
        version: next_ver,
        commit_id,
        branch_id,
        label: label.trim().to_owned(),
        files: manifest,
        created_at: now,
    })
}

pub fn list_artifact_snapshots(
    conn: &Connection,
    node_id: CanvasNodeId,
) -> Result<Vec<ArtifactSnapshotView>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, node_id, version, commit_id, branch_id, label, manifest_json, created_at
         FROM artifact_snapshots
         WHERE node_id=?1
         ORDER BY version DESC, id DESC",
    )?;
    let mut rows = stmt.query([node_id])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        let raw: String = r.get(6)?;
        let files: Vec<ArtifactSnapshotEntry> = serde_json::from_str(&raw).unwrap_or_default();
        out.push(ArtifactSnapshotView {
            id: r.get(0)?,
            node_id: r.get(1)?,
            version: r.get(2)?,
            commit_id: r.get(3)?,
            branch_id: r.get(4)?,
            label: r.get(5)?,
            files,
            created_at: r.get(7)?,
        });
    }
    Ok(out)
}

pub fn get_artifact_snapshot(
    conn: &Connection,
    snap_id: ArtifactSnapshotId,
) -> Result<ArtifactSnapshotView> {
    conn.prepare_cached(
        "SELECT id, node_id, version, commit_id, branch_id, label, manifest_json, created_at
         FROM artifact_snapshots WHERE id=?1",
    )?
    .query_row([snap_id], |r| {
        let raw: String = r.get(6)?;
        let files: Vec<ArtifactSnapshotEntry> = serde_json::from_str(&raw).unwrap_or_default();
        Ok(ArtifactSnapshotView {
            id: r.get(0)?,
            node_id: r.get(1)?,
            version: r.get(2)?,
            commit_id: r.get(3)?,
            branch_id: r.get(4)?,
            label: r.get(5)?,
            files,
            created_at: r.get(7)?,
        })
    })
    .optional()?
    .ok_or_else(|| Error::not_found(format!("artifact snapshot not found: {snap_id}")))
}

pub fn restore_artifact_snapshot(
    tx: &mut DbTx<'_>,
    node_id: CanvasNodeId,
    snap_id: ArtifactSnapshotId,
) -> Result<ArtifactSnapshotView> {
    let snap = get_artifact_snapshot(tx.conn, snap_id)?;
    if snap.node_id != node_id {
        return Err(Error::bad("snapshot does not belong to this artifact node"));
    }
    let node = get_node(tx.conn, node_id)?;
    let vfs_dir = node
        .data
        .get("vfs_dir")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("/artifacts/{node_id}"));
    let prefix = format!("{}/", vfs_dir.trim_end_matches('/'));

    let mut target_paths = HashSet::new();
    for f in &snap.files {
        let full = vfs::normalize_path(&format!("{prefix}{}", f.path.trim_start_matches('/')))?;
        let hash = vfs::hex_decode_32(&f.content_hash)?;
        let bytes = vfs::read_blob_by_hash(tx.conn, &hash)?.ok_or_else(|| {
            Error::not_found(format!("missing blob for snapshot file {}", f.path))
        })?;
        vfs::write_file(tx, &full, &bytes, Some(&f.mime_type))?;
        target_paths.insert(full);
    }
    // Remove files that did not exist in the restored snapshot
    for e in vfs::list(tx.conn, &vfs_dir, true)? {
        if e.entry_type == "file" && !target_paths.contains(&e.path) {
            vfs::remove(tx, &e.path, false)?;
        }
    }
    create_artifact_snapshot(
        tx,
        node_id,
        None,
        None,
        &format!("Restored from v{}", snap.version),
    )
}

pub fn fork_artifact_node(
    tx: &mut DbTx<'_>,
    src_id: CanvasNodeId,
    title: Option<String>,
    branch_id: Option<BranchId>,
    copy_comments: bool,
    offset_x: Option<f64>,
    offset_y: Option<f64>,
) -> Result<CanvasNodeView> {
    let src = get_node(tx.conn, src_id)?;
    let new_id = CanvasNodeId::new()?;
    let now = crate::utc::now_ms();
    let new_title = title
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("{} (Variant)", src.title));

    let mut new_data = src.data.as_object().cloned().unwrap_or_default();
    let src_vfs_dir = src
        .data
        .get("vfs_dir")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("/artifacts/{src_id}"));
    let dst_vfs_dir = format!("/artifacts/{new_id}");
    if src.kind == "artifact" {
        new_data.insert("vfs_dir".into(), json!(dst_vfs_dir));
        new_data.insert("forked_from".into(), json!(src_id));
        if let Some(bid) = branch_id {
            new_data.insert("branch_id".into(), json!(bid));
        }
    }
    let data_json = serde_json::to_string(&Value::Object(new_data))
        .map_err(|e| Error::internal(e.to_string()))?;
    let x = src.layout.x + offset_x.unwrap_or(src.layout.w + 48.0);
    let y = src.layout.y + offset_y.unwrap_or(0.0);
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO canvas_nodes(
            id, kind, title, title_ts, data_json, data_ts, rev,
            x, y, w, h, collapsed, color, layout_ts,
            created_at, updated_at, deleted, deleted_ts, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?4,1,?6,?7,?8,?9,0,?10,?4,?11,?11,0,'',?12)",
    )?
    .execute(params![
        new_id,
        &src.kind,
        &new_title,
        &ts,
        &data_json,
        x,
        y,
        src.layout.w,
        src.layout.h,
        &src.layout.color,
        now,
        srev
    ])?;

    if src.kind == "artifact" {
        // Instant zero-copy CoW tree copy reusing vfs_blobs!
        if vfs::stat(tx.conn, &src_vfs_dir)?.is_some() {
            vfs::copy_tree(tx, &src_vfs_dir, &dst_vfs_dir)?;
        } else {
            vfs::mkdir(tx, &dst_vfs_dir)?;
        }
        create_artifact_snapshot(
            tx,
            new_id,
            None,
            branch_id,
            &format!("Forked from {}", src.title),
        )?;
    }

    if copy_comments {
        for c in list_comments(tx.conn, src_id, Some("open"))? {
            add_comment(tx, new_id, &c.author, c.anchor, &c.body)?;
        }
    }
    tx.stage_catalog();
    get_node(tx.conn, new_id)
}

// =============================================================================
// Freeform Spatial Links (`canvas_links`)
// =============================================================================

pub fn list_canvas_links(conn: &Connection) -> Result<Vec<CanvasLinkView>> {
    let mut stmt = conn.prepare_cached(
        "SELECT from_id, to_id, label FROM canvas_links WHERE deleted=0 ORDER BY from_id, to_id",
    )?;
    let rows = stmt
        .query_map([], |r| {
            Ok(CanvasLinkView {
                from_id: r.get(0)?,
                to_id: r.get(1)?,
                label: r.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

pub fn put_canvas_link(tx: &mut DbTx<'_>, from_id: &str, to_id: &str, label: &str) -> Result<()> {
    if from_id.trim().is_empty() || to_id.trim().is_empty() || from_id == to_id {
        return Err(Error::bad(
            "from_id and to_id must be distinct nonempty IDs",
        ));
    }
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO canvas_links(from_id, to_id, label, deleted, hlc_ts, sync_rev)
         VALUES(?1,?2,?3,0,?4,?5)
         ON CONFLICT(from_id, to_id) DO UPDATE SET
            label=excluded.label, deleted=0, hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        from_id.trim(),
        to_id.trim(),
        label.trim(),
        &ts,
        srev
    ])?;
    tx.stage_catalog();
    Ok(())
}

pub fn delete_canvas_link(tx: &mut DbTx<'_>, from_id: &str, to_id: &str) -> Result<bool> {
    let ts = tx.tick_hlc()?;
    let srev = next_catalog_rev(tx.conn)?;
    let n = tx
        .prepare_cached(
            "UPDATE canvas_links SET deleted=1, hlc_ts=?3, sync_rev=?4
             WHERE from_id=?1 AND to_id=?2 AND deleted=0",
        )?
        .execute(params![from_id.trim(), to_id.trim(), &ts, srev])?;
    if n > 0 {
        tx.stage_catalog();
    }
    Ok(n > 0)
}

// =============================================================================
// Frozen LLM Context Snapshot Builder (Live Canvas Entity -> Immutable Commit Payload)
// =============================================================================

fn truncate_str(s: &str, max_chars: usize) -> String {
    let mut it = s.chars();
    let out: String = it.by_ref().take(max_chars).collect();
    if it.next().is_some() {
        format!("{out}\n...(truncated; read latest via nodes.get / vfs.read)")
    } else {
        out
    }
}

pub fn format_comments_block(comments: &[NodeCommentView]) -> String {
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

/// Builds a frozen immutable JSON payload for `commits.kind = 'node_snapshot'`.
/// `custom_text` may be supplied by an extension's `format_context` hook (Stage 3).
pub fn build_node_snapshot_payload(
    conn: &Connection,
    node_id: CanvasNodeId,
    custom_text: Option<String>,
) -> Result<Value> {
    let node = get_node(conn, node_id)?;
    let open_comments = list_comments(conn, node_id, Some("open"))?;
    let c_hash = comments_fingerprint(&open_comments);
    let mut attachment_ids: Vec<String> = Vec::new();
    let vfs_dir = node
        .data
        .get("vfs_dir")
        .and_then(Value::as_str)
        .map(str::to_owned);

    let snapshot_text = if let Some(txt) = custom_text.filter(|s| !s.trim().is_empty()) {
        let mut s = txt;
        s.push_str(&format_comments_block(&open_comments));
        s
    } else {
        match node.kind.as_str() {
            "note" => {
                let md = node
                    .data
                    .get("markdown")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                format!(
                    "# {}\n{}{}",
                    node.title,
                    truncate_str(md, 16_000),
                    format_comments_block(&open_comments)
                )
            }
            "artifact" => {
                let dir = vfs_dir.as_deref().unwrap_or("");
                let entry = node
                    .data
                    .get("entry")
                    .and_then(Value::as_str)
                    .unwrap_or("index.html");
                let art_type = node
                    .data
                    .get("artifact_type")
                    .and_then(Value::as_str)
                    .unwrap_or("html");
                let mut body = format!(
                    "Artifact \"{}\" (type={}, vfs_dir={}, entry={})\n",
                    node.title, art_type, dir, entry
                );
                if !dir.is_empty() {
                    let files = vfs::list(conn, dir, true).unwrap_or_default();
                    let file_list: Vec<String> = files
                        .iter()
                        .filter(|f| f.entry_type == "file")
                        .map(|f| format!("- {} ({} bytes, rev {})", f.path, f.byte_len, f.rev))
                        .collect();
                    if !file_list.is_empty() {
                        body.push_str("Files in VFS:\n");
                        body.push_str(&file_list.join("\n"));
                        body.push('\n');
                    }
                    // Include entry file inline (bounded) so LLM immediately understands the artifact!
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
                }
                body.push_str(&format_comments_block(&open_comments));
                body
            }
            "table" => {
                let cols = node
                    .data
                    .get("columns")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let rows = node
                    .data
                    .get("rows")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let col_ids: Vec<(String, String)> = cols
                    .iter()
                    .filter_map(|c| {
                        let cid = c.get("id").and_then(Value::as_str)?.to_owned();
                        let name = c
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or(&cid)
                            .to_owned();
                        Some((cid, name))
                    })
                    .collect();
                let mut md = format!("Table \"{}\"\n\n", node.title);
                if !col_ids.is_empty() {
                    md.push_str("| ");
                    md.push_str(
                        &col_ids
                            .iter()
                            .map(|(_, n)| n.as_str())
                            .collect::<Vec<_>>()
                            .join(" | "),
                    );
                    md.push_str(" |\n| ");
                    md.push_str(&vec!["---"; col_ids.len()].join(" | "));
                    md.push_str(" |\n");
                    for r in rows.iter().take(120) {
                        let cells = r.get("cells").and_then(Value::as_object);
                        md.push_str("| ");
                        let vals: Vec<String> = col_ids
                            .iter()
                            .map(|(cid, _)| {
                                cells
                                    .and_then(|m| m.get(cid))
                                    .map(|v| match v {
                                        Value::String(s) => s.replace('\n', " "),
                                        Value::Null => String::new(),
                                        other => other.to_string(),
                                    })
                                    .unwrap_or_default()
                            })
                            .collect();
                        md.push_str(&vals.join(" | "));
                        md.push_str(" |\n");
                    }
                }
                md.push_str(&format_comments_block(&open_comments));
                md
            }
            "attachment" => {
                let att_id = node
                    .data
                    .get("attachment_id")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let filename = node
                    .data
                    .get("filename")
                    .and_then(Value::as_str)
                    .unwrap_or(&node.title);
                let mime = node
                    .data
                    .get("mime_type")
                    .and_then(Value::as_str)
                    .unwrap_or("application/octet-stream");
                let caption = node
                    .data
                    .get("caption")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !att_id.is_empty() {
                    attachment_ids.push(att_id.to_owned());
                }
                format!(
                    "Attachment \"{filename}\" (attachment_id={att_id}, mime_type={mime}){}{}",
                    if caption.is_empty() {
                        String::new()
                    } else {
                        format!("\nCaption: {caption}")
                    },
                    format_comments_block(&open_comments)
                )
            }
            _ => {
                // Plugin node default serialization
                let data_pretty =
                    serde_json::to_string_pretty(&node.data).unwrap_or_else(|_| "{}".into());
                format!(
                    "Node \"{}\" (kind={})\n```json\n{}\n```{}",
                    node.title,
                    node.kind,
                    truncate_str(&data_pretty, 12_000),
                    format_comments_block(&open_comments)
                )
            }
        }
    };

    let mut content_blocks = vec![json!({
        "type": "text",
        "text": format!(
            "<canvas_node_snapshot node_id=\"{}\" kind=\"{}\" rev=\"{}\" title=\"{}\"{}>\n{}\n</canvas_node_snapshot>",
            node.id,
            node.kind,
            node.rev,
            node.title.replace('"', "'"),
            vfs_dir
                .as_deref()
                .map(|d| format!(" vfs_dir=\"{d}\""))
                .unwrap_or_default(),
            snapshot_text.trim()
        )
    })];
    // If attachment node holds an image/audio/video attachment, embed multimodal block alongside text!
    if node.kind == "attachment"
        && let Some(att_id) = attachment_ids.first()
        && let Some(mime) = node.data.get("mime_type").and_then(Value::as_str)
    {
        let media_kind = if mime.starts_with("image/") {
            Some("image")
        } else if mime.starts_with("audio/") {
            Some("audio")
        } else if mime.starts_with("video/") {
            Some("video")
        } else {
            None
        };
        if let Some(mk) = media_kind {
            content_blocks.push(json!({
                "type": mk,
                "attachment_id": att_id,
            }));
        }
    }

    Ok(json!({
        "snapshot_type": "canvas_node",
        "node_id": node.id,
        "kind": node.kind,
        "rev": node.rev,
        "title": node.title,
        "vfs_dir": vfs_dir,
        "comments_hash": c_hash,
        "open_comment_count": open_comments.len(),
        "content": content_blocks,
    }))
}

/// Lists built-in + enabled trusted plugin Node Kinds for Canvas palette & SDK.
pub fn list_node_kinds(conn: &Connection) -> Result<Vec<NodeKindDescriptor>> {
    let mut kinds = vec![
        NodeKindDescriptor {
            kind: "note".into(),
            label: "Note".into(),
            icon: "file-text".into(),
            color: "#3b82f6".into(),
            builtin: true,
            ext_id: None,
            card_ui: None,
            default_w: 320.0,
            default_h: 220.0,
            schema: json!({ "fields": [{ "key": "markdown", "type": "markdown", "label": "Content" }] }),
        },
        NodeKindDescriptor {
            kind: "artifact".into(),
            label: "Artifact".into(),
            icon: "sparkles".into(),
            color: "#8b5cf6".into(),
            builtin: true,
            ext_id: None,
            card_ui: None,
            default_w: 420.0,
            default_h: 320.0,
            schema: json!({
                "fields": [
                    { "key": "artifact_type", "type": "select", "label": "Type", "options": ["html", "slides", "markdown", "svg"] }
                ]
            }),
        },
        NodeKindDescriptor {
            kind: "table".into(),
            label: "Table".into(),
            icon: "table".into(),
            color: "#0ea5e9".into(),
            builtin: true,
            ext_id: None,
            card_ui: None,
            default_w: 420.0,
            default_h: 260.0,
            schema: json!({}),
        },
        NodeKindDescriptor {
            kind: "attachment".into(),
            label: "Attachment".into(),
            icon: "paperclip".into(),
            color: "#10b981".into(),
            builtin: true,
            ext_id: None,
            card_ui: None,
            default_w: 300.0,
            default_h: 220.0,
            schema: json!({}),
        },
    ];

    // Stage 3: append enabled & trusted extension node kinds
    if let Ok(exts) = crate::extensions::registry::list_extensions(
        conn,
        &crate::cluster::gov::LocalCapCeiling::default(),
    ) {
        for ext in exts {
            if !ext.enabled_default || !ext.is_trusted() || !ext.has_perm("nodes.kind") {
                continue;
            }
            for nk in &ext.manifest.node_kinds {
                let full_kind = format!("ext:{}:{}", ext.id, nk.kind);
                kinds.push(NodeKindDescriptor {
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
// HTTP Routes (`/canvas/nodes/*`, `/canvas/comments/*`, `/canvas/links`)
// =============================================================================

pub fn routes() -> Router<App> {
    Router::new()
        .route("/canvas/nodes", get(api_list_nodes).post(api_create_node))
        .route("/canvas/nodes/kinds", get(api_list_node_kinds))
        .route("/canvas/nodes/layout", patch(api_patch_nodes_layout))
        .route(
            "/canvas/nodes/{id}",
            get(api_get_node)
                .patch(api_patch_node)
                .delete(api_delete_node),
        )
        .route("/canvas/nodes/{id}/fork", post(api_fork_node))
        .route(
            "/canvas/nodes/{id}/snapshots",
            get(api_list_snapshots).post(api_create_snapshot),
        )
        .route(
            "/canvas/nodes/{id}/snapshots/{snap_id}",
            get(api_get_snapshot_detail),
        )
        .route(
            "/canvas/nodes/{id}/snapshots/{snap_id}/restore",
            post(api_restore_snapshot),
        )
        .route(
            "/canvas/nodes/{id}/comments",
            get(api_list_comments).post(api_add_comment),
        )
        .route(
            "/canvas/comments/{cid}",
            patch(api_patch_comment).delete(api_delete_comment),
        )
        .route("/canvas/nodes/{id}/refresh", post(api_refresh_plugin_node))
        .route("/canvas/nodes/{id}/action", post(api_plugin_node_action))
        .route(
            "/canvas/links",
            get(api_list_links)
                .put(api_put_link)
                .delete(api_delete_link),
        )
}

#[derive(Deserialize, Default)]
struct ListNodesQuery {
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    q: Option<String>,
}

async fn api_list_nodes(
    State(app): State<App>,
    Query(q): Query<ListNodesQuery>,
) -> Result<Json<Value>> {
    let nodes = app
        .db
        .call(move |s| list_nodes(&s.conn, q.kind.as_deref(), q.q.as_deref()))
        .await?;
    Ok(Json(json!({ "nodes": nodes })))
}

async fn api_list_node_kinds(State(app): State<App>) -> Result<Json<Value>> {
    let kinds = app.db.call(|s| list_node_kinds(&s.conn)).await?;
    Ok(Json(json!({ "kinds": kinds })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateNodeReq {
    kind: String,
    #[serde(default)]
    title: String,
    #[serde(default = "default_empty_obj")]
    data: Value,
    #[serde(default)]
    x: Option<f64>,
    #[serde(default)]
    y: Option<f64>,
    #[serde(default)]
    w: Option<f64>,
    #[serde(default)]
    h: Option<f64>,
    #[serde(default)]
    color: Option<String>,
    #[serde(default)]
    files: BTreeMap<String, String>,
    #[serde(default)]
    branch_id: Option<BranchId>,
}

fn default_empty_obj() -> Value {
    json!({})
}

async fn api_create_node(
    State(app): State<App>,
    Json(req): Json<CreateNodeReq>,
) -> Result<(StatusCode, Json<CanvasNodeView>)> {
    let node = app
        .db
        .write(
            move |tx| {
                create_node(
                    tx,
                    CreateNodeParams {
                        kind: req.kind,
                        title: req.title,
                        data: req.data,
                        x: req.x,
                        y: req.y,
                        w: req.w,
                        h: req.h,
                        color: req.color,
                        files: req.files,
                        branch_id: req.branch_id,
                    },
                )
            },
            |s, node| {
                s.publish_global(
                    "node.created",
                    json!({ "node_id": node.id, "kind": &node.kind }),
                );
                Ok(node)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(node)))
}

async fn api_get_node(State(app): State<App>, Path(id): Path<CanvasNodeId>) -> Result<Json<Value>> {
    let resp = app
        .db
        .call(move |s| {
            let node = get_node(&s.conn, id)?;
            let comments = list_comments(&s.conn, id, None)?;
            let snapshots = list_artifact_snapshots(&s.conn, id)?;
            let files = if node.kind == "artifact" {
                let dir = node
                    .data
                    .get("vfs_dir")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("/artifacts/{id}"));
                vfs::list(&s.conn, &dir, true).unwrap_or_default()
            } else {
                Vec::new()
            };
            Ok(json!({
                "node": node,
                "comments": comments,
                "snapshots": snapshots,
                "files": files,
            }))
        })
        .await?;
    Ok(Json(resp))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchNodeReq {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    data: Option<Value>,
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

async fn api_patch_node(
    State(app): State<App>,
    Path(id): Path<CanvasNodeId>,
    Json(req): Json<PatchNodeReq>,
) -> Result<Json<CanvasNodeView>> {
    let node = app
        .db
        .write(
            move |tx| {
                update_node(
                    tx,
                    id,
                    UpdateNodeParams {
                        title: req.title,
                        data: req.data,
                        x: req.x,
                        y: req.y,
                        w: req.w,
                        h: req.h,
                        collapsed: req.collapsed,
                        color: req.color,
                    },
                )
            },
            |s, node| {
                s.publish_global(
                    "node.updated",
                    json!({ "node_id": node.id, "rev": node.rev }),
                );
                Ok(node)
            },
        )
        .await?;
    Ok(Json(node))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchNodeLayoutItem {
    id: CanvasNodeId,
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
struct BatchNodeLayoutReq {
    layouts: Vec<BatchNodeLayoutItem>,
}

async fn api_patch_nodes_layout(
    State(app): State<App>,
    Json(req): Json<BatchNodeLayoutReq>,
) -> Result<StatusCode> {
    if req.layouts.len() > 2000 {
        return Err(Error::bad("too many layout updates"));
    }
    app.db
        .write(
            move |tx| {
                for item in req.layouts {
                    let _ = update_node(
                        tx,
                        item.id,
                        UpdateNodeParams {
                            title: None,
                            data: None,
                            x: Some(item.x),
                            y: Some(item.y),
                            w: item.w,
                            h: item.h,
                            collapsed: item.collapsed,
                            color: item.color,
                        },
                    );
                }
                Ok(())
            },
            |_, ()| Ok(()),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn api_delete_node(
    State(app): State<App>,
    Path(id): Path<CanvasNodeId>,
) -> Result<impl IntoResponse> {
    let deleted = app
        .db
        .write(
            move |tx| delete_node(tx, id),
            move |s, deleted| {
                if deleted {
                    s.publish_global("node.deleted", json!({ "node_id": id }));
                }
                Ok(deleted)
            },
        )
        .await?;
    if !deleted {
        return Err(Error::not_found("canvas node not found"));
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ForkNodeReq {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    branch_id: Option<BranchId>,
    #[serde(default = "default_true")]
    copy_comments: bool,
    #[serde(default)]
    offset_x: Option<f64>,
    #[serde(default)]
    offset_y: Option<f64>,
}

fn default_true() -> bool {
    true
}

async fn api_fork_node(
    State(app): State<App>,
    Path(id): Path<CanvasNodeId>,
    Json(req): Json<ForkNodeReq>,
) -> Result<(StatusCode, Json<CanvasNodeView>)> {
    let forked = app
        .db
        .write(
            move |tx| {
                fork_artifact_node(
                    tx,
                    id,
                    req.title,
                    req.branch_id,
                    req.copy_comments,
                    req.offset_x,
                    req.offset_y,
                )
            },
            |s, node| {
                s.publish_global(
                    "node.created",
                    json!({ "node_id": node.id, "kind": &node.kind }),
                );
                Ok(node)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(forked)))
}

async fn api_list_snapshots(
    State(app): State<App>,
    Path(id): Path<CanvasNodeId>,
) -> Result<Json<Value>> {
    let snaps = app
        .db
        .call(move |s| list_artifact_snapshots(&s.conn, id))
        .await?;
    Ok(Json(json!({ "snapshots": snaps })))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct CreateSnapshotReq {
    #[serde(default)]
    label: String,
    #[serde(default)]
    commit_id: Option<CommitId>,
    #[serde(default)]
    branch_id: Option<BranchId>,
}

async fn api_create_snapshot(
    State(app): State<App>,
    Path(id): Path<CanvasNodeId>,
    Json(req): Json<CreateSnapshotReq>,
) -> Result<(StatusCode, Json<ArtifactSnapshotView>)> {
    let snap = app
        .db
        .write(
            move |tx| create_artifact_snapshot(tx, id, req.commit_id, req.branch_id, &req.label),
            |s, snap| {
                s.publish_global(
                    "node.updated",
                    json!({ "node_id": snap.node_id, "snapshot_version": snap.version }),
                );
                Ok(snap)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(snap)))
}

async fn api_get_snapshot_detail(
    State(app): State<App>,
    Path((id, snap_id)): Path<(CanvasNodeId, ArtifactSnapshotId)>,
) -> Result<Json<Value>> {
    let resp = app
        .db
        .call(move |s| {
            let snap = get_artifact_snapshot(&s.conn, snap_id)?;
            if snap.node_id != id {
                return Err(Error::not_found("snapshot not found for node"));
            }
            let mut contents = BTreeMap::new();
            for f in &snap.files {
                if let Ok(hash) = vfs::hex_decode_32(&f.content_hash)
                    && let Ok(Some(bytes)) = vfs::read_blob_by_hash(&s.conn, &hash)
                {
                    let text = String::from_utf8_lossy(&bytes).into_owned();
                    contents.insert(f.path.clone(), text);
                }
            }
            Ok(json!({ "snapshot": snap, "contents": contents }))
        })
        .await?;
    Ok(Json(resp))
}

async fn api_restore_snapshot(
    State(app): State<App>,
    Path((id, snap_id)): Path<(CanvasNodeId, ArtifactSnapshotId)>,
) -> Result<Json<ArtifactSnapshotView>> {
    let snap = app
        .db
        .write(
            move |tx| restore_artifact_snapshot(tx, id, snap_id),
            |s, snap| {
                s.publish_global(
                    "node.updated",
                    json!({ "node_id": snap.node_id, "restored_version": snap.version }),
                );
                Ok(snap)
            },
        )
        .await?;
    Ok(Json(snap))
}

#[derive(Deserialize, Default)]
struct CommentFilterQuery {
    #[serde(default)]
    status: Option<String>,
}

async fn api_list_comments(
    State(app): State<App>,
    Path(id): Path<CanvasNodeId>,
    Query(q): Query<CommentFilterQuery>,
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
    body: String,
    #[serde(default = "default_empty_obj")]
    anchor: Value,
    #[serde(default)]
    author: String,
}

async fn api_add_comment(
    State(app): State<App>,
    Path(id): Path<CanvasNodeId>,
    Json(req): Json<AddCommentReq>,
) -> Result<(StatusCode, Json<NodeCommentView>)> {
    let c = app
        .db
        .write(
            move |tx| add_comment(tx, id, &req.author, req.anchor, &req.body),
            |s, c| {
                s.publish_global(
                    "node.updated",
                    json!({ "node_id": c.node_id, "comment_id": c.id }),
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
    Path(cid): Path<NodeCommentId>,
    Json(req): Json<PatchCommentReq>,
) -> Result<Json<NodeCommentView>> {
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
                    "node.updated",
                    json!({ "node_id": c.node_id, "comment_id": c.id }),
                );
                Ok(c)
            },
        )
        .await?;
    Ok(Json(c))
}

async fn api_delete_comment(
    State(app): State<App>,
    Path(cid): Path<NodeCommentId>,
) -> Result<impl IntoResponse> {
    let nid = app
        .db
        .write(
            move |tx| delete_comment(tx, cid),
            |s, nid| {
                if let Some(id) = nid {
                    s.publish_global("node.updated", json!({ "node_id": id }));
                }
                Ok(nid)
            },
        )
        .await?;
    if nid.is_none() {
        return Err(Error::not_found("comment not found"));
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn api_refresh_plugin_node(
    State(app): State<App>,
    Path(id): Path<CanvasNodeId>,
) -> Result<Json<CanvasNodeView>> {
    let node = app.db.call(move |s| get_node(&s.conn, id)).await?;
    let Some((ext_id, sub_kind)) = parse_plugin_kind(&node.kind) else {
        return Err(Error::bad(
            "refresh is only supported for plugin node kinds",
        ));
    };
    let result = app
        .extensions
        .run_node_handler(
            &app,
            ext_id,
            "refresh_node",
            sub_kind,
            &node,
            None,
            Value::Null,
        )
        .await?;
    let title_upd = result
        .get("title")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let data_upd = result.get("data").filter(|v| v.is_object()).cloned();
    if title_upd.is_none() && data_upd.is_none() {
        return Ok(Json(node));
    }
    let updated = app
        .db
        .write(
            move |tx| {
                update_node(
                    tx,
                    id,
                    UpdateNodeParams {
                        title: title_upd,
                        data: data_upd,
                        x: None,
                        y: None,
                        w: None,
                        h: None,
                        collapsed: None,
                        color: None,
                    },
                )
            },
            |s, n| {
                s.publish_global("node.updated", json!({ "node_id": n.id, "rev": n.rev }));
                Ok(n)
            },
        )
        .await?;
    Ok(Json(updated))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PluginNodeActionReq {
    action: String,
    #[serde(default)]
    args: Value,
}

async fn api_plugin_node_action(
    State(app): State<App>,
    Path(id): Path<CanvasNodeId>,
    Json(req): Json<PluginNodeActionReq>,
) -> Result<Json<Value>> {
    let node = app.db.call(move |s| get_node(&s.conn, id)).await?;
    let Some((ext_id, sub_kind)) = parse_plugin_kind(&node.kind) else {
        return Err(Error::bad("action is only supported for plugin node kinds"));
    };
    let res = app
        .extensions
        .run_node_handler(
            &app,
            ext_id,
            "handle_action",
            sub_kind,
            &node,
            Some(req.action.as_str()),
            req.args,
        )
        .await?;
    // If the plugin returned `{ title?, data? }` under `patch`, apply it automatically.
    if let Some(patch) = res.get("patch").and_then(Value::as_object) {
        let title_upd = patch
            .get("title")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let data_upd = patch.get("data").filter(|v| v.is_object()).cloned();
        if title_upd.is_some() || data_upd.is_some() {
            app.db
                .write(
                    move |tx| {
                        update_node(
                            tx,
                            id,
                            UpdateNodeParams {
                                title: title_upd,
                                data: data_upd,
                                x: None,
                                y: None,
                                w: None,
                                h: None,
                                collapsed: None,
                                color: None,
                            },
                        )
                    },
                    |s, n| {
                        s.publish_global("node.updated", json!({ "node_id": n.id, "rev": n.rev }));
                        Ok(())
                    },
                )
                .await?;
        }
    }
    Ok(Json(res))
}

async fn api_list_links(State(app): State<App>) -> Result<Json<Value>> {
    let links = app.db.call(|s| list_canvas_links(&s.conn)).await?;
    Ok(Json(json!({ "links": links })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PutLinkReq {
    from_id: String,
    to_id: String,
    #[serde(default)]
    label: String,
}

async fn api_put_link(State(app): State<App>, Json(req): Json<PutLinkReq>) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| put_canvas_link(tx, &req.from_id, &req.to_id, &req.label),
            |s, ()| {
                s.publish_global("node.updated", json!({ "links_changed": true }));
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct DeleteLinkQuery {
    from_id: String,
    to_id: String,
}

async fn api_delete_link(
    State(app): State<App>,
    Query(q): Query<DeleteLinkQuery>,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| delete_canvas_link(tx, &q.from_id, &q.to_id),
            |s, deleted| {
                if deleted {
                    s.publish_global("node.updated", json!({ "links_changed": true }));
                }
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
