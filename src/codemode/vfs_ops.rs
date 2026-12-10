use std::collections::{BTreeMap, HashSet};

use rusqlite::params;
use serde_json::{Value, json};

use super::{Host, HostError, Reply};
use crate::{
    blocks::{self, CreateBlockParams, PlacementInput, UpdateBlockParams},
    id::{BlockCommentId, BlockId, BranchId, VfsSnapshotId},
    store::DbTx,
    vfs,
};

fn req_str<'a>(args: &'a Value, field: &str) -> Result<&'a str, HostError> {
    args.get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| HostError::coded("EINVAL", format!("missing string field '{field}'")))
}

fn opt_str<'a>(args: &'a Value, field: &str) -> Option<&'a str> {
    args.get(field).and_then(Value::as_str)
}

fn opt_bool(args: &Value, field: &str, default: bool) -> bool {
    args.get(field).and_then(Value::as_bool).unwrap_or(default)
}

fn opt_block_id(args: &Value, field: &str) -> Result<Option<BlockId>, HostError> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => {
            let s = v
                .as_str()
                .ok_or_else(|| HostError::coded("EINVAL", format!("'{field}' must be a blk_ id")))?;
            if s.trim().is_empty() {
                return Ok(None);
            }
            s.parse::<BlockId>()
                .map(Some)
                .map_err(|_| HostError::coded("EINVAL", format!("invalid blk_ id for '{field}'")))
        }
    }
}

pub(crate) fn record_observation(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    scope: &str,
    target_key: &str,
    seen_hash: &str,
    comments_hash: &str,
) -> crate::Result<()> {
    // Update the branch's local working observation watermark. When the current tool step commits
    // its immutable `function_call_output` / event commit, `append_commit_items_at` flushes changed
    // working watermarks onto that brand-new commit (preserving append-only GRAPH_SCOPE seqs).
    tx.prepare_cached(
        "INSERT INTO branch_observations(branch_id, scope, target_key, seen_hash, comments_hash, meta_json)
         VALUES(?1, ?2, ?3, ?4, ?5, '{}')
         ON CONFLICT(branch_id, scope, target_key) DO UPDATE SET
           seen_hash=excluded.seen_hash,
           comments_hash=excluded.comments_hash",
    )?
    .execute(params![bid, scope, target_key, seen_hash, comments_hash])?;
    Ok(())
}

fn observe_block_now(tx: &mut DbTx<'_>, bid: BranchId, blk_id: BlockId) {
    if let Ok(Some(live_hash)) = blocks::compute_live_block_hash(tx.conn, blk_id) {
        let chash = blocks::list_comments(tx.conn, blk_id, Some("open"))
            .map(|c| blocks::comments_fingerprint(&c))
            .unwrap_or_default();
        let _ = record_observation(tx, bid, "block", blk_id.as_str(), &live_hash, &chash);
    }
}

fn observe_vfs_mutation(tx: &mut DbTx<'_>, bid: BranchId, paths: &[&str]) {
    let mut seen_blocks: HashSet<BlockId> = HashSet::new();
    let mut touched_skills = false;
    for &p in paths {
        if let Some(aid) = vfs::artifact_block_id_for_path(p)
            && seen_blocks.insert(aid)
        {
            observe_block_now(tx, bid, aid);
        }
        let linked_ids: Vec<BlockId> = tx
            .prepare_cached("SELECT id FROM blocks WHERE vfs_path=?1 AND deleted=0")
            .and_then(|mut st| {
                st.query_map([p], |r| r.get::<_, BlockId>(0))
                    .map(|rows| rows.flatten().collect())
            })
            .unwrap_or_default();
        for id in linked_ids {
            if seen_blocks.insert(id) {
                observe_block_now(tx, bid, id);
            }
        }
        if p.starts_with("/skills/") {
            touched_skills = true;
            if let Ok(Some(info)) = vfs::stat(tx.conn, p)
                && let Some(ref h) = info.content_hash
            {
                let _ = record_observation(tx, bid, "skill_file", &info.path, h, "");
            }
        } else if p == "/skills" {
            touched_skills = true;
        }
    }
    if touched_skills && let Ok(skills) = vfs::list_skills(tx.conn) {
        let fp = vfs::skills_catalog_fingerprint(&skills);
        let _ = record_observation(tx, bid, "skills_catalog", "", &fp, "");
    }
}

pub async fn execute(
    host: &Host,
    op: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    if host.cancel.is_cancelled() {
        return Err("cancelled".into());
    }
    match op {
        // =====================================================================
        // Distributed VFS (`vfs.*`)
        // =====================================================================
        "vfs.read" => {
            let path = req_str(&args, "path")?.to_owned();
            let encoding = opt_str(&args, "encoding").map(str::to_ascii_lowercase);
            let bid = host.bid;
            let (info, bytes) = vfs::ensure_and_read_file(&host.app, &path)
                .await
                .map_err(|e| HostError::from(e.to_string()))?;

            // Track read skill files on this branch so dynamic edits emit a compact <context_delta>!
            if info.path.starts_with("/skills/")
                && let Some(ref hash) = info.content_hash
            {
                let p_obs = info.path.clone();
                let h_obs = hash.clone();
                let _ = host
                    .app
                    .db
                    .write(
                        move |tx| record_observation(tx, bid, "skill_file", &p_obs, &h_obs, ""),
                        |_, ()| Ok(()),
                    )
                    .await;
            }

            if matches!(encoding.as_deref(), Some("utf8" | "utf-8")) {
                let text = String::from_utf8(bytes)
                    .map_err(|_| HostError::coded("EINVAL", "VFS file is not valid UTF-8"))?;
                Ok(Reply::value(Value::String(text)))
            } else {
                Ok(Reply {
                    value: Value::Null,
                    data: Some(bytes.into()),
                })
            }
        }
        "vfs.write" => {
            let path = req_str(&args, "path")?.to_owned();
            let mime = opt_str(&args, "mimeType").map(str::to_owned);
            let bytes = match data {
                Some(b) => b,
                None => opt_str(&args, "text")
                    .map(|s| s.as_bytes().to_vec())
                    .ok_or_else(|| {
                        HostError::coded("EINVAL", "vfs.write requires string or Uint8Array data")
                    })?,
            };
            let norm = vfs::normalize_path(&path).map_err(|e| HostError::from(e.to_string()))?;
            let art_id = vfs::artifact_block_id_for_path(&norm);
            let bid = host.bid;
            let info = host
                .app
                .db
                .write(
                    move |tx| {
                        let info = vfs::write_file(tx, &norm, &bytes, mime.as_deref())?;
                        observe_vfs_mutation(tx, bid, &[&info.path]);
                        Ok(info)
                    },
                    move |s, info| {
                        s.publish_global(
                            "vfs.updated",
                            json!({ "path": &info.path, "content_hash": &info.content_hash, "op": "write" }),
                        );
                        if let Some(bid_art) = art_id {
                            s.publish_global(
                                "block.updated",
                                json!({ "block_id": bid_art, "path": &info.path }),
                            );
                        }
                        if info.path.starts_with("/skills/") {
                            s.publish_global("skills.updated", json!({ "path": &info.path }));
                        }
                        Ok(info)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&info).unwrap_or(Value::Null),
            ))
        }
        "vfs.list" => {
            let path = opt_str(&args, "path").unwrap_or("/").to_owned();
            let recursive = opt_bool(&args, "recursive", false);
            let entries = host
                .app
                .db
                .call(move |s| vfs::list(&s.conn, &path, recursive))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&entries).unwrap_or(Value::Null),
            ))
        }
        "vfs.glob" => {
            let pattern = req_str(&args, "pattern")?.to_owned();
            let entries = host
                .app
                .db
                .call(move |s| vfs::glob(&s.conn, &pattern))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&entries).unwrap_or(Value::Null),
            ))
        }
        "vfs.stat" => {
            let path = req_str(&args, "path")?.to_owned();
            let info = host
                .app
                .db
                .call(move |s| vfs::stat(&s.conn, &path))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            match info {
                Some(v) => Ok(Reply::value(
                    serde_json::to_value(&v).unwrap_or(Value::Null),
                )),
                None => Err(HostError::coded("ENOENT", "VFS path not found")),
            }
        }
        "vfs.mkdir" => {
            let path = req_str(&args, "path")?.to_owned();
            let info = host
                .app
                .db
                .write(
                    move |tx| vfs::mkdir(tx, &path),
                    |s, info| {
                        s.publish_global(
                            "vfs.updated",
                            json!({ "path": &info.path, "op": "mkdir" }),
                        );
                        Ok(info)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&info).unwrap_or(Value::Null),
            ))
        }
        "vfs.remove" => {
            let path = req_str(&args, "path")?.to_owned();
            let recursive = opt_bool(&args, "recursive", false);
            let norm = vfs::normalize_path(&path).map_err(|e| HostError::from(e.to_string()))?;
            let art_id = vfs::artifact_block_id_for_path(&norm);
            let norm_evt = norm.clone();
            let bid = host.bid;
            let removed = host
                .app
                .db
                .write(
                    move |tx| {
                        let removed = vfs::remove(tx, &norm, recursive)?;
                        if removed > 0 {
                            observe_vfs_mutation(tx, bid, &[&norm]);
                        }
                        Ok(removed)
                    },
                    move |s, removed| {
                        if removed > 0 {
                            s.publish_global(
                                "vfs.updated",
                                json!({ "path": &norm_evt, "op": "delete", "removed": removed }),
                            );
                            if let Some(bid_art) = art_id {
                                s.publish_global("block.updated", json!({ "block_id": bid_art }));
                            }
                            if norm_evt.starts_with("/skills/") || norm_evt == "/skills" {
                                s.publish_global("skills.updated", json!({ "path": &norm_evt }));
                            }
                        }
                        Ok(removed)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(json!({ "removed": removed })))
        }
        "vfs.copy" | "vfs.move" => {
            let from = req_str(&args, "from")?.to_owned();
            let to = req_str(&args, "to")?.to_owned();
            let is_move = op == "vfs.move";
            let from_norm =
                vfs::normalize_path(&from).map_err(|e| HostError::from(e.to_string()))?;
            let to_evt = vfs::normalize_path(&to).map_err(|e| HostError::from(e.to_string()))?;
            let from_evt = from_norm.clone();
            let to_obs = to_evt.clone();
            let bid = host.bid;
            let count = host
                .app
                .db
                .write(
                    move |tx| {
                        let c = if is_move {
                            vfs::move_tree(tx, &from, &to)?
                        } else {
                            vfs::copy_tree(tx, &from, &to)?
                        };
                        if c > 0 {
                            observe_vfs_mutation(tx, bid, &[&from_norm, &to_obs]);
                        }
                        Ok(c)
                    },
                    move |s, count| {
                        s.publish_global(
                            "vfs.updated",
                            json!({ "path": &to_evt, "op": if is_move { "move" } else { "copy" }, "count": count }),
                        );
                        if count > 0 {
                            for p in [&from_evt, &to_evt] {
                                if let Some(bid_art) = vfs::artifact_block_id_for_path(p) {
                                    s.publish_global("block.updated", json!({ "block_id": bid_art }));
                                }
                                if p.starts_with("/skills/") || p == "/skills" {
                                    s.publish_global("skills.updated", json!({ "path": p }));
                                }
                            }
                        }
                        Ok(count)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(json!({ "count": count })))
        }
        "vfs.snapshots" => {
            let path = opt_str(&args, "path").unwrap_or("/").to_owned();
            let list = host
                .app
                .db
                .call(move |s| vfs::list_snapshots(&s.conn, &path))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&list).unwrap_or(Value::Null),
            ))
        }
        "vfs.snapshot" => {
            let path = req_str(&args, "path")?.to_owned();
            let label = opt_str(&args, "label").unwrap_or("Snapshot").to_owned();
            let bid = host.bid;
            let snap = host
                .app
                .db
                .write(
                    move |tx| {
                        let head = crate::store::branch(tx.conn, bid)?.head_commit_id;
                        vfs::create_snapshot(tx, &path, head, Some(bid), &label)
                    },
                    |s, snap| {
                        s.publish_global(
                            "vfs.updated",
                            json!({ "path": &snap.root_path, "op": "snapshot", "snapshot_id": snap.id }),
                        );
                        if let Some(bid_art) = vfs::artifact_block_id_for_path(&snap.root_path) {
                            s.publish_global("block.updated", json!({ "block_id": bid_art }));
                        }
                        Ok(snap)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&snap).unwrap_or(Value::Null),
            ))
        }
        "vfs.restore" => {
            let snap_id: VfsSnapshotId = req_str(&args, "snapshotId")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid vsn_ snapshot id"))?;
            let snap_meta = host
                .app
                .db
                .call(move |s| vfs::get_snapshot(&s.conn, snap_id))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            for f in &snap_meta.files {
                if let Ok(h) = crate::blobs::hex_decode_32(&f.content_hash) {
                    host.app
                        .cluster
                        .ensure_blob_data(h, Some(f.byte_len))
                        .await
                        .map_err(|e| HostError::from(e.to_string()))?;
                }
            }
            let bid = host.bid;
            let snap = host
                .app
                .db
                .write(
                    move |tx| {
                        let snap = vfs::restore_snapshot(tx, None, snap_id)?;
                        observe_vfs_mutation(tx, bid, &[&snap.root_path]);
                        Ok(snap)
                    },
                    |s, snap| {
                        s.publish_global(
                            "vfs.updated",
                            json!({ "path": &snap.root_path, "op": "restore", "snapshot_id": snap.id }),
                        );
                        if let Some(bid_art) = vfs::artifact_block_id_for_path(&snap.root_path) {
                            s.publish_global("block.updated", json!({ "block_id": bid_art }));
                        }
                        if snap.root_path.starts_with("/skills") {
                            s.publish_global("skills.updated", json!({ "path": &snap.root_path }));
                        }
                        Ok(snap)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&snap).unwrap_or(Value::Null),
            ))
        }
        "vfs.fork" => {
            let snap_id: VfsSnapshotId = req_str(&args, "snapshotId")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid vsn_ snapshot id"))?;
            let dest_path = req_str(&args, "destPath")?.to_owned();
            let snap_meta = host
                .app
                .db
                .call(move |s| vfs::get_snapshot(&s.conn, snap_id))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            for f in &snap_meta.files {
                if let Ok(h) = crate::blobs::hex_decode_32(&f.content_hash) {
                    host.app
                        .cluster
                        .ensure_blob_data(h, Some(f.byte_len))
                        .await
                        .map_err(|e| HostError::from(e.to_string()))?;
                }
            }
            let dest_norm = vfs::normalize_path(&dest_path)
                .map_err(|e| HostError::coded("EINVAL", e.to_string()))?;
            let raw_dest = dest_path.clone();
            let dest_evt = dest_norm.clone();
            let dest_obs = dest_norm.clone();
            let bid = host.bid;
            let count = host
                .app
                .db
                .write(
                    move |tx| {
                        let n = vfs::fork_snapshot(tx, snap_id, &raw_dest)?;
                        if n > 0 {
                            observe_vfs_mutation(tx, bid, &[&dest_obs]);
                        }
                        Ok(n)
                    },
                    move |s, n| {
                        s.publish_global(
                            "vfs.updated",
                            json!({ "path": &dest_evt, "op": "fork", "snapshot_id": snap_id }),
                        );
                        if let Some(bid_art) = vfs::artifact_block_id_for_path(&dest_evt) {
                            s.publish_global("block.updated", json!({ "block_id": bid_art }));
                        }
                        if dest_evt.starts_with("/skills") {
                            s.publish_global("skills.updated", json!({ "path": &dest_evt }));
                        }
                        Ok(n)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                json!({ "snapshot_id": snap_id, "dest_path": dest_norm, "count": count }),
            ))
        }

        // =====================================================================
        // Live Workspace Blocks (`blocks.*`)
        // =====================================================================
        "blocks.kinds" => {
            let ceiling = host.app.cluster.net.local_cap_ceiling().clone();
            let kinds = host
                .app
                .db
                .call(move |s| blocks::list_block_kinds(&s.conn, &ceiling))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&kinds).unwrap_or(Value::Null),
            ))
        }
        "blocks.list" => {
            let parent_filter = match args.get("parentId") {
                None => None,
                Some(Value::Null) => Some(None),
                Some(v) => {
                    let s = v.as_str().ok_or_else(|| {
                        HostError::coded("EINVAL", "parentId must be a blk_ id or null")
                    })?;
                    let id = s
                        .parse::<BlockId>()
                        .map_err(|_| HostError::coded("EINVAL", "invalid parentId"))?;
                    Some(Some(id))
                }
            };
            let kind = opt_str(&args, "kind").map(str::to_owned);
            let q = opt_str(&args, "query").map(str::to_owned);
            let include_sub = opt_bool(&args, "includeSubBlocks", false);
            let list = host
                .app
                .db
                .call(move |s| {
                    blocks::list_blocks(
                        &s.conn,
                        parent_filter,
                        kind.as_deref(),
                        q.as_deref(),
                        include_sub,
                        include_sub,
                    )
                })
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&list).unwrap_or(Value::Null),
            ))
        }
        "blocks.get" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let bid = host.bid;
            let canvas_id = host.canvas_id.clone();
            let (block, children, markdown, comments, files, snapshots, placement, live_hash, chash) =
                host.app
                    .db
                    .call(move |s| {
                        let block = blocks::get_block(&s.conn, id)?;
                        let children =
                            blocks::list_blocks(&s.conn, Some(Some(id)), None, None, true, true)?;
                        let markdown = if block.kind == "doc" {
                            Some(blocks::render_doc_markdown(&s.conn, id)?)
                        } else {
                            None
                        };
                        let comments = blocks::list_comments(&s.conn, id, None)?;
                        let open: Vec<_> = comments
                            .iter()
                            .filter(|c| c.status == "open")
                            .cloned()
                            .collect();
                        let chash = blocks::comments_fingerprint(&open);
                        let live_hash = blocks::compute_live_block_hash(&s.conn, id)?
                            .unwrap_or_else(|| block.content_hash.clone());
                        let (files, snapshots) = if block.kind == "artifact" {
                            let dir = block
                                .vfs_path
                                .clone()
                                .unwrap_or_else(|| format!("/artifacts/{id}"));
                            (
                                vfs::list(&s.conn, &dir, true).unwrap_or_default(),
                                vfs::list_snapshots(&s.conn, &dir).unwrap_or_default(),
                            )
                        } else if let Some(ref vp) = block.vfs_path {
                            (
                                Vec::new(),
                                vfs::list_snapshots(&s.conn, vp).unwrap_or_default(),
                            )
                        } else {
                            (Vec::new(), Vec::new())
                        };
                        let placement_canvas = block
                            .parent_id
                            .map(|p| p.to_string())
                            .unwrap_or_else(|| canvas_id.clone());
                        let placement = if !placement_canvas.is_empty() {
                            blocks::get_block_placement(&s.conn, &placement_canvas, id)?
                        } else {
                            None
                        };
                        Ok((
                            block, children, markdown, comments, files, snapshots, placement,
                            live_hash, chash,
                        ))
                    })
                    .await
                    .map_err(|e| HostError::from(e.to_string()))?;
            let _ = host
                .app
                .db
                .write(
                    move |tx| record_observation(tx, bid, "block", id.as_str(), &live_hash, &chash),
                    |_, ()| Ok(()),
                )
                .await;
            Ok(Reply::value(json!({
                "block": block,
                "children": children,
                "markdown": markdown,
                "comments": comments,
                "files": files,
                "snapshots": snapshots,
                "placement": placement,
            })))
        }
        "blocks.readFile" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let encoding = opt_str(&args, "encoding").map(str::to_ascii_lowercase);
            let (_fname, _mime, bytes) = blocks::ensure_and_read_file_block(&host.app, id)
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            if matches!(encoding.as_deref(), Some("utf8" | "utf-8")) {
                let text = String::from_utf8(bytes)
                    .map_err(|_| HostError::coded("EINVAL", "block file is not valid UTF-8"))?;
                Ok(Reply::value(Value::String(text)))
            } else {
                Ok(Reply {
                    value: Value::Null,
                    data: Some(bytes.into()),
                })
            }
        }
        "blocks.create" => {
            let kind = req_str(&args, "kind")?.to_owned();
            let title = opt_str(&args, "title").unwrap_or("").to_owned();
            let has_parent_key = args.get("parentId").is_some();
            let mut parent_id = opt_block_id(&args, "parentId")?;
            let after_id = opt_block_id(&args, "afterId")?;
            let before_id = opt_block_id(&args, "beforeId")?;
            let props = args
                .get("props")
                .or_else(|| args.get("data"))
                .filter(|v| v.is_object())
                .cloned()
                .unwrap_or_else(|| json!({}));
            let markdown = opt_str(&args, "markdown").map(str::to_owned);
            let blob_hash = opt_str(&args, "blobHash").map(str::to_owned);
            let filename = opt_str(&args, "filename").map(str::to_owned);
            let mime_type = opt_str(&args, "mimeType").map(str::to_owned);
            let vfs_path = opt_str(&args, "vfsPath").map(str::to_owned);
            let file_bytes = match data {
                Some(b) => Some(b),
                None => opt_str(&args, "text").map(|s| s.as_bytes().to_vec()),
            };
            let mut files = BTreeMap::new();
            if let Some(fobj) = args.get("files").and_then(Value::as_object) {
                for (k, v) in fobj {
                    if let Some(s) = v.as_str() {
                        files.insert(k.clone(), s.to_owned());
                    }
                }
            }
            let x = args.get("x").and_then(Value::as_f64);
            let y = args.get("y").and_then(Value::as_f64);
            let w = args.get("w").and_then(Value::as_f64);
            let h = args.get("h").and_then(Value::as_f64);
            let color = opt_str(&args, "color").map(str::to_owned);
            let explicit_canvas = opt_str(&args, "canvasId")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .and_then(|s| s.parse::<BlockId>().ok());
            let is_top_kind = blocks::TOP_BLOCK_KINDS.contains(&kind.as_str())
                || blocks::parse_plugin_kind(&kind).is_some();
            if parent_id.is_none() && !has_parent_key && is_top_kind {
                parent_id = explicit_canvas.or_else(|| host.canvas_id.parse::<BlockId>().ok());
            } else if let Some(cid) = explicit_canvas
                && parent_id.is_none()
            {
                parent_id = Some(cid);
            }
            let layout = if x.is_some()
                || y.is_some()
                || w.is_some()
                || h.is_some()
                || color.is_some()
            {
                Some(PlacementInput {
                    x,
                    y,
                    w,
                    h,
                    collapsed: None,
                    color,
                })
            } else {
                None
            };
            let bid = host.bid;
            let block = host
                .app
                .db
                .write(
                    move |tx| {
                        let b = blocks::create_block(
                            tx,
                            CreateBlockParams {
                                kind,
                                title,
                                parent_id,
                                after_id,
                                before_id,
                                props,
                                markdown,
                                children: Vec::new(),
                                file_bytes,
                                blob_hash,
                                filename,
                                mime_type,
                                vfs_path,
                                files,
                                layout,
                                branch_id: Some(bid),
                            },
                        )?;
                        let live_hash = blocks::compute_live_block_hash(tx.conn, b.id)?
                            .unwrap_or_else(|| b.content_hash.clone());
                        let chash = blocks::comments_fingerprint(&[]);
                        record_observation(tx, bid, "block", b.id.as_str(), &live_hash, &chash)?;
                        Ok(b)
                    },
                    |s, b| {
                        s.publish_global(
                            "block.created",
                            json!({ "block_id": b.id, "kind": &b.kind }),
                        );
                        Ok(b)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&block).unwrap_or(Value::Null),
            ))
        }
        "blocks.update" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let title = opt_str(&args, "title").map(str::to_owned);
            let props = args
                .get("props")
                .or_else(|| args.get("data"))
                .filter(|v| v.is_object())
                .cloned();
            let markdown = opt_str(&args, "markdown").map(str::to_owned);
            let blob_hash = opt_str(&args, "blobHash").map(str::to_owned);
            let mime_type = opt_str(&args, "mimeType").map(str::to_owned);
            let vfs_path = args
                .get("vfsPath")
                .map(|v| v.as_str().map(str::to_owned));
            let file_bytes = match data {
                Some(b) => Some(b),
                None => opt_str(&args, "text").map(|s| s.as_bytes().to_vec()),
            };
            let x = args.get("x").and_then(Value::as_f64);
            let y = args.get("y").and_then(Value::as_f64);
            let w = args.get("w").and_then(Value::as_f64);
            let h = args.get("h").and_then(Value::as_f64);
            let collapsed = args.get("collapsed").and_then(Value::as_bool);
            let color = opt_str(&args, "color").map(str::to_owned);
            let canvas_id = opt_str(&args, "canvasId")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| host.canvas_id.clone());
            let has_layout = x.is_some()
                || y.is_some()
                || w.is_some()
                || h.is_some()
                || collapsed.is_some()
                || color.is_some();
            let bid = host.bid;

            let block = host
                .app
                .db
                .write(
                    move |tx| {
                        let b = blocks::update_block(
                            tx,
                            id,
                            UpdateBlockParams {
                                title,
                                props,
                                markdown,
                                children: None,
                                file_bytes,
                                blob_hash,
                                mime_type,
                                vfs_path,
                            },
                        )?;
                        if has_layout && !canvas_id.is_empty() {
                            let existing = blocks::get_block_placement(tx.conn, &canvas_id, id)?;
                            let px = x
                                .or_else(|| existing.as_ref().map(|p| p.x))
                                .unwrap_or(160.0);
                            let py = y
                                .or_else(|| existing.as_ref().map(|p| p.y))
                                .unwrap_or(120.0);
                            blocks::upsert_placement(
                                tx,
                                &canvas_id,
                                "block",
                                id.as_str(),
                                px,
                                py,
                                w,
                                h,
                                collapsed,
                                color.as_deref(),
                            )?;
                        }
                        let live_hash = blocks::compute_live_block_hash(tx.conn, b.id)?
                            .unwrap_or_else(|| b.content_hash.clone());
                        let open = blocks::list_comments(tx.conn, b.id, Some("open"))?;
                        let chash = blocks::comments_fingerprint(&open);
                        record_observation(tx, bid, "block", b.id.as_str(), &live_hash, &chash)?;
                        Ok(b)
                    },
                    |s, b| {
                        s.publish_global(
                            "block.updated",
                            json!({ "block_id": b.id, "content_hash": &b.content_hash }),
                        );
                        Ok(b)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&block).unwrap_or(Value::Null),
            ))
        }
        "blocks.move" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let new_parent = match args.get("parentId") {
                None => None,
                Some(Value::Null) => Some(None),
                Some(v) => {
                    let s = v.as_str().ok_or_else(|| {
                        HostError::coded("EINVAL", "parentId must be a blk_ id or null")
                    })?;
                    let pid = s
                        .parse::<BlockId>()
                        .map_err(|_| HostError::coded("EINVAL", "invalid parentId"))?;
                    Some(Some(pid))
                }
            };
            let after_id = opt_block_id(&args, "afterId")?;
            let before_id = opt_block_id(&args, "beforeId")?;
            let block = host
                .app
                .db
                .write(
                    move |tx| blocks::move_block(tx, id, new_parent, after_id, before_id),
                    |s, b| {
                        s.publish_global("block.updated", json!({ "block_id": b.id }));
                        Ok(b)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&block).unwrap_or(Value::Null),
            ))
        }
        "blocks.remove" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let deleted = host
                .app
                .db
                .write(
                    move |tx| blocks::delete_block(tx, id),
                    move |s, deleted| {
                        if deleted {
                            s.publish_global("block.deleted", json!({ "block_id": id }));
                        }
                        Ok(deleted)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(json!({ "deleted": deleted })))
        }
        "blocks.fork" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let title = opt_str(&args, "title").map(str::to_owned);
            let parent_id = opt_block_id(&args, "parentId")?;
            let copy_comments = opt_bool(&args, "copyComments", true);
            let bid = host.bid;
            let forked = host
                .app
                .db
                .write(
                    move |tx| {
                        let b = blocks::fork_block(
                            tx,
                            id,
                            title,
                            parent_id,
                            Some(bid),
                            copy_comments,
                        )?;
                        observe_block_now(tx, bid, b.id);
                        Ok(b)
                    },
                    |s, b| {
                        s.publish_global(
                            "block.created",
                            json!({ "block_id": b.id, "kind": &b.kind }),
                        );
                        Ok(b)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&forked).unwrap_or(Value::Null),
            ))
        }
        "blocks.appendMarkdown" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let markdown = req_str(&args, "markdown")?.to_owned();
            let after_id = opt_block_id(&args, "afterId")?;
            let bid = host.bid;
            let created = host
                .app
                .db
                .write(
                    move |tx| {
                        let list = blocks::append_markdown_to_doc(tx, id, &markdown, after_id)?;
                        observe_block_now(tx, bid, id);
                        Ok(list)
                    },
                    move |s, list| {
                        s.publish_global("block.updated", json!({ "block_id": id }));
                        Ok(list)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&created).unwrap_or(Value::Null),
            ))
        }
        "blocks.place" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let canvas_id = opt_str(&args, "canvasId")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| host.canvas_id.clone());
            if canvas_id.is_empty() {
                return Err(HostError::coded(
                    "EINVAL",
                    "canvasId is required when branch has no default canvas",
                ));
            }
            let x = args
                .get("x")
                .and_then(Value::as_f64)
                .ok_or_else(|| HostError::coded("EINVAL", "missing numeric 'x'"))?;
            let y = args
                .get("y")
                .and_then(Value::as_f64)
                .ok_or_else(|| HostError::coded("EINVAL", "missing numeric 'y'"))?;
            let w = args.get("w").and_then(Value::as_f64);
            let h = args.get("h").and_then(Value::as_f64);
            let collapsed = args.get("collapsed").and_then(Value::as_bool);
            let color = opt_str(&args, "color").map(str::to_owned);
            let cid_evt = canvas_id.clone();
            let p = host
                .app
                .db
                .write(
                    move |tx| {
                        blocks::upsert_placement(
                            tx,
                            &canvas_id,
                            "block",
                            id.as_str(),
                            x,
                            y,
                            w,
                            h,
                            collapsed,
                            color.as_deref(),
                        )?;
                        blocks::get_block_placement(tx.conn, &canvas_id, id)
                    },
                    move |s, p| {
                        s.publish_global(
                            "canvas.placements_updated",
                            json!({ "canvas_id": &cid_evt, "target_id": id }),
                        );
                        Ok(p)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(serde_json::to_value(&p).unwrap_or(Value::Null)))
        }
        "blocks.link" => {
            let from_id = req_str(&args, "fromId")?.to_owned();
            let to_id = req_str(&args, "toId")?.to_owned();
            let label = opt_str(&args, "label").unwrap_or("").to_owned();
            let canvas_id = opt_str(&args, "canvasId")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| host.canvas_id.clone());
            if canvas_id.is_empty() {
                return Err(HostError::coded("EINVAL", "canvasId is required"));
            }
            let cid_evt = canvas_id.clone();
            host.app
                .db
                .write(
                    move |tx| blocks::put_canvas_link(tx, &canvas_id, &from_id, &to_id, &label),
                    move |s, ()| {
                        s.publish_global(
                            "canvas.links_updated",
                            json!({ "canvas_id": &cid_evt }),
                        );
                        Ok(())
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(json!({ "ok": true })))
        }
        "blocks.unlink" => {
            let from_id = req_str(&args, "fromId")?.to_owned();
            let to_id = req_str(&args, "toId")?.to_owned();
            let canvas_id = opt_str(&args, "canvasId")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| host.canvas_id.clone());
            if canvas_id.is_empty() {
                return Err(HostError::coded("EINVAL", "canvasId is required"));
            }
            let cid_evt = canvas_id.clone();
            let deleted = host
                .app
                .db
                .write(
                    move |tx| blocks::delete_canvas_link(tx, &canvas_id, &from_id, &to_id),
                    move |s, deleted| {
                        if deleted {
                            s.publish_global(
                                "canvas.links_updated",
                                json!({ "canvas_id": &cid_evt }),
                            );
                        }
                        Ok(deleted)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(json!({ "deleted": deleted })))
        }
        "blocks.comments" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let status = opt_str(&args, "status").map(str::to_owned);
            let list = host
                .app
                .db
                .call(move |s| blocks::list_comments(&s.conn, id, status.as_deref()))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&list).unwrap_or(Value::Null),
            ))
        }
        "blocks.addComment" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let body = req_str(&args, "body")?.to_owned();
            let anchor = args.get("anchor").cloned().unwrap_or_else(|| json!({}));
            let author = opt_str(&args, "author").unwrap_or("agent").to_owned();
            let bid = host.bid;
            let c = host
                .app
                .db
                .write(
                    move |tx| {
                        let c = blocks::add_comment(tx, id, &author, anchor, &body)?;
                        observe_block_now(tx, bid, id);
                        Ok(c)
                    },
                    |s, c| {
                        s.publish_global(
                            "block.updated",
                            json!({ "block_id": c.block_id, "comment_id": c.id }),
                        );
                        Ok(c)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&c).unwrap_or(Value::Null),
            ))
        }
        "blocks.resolveComment" => {
            let cid: BlockCommentId = req_str(&args, "commentId")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid bcm_ comment id"))?;
            let reply = opt_str(&args, "reply").map(str::to_owned);
            let bid = host.bid;
            let c = host
                .app
                .db
                .write(
                    move |tx| {
                        let head = crate::store::branch(tx.conn, bid)?.head_commit_id;
                        let c = blocks::patch_comment(
                            tx,
                            cid,
                            None,
                            Some("resolved".into()),
                            reply,
                            head,
                        )?;
                        observe_block_now(tx, bid, c.block_id);
                        Ok(c)
                    },
                    |s, c| {
                        s.publish_global(
                            "block.updated",
                            json!({ "block_id": c.block_id, "comment_id": c.id }),
                        );
                        Ok(c)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&c).unwrap_or(Value::Null),
            ))
        }
        "blocks.refresh" | "blocks.action" => {
            let id: BlockId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid blk_ block id"))?;
            let block = host
                .app
                .db
                .call(move |s| blocks::get_block(&s.conn, id))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            let Some((ext_id, sub_kind)) = blocks::parse_plugin_kind(&block.kind) else {
                return Err(HostError::coded(
                    "EINVAL",
                    "refresh/action only supported on plugin block kinds",
                ));
            };
            let export_name = if op == "blocks.refresh" {
                "refresh_node"
            } else {
                "handle_action"
            };
            let action = if op == "blocks.action" {
                Some(req_str(&args, "action")?)
            } else {
                None
            };
            let action_args = args.get("args").cloned().unwrap_or(Value::Null);
            let res = host
                .app
                .extensions
                .run_block_handler(
                    &host.app,
                    ext_id,
                    export_name,
                    sub_kind,
                    &block,
                    action,
                    action_args,
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            let patch_src = if op == "blocks.refresh" {
                Some(&res)
            } else {
                res.get("patch")
            };
            if let Some(patch) = patch_src.and_then(Value::as_object) {
                let title_upd = patch
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let props_upd = patch
                    .get("props")
                    .or_else(|| patch.get("data"))
                    .filter(|v| v.is_object())
                    .cloned();
                if title_upd.is_some() || props_upd.is_some() {
                    let bid = host.bid;
                    let updated = host
                        .app
                        .db
                        .write(
                            move |tx| {
                                let b = blocks::update_block(
                                    tx,
                                    id,
                                    UpdateBlockParams {
                                        title: title_upd,
                                        props: props_upd,
                                        ..Default::default()
                                    },
                                )?;
                                observe_block_now(tx, bid, b.id);
                                Ok(b)
                            },
                            |s, b| {
                                s.publish_global(
                                    "block.updated",
                                    json!({ "block_id": b.id, "content_hash": &b.content_hash }),
                                );
                                Ok(b)
                            },
                        )
                        .await
                        .map_err(|e| HostError::from(e.to_string()))?;
                    if op == "blocks.refresh" {
                        return Ok(Reply::value(
                            serde_json::to_value(&updated).unwrap_or(Value::Null),
                        ));
                    }
                }
            }
            Ok(Reply::value(res))
        }
        _ => Err(HostError::coded(
            "EINVAL",
            format!("unknown vfs/blocks op: {op}"),
        )),
    }
}
