use std::collections::BTreeMap;

use rusqlite::params;
use serde_json::{Value, json};

use super::{Host, HostError, Reply};
use crate::{
    id::{ArtifactSnapshotId, CanvasNodeId, NodeCommentId},
    nodes::{self, CreateNodeParams, UpdateNodeParams},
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
            let (info, bytes) = host
                .app
                .db
                .call(move |s| vfs::read_file(&s.conn, &path))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;

            // Track read skill files on this branch so dynamic edits emit a compact delta notice!
            if info.path.starts_with("/skills/") {
                let p_obs = info.path.clone();
                let rev = info.rev;
                let _ = host
                    .app
                    .db
                    .write(
                        move |tx| {
                            tx.prepare_cached(
                                "INSERT INTO branch_observations(branch_id, scope, target_key, seen_rev, seen_hash, meta_json)
                                 VALUES(?1, 'skill_file', ?2, ?3, '', '{}')
                                 ON CONFLICT(branch_id, scope, target_key) DO UPDATE SET seen_rev=excluded.seen_rev",
                            )?
                            .execute(params![bid, &p_obs, rev])?;
                            Ok(())
                        },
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
            let art_id = vfs::artifact_node_id_for_path(&norm);
            let info = host
                .app
                .db
                .write(
                    move |tx| vfs::write_file(tx, &norm, &bytes, mime.as_deref()),
                    move |s, info| {
                        s.publish_global(
                            "vfs.updated",
                            json!({ "path": &info.path, "rev": info.rev, "op": "write" }),
                        );
                        if let Some(nid) = art_id {
                            s.publish_global(
                                "node.updated",
                                json!({ "node_id": nid, "path": &info.path }),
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
            let art_id = vfs::artifact_node_id_for_path(&norm);
            let norm_evt = norm.clone();
            let removed = host
                .app
                .db
                .write(
                    move |tx| vfs::remove(tx, &norm, recursive),
                    move |s, removed| {
                        if removed > 0 {
                            s.publish_global(
                                "vfs.updated",
                                json!({ "path": &norm_evt, "op": "delete", "removed": removed }),
                            );
                            if let Some(nid) = art_id {
                                s.publish_global("node.updated", json!({ "node_id": nid }));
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
            let to_evt = vfs::normalize_path(&to).map_err(|e| HostError::from(e.to_string()))?;
            let count = host
                .app
                .db
                .write(
                    move |tx| {
                        if is_move {
                            vfs::move_tree(tx, &from, &to)
                        } else {
                            vfs::copy_tree(tx, &from, &to)
                        }
                    },
                    move |s, count| {
                        s.publish_global(
                            "vfs.updated",
                            json!({ "path": &to_evt, "op": if is_move { "move" } else { "copy" }, "count": count }),
                        );
                        Ok(count)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(json!({ "count": count })))
        }

        // =====================================================================
        // Global Skills (`skills.*`)
        // =====================================================================
        "skills.list" => {
            let list = host
                .app
                .db
                .call(|s| vfs::list_skills(&s.conn))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&list).unwrap_or(Value::Null),
            ))
        }
        "skills.read" => {
            let name = req_str(&args, "name")?.to_owned();
            let file = opt_str(&args, "file")
                .unwrap_or("SKILL.md")
                .trim_start_matches('/')
                .to_owned();
            vfs::validate_skill_name(&name).map_err(|e| HostError::from(e.to_string()))?;
            let full = vfs::normalize_path(&format!("/skills/{name}/{file}"))
                .map_err(|e| HostError::from(e.to_string()))?;
            let bid = host.bid;
            let (info, bytes) = host
                .app
                .db
                .call(move |s| vfs::read_file(&s.conn, &full))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            let p_obs = info.path.clone();
            let rev = info.rev;
            let _ = host
                .app
                .db
                .write(
                    move |tx| {
                        tx.prepare_cached(
                            "INSERT INTO branch_observations(branch_id, scope, target_key, seen_rev, seen_hash, meta_json)
                             VALUES(?1, 'skill_file', ?2, ?3, '', '{}')
                             ON CONFLICT(branch_id, scope, target_key) DO UPDATE SET seen_rev=excluded.seen_rev",
                        )?
                        .execute(params![bid, &p_obs, rev])?;
                        Ok(())
                    },
                    |_, ()| Ok(()),
                )
                .await;
            let text = String::from_utf8_lossy(&bytes).into_owned();
            Ok(Reply::value(json!({
                "path": info.path,
                "rev": info.rev,
                "content": text,
            })))
        }

        // =====================================================================
        // Live Canvas Nodes & Collaborative Comments (`nodes.*`)
        // =====================================================================
        "nodes.kinds" => {
            let kinds = host
                .app
                .db
                .call(|s| nodes::list_node_kinds(&s.conn))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&kinds).unwrap_or(Value::Null),
            ))
        }
        "nodes.list" => {
            let kind = opt_str(&args, "kind").map(str::to_owned);
            let q = opt_str(&args, "query").map(str::to_owned);
            let list = host
                .app
                .db
                .call(move |s| nodes::list_nodes(&s.conn, kind.as_deref(), q.as_deref()))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&list).unwrap_or(Value::Null),
            ))
        }
        "nodes.get" => {
            let nid: CanvasNodeId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid canvas node id"))?;
            let bid = host.bid;
            let (node, comments, snapshots, files, chash) = host
                .app
                .db
                .call(move |s| {
                    let node = nodes::get_node(&s.conn, nid)?;
                    let comments = nodes::list_comments(&s.conn, nid, None)?;
                    let open: Vec<_> = comments
                        .iter()
                        .filter(|c| c.status == "open")
                        .cloned()
                        .collect();
                    let chash = nodes::comments_fingerprint(&open);
                    let snapshots = nodes::list_artifact_snapshots(&s.conn, nid)?;
                    let files = if node.kind == "artifact" {
                        let dir = node
                            .data
                            .get("vfs_dir")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                            .unwrap_or_else(|| format!("/artifacts/{nid}"));
                        vfs::list(&s.conn, &dir, true).unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    Ok((node, comments, snapshots, files, chash))
                })
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            let nrev = node.rev;
            let _ = host
                .app
                .db
                .write(
                    move |tx| {
                        tx.prepare_cached(
                            "INSERT INTO branch_observations(branch_id, scope, target_key, seen_rev, seen_hash, meta_json)
                             VALUES(?1, 'canvas_node', ?2, ?3, ?4, '{}')
                             ON CONFLICT(branch_id, scope, target_key) DO UPDATE SET
                                seen_rev=excluded.seen_rev, seen_hash=excluded.seen_hash",
                        )?
                        .execute(params![bid, nid.as_str(), nrev, &chash])?;
                        Ok(())
                    },
                    |_, ()| Ok(()),
                )
                .await;
            Ok(Reply::value(json!({
                "node": node,
                "comments": comments,
                "snapshots": snapshots,
                "files": files,
            })))
        }
        "nodes.create" => {
            let kind = req_str(&args, "kind")?.to_owned();
            let title = opt_str(&args, "title").unwrap_or("").to_owned();
            let data = args.get("data").cloned().unwrap_or_else(|| json!({}));
            let x = args.get("x").and_then(Value::as_f64);
            let y = args.get("y").and_then(Value::as_f64);
            let w = args.get("w").and_then(Value::as_f64);
            let h = args.get("h").and_then(Value::as_f64);
            let color = opt_str(&args, "color").map(str::to_owned);
            let mut files = BTreeMap::new();
            if let Some(fobj) = args.get("files").and_then(Value::as_object) {
                for (k, v) in fobj {
                    if let Some(s) = v.as_str() {
                        files.insert(k.clone(), s.to_owned());
                    }
                }
            }
            let bid = host.bid;
            let node = host
                .app
                .db
                .write(
                    move |tx| {
                        let node = nodes::create_node(
                            tx,
                            CreateNodeParams {
                                kind,
                                title,
                                data,
                                x,
                                y,
                                w,
                                h,
                                color,
                                files,
                                branch_id: Some(bid),
                            },
                        )?;
                        let chash = nodes::comments_fingerprint(&[]);
                        tx.prepare_cached(
                            "INSERT INTO branch_observations(branch_id, scope, target_key, seen_rev, seen_hash, meta_json)
                             VALUES(?1, 'canvas_node', ?2, ?3, ?4, '{}')
                             ON CONFLICT(branch_id, scope, target_key) DO UPDATE SET
                                seen_rev=excluded.seen_rev, seen_hash=excluded.seen_hash",
                        )?
                        .execute(params![bid, node.id.as_str(), node.rev, &chash])?;
                        Ok(node)
                    },
                    |s, node| {
                        s.publish_global(
                            "node.created",
                            json!({ "node_id": node.id, "kind": &node.kind }),
                        );
                        Ok(node)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&node).unwrap_or(Value::Null),
            ))
        }
        "nodes.update" => {
            let nid: CanvasNodeId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid canvas node id"))?;
            let title = opt_str(&args, "title").map(str::to_owned);
            let data = args.get("data").cloned();
            let x = args.get("x").and_then(Value::as_f64);
            let y = args.get("y").and_then(Value::as_f64);
            let w = args.get("w").and_then(Value::as_f64);
            let h = args.get("h").and_then(Value::as_f64);
            let collapsed = args.get("collapsed").and_then(Value::as_bool);
            let color = opt_str(&args, "color").map(str::to_owned);
            let node = host
                .app
                .db
                .write(
                    move |tx| {
                        nodes::update_node(
                            tx,
                            nid,
                            UpdateNodeParams {
                                title,
                                data,
                                x,
                                y,
                                w,
                                h,
                                collapsed,
                                color,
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
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&node).unwrap_or(Value::Null),
            ))
        }
        "nodes.remove" => {
            let nid: CanvasNodeId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid canvas node id"))?;
            let deleted = host
                .app
                .db
                .write(
                    move |tx| nodes::delete_node(tx, nid),
                    move |s, deleted| {
                        if deleted {
                            s.publish_global("node.deleted", json!({ "node_id": nid }));
                        }
                        Ok(deleted)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(json!({ "deleted": deleted })))
        }
        "nodes.snapshot" => {
            let nid: CanvasNodeId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid canvas node id"))?;
            let label = opt_str(&args, "label")
                .unwrap_or("Agent revision")
                .to_owned();
            let bid = host.bid;
            let snap = host
                .app
                .db
                .write(
                    move |tx| {
                        let head = crate::store::branch(tx, bid)?.head_commit_id;
                        nodes::create_artifact_snapshot(tx, nid, head, Some(bid), &label)
                    },
                    |s, snap| {
                        s.publish_global(
                            "node.updated",
                            json!({ "node_id": snap.node_id, "snapshot_version": snap.version }),
                        );
                        Ok(snap)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&snap).unwrap_or(Value::Null),
            ))
        }
        "nodes.restoreSnapshot" => {
            let nid: CanvasNodeId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid canvas node id"))?;
            let snap_id: ArtifactSnapshotId = req_str(&args, "snapshotId")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid snapshot id"))?;
            let snap = host
                .app
                .db
                .write(
                    move |tx| nodes::restore_artifact_snapshot(tx, nid, snap_id),
                    |s, snap| {
                        s.publish_global(
                            "node.updated",
                            json!({ "node_id": snap.node_id, "restored_version": snap.version }),
                        );
                        Ok(snap)
                    },
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&snap).unwrap_or(Value::Null),
            ))
        }
        "nodes.fork" => {
            let nid: CanvasNodeId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid canvas node id"))?;
            let title = opt_str(&args, "title").map(str::to_owned);
            let copy_comments = opt_bool(&args, "copyComments", true);
            let bid = host.bid;
            let forked = host
                .app
                .db
                .write(
                    move |tx| {
                        nodes::fork_artifact_node(
                            tx,
                            nid,
                            title,
                            Some(bid),
                            copy_comments,
                            None,
                            None,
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
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&forked).unwrap_or(Value::Null),
            ))
        }
        "nodes.comments" => {
            let nid: CanvasNodeId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid canvas node id"))?;
            let status = opt_str(&args, "status").map(str::to_owned);
            let list = host
                .app
                .db
                .call(move |s| nodes::list_comments(&s.conn, nid, status.as_deref()))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            Ok(Reply::value(
                serde_json::to_value(&list).unwrap_or(Value::Null),
            ))
        }
        "nodes.addComment" => {
            let nid: CanvasNodeId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid canvas node id"))?;
            let body = req_str(&args, "body")?.to_owned();
            let anchor = args.get("anchor").cloned().unwrap_or_else(|| json!({}));
            let author = opt_str(&args, "author").unwrap_or("agent").to_owned();
            let c = host
                .app
                .db
                .write(
                    move |tx| nodes::add_comment(tx, nid, &author, anchor, &body),
                    |s, c| {
                        s.publish_global(
                            "node.updated",
                            json!({ "node_id": c.node_id, "comment_id": c.id }),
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
        "nodes.resolveComment" => {
            let cid: NodeCommentId = req_str(&args, "commentId")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid comment id"))?;
            let reply = opt_str(&args, "reply").map(str::to_owned);
            let bid = host.bid;
            let c = host
                .app
                .db
                .write(
                    move |tx| {
                        let head = crate::store::branch(tx, bid)?.head_commit_id;
                        nodes::patch_comment(tx, cid, None, Some("resolved".into()), reply, head)
                    },
                    |s, c| {
                        s.publish_global(
                            "node.updated",
                            json!({ "node_id": c.node_id, "comment_id": c.id }),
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
        "nodes.refresh" | "nodes.action" => {
            let nid: CanvasNodeId = req_str(&args, "id")?
                .parse()
                .map_err(|_| HostError::coded("EINVAL", "invalid canvas node id"))?;
            let node = host
                .app
                .db
                .call(move |s| nodes::get_node(&s.conn, nid))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            let Some((ext_id, sub_kind)) = nodes::parse_plugin_kind(&node.kind) else {
                return Err(HostError::coded(
                    "EINVAL",
                    "refresh/action only supported on plugin node kinds",
                ));
            };
            let export_name = if op == "nodes.refresh" {
                "refresh_node"
            } else {
                "handle_action"
            };
            let action = if op == "nodes.action" {
                Some(req_str(&args, "action")?)
            } else {
                None
            };
            let action_args = args.get("args").cloned().unwrap_or(Value::Null);
            let res = host
                .app
                .extensions
                .run_node_handler(
                    &host.app,
                    ext_id,
                    export_name,
                    sub_kind,
                    &node,
                    action,
                    action_args,
                )
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            let patch_src = if op == "nodes.refresh" {
                Some(&res)
            } else {
                res.get("patch")
            };
            if let Some(patch) = patch_src.and_then(Value::as_object) {
                let title_upd = patch
                    .get("title")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let data_upd = patch.get("data").filter(|v| v.is_object()).cloned();
                if title_upd.is_some() || data_upd.is_some() {
                    let updated = host
                        .app
                        .db
                        .write(
                            move |tx| {
                                nodes::update_node(
                                    tx,
                                    nid,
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
                                s.publish_global(
                                    "node.updated",
                                    json!({ "node_id": n.id, "rev": n.rev }),
                                );
                                Ok(n)
                            },
                        )
                        .await
                        .map_err(|e| HostError::from(e.to_string()))?;
                    if op == "nodes.refresh" {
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
            format!("unknown vfs/nodes op: {op}"),
        )),
    }
}
