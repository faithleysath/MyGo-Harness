use super::api::canonical_manifest;
use super::files;
use super::registry::{ExtensionSummary, check_package_scope, load_extension, upsert_extension};
use crate::{App, Error, Json, Result, blobs, id::EntryId, principal::MediaPrincipal, vfs};
use axum::{extract::State, http::StatusCode};
use rusqlite::{Connection, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum PublishFromVfsReq {
    ById { entry_id: EntryId, scope: String },
    ByPath { path: String, scope: String },
}

pub(super) async fn http_publish_from_vfs(
    State(app): State<App>,
    principal: MediaPrincipal,
    Json(req): Json<PublishFromVfsReq>,
) -> Result<(StatusCode, Json<ExtensionSummary>)> {
    let scope = match &req {
        PublishFromVfsReq::ById { scope, .. } | PublishFromVfsReq::ByPath { scope, .. } => scope,
    };
    install_package(
        app,
        scope.clone(),
        ExtensionSettings::default(),
        move |conn| freeze_vfs_package(conn, &principal.0, req),
    )
    .await
}

// A projected conflict alias can be a perfectly legal literal filename elsewhere. Look up
// the original name under its actual parent and require exactly one live owner.
fn physical_child(conn: &Connection, parent: Option<EntryId>, name: &str) -> Result<EntryId> {
    let mut stmt = conn.prepare_cached(
        "SELECT id FROM entries WHERE parent_id IS ?1 AND name=?2 AND deleted=0 LIMIT 2",
    )?;
    let mut rows = stmt.query(params![parent, name])?;
    let id = rows
        .next()?
        .ok_or_else(|| Error::conflict("package source uses a projected VFS name"))?
        .get(0)?;
    if rows.next()?.is_some() {
        return Err(Error::conflict("package source has colliding VFS names"));
    }
    Ok(id)
}

fn freeze_vfs_package(
    conn: &Connection,
    principal: &str,
    req: PublishFromVfsReq,
) -> Result<files::Package> {
    blobs::require_workspace_read(conn, principal)?;
    let root = match req {
        PublishFromVfsReq::ById { entry_id, .. } => vfs::stat_by_id(conn, entry_id)?,
        PublishFromVfsReq::ByPath { path, .. } => vfs::stat(conn, &path)?,
    }
    .ok_or_else(|| Error::not_found("VFS package directory not found"))?;
    if root.path.split('/').nth(1) == Some("_recovered") {
        return Err(Error::conflict(
            "move the package source out of VFS recovery before publishing",
        ));
    }
    let root_id = root
        .entry_id
        .filter(|_| root.entry_type == "dir")
        .ok_or_else(|| Error::bad("package source must be a physical VFS directory"))?;
    let mut parent = None;
    for name in root.path.split('/').filter(|s| !s.is_empty()) {
        parent = Some(physical_child(conn, parent, name)?);
    }
    if parent != Some(root_id) {
        return Err(Error::conflict("VFS source directory identity mismatch"));
    }

    let prefix = format!("{}/", root.path);
    let entries = vfs::list(conn, &root.path, true)?;
    let mut dirs = HashMap::from([(root.path.as_str(), root_id)]);
    let mut manifest = None;
    let mut files = BTreeMap::new();
    for e in &entries {
        let rel = e
            .path
            .strip_prefix(&prefix)
            .ok_or_else(|| Error::conflict("VFS entry outside the package directory"))?;
        let parent = dirs
            .get(e.parent_dir.as_str())
            .copied()
            .ok_or_else(|| Error::conflict("VFS entry outside the package directory"))?;
        let id = physical_child(conn, Some(parent), &e.name)?;
        if e.parent_id != Some(parent) || e.entry_id != Some(id) {
            return Err(Error::conflict(
                "VFS package entry has a different physical parent or name",
            ));
        }
        if e.entry_type == "dir" {
            dirs.insert(e.path.as_str(), id);
            continue;
        }
        if e.entry_type != "file" {
            return Err(Error::bad(
                "a VFS package may contain only files and directories",
            ));
        }
        let rev = e
            .revision_id
            .filter(|_| e.heads.len() == 1)
            .ok_or_else(|| {
                Error::conflict("each package file must have exactly one revision head")
            })?;
        if !e.local_present {
            return Err(Error::conflict("package file bytes unavailable locally"));
        }
        let source = blobs::resolve_source(conn, &blobs::BlobSource::revision(rev), principal)?;
        if rel == "manifest.json" {
            manifest = Some(
                blobs::read_exact_bounded(conn, &source.hash, files::MAX_MANIFEST_BYTES)?
                    .ok_or_else(|| Error::conflict("package manifest bytes unavailable locally"))?,
            );
        } else {
            if files.len() == files::MAX_FILES {
                return Err(Error::bad("extension package exceeds its file limit"));
            }
            files.insert(
                rel.to_owned(),
                files::PackageFile::Local(files::FileMeta {
                    hash: source.hash,
                    len: source.byte_len as usize,
                }),
            );
        }
    }
    let bytes =
        manifest.ok_or_else(|| Error::bad("package directory requires a manifest.json file"))?;
    let value = serde_json::from_slice(&bytes)
        .map_err(|_| Error::bad("invalid extension manifest JSON"))?;
    files::Package::new(canonical_manifest(&value)?, files)
}

pub(super) async fn install_package(
    app: App,
    scope: String,
    settings: ExtensionSettings,
    package: impl FnOnce(&Connection) -> Result<files::Package> + Send + 'static,
) -> Result<(StatusCode, Json<ExtensionSummary>)> {
    let ceiling = app.cluster.local.ceiling.clone();
    let summary = app
        .db
        .write(
            move |tx| {
                let mut ctx = (*crate::delegation::current()?).clone();
                ctx.refresh(tx, &ceiling)?;
                if !ctx.data_scopes.catalog_write {
                    return Err(Error::forbidden("extension install requires catalog_write"));
                }
                if settings.config.is_some() && !ctx.data_scopes.secrets_write {
                    return Err(Error::forbidden("extension config requires secrets_write"));
                }
                crate::delegation::sync_with(Some(Arc::new(ctx)), || {
                    if !matches!(scope.as_str(), "local" | "cluster") {
                        return Err(Error::bad("scope must be 'local' or 'cluster'"));
                    }
                    check_package_scope(&scope)?;
                    let package = package(tx)?;
                    let ext_id = &package.manifest.id;
                    let config = settings.config.map(|v| v.to_string());
                    if let Some(previous) = load_extension(tx, ext_id, &ceiling)? {
                        if previous.scope != scope {
                            return Err(Error::conflict(
                                "extension scope cannot change on reinstall",
                            ));
                        }
                        if previous.actual_hash != package.hash {
                            tx.execute("DELETE FROM local_ext_trust WHERE ext_id=?1", [ext_id])?;
                        }
                    }
                    upsert_extension(
                        tx,
                        &package,
                        &scope,
                        Some(false),
                        Some(settings.auto_attach.unwrap_or(package.manifest.auto_attach)),
                        settings.pin_node_id.as_deref(),
                        config.as_deref(),
                    )?;
                    let mut loaded = load_extension(tx, ext_id, &ceiling)?
                        .ok_or_else(|| Error::internal("installed extension missing"))?;
                    if settings.enabled == Some(true) && loaded.is_trusted() {
                        tx.execute("UPDATE extensions SET enabled=1 WHERE id=?1", [ext_id])?;
                        tx.stage_catalog();
                        loaded.enabled = true;
                    }
                    Ok(ExtensionSummary::from(&loaded))
                })
            },
            |s, summary| {
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;
    app.extensions.runner.reset_ext(&summary.id);
    app.extensions.services.stop_ext(&summary.id);
    Ok((StatusCode::CREATED, Json(summary)))
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ExtensionSettings {
    #[serde(default)]
    pub(super) enabled: Option<bool>,
    #[serde(default)]
    pub(super) auto_attach: Option<bool>,
    #[serde(default)]
    pub(super) pin_node_id: Option<String>,
    #[serde(default)]
    pub(super) config: Option<Value>,
}
