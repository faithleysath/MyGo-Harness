use super::publish::{ExtensionSettings, http_publish_from_vfs, install_package};
use super::registry::{
    ExtensionSummary, LoadedExtension, check_package_scope, encode_file_value, load_extension,
    upsert_extension, validate_ext_id,
};
use super::service::StartServiceSpec;
use super::{
    builtin, files, fullstack, load_ext_for_reader, load_ext_or_404, load_trusted_ext, registry,
};
use crate::{App, Error, Json, Query, Result, cluster::gov::GovAction, principal::MediaPrincipal};
use axum::{
    Router,
    extract::{Path as AxumPath, State},
    http::StatusCode,
    routing::{get, post},
};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use zeroize::Zeroizing;

// ─── HTTP Routes ───────────────────────────────────────────────────────────────

pub fn routes() -> Router<App> {
    // The action name is also a valid extension ID for GET, PATCH and DELETE.
    let publish_id = || AxumPath("publish-from-vfs".to_owned());
    Router::new()
        .route("/extensions", get(http_list).post(http_install))
        .route(
            "/extensions/publish-from-vfs",
            post(http_publish_from_vfs)
                .get(move |app, reader| http_get(app, reader, publish_id()))
                .patch(move |app, body| http_patch(app, publish_id(), body))
                .delete(move |app, query| http_delete(app, publish_id(), query)),
        )
        .route(
            "/extensions/{id}",
            get(http_get).patch(http_patch).delete(http_delete),
        )
        .route(
            "/extensions/{id}/files",
            get(http_get_files).put(http_put_files),
        )
        .route("/extensions/{id}/enable", post(http_enable))
        .route("/extensions/{id}/disable", post(http_disable))
        .route("/extensions/{id}/pin", post(http_pin))
        .route("/extensions/{id}/reset", post(http_reset_builtin))
        .route("/extensions/{id}/events", post(http_dispatch_event))
        .route("/extensions/{id}/services", get(http_list_services))
        .route(
            "/extensions/{id}/services/{name}/start",
            post(http_start_service),
        )
        .route(
            "/extensions/{id}/services/{name}/stop",
            post(http_stop_service),
        )
        .merge(fullstack::routes())
}

async fn http_list(
    State(app): State<App>,
    principal: MediaPrincipal,
) -> Result<Json<Vec<ExtensionSummary>>> {
    let ceiling = app.cluster.local.ceiling.clone();
    let list = app
        .db
        .call(move |s| {
            crate::blobs::require_catalog_read(&s.conn, &principal.0)?;
            let exts =
                registry::list_packages(&s.conn, &ceiling, principal.0.starts_with("peer:"))?;
            Ok(exts.iter().map(ExtensionSummary::from).collect())
        })
        .await?;
    Ok(Json(list))
}

async fn http_get(
    State(app): State<App>,
    principal: MediaPrincipal,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let ext = load_ext_for_reader(&app, &id, &principal.0).await?;
    let files_json = encoded_files(&app, &ext, &principal.0).await?;
    let summary = ExtensionSummary::from(&ext);
    let mut val = serde_json::to_value(summary)
        .map_err(|e| Error::internal(format!("serialize extension summary failed: {e}")))?;
    val["manifest"] = serde_json::to_value(&ext.manifest).unwrap_or(Value::Null);
    val["file_contents"] = Value::Object(files_json);
    Ok(Json(val))
}

async fn encoded_files(
    app: &App,
    ext: &LoadedExtension,
    principal: &str,
) -> Result<serde_json::Map<String, Value>> {
    let files = ext.read_files(app, principal).await?;
    tokio::task::spawn_blocking(move || {
        files
            .into_iter()
            .map(|(path, bytes)| (path, encode_file_value(&bytes)))
            .collect()
    })
    .await
    .map_err(|e| Error::internal(format!("extension file encoding failed: {e}")))
}

async fn http_get_files(
    State(app): State<App>,
    principal: MediaPrincipal,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let ext = load_ext_for_reader(&app, &id, &principal.0).await?;
    let files_json = encoded_files(&app, &ext, &principal.0).await?;
    Ok(Json(json!({
        "ext_id": ext.id,
        "scope": ext.scope,
        "content_hash": ext.content_hash,
        "enabled": ext.enabled && ext.is_trusted(),
        "auto_attach": ext.auto_attach,
        "is_builtin": ext.is_builtin,
        "has_builtin": builtin::find_builtin(&ext.id).is_some(),
        "manifest": ext.manifest,
        "manifest_json": ext.manifest_json,
        "files": Value::Object(files_json),
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PutFilesReq {
    #[serde(default)]
    manifest: Option<Value>,
    files: BTreeMap<String, Value>,
}

async fn http_put_files(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<PutFilesReq>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    let existing = load_ext_or_404(&app, &id).await?;
    let manifest_json = match req.manifest {
        Some(value) => serde_json::to_string_pretty(&value)
            .map_err(|e| Error::bad(format!("invalid manifest: {e}")))?,
        None => existing.manifest_json.clone(),
    };
    let package = files::Package::from_request(manifest_json, req.files).await?;
    if package.manifest.id != id {
        return Err(Error::bad("manifest.id must match route extension id"));
    }
    let scope = existing.scope.clone();
    let cur_pin = existing.pin_node_id.clone();
    let next_enabled = existing.enabled && package.hash == existing.actual_hash;
    let next_auto_attach = existing.auto_attach;
    let ceiling = app.cluster.local.ceiling.clone();
    let eid = id.clone();

    let summary = app
        .db
        .write(
            move |tx| {
                if !tx
                    .prepare_cached(
                        "SELECT 1 FROM extensions WHERE id=?1 AND deleted=0 AND hlc_ts=?2",
                    )?
                    .exists(params![eid, existing.hlc_ts])?
                {
                    return Err(Error::conflict("extension changed while preparing files"));
                }
                upsert_extension(
                    tx,
                    &package,
                    &scope,
                    Some(next_enabled),
                    Some(next_auto_attach),
                    Some(&cur_pin),
                    None,
                )?;
                if package.hash != existing.actual_hash {
                    tx.execute("DELETE FROM local_ext_trust WHERE ext_id=?1", [&eid])?;
                }
                let loaded = load_extension(tx, &eid, &ceiling)?
                    .ok_or_else(|| Error::internal("extension vanished after file update"))?;
                Ok(ExtensionSummary::from(&loaded))
            },
            |s, summary| {
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;
    app.extensions.runner.reset_ext(&id);
    if !next_enabled {
        app.extensions.services.stop_ext(&id);
    }
    Ok(Json(summary))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InstallExtReq {
    manifest: Value,
    #[serde(default)]
    files: BTreeMap<String, Value>,
    #[serde(default = "default_local_scope")]
    scope: String,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    auto_attach: Option<bool>,
    #[serde(default)]
    pin_node_id: Option<String>,
    #[serde(default)]
    config: Option<Value>,
}

fn default_local_scope() -> String {
    "local".into()
}

pub(super) fn canonical_manifest(value: &Value) -> Result<String> {
    serde_json::to_string_pretty(value).map_err(|_| Error::bad("invalid extension manifest JSON"))
}

async fn http_install(
    State(app): State<App>,
    Json(req): Json<InstallExtReq>,
) -> Result<(StatusCode, Json<ExtensionSummary>)> {
    let package =
        files::Package::from_request(canonical_manifest(&req.manifest)?, req.files).await?;
    let settings = ExtensionSettings {
        enabled: req.enabled,
        auto_attach: req.auto_attach,
        pin_node_id: req.pin_node_id,
        config: req.config,
    };
    install_package(app, req.scope, settings, move |_| Ok(package)).await
}

async fn http_patch(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<ExtensionSettings>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    if req.config.is_some() && !crate::delegation::current()?.data_scopes.secrets_write {
        return Err(Error::forbidden("extension config requires secrets_write"));
    }
    if let Some(ref c) = req.config
        && !c.is_object()
    {
        return Err(Error::bad("config must be a JSON object"));
    }
    let ceiling = app.cluster.local.ceiling.clone();
    let local_node_id = app.cluster.local.node_id.clone();
    let stop_if_disabled = req.enabled == Some(false);
    let stop_if_repinned = req
        .pin_node_id
        .as_deref()
        .is_some_and(|p| !p.is_empty() && p != local_node_id);

    let eid = id.clone();
    let summary = app
        .db
        .write(
            move |tx| {
                let loaded_pre = load_extension(tx, &eid, &ceiling)?
                    .ok_or_else(|| Error::new(StatusCode::NOT_FOUND, "extension not found".into()))?;
                let scope = loaded_pre.scope.clone();
                let next_enabled = req.enabled.unwrap_or(loaded_pre.enabled);
                let next_auto_attach = req.auto_attach.unwrap_or(loaded_pre.auto_attach);
                let next_pin = req
                    .pin_node_id
                    .unwrap_or_else(|| loaded_pre.pin_node_id.clone());
                let cur_cfg = serde_json::to_string(&loaded_pre.config).unwrap_or_else(|_| "{}".into());
                let changes_config = req.config.is_some();
                let next_cfg = match req.config {
                    Some(v) => serde_json::to_string(&v).unwrap_or(cur_cfg),
                    None => cur_cfg,
                };
                if next_enabled && !loaded_pre.is_trusted() {
                    return Err(Error::forbidden("extension requires explicit approval for this content hash"));
                }
                let ts = tx.tick_hlc()?;
                check_package_scope(&scope)?;
                tx.prepare_cached(
                    "UPDATE extensions SET enabled=?2, auto_attach=?3, pin_node_id=?4, config_json=?5, hlc_ts=?6,
                         config_ts=CASE WHEN ?7 THEN ?6 ELSE config_ts END WHERE id=?1",
                )?
                .execute(params![
                    eid,
                    i64::from(next_enabled),
                    i64::from(next_auto_attach),
                    next_pin,
                    next_cfg,
                    ts,
                    changes_config,
                ])?;
                if scope == "cluster" {
                    tx.stage_catalog();
                }
                let loaded = load_extension(tx, &eid, &ceiling)?
                    .ok_or_else(|| Error::internal("extension vanished"))?;
                Ok(ExtensionSummary::from(&loaded))
            },
            |s, summary| {
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;

    app.extensions.runner.reset_ext(&id);
    if stop_if_disabled || stop_if_repinned {
        app.extensions.clear_crons(&id);
        app.extensions.services.stop_ext(&id);
    }
    Ok(Json(summary))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct EnableExtReq {
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    content_hash: Option<String>,
    #[serde(default)]
    permissions: Option<Vec<String>>,
    #[serde(default)]
    admin_passphrase: Option<String>,
}

async fn http_enable(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<EnableExtReq>>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let loaded = load_ext_or_404(&app, &id).await?;

    if loaded.content_hash != loaded.actual_hash {
        return Err(Error::conflict(
            "extension files do not match declared content_hash; refusing enable",
        ));
    }
    if let Some(ref want_hash) = req.content_hash
        && want_hash != &loaded.actual_hash
    {
        return Err(Error::conflict(
            "content_hash mismatch: extension changed since review",
        ));
    }
    let mode = req.mode.unwrap_or_else(|| loaded.scope.clone());
    if mode != loaded.scope {
        return Err(Error::forbidden("approval mode must match package scope"));
    }
    if req.content_hash.is_none() && req.permissions.is_none() && loaded.is_trusted() {
        return http_patch(
            State(app),
            AxumPath(id),
            Json(ExtensionSettings {
                enabled: Some(true),
                ..Default::default()
            }),
        )
        .await;
    }
    if req.content_hash.is_none() {
        return Err(Error::bad("approval requires exact content_hash"));
    }
    let perms = req
        .permissions
        .ok_or_else(|| Error::bad("approval requires explicit permissions"))?;
    if perms
        .iter()
        .any(|p| !loaded.manifest.permissions.contains(p))
    {
        return Err(Error::bad("permission was not requested by this package"));
    }
    let reviewed_version = loaded.hlc_ts.clone();

    match mode.as_str() {
        "local" => {
            crate::delegation::current()?.require_local_admin()?;
            let hash = loaded.actual_hash.clone();
            let perms_json = serde_json::to_string(&perms)
                .map_err(|e| Error::bad(format!("invalid permissions: {e}")))?;
            let now = crate::utc::now_ms();
            let eid2 = id.clone();
            let scope = loaded.scope.clone();
            app.db
                .write(
                    move |tx| {
                        tx.prepare_cached(
                            "INSERT INTO local_ext_trust(ext_id, content_hash, approved_perms_json, approved_at, approved_by)
                             VALUES(?1, ?2, ?3, ?4, 'local_user')
                             ON CONFLICT(ext_id) DO UPDATE SET
                               content_hash=excluded.content_hash,
                               approved_perms_json=excluded.approved_perms_json,
                               approved_at=excluded.approved_at,
                               approved_by='local_user'",
                        )?
                        .execute(params![eid2, hash, perms_json, now])?;
                        let ts = tx.tick_hlc()?;
                        check_package_scope(&scope)?;
                        if tx.execute("UPDATE extensions SET enabled=1, hlc_ts=?2 WHERE id=?1 AND deleted=0 AND scope='local' AND hlc_ts=?3 AND content_hash=?4",params![eid2,ts,reviewed_version,hash])? != 1 { return Err(Error::conflict("extension changed during approval")); }
                        Ok(())
                    },
                    |_, ()| Ok(()),
                )
                .await?;
        }
        "cluster" => {
            let pass = req
                .admin_passphrase
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    Error::bad("admin_passphrase is required for cluster-wide extension enable")
                })?;
            let action = GovAction::ExtApprove {
                ext_id: id.clone(),
                content_hash: loaded.actual_hash.clone(),
                permissions: perms,
            };
            app.cluster
                .sign_admin_gov_action(Zeroizing::new(pass), action)
                .await?;
            let eid2 = id.clone();
            app.db
                .write(
                    move |tx| {
                        let ts = tx.tick_hlc()?;
                        check_package_scope("cluster")?;
                        if tx.execute("UPDATE extensions SET enabled=1, hlc_ts=?2 WHERE id=?1 AND deleted=0 AND scope='cluster' AND hlc_ts=?3", params![eid2,ts,reviewed_version])? != 1 { return Err(Error::conflict("extension changed during approval")); }
                        tx.stage_catalog();
                        Ok(())
                    },
                    |_, ()| Ok(()),
                )
                .await?;
        }
        _ => return Err(Error::bad("mode must be 'local' or 'cluster'")),
    }

    reload_and_publish_state(&app, &id, false).await
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct DisableExtReq {
    #[serde(default)]
    revoke_cluster: bool,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    admin_passphrase: Option<String>,
}

async fn http_disable(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<DisableExtReq>>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let loaded = load_ext_or_404(&app, &id).await?;

    if req.revoke_cluster {
        let pass = req
            .admin_passphrase
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::bad("admin_passphrase is required to revoke cluster-wide extension trust")
            })?;
        let action = GovAction::ExtRevoke {
            ext_id: id.clone(),
            content_hash: Some(loaded.actual_hash.clone()),
            reason: req.reason,
        };
        app.cluster
            .sign_admin_gov_action(Zeroizing::new(pass), action)
            .await?;
    }

    let eid = id.clone();
    let scope = loaded.scope.clone();
    app.db
        .write(
            move |tx| {
                let ts = tx.tick_hlc()?;
                check_package_scope(&scope)?;
                tx.prepare_cached("UPDATE extensions SET enabled=0, hlc_ts=?2 WHERE id=?1")?
                    .execute(params![eid, ts])?;
                if scope == "cluster" {
                    tx.stage_catalog();
                }
                Ok(())
            },
            |_, ()| Ok(()),
        )
        .await?;

    reload_and_publish_state(&app, &id, true).await
}

async fn reload_and_publish_state(
    app: &App,
    id: &str,
    stop_services: bool,
) -> Result<Json<ExtensionSummary>> {
    if stop_services {
        app.extensions.clear_crons(id);
        app.extensions.services.stop_ext(id);
    }
    app.extensions.runner.reset_ext(id);
    let updated = ExtensionSummary::from(&load_ext_or_404(app, id).await?);
    app.streams.publish_global(
        "extension.updated",
        json!({ "id": id, "enabled": updated.enabled }),
    );
    Ok(Json(updated))
}

#[derive(Deserialize, Default)]
struct DeleteExtQuery {
    #[serde(default)]
    purge_db: bool,
}

async fn http_delete(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<DeleteExtQuery>,
) -> Result<StatusCode> {
    validate_ext_id(&id)?;
    let eid = id.clone();
    let eid_ev = id.clone();
    app.db
        .write(
            move |tx| {
                let scope: Option<String> = tx
                    .prepare_cached("SELECT scope FROM extensions WHERE id=?1 AND deleted=0")?
                    .query_row([&eid], |r| r.get(0))
                    .optional()?;
                let Some(scope) = scope else {
                    return Err(Error::new(
                        StatusCode::NOT_FOUND,
                        "extension not found".into(),
                    ));
                };
                let ts = tx.tick_hlc()?;
                check_package_scope(&scope)?;
                tx.prepare_cached("UPDATE extensions SET deleted=1, hlc_ts=?2 WHERE id=?1")?
                    .execute(params![eid, ts])?;
                files::replace_files(tx, &eid, &scope, &ts, &BTreeMap::new())?;
                tx.prepare_cached("DELETE FROM local_ext_trust WHERE ext_id=?1")?
                    .execute([&eid])?;
                if scope == "cluster" {
                    tx.stage_catalog();
                }
                Ok(())
            },
            move |s, ()| {
                s.publish_global("extension.deleted", json!({ "id": eid_ev }));
                Ok(())
            },
        )
        .await?;

    app.extensions.services.stop_ext(&id);
    app.extensions.clear_crons(&id);
    app.extensions.scratch.clear_ext(&id);
    app.extensions.runner.reset_ext(&id);
    if q.purge_db {
        let manager = Arc::clone(&app.extensions.private_db);
        tokio::task::spawn_blocking(move || manager.remove_db(&id))
            .await
            .map_err(|e| Error::internal(e.to_string()))??;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PinExtReq {
    pin_node_id: String,
}

async fn http_pin(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Json(req): Json<PinExtReq>,
) -> Result<Json<ExtensionSummary>> {
    http_patch(
        State(app),
        AxumPath(id),
        Json(ExtensionSettings {
            pin_node_id: Some(req.pin_node_id),
            ..Default::default()
        }),
    )
    .await
}

async fn http_reset_builtin(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<ExtensionSummary>> {
    validate_ext_id(&id)?;
    let ceiling = app.cluster.local.ceiling.clone();
    let builtin = builtin::find_builtin(&id)
        .ok_or_else(|| Error::bad(format!("{id} is not a built-in extension")))?;
    let package = files::prepare_builtin(builtin).await?;
    let eid = id.clone();
    let summary = app
        .db
        .write(
            move |tx| {
                registry::write_builtin(tx, &package, true)?;
                let loaded = load_extension(tx, &eid, &ceiling)?
                    .ok_or_else(|| Error::internal("builtin reset failed"))?;
                Ok(ExtensionSummary::from(&loaded))
            },
            |s, summary| {
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;
    app.extensions.services.stop_ext(&id);
    app.extensions.runner.reset_ext(&id);
    Ok(Json(summary))
}

async fn http_dispatch_event(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
    Json(event): Json<Value>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let res = app.extensions.dispatch_event(&app, &id, event).await?;
    Ok(Json(res))
}

async fn http_list_services(
    State(app): State<App>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    Ok(Json(
        serde_json::to_value(app.extensions.services.list(Some(&id))).unwrap_or_else(|_| json!([])),
    ))
}

async fn http_start_service(
    State(app): State<App>,
    AxumPath((id, name)): AxumPath<(String, String)>,
    Json(spec): Json<StartServiceSpec>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let ext = load_trusted_ext(&app, &id, "proc.service").await?;
    let res = app
        .extensions
        .services
        .start(&app, &ext, name, spec)
        .await?;
    Ok(Json(res))
}

async fn http_stop_service(
    State(app): State<App>,
    AxumPath((id, name)): AxumPath<(String, String)>,
) -> Result<Json<Value>> {
    validate_ext_id(&id)?;
    let stopped = app.extensions.services.stop(&id, &name);
    Ok(Json(json!({ "stopped": stopped })))
}
