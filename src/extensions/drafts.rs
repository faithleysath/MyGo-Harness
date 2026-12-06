use std::collections::{BTreeMap, HashSet};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post, put},
};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use rquickjs::{Context, Runtime, qjs};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{App, Error, Result};

use super::{
    builtin::find_builtin,
    registry::{
        ExtensionManifest, ExtensionSummary, compute_content_hash, load_extension, upsert_extension,
        validate_ext_id, validate_file_path, validate_manifest,
    },
};

pub fn routes() -> Router<App> {
    Router::new()
        .route("/extensions/drafts", get(list_drafts).post(create_draft))
        .route(
            "/extensions/drafts/{draft_id}",
            get(get_draft).delete(delete_draft),
        )
        .route(
            "/extensions/drafts/{draft_id}/files/{*path}",
            put(put_draft_file).delete(delete_draft_file),
        )
        .route("/extensions/drafts/{draft_id}/validate", post(validate_draft))
        .route("/extensions/drafts/{draft_id}/submit", post(submit_draft))
}

#[derive(Clone, Debug, Serialize)]
pub struct DraftView {
    pub draft_id: String,
    pub ext_id: String,
    pub scope: String,
    pub base_builtin: String,
    pub manifest: Value,
    pub files: BTreeMap<String, Value>,
    pub status: String,
    pub content_hash: String,
    pub validation: Value,
    pub updated_at: i64,
}

fn new_draft_id() -> Result<String> {
    let mut rand = [0u8; 8];
    getrandom::fill(&mut rand).map_err(|e| Error::internal(format!("rng failed: {e}")))?;
    let mut hex = String::with_capacity(16);
    for b in rand {
        hex.push_str(&format!("{b:02x}"));
    }
    Ok(format!("drf_{hex}"))
}

fn load_draft_row(conn: &rusqlite::Connection, draft_id: &str) -> Result<DraftView> {
    let row: Option<(String, String, String, String, String, String, String, String, i64)> = conn
        .prepare_cached(
            "SELECT ext_id, scope, base_builtin, manifest_json, files_json, status, content_hash, validation_json, updated_at
             FROM extension_drafts WHERE draft_id=?1",
        )?
        .query_row([draft_id], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
            ))
        })
        .optional()?;
    let Some((ext_id, scope, base_builtin, manifest_json, files_json, status, content_hash, validation_json, updated_at)) = row else {
        return Err(Error(StatusCode::NOT_FOUND, "draft not found".into()));
    };
    let manifest: Value = serde_json::from_str(&manifest_json).unwrap_or_else(|_| json!({}));
    let files: BTreeMap<String, Value> = serde_json::from_str(&files_json).unwrap_or_default();
    let validation: Value = serde_json::from_str(&validation_json).unwrap_or_else(|_| json!({}));
    Ok(DraftView {
        draft_id: draft_id.to_owned(),
        ext_id,
        scope,
        base_builtin,
        manifest,
        files,
        status,
        content_hash,
        validation,
        updated_at,
    })
}

async fn list_drafts(State(app): State<App>) -> Result<Json<Vec<DraftView>>> {
    let drafts = app
        .db
        .call(|s| {
            let mut ids = Vec::new();
            let mut stmt = s
                .conn
                .prepare_cached("SELECT draft_id FROM extension_drafts ORDER BY updated_at DESC")?;
            let mut rows = stmt.query([])?;
            while let Some(r) = rows.next()? {
                ids.push(r.get::<_, String>(0)?);
            }
            let mut out = Vec::with_capacity(ids.len());
            for id in ids {
                out.push(load_draft_row(&s.conn, &id)?);
            }
            Ok(out)
        })
        .await?;
    Ok(Json(drafts))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateDraftReq {
    #[serde(default)]
    ext_id: Option<String>,
    #[serde(default = "default_local")]
    scope: String,
    #[serde(default)]
    from_ext_id: Option<String>,
    #[serde(default)]
    manifest: Option<Value>,
    #[serde(default)]
    files: Option<BTreeMap<String, Value>>,
}

fn default_local() -> String {
    "local".into()
}

async fn create_draft(
    State(app): State<App>,
    Json(req): Json<CreateDraftReq>,
) -> Result<(StatusCode, Json<DraftView>)> {
    if !matches!(req.scope.as_str(), "local" | "cluster") {
        return Err(Error::bad("scope must be 'local' or 'cluster'"));
    }
    let draft_id = new_draft_id()?;
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let now = chrono::Utc::now().timestamp_millis();

    let draft = app
        .db
        .write(
            move |tx| {
                let mut base_builtin = String::new();
                let (ext_id, mut manifest_val, mut files_map) = if let Some(ref src_id) = req.from_ext_id {
                    validate_ext_id(src_id)?;
                    if let Some(loaded) = load_extension(tx, src_id, &ceiling)? {
                        if loaded.is_builtin {
                            base_builtin = src_id.clone();
                        }
                        let mut fmap = BTreeMap::new();
                        for (p, bytes) in loaded.files {
                            let val = match std::str::from_utf8(&bytes) {
                                Ok(s) => Value::String(s.to_owned()),
                                Err(_) => json!({ "base64": BASE64_STANDARD.encode(bytes) }),
                            };
                            fmap.insert(p, val);
                        }
                        let mut mval: Value =
                            serde_json::from_str(&loaded.manifest_json).unwrap_or_else(|_| json!({}));
                        let target_id = req.ext_id.clone().unwrap_or_else(|| src_id.clone());
                        validate_ext_id(&target_id)?;
                        mval["id"] = json!(target_id);
                        (target_id, mval, fmap)
                    } else if let Some(b) = find_builtin(src_id) {
                        base_builtin = src_id.clone();
                        let mut fmap = BTreeMap::new();
                        for f in b.files {
                            let val = match std::str::from_utf8(f.content) {
                                Ok(s) => Value::String(s.to_owned()),
                                Err(_) => json!({ "base64": BASE64_STANDARD.encode(f.content) }),
                            };
                            fmap.insert(f.path.to_owned(), val);
                        }
                        let mut mval: Value =
                            serde_json::from_str(b.manifest_json).unwrap_or_else(|_| json!({}));
                        let target_id = req.ext_id.clone().unwrap_or_else(|| src_id.clone());
                        validate_ext_id(&target_id)?;
                        mval["id"] = json!(target_id);
                        (target_id, mval, fmap)
                    } else {
                        return Err(Error(StatusCode::NOT_FOUND, format!("source extension {src_id} not found")));
                    }
                } else {
                    let target_id = req
                        .ext_id
                        .clone()
                        .or_else(|| {
                            req.manifest
                                .as_ref()
                                .and_then(|m| m.get("id"))
                                .and_then(Value::as_str)
                                .map(str::to_owned)
                        })
                        .ok_or_else(|| Error::bad("ext_id or from_ext_id is required"))?;
                    validate_ext_id(&target_id)?;
                    let default_manifest = json!({
                        "id": target_id,
                        "version": "0.1.0",
                        "name": target_id,
                        "description": "",
                        "enabled_default": true,
                        "entry": {},
                        "permissions": [],
                    });
                    (target_id, default_manifest, BTreeMap::new())
                };

                if let Some(m) = req.manifest {
                    manifest_val = m;
                    manifest_val["id"] = json!(ext_id);
                }
                if let Some(fs) = req.files {
                    for (p, v) in fs {
                        validate_file_path(&p)?;
                        files_map.insert(p, v);
                    }
                }

                let m_str = serde_json::to_string(&manifest_val)
                    .map_err(|e| Error::bad(format!("invalid manifest: {e}")))?;
                let f_str = serde_json::to_string(&files_map)
                    .map_err(|e| Error::bad(format!("invalid files map: {e}")))?;

                tx.prepare_cached(
                    "INSERT INTO extension_drafts(draft_id, ext_id, scope, base_builtin, manifest_json, files_json, status, content_hash, validation_json, updated_at)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?6, 'editing', '', '{}', ?7)",
                )?
                .execute(params![draft_id, ext_id, req.scope, base_builtin, m_str, f_str, now])?;

                load_draft_row(tx, &draft_id)
            },
            |_, d| Ok(d),
        )
        .await?;

    Ok((StatusCode::CREATED, Json(draft)))
}

async fn get_draft(
    State(app): State<App>,
    Path(draft_id): Path<String>,
) -> Result<Json<DraftView>> {
    let draft = app
        .db
        .call(move |s| load_draft_row(&s.conn, &draft_id))
        .await?;
    Ok(Json(draft))
}

async fn delete_draft(
    State(app): State<App>,
    Path(draft_id): Path<String>,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                let n = tx
                    .prepare_cached("DELETE FROM extension_drafts WHERE draft_id=?1")?
                    .execute([&draft_id])?;
                if n == 0 {
                    return Err(Error(StatusCode::NOT_FOUND, "draft not found".into()));
                }
                Ok(())
            },
            |_, ()| Ok(()),
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn put_draft_file(
    State(app): State<App>,
    Path((draft_id, path)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<DraftView>> {
    validate_file_path(&path)?;
    if body.len() > 2 * 1024 * 1024 {
        return Err(Error::bad("draft file exceeds 2 MiB limit"));
    }
    let now = chrono::Utc::now().timestamp_millis();
    let updated = app
        .db
        .write(
            move |tx| {
                let mut draft = load_draft_row(tx, &draft_id)?;
                if path == "manifest.json" {
                    let parsed: Value = serde_json::from_slice(&body)
                        .map_err(|e| Error::bad(format!("manifest.json must be valid JSON: {e}")))?;
                    if !parsed.is_object() {
                        return Err(Error::bad("manifest.json must be a JSON object"));
                    }
                    if let Some(new_id) = parsed.get("id").and_then(Value::as_str) {
                        validate_ext_id(new_id)?;
                        draft.ext_id = new_id.to_owned();
                    }
                    draft.manifest = parsed;
                } else {
                    let val = match std::str::from_utf8(&body) {
                        Ok(s) => Value::String(s.to_owned()),
                        Err(_) => json!({ "base64": BASE64_STANDARD.encode(&body) }),
                    };
                    draft.files.insert(path, val);
                }
                let m_str = serde_json::to_string(&draft.manifest).unwrap();
                let f_str = serde_json::to_string(&draft.files).unwrap();
                tx.prepare_cached(
                    "UPDATE extension_drafts
                     SET ext_id=?2, manifest_json=?3, files_json=?4, status='editing', updated_at=?5
                     WHERE draft_id=?1",
                )?
                .execute(params![draft_id, draft.ext_id, m_str, f_str, now])?;
                load_draft_row(tx, &draft_id)
            },
            |_, d| Ok(d),
        )
        .await?;
    Ok(Json(updated))
}

async fn delete_draft_file(
    State(app): State<App>,
    Path((draft_id, path)): Path<(String, String)>,
) -> Result<Json<DraftView>> {
    validate_file_path(&path)?;
    let now = chrono::Utc::now().timestamp_millis();
    let updated = app
        .db
        .write(
            move |tx| {
                let mut draft = load_draft_row(tx, &draft_id)?;
                draft.files.remove(&path);
                let f_str = serde_json::to_string(&draft.files).unwrap();
                tx.prepare_cached(
                    "UPDATE extension_drafts SET files_json=?2, status='editing', updated_at=?3 WHERE draft_id=?1",
                )?
                .execute(params![draft_id, f_str, now])?;
                load_draft_row(tx, &draft_id)
            },
            |_, d| Ok(d),
        )
        .await?;
    Ok(Json(updated))
}

fn decode_draft_files(files: &BTreeMap<String, Value>) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut out = BTreeMap::new();
    for (p, v) in files {
        validate_file_path(p)?;
        let bytes = match v {
            Value::String(s) => s.as_bytes().to_vec(),
            Value::Object(map) if map.get("base64").and_then(Value::as_str).is_some() => {
                BASE64_STANDARD
                    .decode(map["base64"].as_str().unwrap())
                    .map_err(|e| Error::bad(format!("invalid base64 for {p}: {e}")))?
            }
            _ => return Err(Error::bad(format!("invalid file value for {p}"))),
        };
        out.insert(p.clone(), bytes);
    }
    Ok(out)
}

/// Syntax-only QuickJS compilation check (uses `JS_EVAL_FLAG_COMPILE_ONLY`, ZERO code execution!).
fn check_js_syntax(files: &BTreeMap<String, Vec<u8>>) -> Vec<String> {
    let mut errors = Vec::new();
    let Ok(rt) = Runtime::new() else {
        errors.push("failed to initialize QuickJS syntax checker".into());
        return errors;
    };
    let Ok(ctx) = Context::full(&rt) else {
        errors.push("failed to initialize QuickJS context".into());
        return errors;
    };
    ctx.with(|ctx| {
        let raw_ctx = ctx.as_raw().as_ptr();
        for (path, bytes) in files {
            let lower = path.to_ascii_lowercase();
            if !(lower.ends_with(".js") || lower.ends_with(".mjs")) {
                continue;
            }
            let Ok(text) = std::str::from_utf8(bytes) else {
                errors.push(format!("{path}: invalid UTF-8"));
                continue;
            };
            // Determine whether it's a browser ESM UI module or a QuickJS runtime script.
            let is_ui_module = lower.starts_with("ui/") || lower.ends_with(".mjs");
            let flags = if is_ui_module {
                qjs::JS_EVAL_TYPE_MODULE | qjs::JS_EVAL_FLAG_COMPILE_ONLY
            } else {
                // Normalize simple `export default` for syntax check to match runtime.rs
                qjs::JS_EVAL_TYPE_GLOBAL | qjs::JS_EVAL_FLAG_COMPILE_ONLY
            };
            let source = if is_ui_module {
                text.to_owned()
            } else {
                let mut s = text.to_owned();
                if s.contains("export default ") {
                    s = s.replace("export default ", "module.exports = ");
                }
                format!("(function(module,exports,require,ext){{\n{s}\n}})")
            };
            let Ok(c_src) = std::ffi::CString::new(source) else {
                errors.push(format!("{path}: contains NUL byte"));
                continue;
            };
            let Ok(c_name) = std::ffi::CString::new(path.as_str()) else {
                continue;
            };
            // SAFETY: NUL-terminated CStrings passed to JS_Eval with COMPILE_ONLY flag (no execution).
            unsafe {
                let compiled = qjs::JS_Eval(
                    raw_ctx,
                    c_src.as_ptr(),
                    c_src.as_bytes().len() as _,
                    c_name.as_ptr(),
                    flags as _,
                );
                if qjs::JS_IsException(compiled) {
                    let caught = ctx.catch();
                    let msg = caught
                        .as_exception()
                        .and_then(|e| e.message())
                        .unwrap_or_else(|| "syntax error".into());
                    errors.push(format!("{path}: {msg}"));
                } else {
                    qjs::JS_FreeValue(raw_ctx, compiled);
                }
            }
        }
    });
    errors
}

async fn run_validation(
    app: &App,
    draft_id: &str,
) -> Result<(bool, String, Value, ExtensionManifest, String, BTreeMap<String, Vec<u8>>, DraftView)> {
    let did = draft_id.to_owned();
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let (draft, installed) = app
        .db
        .call(move |s| {
            let d = load_draft_row(&s.conn, &did)?;
            let prev = load_extension(&s.conn, &d.ext_id, &ceiling)?;
            Ok((d, prev))
        })
        .await?;

    let mut errors: Vec<String> = Vec::new();
    let manifest_json = serde_json::to_string(&draft.manifest)
        .map_err(|e| Error::bad(format!("invalid manifest JSON: {e}")))?;
    let manifest_res: std::result::Result<ExtensionManifest, _> =
        serde_json::from_str(&manifest_json);
    let manifest = match manifest_res {
        Ok(m) => {
            if let Err(e) = validate_manifest(&m) {
                errors.push(format!("manifest: {}", e.1));
            }
            m
        }
        Err(e) => {
            errors.push(format!("manifest schema error: {e}"));
            ExtensionManifest {
                id: draft.ext_id.clone(),
                version: "0.0.0".into(),
                name: draft.ext_id.clone(),
                description: String::new(),
                enabled_default: false,
                static_system_prompt: None,
                entry: Default::default(),
                permissions: vec![],
                config_schema: Value::Null,
                services: vec![],
                crons: vec![],
                ui_mounts: vec![],
            }
        }
    };

    let files = match decode_draft_files(&draft.files) {
        Ok(f) => f,
        Err(e) => {
            errors.push(e.1);
            BTreeMap::new()
        }
    };

    // Verify all declared entry & ui_mount files actually exist in the draft.
    for p in [
        &manifest.entry.tools,
        &manifest.entry.hooks,
        &manifest.entry.routes,
        &manifest.entry.ui,
    ]
    .into_iter()
    .flatten()
    {
        if !files.contains_key(p) {
            errors.push(format!("missing declared entry file: {p}"));
        }
    }
    for mount in &manifest.ui_mounts {
        if !files.contains_key(&mount.path) {
            errors.push(format!("missing declared ui_mount file: {}", mount.path));
        }
    }

    // Static QuickJS compile-only syntax check (zero execution!)
    let files_for_syntax = files.clone();
    let syntax_errs = tokio::task::spawn_blocking(move || check_js_syntax(&files_for_syntax))
        .await
        .map_err(|e| Error::internal(format!("syntax check failed: {e}")))?;
    errors.extend(syntax_errs);

    let content_hash = compute_content_hash(&manifest_json, &files);

    // Compute permission diff & file diff relative to currently installed version (if any)
    let prev_perms: HashSet<String> = installed
        .as_ref()
        .map(|i| i.manifest.permissions.iter().cloned().collect())
        .unwrap_or_default();
    let next_perms: HashSet<String> = manifest.permissions.iter().cloned().collect();
    let mut added_perms: Vec<String> = next_perms.difference(&prev_perms).cloned().collect();
    let mut removed_perms: Vec<String> = prev_perms.difference(&next_perms).cloned().collect();
    added_perms.sort();
    removed_perms.sort();

    let mut added_files = Vec::new();
    let mut modified_files = Vec::new();
    let mut removed_files = Vec::new();
    if let Some(ref prev) = installed {
        for (p, b) in &files {
            match prev.files.get(p) {
                None => added_files.push(p.clone()),
                Some(old) if old != b => modified_files.push(p.clone()),
                _ => {}
            }
        }
        for p in prev.files.keys() {
            if !files.contains_key(p) {
                removed_files.push(p.clone());
            }
        }
    } else {
        added_files.extend(files.keys().cloned());
    }

    let valid = errors.is_empty();
    let report = json!({
        "valid": valid,
        "content_hash": content_hash,
        "errors": errors,
        "permissions": manifest.permissions,
        "permission_diff": {
            "added": added_perms,
            "removed": removed_perms,
        },
        "file_diff": {
            "added": added_files,
            "modified": modified_files,
            "removed": removed_files,
        },
        "replaces_installed": installed.is_some(),
    });

    let did2 = draft_id.to_owned();
    let hash_c = content_hash.clone();
    let report_str = serde_json::to_string(&report).unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    app.db
        .write(
            move |tx| {
                tx.prepare_cached(
                    "UPDATE extension_drafts SET content_hash=?2, validation_json=?3, updated_at=?4 WHERE draft_id=?1",
                )?
                .execute(params![did2, hash_c, report_str, now])?;
                Ok(())
            },
            |_, ()| Ok(()),
        )
        .await?;

    Ok((valid, content_hash, report, manifest, manifest_json, files, draft))
}

async fn validate_draft(
    State(app): State<App>,
    Path(draft_id): Path<String>,
) -> Result<Json<Value>> {
    let (_, _, report, _, _, _, _) = run_validation(&app, &draft_id).await?;
    Ok(Json(report))
}

async fn submit_draft(
    State(app): State<App>,
    Path(draft_id): Path<String>,
) -> Result<Json<Value>> {
    let (valid, content_hash, report, manifest, manifest_json, files, draft) =
        run_validation(&app, &draft_id).await?;
    if !valid {
        return Err(Error::bad(format!(
            "draft validation failed: {}",
            report["errors"]
        )));
    }

    let ext_id = manifest.id.clone();
    let scope = draft.scope.clone();
    let ceiling = app.cluster.net.local_cap_ceiling().clone();
    let now = chrono::Utc::now().timestamp_millis();
    let did = draft_id.clone();
    let report_for_sse = report.clone();
    let ext_id_for_sse = ext_id.clone();
    let hash_for_sse = content_hash.clone();

    let summary = app
        .db
        .write(
            move |tx| {
                // Upsert into `extensions` + `extension_files` WITHOUT approving.
                // Any previous trust record has a different `content_hash`, so trust_status
                // automatically becomes `pending_approval` (fail-closed) until human review!
                upsert_extension(
                    tx,
                    &manifest,
                    &manifest_json,
                    &files,
                    &scope,
                    Some(manifest.enabled_default),
                    None,
                    None,
                )?;
                tx.prepare_cached(
                    "UPDATE extension_drafts SET status='submitted', updated_at=?2 WHERE draft_id=?1",
                )?
                .execute(params![did, now])?;
                let loaded = load_extension(tx, &ext_id, &ceiling)?
                    .ok_or_else(|| Error::internal("submitted extension missing"))?;
                Ok(ExtensionSummary::from(&loaded))
            },
            move |s, summary| {
                s.publish_global(
                    "extension.approval_requested",
                    json!({
                        "draft_id": draft_id,
                        "ext_id": ext_id_for_sse,
                        "content_hash": hash_for_sse,
                        "validation": report_for_sse,
                    }),
                );
                s.publish_global("extension.updated", json!({ "id": summary.id }));
                Ok(summary)
            },
        )
        .await?;

    app.extensions.runner.reset_ext(&summary.id);
    Ok(Json(json!({
        "submitted": true,
        "extension": summary,
        "validation": report,
    })))
}
