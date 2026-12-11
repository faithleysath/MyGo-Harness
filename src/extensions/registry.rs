use std::collections::{BTreeMap, HashSet};

use base64::prelude::{BASE64_STANDARD, Engine as _};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Error, Result, cluster::gov::LocalCapCeiling, id::BranchId, store::DbTx};

pub(crate) use super::files::sync_file_refs;
use super::{
    builtin::find_builtin,
    files::{
        FileMeta, MAX_MANIFEST_BYTES, Package, builtin_hash, package_hash, read_metadata,
        replace_files,
    },
};

pub const KNOWN_PERMISSIONS: &[&str] = &[
    "codemode.module",
    "hooks.lifecycle",
    "hooks.context",
    "branch.read_raw",
    "branch.write_custom",
    "branch.write_checkpoint",
    "branch.emit_event",
    "storage.db",
    "storage.kv",
    "proc.service",
    "http.routes",
    "http.outbound",
    "nodes.kind",
    "ui.panel",
    "mygo.api",
    "cron.schedule",
];

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ExtensionEntry {
    #[serde(default)]
    pub tools: Option<String>,
    #[serde(default)]
    pub hooks: Option<String>,
    #[serde(default)]
    pub routes: Option<String>,
    #[serde(default)]
    pub ui: Option<String>,
    #[serde(default)]
    pub nodes: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtensionNodeKindSpec {
    pub kind: String,
    pub label: String,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default)]
    pub color: Option<String>,
    #[serde(default)]
    pub card_ui: Option<String>,
    #[serde(default)]
    pub default_w: Option<f64>,
    #[serde(default)]
    pub default_h: Option<f64>,
    #[serde(default)]
    pub schema: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtensionServiceSpec {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub default_pin_node: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtensionCronSpec {
    pub name: String,
    #[serde(default = "default_cron_interval_secs")]
    pub interval_secs: u64,
}

fn default_cron_interval_secs() -> u64 {
    60
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtensionUiMount {
    pub slot: String,
    pub label: String,
    pub path: String,
    #[serde(default)]
    pub icon: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtensionManifest {
    pub id: String,
    #[serde(default = "default_version")]
    pub version: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub auto_attach: bool,
    #[serde(default)]
    pub static_system_prompt: Option<String>,
    #[serde(default)]
    pub entry: ExtensionEntry,
    #[serde(default)]
    pub permissions: Vec<String>,
    #[serde(default)]
    pub config_schema: Value,
    #[serde(default)]
    pub services: Vec<ExtensionServiceSpec>,
    #[serde(default)]
    pub crons: Vec<ExtensionCronSpec>,
    #[serde(default)]
    pub ui_mounts: Vec<ExtensionUiMount>,
    #[serde(default, alias = "block_kinds")]
    pub node_kinds: Vec<ExtensionNodeKindSpec>,
}

fn default_version() -> String {
    "1.0.0".into()
}

pub(crate) use crate::principal::validate_ext_id;

pub fn validate_file_path(path: &str) -> Result<()> {
    if path.is_empty()
        || path.len() > 256
        || path.starts_with('/')
        || path.contains('\\')
        || path.chars().any(char::is_control)
        || path
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(Error::bad(format!("invalid extension file path: {path}")));
    }
    Ok(())
}

pub fn validate_manifest(m: &ExtensionManifest) -> Result<()> {
    validate_ext_id(&m.id)?;
    if m.version.is_empty() || m.version.len() > 64 {
        return Err(Error::bad("invalid extension version"));
    }
    if m.permissions.len() > 64 {
        return Err(Error::bad("too many permissions"));
    }
    for p in &m.permissions {
        if !KNOWN_PERMISSIONS.contains(&p.as_str()) {
            return Err(Error::bad(format!("unknown extension permission: {p}")));
        }
    }
    if let Some(ref sp) = m.static_system_prompt
        && sp.len() > 16 * 1024
    {
        return Err(Error::bad("static_system_prompt exceeds 16 KiB"));
    }
    for p in [
        &m.entry.tools,
        &m.entry.hooks,
        &m.entry.routes,
        &m.entry.ui,
        &m.entry.nodes,
    ]
    .into_iter()
    .flatten()
    {
        validate_file_path(p)?;
    }
    let mut names = HashSet::new();
    for service in &m.services {
        if service.name.trim().is_empty()
            || service.name.len() > 64
            || service.name.chars().any(char::is_control)
            || !names.insert(&service.name)
        {
            return Err(Error::bad("invalid or duplicate service name"));
        }
    }
    for nk in &m.node_kinds {
        if nk.kind.is_empty()
            || nk.kind.len() > 48
            || !nk
                .kind
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        {
            return Err(Error::bad(format!("invalid node kind '{}'", nk.kind)));
        }
        if let Some(ref ui) = nk.card_ui {
            validate_file_path(ui)?;
        }
    }
    for mount in &m.ui_mounts {
        if !matches!(
            mount.slot.as_str(),
            "sidebar" | "branch_action" | "item_card"
        ) {
            return Err(Error::bad(format!("unknown ui_mount slot: {}", mount.slot)));
        }
        validate_file_path(&mount.path)?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TrustStatus {
    Builtin,
    TrustedGov,
    TrustedLocal,
    PendingApproval,
    HashMismatch,
    Revoked,
}

#[derive(Clone, Debug)]
pub struct LoadedExtension {
    pub id: String,
    pub scope: String,
    pub content_hash: String,
    pub actual_hash: String,
    pub(super) hlc_ts: String,
    pub manifest: ExtensionManifest,
    pub manifest_json: String,
    pub enabled: bool,
    pub auto_attach: bool,
    pub pin_node_id: String,
    pub config: Value,
    pub files: BTreeMap<String, FileMeta>,
    pub is_builtin: bool,
    pub trust_status: TrustStatus,
    pub effective_perms: HashSet<String>,
}

impl LoadedExtension {
    pub fn is_trusted(&self) -> bool {
        matches!(
            self.trust_status,
            TrustStatus::Builtin | TrustStatus::TrustedGov | TrustStatus::TrustedLocal
        )
    }

    pub fn has_perm(&self, perm: &str) -> bool {
        self.is_trusted() && self.effective_perms.contains(perm)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ExtensionSummary {
    pub id: String,
    pub version: String,
    pub name: String,
    pub description: String,
    pub scope: String,
    pub content_hash: String,
    pub enabled: bool,
    pub auto_attach: bool,
    pub pin_node_id: String,
    pub config: Value,
    pub is_builtin: bool,
    pub has_builtin: bool,
    pub trust_status: TrustStatus,
    pub requested_permissions: Vec<String>,
    pub effective_permissions: Vec<String>,
    pub entry: ExtensionEntry,
    pub services: Vec<ExtensionServiceSpec>,
    pub crons: Vec<ExtensionCronSpec>,
    pub ui_mounts: Vec<ExtensionUiMount>,
    pub node_kinds: Vec<ExtensionNodeKindSpec>,
    pub files: Vec<String>,
}

impl From<&LoadedExtension> for ExtensionSummary {
    fn from(ext: &LoadedExtension) -> Self {
        let mut eff: Vec<String> = ext.effective_perms.iter().cloned().collect();
        eff.sort();
        Self {
            id: ext.id.clone(),
            version: ext.manifest.version.clone(),
            name: if ext.manifest.name.is_empty() {
                ext.id.clone()
            } else {
                ext.manifest.name.clone()
            },
            description: ext.manifest.description.clone(),
            scope: ext.scope.clone(),
            content_hash: ext.content_hash.clone(),
            enabled: ext.enabled && ext.is_trusted(),
            auto_attach: ext.auto_attach,
            pin_node_id: ext.pin_node_id.clone(),
            config: if crate::delegation::current().is_ok_and(|c| !c.data_scopes.secrets_read) {
                serde_json::json!({})
            } else {
                ext.config.clone()
            },
            is_builtin: ext.is_builtin,
            has_builtin: find_builtin(&ext.id).is_some(),
            trust_status: ext.trust_status.clone(),
            requested_permissions: ext.manifest.permissions.clone(),
            effective_permissions: eff,
            entry: ext.manifest.entry.clone(),
            services: ext.manifest.services.clone(),
            crons: ext.manifest.crons.clone(),
            ui_mounts: ext.manifest.ui_mounts.clone(),
            node_kinds: ext.manifest.node_kinds.clone(),
            files: ext.files.keys().cloned().collect(),
        }
    }
}

fn apply_local_ceiling(perms: &mut HashSet<String>, ceiling: &LocalCapCeiling) {
    if ceiling.worker_mode {
        // Worker-mode ceiling disallows session/api/service extensions locally.
        perms.retain(|p| matches!(p.as_str(), "codemode.module" | "storage.db"));
    }
    if !ceiling.allowed_provide.proc {
        perms.remove("proc.service");
    }
    if !ceiling.allowed_provide.mygo_api {
        perms.remove("mygo.api");
    }
    if !ceiling.allowed_provide.http {
        perms.remove("http.outbound");
        perms.remove("http.routes");
    }
    if !ceiling.allowed_provide.ext {
        perms.clear();
    }
}

pub(super) fn encode_file_value(bytes: &[u8]) -> Value {
    match std::str::from_utf8(bytes) {
        Ok(s) => Value::String(s.to_owned()),
        Err(_) => json!({ "base64": BASE64_STANDARD.encode(bytes) }),
    }
}

pub(super) fn check_package_scope(scope: &str) -> Result<()> {
    if scope == "local" && crate::delegation::current().is_ok_and(|ctx| ctx.is_remote()) {
        return Err(Error::forbidden("local package is outside peer scope"));
    }
    Ok(())
}

fn intersect_approved_perms(
    requested: &HashSet<String>,
    perms_json: &str,
    ceiling: &LocalCapCeiling,
) -> HashSet<String> {
    let approved: HashSet<String> = serde_json::from_str::<Vec<String>>(perms_json)
        .unwrap_or_default()
        .into_iter()
        .collect();
    let mut eff: HashSet<String> = requested.intersection(&approved).cloned().collect();
    apply_local_ceiling(&mut eff, ceiling);
    eff
}

/// Evaluates fail-closed dual-track trust (builtin / gov_ext_approvals / local_ext_trust)
/// intersected with `manifest.permissions` and `LocalCapCeiling`.
pub fn resolve_trust(
    conn: &Connection,
    ext_id: &str,
    scope: &str,
    declared_hash: &str,
    actual_hash: &str,
    manifest: &ExtensionManifest,
    ceiling: &LocalCapCeiling,
) -> Result<(TrustStatus, HashSet<String>, bool)> {
    // 1. Fail closed if stored/synced files do not match declared content_hash.
    if declared_hash != actual_hash {
        return Ok((TrustStatus::HashMismatch, HashSet::new(), false));
    }

    let requested: HashSet<String> = manifest.permissions.iter().cloned().collect();

    // 2. Check exact match against compile-time builtin package.
    if scope == "local" && builtin_hash(ext_id) == Some(actual_hash) {
        let mut eff = requested;
        apply_local_ceiling(&mut eff, ceiling);
        return Ok((TrustStatus::Builtin, eff, true));
    }

    // 3. Check cluster-wide Admin-signed governance approval (`gov_ext_approvals`).
    let gov_row: Option<(String, String, i64)> = conn
        .prepare_cached(
            "SELECT content_hash, permissions_json, revoked FROM gov_ext_approvals WHERE ext_id=?1",
        )?
        .query_row([ext_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .optional()?;

    if let Some((gov_hash, perms_json, revoked)) = gov_row {
        if revoked != 0 && (gov_hash.is_empty() || gov_hash == actual_hash) {
            return Ok((TrustStatus::Revoked, HashSet::new(), false));
        }
        if scope == "cluster" && revoked == 0 && gov_hash == actual_hash {
            return Ok((
                TrustStatus::TrustedGov,
                intersect_approved_perms(&requested, &perms_json, ceiling),
                false,
            ));
        }
    }

    if scope != "local" {
        return Ok((TrustStatus::PendingApproval, HashSet::new(), false));
    }
    // 4. Check local-only user approval (`local_ext_trust`).
    let local_row: Option<(String, String)> = conn
        .prepare_cached(
            "SELECT content_hash, approved_perms_json FROM local_ext_trust WHERE ext_id=?1",
        )?
        .query_row([ext_id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;

    if let Some((local_hash, perms_json)) = local_row
        && local_hash == actual_hash
    {
        return Ok((
            TrustStatus::TrustedLocal,
            intersect_approved_perms(&requested, &perms_json, ceiling),
            false,
        ));
    }

    Ok((TrustStatus::PendingApproval, HashSet::new(), false))
}

pub(super) fn write_builtin(tx: &mut DbTx<'_>, package: &Package, reset: bool) -> Result<()> {
    let manifest = &package.manifest;
    let scope: String = tx
        .prepare_cached("SELECT scope FROM extensions WHERE id=?1")?
        .query_row([&manifest.id], |r| r.get(0))
        .optional()?
        .unwrap_or_else(|| "local".into());
    let ts = tx.tick_hlc()?;
    check_package_scope(&scope)?;
    tx.prepare_cached(
        "INSERT INTO extensions(id,scope,content_hash,manifest_json,enabled,auto_attach,pin_node_id,config_json,deleted,hlc_ts,config_ts)
         VALUES(?1,?2,?3,?4,?5,?6,'','{}',0,?7,?7) ON CONFLICT(id) DO UPDATE SET
           content_hash=excluded.content_hash,manifest_json=excluded.manifest_json,
           enabled=CASE WHEN ?8 THEN excluded.enabled ELSE extensions.enabled END,
           auto_attach=CASE WHEN ?8 THEN excluded.auto_attach ELSE extensions.auto_attach END,
           pin_node_id=CASE WHEN ?8 THEN '' ELSE extensions.pin_node_id END,
           config_json=CASE WHEN ?8 THEN '{}' ELSE extensions.config_json END,
           config_ts=CASE WHEN ?8 OR content_hash<>excluded.content_hash THEN excluded.config_ts ELSE config_ts END,
           deleted=0,hlc_ts=excluded.hlc_ts",
    )?.execute(params![manifest.id,scope,package.hash,package.manifest_json,manifest.enabled,manifest.auto_attach,ts,reset])?;
    replace_files(tx, &manifest.id, &scope, &ts, &package.files)?;
    if scope == "cluster" {
        tx.stage_catalog();
    }

    let perms_json = serde_json::to_string(&manifest.permissions).unwrap_or_else(|_| "[]".into());
    let now = crate::utc::now_ms();
    tx.prepare_cached(
        "INSERT INTO local_ext_trust(ext_id, content_hash, approved_perms_json, approved_at, approved_by)
         VALUES(?1, ?2, ?3, ?4, 'builtin')
         ON CONFLICT(ext_id) DO UPDATE SET
           content_hash=excluded.content_hash,
           approved_perms_json=excluded.approved_perms_json,
           approved_at=excluded.approved_at,
           approved_by='builtin'",
    )?
    .execute(params![manifest.id, package.hash, perms_json, now])?;
    Ok(())
}

/// Seeds built-in JS extensions on daemon startup (or upgrades untouched builtins when binary updates).
/// If a user has overridden or explicitly deleted a builtin extension, their choice is preserved.
pub(super) fn ensure_builtins_seeded(tx: &mut DbTx<'_>, packages: &[Package]) -> Result<()> {
    for package in packages {
        let id = &package.manifest.id;
        let existing: Option<(String, i64)> = tx
            .prepare_cached("SELECT content_hash, deleted FROM extensions WHERE id=?1")?
            .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;

        let should_seed = match existing {
            None => true,
            Some((_, deleted)) if deleted != 0 => false,
            Some((old_hash, _)) => {
                // Only auto-refresh if previously marked builtin in local_ext_trust and hash changed.
                let prev_builtin: Option<String> = tx
                    .prepare_cached("SELECT approved_by FROM local_ext_trust WHERE ext_id=?1")?
                    .query_row([id], |r| r.get(0))
                    .optional()?;
                prev_builtin.as_deref() == Some("builtin") && old_hash != package.hash
            }
        };

        if should_seed {
            write_builtin(tx, package, false)?;
        }
    }
    Ok(())
}

pub fn load_extension(
    conn: &Connection,
    ext_id: &str,
    ceiling: &LocalCapCeiling,
) -> Result<Option<LoadedExtension>> {
    let row = conn
        .prepare_cached(
            "SELECT scope, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json, hlc_ts
             FROM extensions WHERE id=?1 AND deleted=0",
        )?
        .query_row([ext_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, bool>(3)?,
                r.get::<_, bool>(4)?,
                r.get(5)?,
                r.get::<_, String>(6)?,
                r.get(7)?,
            ))
        })
        .optional()?;
    let Some((
        scope,
        content_hash,
        manifest_json,
        enabled,
        auto_attach,
        pin_node_id,
        config_json,
        hlc_ts,
    )) = row
    else {
        return Ok(None);
    };

    if manifest_json.len() > MAX_MANIFEST_BYTES || config_json.len() > MAX_MANIFEST_BYTES {
        return Err(Error::bad("extension manifest or config exceeds 64 KiB"));
    }
    let manifest: ExtensionManifest = serde_json::from_str(&manifest_json)
        .map_err(|e| Error::internal(format!("corrupt manifest for {ext_id}: {e}")))?;

    validate_manifest(&manifest)?;
    if manifest.id != ext_id {
        return Err(Error::conflict(
            "extension identity differs from its manifest",
        ));
    }
    let files = read_metadata(conn, ext_id, &scope, manifest_json.len())?;
    let actual_hash = package_hash(
        &manifest_json,
        files.iter().map(|(path, file)| (path.as_str(), *file)),
    );
    let (trust_status, effective_perms, is_builtin) = resolve_trust(
        conn,
        ext_id,
        &scope,
        &content_hash,
        &actual_hash,
        &manifest,
        ceiling,
    )?;
    let config: Value =
        serde_json::from_str(&config_json).unwrap_or_else(|_| serde_json::json!({}));

    Ok(Some(LoadedExtension {
        id: ext_id.to_owned(),
        scope,
        content_hash,
        actual_hash,
        hlc_ts,
        manifest,
        manifest_json,
        enabled,
        auto_attach,
        pin_node_id,
        config,
        files,
        is_builtin,
        trust_status,
        effective_perms,
    }))
}

pub fn list_extensions(
    conn: &Connection,
    ceiling: &LocalCapCeiling,
) -> Result<Vec<LoadedExtension>> {
    list_packages(conn, ceiling, false)
}

pub(super) fn list_packages(
    conn: &Connection,
    ceiling: &LocalCapCeiling,
    catalog_only: bool,
) -> Result<Vec<LoadedExtension>> {
    const MAX_PACKAGES: usize = 256;
    let ids = conn
        .prepare_cached("SELECT id FROM extensions WHERE deleted=0 AND (NOT ?2 OR scope='cluster') ORDER BY id LIMIT ?1")?
        .query_map(params![MAX_PACKAGES as i64 + 1,catalog_only], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if ids.len() > MAX_PACKAGES {
        return Err(Error::bad("extension catalog exceeds 256 packages"));
    }
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        if let Some(ext) = load_extension(conn, &id, ceiling)? {
            out.push(ext);
        }
    }
    Ok(out)
}

pub(crate) fn branch_configs(
    conn: &Connection,
    bid: BranchId,
) -> Result<serde_json::Map<String, Value>> {
    let raw: String = conn
        .prepare_cached("SELECT extension_configs_json FROM branches WHERE id=? AND deleted=0")?
        .query_row([bid], |r| r.get(0))?;
    serde_json::from_str(&raw)
        .map_err(|_| Error::internal("invalid stored branch extension configs"))
}

/// Resolves enabled + trusted extensions attached to a given branch, applying per-branch overrides
/// with configuration from the secrets domain when the caller has read access.
pub fn resolve_branch_extensions(
    conn: &Connection,
    bid: BranchId,
    ceiling: &LocalCapCeiling,
) -> Result<Vec<LoadedExtension>> {
    resolve_optional_branch_extensions(conn, Some(bid), ceiling)
}

/// Resolves enabled + trusted extensions attached to a branch (or system-enabled + `auto_attach`
/// extensions when `bid` is `None`). System-level `enabled` must ALWAYS be true for an extension
/// to attach; `auto_attach` controls default branch attachment unless overridden per branch.
pub fn resolve_optional_branch_extensions(
    conn: &Connection,
    bid: Option<BranchId>,
    ceiling: &LocalCapCeiling,
) -> Result<Vec<LoadedExtension>> {
    let raw_overrides: String = match bid {
        Some(bid) => conn
            .prepare_cached(
                "SELECT attached_extensions_json FROM branches WHERE id=?1 AND deleted=0",
            )?
            .query_row([bid], |r| r.get(0))
            .optional()?
            .unwrap_or_else(|| "[]".into()),
        None => "[]".into(),
    };
    let overrides_val: Value =
        serde_json::from_str(&raw_overrides).unwrap_or_else(|_| Value::Array(vec![]));

    let mut force_enabled: HashSet<String> = HashSet::new();
    let mut force_disabled: HashSet<String> = HashSet::new();
    let read_config = crate::delegation::current().is_ok_and(|ctx| ctx.data_scopes.secrets_read);
    let config_overrides = bid
        .filter(|_| read_config)
        .map(|id| branch_configs(conn, id))
        .transpose()?
        .unwrap_or_default();

    if let Some(arr) = overrides_val.as_array() {
        for item in arr {
            if let Some(id) = item.as_str() {
                force_enabled.insert(id.to_owned());
            } else if let Some(obj) = item.as_object()
                && let Some(id) = obj.get("id").and_then(Value::as_str)
            {
                let enabled = obj.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                if enabled {
                    force_enabled.insert(id.to_owned());
                } else {
                    force_disabled.insert(id.to_owned());
                }
            }
        }
    }

    let all = list_extensions(conn, ceiling)?;
    let mut active = Vec::new();
    for mut ext in all {
        if !ext.enabled || !ext.is_trusted() {
            continue;
        }
        let attached = if force_disabled.contains(&ext.id) {
            false
        } else if force_enabled.contains(&ext.id) {
            true
        } else {
            ext.auto_attach
        };
        if !attached {
            continue;
        }
        if !read_config {
            ext.config = Value::Null;
        }
        if force_enabled.contains(&ext.id)
            && let Some(ov) = config_overrides.get(&ext.id)
            && let (Some(base_map), Some(ov_map)) = (ext.config.as_object_mut(), ov.as_object())
        {
            for (k, v) in ov_map {
                base_map.insert(k.clone(), v.clone());
            }
        }
        active.push(ext);
    }
    Ok(active)
}

/// Installs a verified package and its complete file set in the same transaction.
#[allow(
    clippy::too_many_arguments,
    reason = "atomic extension upsert writes manifest, flags, pin, config, files, and HLC state together"
)]
pub(super) fn upsert_extension(
    tx: &mut DbTx<'_>,
    package: &Package,
    scope: &str,
    enabled_opt: Option<bool>,
    auto_attach_opt: Option<bool>,
    pin_node_id: Option<&str>,
    config_json: Option<&str>,
) -> Result<()> {
    let manifest = &package.manifest;
    if !matches!(scope, "local" | "cluster") {
        return Err(Error::bad("scope must be 'local' or 'cluster'"));
    }
    let previous: Option<String> = tx
        .prepare_cached("SELECT scope FROM extensions WHERE id=?1")?
        .query_row([&manifest.id], |r| r.get(0))
        .optional()?;
    match (previous.as_deref(), scope) {
        (Some("cluster"), "local") => {
            return Err(Error::conflict(
                "a catalog extension retains its identity; choose a new id for the local copy",
            ));
        }
        (Some("local"), "cluster") => {
            // Only explicitly supplied files become public to catalog peers, including their names.
            tx.prepare_cached("DELETE FROM extension_files WHERE ext_id=?1")?
                .execute([&manifest.id])?;
        }
        _ => (),
    }
    let ts = tx.tick_hlc()?;
    check_package_scope(scope)?;
    let enabled = enabled_opt.unwrap_or(manifest.enabled);
    let auto_attach = auto_attach_opt.unwrap_or(manifest.auto_attach);
    let pin = pin_node_id.unwrap_or("");
    if let Some(cfg) = config_json
        && (cfg.len() > MAX_MANIFEST_BYTES
            || !serde_json::from_str::<Value>(cfg).is_ok_and(|v| v.is_object()))
    {
        return Err(Error::bad("config_json must be valid JSON object"));
    }

    tx.prepare_cached(
        "INSERT INTO extensions(id, scope, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json, deleted, hlc_ts, config_ts)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, coalesce(?8,'{}'), 0, ?9, CASE WHEN ?8 IS NULL THEN '' ELSE ?9 END)
         ON CONFLICT(id) DO UPDATE SET
           scope=excluded.scope,
           content_hash=excluded.content_hash,
           manifest_json=excluded.manifest_json,
           enabled=excluded.enabled,
           auto_attach=excluded.auto_attach,
           pin_node_id=CASE WHEN excluded.pin_node_id != '' THEN excluded.pin_node_id ELSE extensions.pin_node_id END,
           config_json=CASE WHEN ?8 IS NULL AND extensions.deleted=0 AND extensions.scope=excluded.scope
                            THEN extensions.config_json ELSE excluded.config_json END,
           config_ts=CASE WHEN ?8 IS NULL AND extensions.deleted=0 AND extensions.scope=excluded.scope
                          THEN extensions.config_ts ELSE excluded.config_ts END,
           deleted=0,
           hlc_ts=excluded.hlc_ts",
    )?
    .execute(params![
        manifest.id,
        scope,
        package.hash,
        package.manifest_json,
        i64::from(enabled),
        i64::from(auto_attach),
        pin,
        config_json,
        ts,

    ])?;

    replace_files(tx, &manifest.id, scope, &ts, &package.files)?;

    if scope == "cluster" {
        tx.stage_catalog();
    }
    Ok(())
}

use crate::{
    cluster::gov::CapPrimitives,
    delegation::{ActorKind, ExtensionApproval},
};
pub fn extension_caps(ext: &LoadedExtension) -> CapPrimitives {
    CapPrimitives {
        fs: false,
        http: ext.has_perm("http.outbound"),
        proc: ext.has_perm("proc.service"),
        mcp: false,
        mygo_api: ext.has_perm("mygo.api"),
        ext: ext.has_perm("mygo.api"),
    }
}

impl ExtensionApproval for ActorKind {
    fn approved_caps(
        &self,
        conn: &Connection,
        ceiling: &LocalCapCeiling,
        remote: bool,
    ) -> Result<Option<CapPrimitives>> {
        let (ext_id, content_hash, perms): (_, _, &[String]) = match self {
            ActorKind::Extension {
                ext_id,
                content_hash,
                approved_perms,
            } => (ext_id, content_hash, approved_perms),
            ActorKind::ExtIframe {
                ext_id,
                content_hash,
            } => (ext_id, content_hash, &[]),
            _ => return Ok(None),
        };
        let ext = load_extension(conn, ext_id, ceiling)?
            .filter(|e| {
                e.enabled
                    && e.is_trusted()
                    && e.actual_hash == *content_hash
                    && perms.iter().all(|p| e.has_perm(p))
            })
            .ok_or_else(|| Error::forbidden("extension approval changed"))?;
        if matches!(self, ActorKind::ExtIframe { .. })
            && !(ext.has_perm("ui.panel") && ext.has_perm("mygo.api"))
        {
            return Err(Error::forbidden("iframe requires ui.panel and mygo.api"));
        }
        if remote && ext.scope == "local" {
            return Err(Error::forbidden("local extension outside peer scope"));
        }
        Ok(Some(extension_caps(&ext)))
    }
}
