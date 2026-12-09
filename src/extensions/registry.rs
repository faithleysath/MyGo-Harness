use std::collections::{BTreeMap, HashSet};

use base64::prelude::{BASE64_STANDARD, Engine as _};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    Error, Result,
    cluster::{gov::LocalCapCeiling, ledger::next_catalog_rev},
    id::BranchId,
    store::DbTx,
};

use super::builtin::{BUILTIN_EXTENSIONS, BuiltinExtension, find_builtin};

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
    #[serde(default, alias = "enabled_default")]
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

pub fn validate_ext_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        || !id.as_bytes()[0].is_ascii_alphanumeric()
    {
        return Err(Error::bad(
            "ext_id must be 1..=64 chars of lowercase [a-z0-9-_] starting with alphanumeric",
        ));
    }
    Ok(())
}

pub fn validate_file_path(path: &str) -> Result<()> {
    if path.is_empty()
        || path.len() > 256
        || path.starts_with('/')
        || path.contains('\\')
        || path.contains('\0')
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

/// Deterministic content-addressed BLAKE3 hash over canonical `manifest_json` + lexicographically
/// sorted `(path, content)` entries.
pub fn compute_content_hash(manifest_json: &str, files: &BTreeMap<String, Vec<u8>>) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"mygo-ext-v1\0manifest\0");
    hasher.update(&(manifest_json.len() as u64).to_le_bytes());
    hasher.update(manifest_json.as_bytes());
    for (path, bytes) in files {
        hasher.update(b"\0file\0");
        hasher.update(&(path.len() as u64).to_le_bytes());
        hasher.update(path.as_bytes());
        hasher.update(b"\0");
        hasher.update(&(bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    }
    hasher.finalize().to_hex().to_string()
}

pub fn builtin_content_hash(b: &BuiltinExtension) -> String {
    let mut map = BTreeMap::new();
    for f in b.files {
        map.insert(f.path.to_owned(), f.content().to_vec());
    }
    compute_content_hash(b.manifest_json(), &map)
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
    pub manifest: ExtensionManifest,
    pub manifest_json: String,
    pub enabled: bool,
    pub auto_attach: bool,
    pub pin_node_id: String,
    pub config: Value,
    pub files: BTreeMap<String, Vec<u8>>,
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

    pub fn file_utf8(&self, path: &str) -> Option<String> {
        self.files
            .get(path)
            .and_then(|b| std::str::from_utf8(b).ok().map(str::to_owned))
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
            config: ext.config.clone(),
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
        perms.remove("codemode.module");
    }
}

pub(super) fn encode_file_value(bytes: &[u8]) -> Value {
    match std::str::from_utf8(bytes) {
        Ok(s) => Value::String(s.to_owned()),
        Err(_) => json!({ "base64": BASE64_STANDARD.encode(bytes) }),
    }
}

pub(super) fn decode_file_map(
    files: &BTreeMap<String, Value>,
) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut out = BTreeMap::new();
    for (path, v) in files {
        validate_file_path(path)?;
        let bytes = match v {
            Value::String(s) => s.as_bytes().to_vec(),
            Value::Object(map) if map.get("base64").and_then(Value::as_str).is_some() => {
                BASE64_STANDARD
                    .decode(map["base64"].as_str().unwrap())
                    .map_err(|e| Error::bad(format!("invalid base64 for {path}: {e}")))?
            }
            _ => {
                return Err(Error::bad(format!(
                    "file {path} must be a UTF-8 string or {{ base64 }}"
                )));
            }
        };
        out.insert(path.clone(), bytes);
    }
    Ok(out)
}

pub(super) fn scope_sync_rev(conn: &Connection, scope: &str) -> Result<i64> {
    if scope == "cluster" {
        next_catalog_rev(conn)
    } else {
        Ok(0)
    }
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
    if let Some(b) = find_builtin(ext_id)
        && builtin_content_hash(b) == actual_hash
    {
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

fn write_builtin(
    tx: &mut DbTx<'_>,
    b: &BuiltinExtension,
    manifest: &ExtensionManifest,
    manifest_json: &str,
    hash: &str,
    reset: bool,
) -> Result<()> {
    let ts = tx.tick_hlc()?;
    let upsert_sql = if reset {
        "INSERT INTO extensions(id, scope, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json, deleted, hlc_ts, sync_rev)
         VALUES(?1, 'local', ?2, ?3, ?4, ?5, '', '{}', 0, ?6, 0)
         ON CONFLICT(id) DO UPDATE SET
           scope='local',
           content_hash=excluded.content_hash,
           manifest_json=excluded.manifest_json,
           enabled=excluded.enabled,
           auto_attach=excluded.auto_attach,
           config_json='{}',
           deleted=0,
           hlc_ts=excluded.hlc_ts,
           sync_rev=0"
    } else {
        "INSERT INTO extensions(id, scope, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json, deleted, hlc_ts, sync_rev)
         VALUES(?1, 'local', ?2, ?3, ?4, ?5, '', '{}', 0, ?6, 0)
         ON CONFLICT(id) DO UPDATE SET
           content_hash=excluded.content_hash,
           manifest_json=excluded.manifest_json,
           deleted=0,
           hlc_ts=excluded.hlc_ts"
    };
    tx.prepare_cached(upsert_sql)?.execute(params![
        b.id,
        hash,
        manifest_json,
        i64::from(manifest.enabled),
        i64::from(manifest.auto_attach),
        ts
    ])?;

    tx.prepare_cached("DELETE FROM extension_files WHERE ext_id=?1")?
        .execute([b.id])?;
    for f in b.files {
        let bytes = f.content();
        let file_hash = crate::blobs::store_bytes(tx, bytes)?;
        tx.prepare_cached(
            "INSERT INTO extension_files(ext_id, path, content_hash, byte_len, local_present, deleted, hlc_ts, sync_rev)
             VALUES(?1, ?2, ?3, ?4, 1, 0, ?5, 0)",
        )?
        .execute(params![b.id, f.path, file_hash.as_slice(), bytes.len() as i64, ts])?;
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
    .execute(params![b.id, hash, perms_json, now])?;
    Ok(())
}

/// Seeds built-in JS extensions on daemon startup (or upgrades untouched builtins when binary updates).
/// If a user has overridden or explicitly deleted a builtin extension, their choice is preserved.
pub fn ensure_builtins_seeded(tx: &mut DbTx<'_>) -> Result<()> {
    for b in BUILTIN_EXTENSIONS {
        let hash = builtin_content_hash(b);
        let manifest_json = b.manifest_json();
        let manifest: ExtensionManifest = serde_json::from_str(manifest_json)
            .map_err(|e| Error::internal(format!("invalid builtin manifest {}: {e}", b.id)))?;
        validate_manifest(&manifest)?;

        let existing: Option<(String, i64)> = tx
            .prepare_cached("SELECT content_hash, deleted FROM extensions WHERE id=?1")?
            .query_row([b.id], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;

        let should_seed = match existing {
            None => true,
            Some((_, deleted)) if deleted != 0 => false,
            Some((old_hash, _)) => {
                // Only auto-refresh if previously marked builtin in local_ext_trust and hash changed.
                let prev_builtin: Option<String> = tx
                    .prepare_cached("SELECT approved_by FROM local_ext_trust WHERE ext_id=?1")?
                    .query_row([b.id], |r| r.get(0))
                    .optional()?;
                prev_builtin.as_deref() == Some("builtin") && old_hash != hash
            }
        };

        if should_seed {
            write_builtin(tx, b, &manifest, manifest_json, &hash, false)?;
        }
    }
    Ok(())
}

/// Restores a built-in extension back to its embedded factory copy.
pub fn reset_builtin(tx: &mut DbTx<'_>, ext_id: &str) -> Result<String> {
    let b = find_builtin(ext_id)
        .ok_or_else(|| Error::bad(format!("{ext_id} is not a built-in extension")))?;
    let hash = builtin_content_hash(b);
    let manifest_json = b.manifest_json();
    let manifest: ExtensionManifest = serde_json::from_str(manifest_json)
        .map_err(|e| Error::internal(format!("invalid builtin manifest: {e}")))?;
    write_builtin(tx, b, &manifest, manifest_json, &hash, true)?;
    Ok(hash)
}

pub fn load_extension(
    conn: &Connection,
    ext_id: &str,
    ceiling: &LocalCapCeiling,
) -> Result<Option<LoadedExtension>> {
    let row: Option<(String, String, String, i64, i64, String, String)> = conn
        .prepare_cached(
            "SELECT scope, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json
             FROM extensions WHERE id=?1 AND deleted=0",
        )?
        .query_row([ext_id], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
            ))
        })
        .optional()?;
    let Some((scope, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json)) =
        row
    else {
        return Ok(None);
    };

    let manifest: ExtensionManifest = serde_json::from_str(&manifest_json)
        .map_err(|e| Error::internal(format!("corrupt manifest for {ext_id}: {e}")))?;

    let mut files = BTreeMap::new();
    {
        let mut stmt = conn.prepare_cached(
            "SELECT f.path, b.data
             FROM extension_files f
             LEFT JOIN blobs b ON b.content_hash = f.content_hash
             WHERE f.ext_id=?1 AND f.deleted=0
             ORDER BY f.path",
        )?;
        let mut rows = stmt.query([ext_id])?;
        while let Some(r) = rows.next()? {
            let path: String = r.get(0)?;
            if let Some(bytes) = r.get::<_, Option<Vec<u8>>>(1)? {
                files.insert(path, bytes);
            }
        }
    }

    let actual_hash = compute_content_hash(&manifest_json, &files);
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
        manifest,
        manifest_json,
        enabled: enabled != 0,
        auto_attach: auto_attach != 0,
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
    let mut ids = Vec::new();
    {
        let mut stmt =
            conn.prepare_cached("SELECT id FROM extensions WHERE deleted=0 ORDER BY id ASC")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            ids.push(r.get::<_, String>(0)?);
        }
    }
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        if let Some(ext) = load_extension(conn, &id, ceiling)? {
            out.push(ext);
        }
    }
    Ok(out)
}

/// Resolves enabled + trusted extensions attached to a given branch, applying per-branch overrides
/// from `branches.attached_extensions_json` (supports `["ext_id"]` or
/// `[{"id":"ext_id","enabled":true|false,"config":{...}}]`).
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
    let mut config_overrides: BTreeMap<String, Value> = BTreeMap::new();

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
                if let Some(cfg) = obj.get("config")
                    && cfg.is_object()
                {
                    config_overrides.insert(id.to_owned(), cfg.clone());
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
        if let Some(ov) = config_overrides.get(&ext.id)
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

/// Inserts or updates an extension package in DB (computes deterministic BLAKE3 content_hash,
/// writes file bytes into unified `blobs`). Does NOT auto-approve; caller must approve separately
/// via local trust or Admin governance.
#[allow(
    clippy::too_many_arguments,
    reason = "atomic extension upsert writes manifest, flags, pin, config, files, and HLC state together"
)]
pub fn upsert_extension(
    tx: &mut DbTx<'_>,
    manifest: &ExtensionManifest,
    manifest_json: &str,
    files: &BTreeMap<String, Vec<u8>>,
    scope: &str,
    enabled_opt: Option<bool>,
    auto_attach_opt: Option<bool>,
    pin_node_id: Option<&str>,
    config_json: Option<&str>,
) -> Result<String> {
    validate_manifest(manifest)?;
    if !matches!(scope, "local" | "cluster") {
        return Err(Error::bad("scope must be 'local' or 'cluster'"));
    }
    for (p, bytes) in files {
        validate_file_path(p)?;
        if bytes.len() > 2 * 1024 * 1024 {
            return Err(Error::bad(format!(
                "extension file {p} exceeds 2 MiB limit"
            )));
        }
    }
    let content_hash = compute_content_hash(manifest_json, files);
    let ts = tx.tick_hlc()?;
    let rev = scope_sync_rev(tx, scope)?;
    let enabled = enabled_opt.unwrap_or(manifest.enabled);
    let auto_attach = auto_attach_opt.unwrap_or(manifest.auto_attach);
    let pin = pin_node_id.unwrap_or("");
    let cfg = config_json.unwrap_or("{}");
    if serde_json::from_str::<Value>(cfg).is_err_and(|_| true) {
        return Err(Error::bad("config_json must be valid JSON object"));
    }

    tx.prepare_cached(
        "INSERT INTO extensions(id, scope, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json, deleted, hlc_ts, sync_rev)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 0, ?9, ?10)
         ON CONFLICT(id) DO UPDATE SET
           scope=excluded.scope,
           content_hash=excluded.content_hash,
           manifest_json=excluded.manifest_json,
           enabled=excluded.enabled,
           auto_attach=excluded.auto_attach,
           pin_node_id=CASE WHEN excluded.pin_node_id != '' THEN excluded.pin_node_id ELSE extensions.pin_node_id END,
           config_json=excluded.config_json,
           deleted=0,
           hlc_ts=excluded.hlc_ts,
           sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        manifest.id,
        scope,
        content_hash,
        manifest_json,
        i64::from(enabled),
        i64::from(auto_attach),
        pin,
        cfg,
        ts,
        rev
    ])?;

    // Mark removed files deleted (preserving tombstone sync for cluster scope) and upsert current files.
    let mut existing_paths = Vec::new();
    {
        let mut stmt =
            tx.prepare_cached("SELECT path FROM extension_files WHERE ext_id=?1 AND deleted=0")?;
        let mut rows = stmt.query([&manifest.id])?;
        while let Some(r) = rows.next()? {
            existing_paths.push(r.get::<_, String>(0)?);
        }
    }
    let empty_hash = *blake3::hash(b"").as_bytes();
    for old_path in existing_paths {
        if !files.contains_key(&old_path) {
            let frev = scope_sync_rev(tx, scope)?;
            tx.prepare_cached(
                "UPDATE extension_files SET deleted=1, content_hash=?3, byte_len=0, local_present=1, hlc_ts=?4, sync_rev=?5
                 WHERE ext_id=?1 AND path=?2",
            )?
            .execute(params![manifest.id, old_path, empty_hash.as_slice(), ts, frev])?;
        }
    }

    for (path, bytes) in files {
        let file_hash = crate::blobs::store_bytes(tx, bytes)?;
        let frev = scope_sync_rev(tx, scope)?;
        tx.prepare_cached(
            "INSERT INTO extension_files(ext_id, path, content_hash, byte_len, local_present, deleted, hlc_ts, sync_rev)
             VALUES(?1, ?2, ?3, ?4, 1, 0, ?5, ?6)
             ON CONFLICT(ext_id, path) DO UPDATE SET
               content_hash=excluded.content_hash,
               byte_len=excluded.byte_len,
               local_present=1,
               deleted=0,
               hlc_ts=excluded.hlc_ts,
               sync_rev=excluded.sync_rev",
        )?
        .execute(params![
            manifest.id,
            path,
            file_hash.as_slice(),
            bytes.len() as i64,
            ts,
            frev
        ])?;
    }

    if scope == "cluster" {
        tx.stage_catalog();
    }
    Ok(content_hash)
}
