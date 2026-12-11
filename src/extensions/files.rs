use crate::principal::BlobOwnerKind;
use std::{collections::BTreeMap, sync::OnceLock};

use axum::body::Bytes;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use rusqlite::{Connection, params};
use serde_json::Value;
use tokio::sync::Semaphore;

use super::{
    builtin::{BUILTIN_EXTENSIONS, BuiltinExtension},
    fullstack::mime_for_path,
    registry::{
        ExtensionManifest, LoadedExtension, check_package_scope, validate_file_path,
        validate_manifest,
    },
};
use crate::{App, Error, Result, blobs, store::DbTx};

pub(super) const MAX_FILES: usize = 256;
const MAX_FILE_BYTES: usize = 2 * 1024 * 1024;
const MAX_PACKAGE_BYTES: usize = 8 * 1024 * 1024;
pub(super) const MAX_MANIFEST_BYTES: usize = 64 * 1024;
static PREPARING: Semaphore = Semaphore::const_new(4);
static BUILTIN_HASHES: OnceLock<BTreeMap<&'static str, String>> = OnceLock::new();

#[derive(Debug, Clone, Copy)]
pub struct FileMeta {
    pub hash: [u8; 32],
    pub len: usize,
}

pub(super) enum PackageFile {
    Prepared(blobs::PreparedBlob),
    Local(FileMeta),
}

impl PackageFile {
    fn metadata(&self) -> FileMeta {
        match self {
            Self::Prepared(blob) => FileMeta {
                hash: *blob.hash(),
                len: blob.len(),
            },
            Self::Local(meta) => *meta,
        }
    }
}

pub(super) struct Package {
    pub manifest: ExtensionManifest,
    pub manifest_json: String,
    pub hash: String,
    pub files: BTreeMap<String, PackageFile>,
}

// Every physical hash has already been verified on ingestion. Binding those hashes to their paths
// and lengths lets trust and plan previews verify the exact package without reading any file bytes.
pub(super) fn package_hash<'a>(
    manifest: &str,
    files: impl Iterator<Item = (&'a str, FileMeta)>,
) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"mygo-ext-v2\0");
    hasher.update(&(manifest.len() as u64).to_le_bytes());
    hasher.update(manifest.as_bytes());
    for (path, file) in files {
        hasher.update(&(path.len() as u64).to_le_bytes());
        hasher.update(path.as_bytes());
        hasher.update(&(file.len as u64).to_le_bytes());
        hasher.update(&file.hash);
    }
    hasher.finalize().to_hex().to_string()
}

fn charge_file(total: &mut usize, count: usize, path: &str, bytes: usize) -> Result<()> {
    validate_file_path(path)?;
    if count > MAX_FILES || bytes > MAX_FILE_BYTES {
        return Err(Error::bad(
            "extension exceeds the 256 file or 2 MiB per-file limit",
        ));
    }
    *total = total
        .saturating_add(path.len())
        .saturating_add(bytes)
        .saturating_add(64);
    if *total > MAX_PACKAGE_BYTES {
        return Err(Error::bad("extension package exceeds 8 MiB"));
    }
    Ok(())
}

impl Package {
    pub(super) fn new(manifest_json: String, files: BTreeMap<String, PackageFile>) -> Result<Self> {
        if manifest_json.len() > MAX_MANIFEST_BYTES {
            return Err(Error::bad("extension manifest exceeds 64 KiB"));
        }
        let manifest: ExtensionManifest = serde_json::from_str(&manifest_json)
            .map_err(|e| Error::bad(format!("invalid extension manifest: {e}")))?;
        validate_manifest(&manifest)?;
        let mut total = manifest_json.len();
        for (path, file) in &files {
            charge_file(&mut total, files.len(), path, file.metadata().len)?;
        }
        let hash = package_hash(
            &manifest_json,
            files
                .iter()
                .map(|(path, file)| (path.as_str(), file.metadata())),
        );
        Ok(Self {
            manifest,
            manifest_json,
            files,
            hash,
        })
    }

    pub async fn from_request(
        manifest_json: String,
        files: BTreeMap<String, Value>,
    ) -> Result<Self> {
        if files.len() > MAX_FILES || manifest_json.len() > MAX_MANIFEST_BYTES {
            return Err(Error::bad(
                "extension package exceeds its file or manifest limit",
            ));
        }
        let permit = PREPARING.try_acquire().map_err(|_| {
            Error::new(
                axum::http::StatusCode::TOO_MANY_REQUESTS,
                "extension package workers busy".into(),
            )
        })?;
        let decoded = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut large = BTreeMap::new();
            let mut prepared = BTreeMap::new();
            let mut total = manifest_json.len();
            for (path, value) in files {
                let bytes = match value {
                    Value::String(s) => Bytes::from(s),
                    Value::Object(mut obj) if obj.len() == 1 => {
                        let Some(Value::String(encoded)) = obj.remove("base64") else {
                            return Err(Error::bad("extension file must be text or {base64}"));
                        };
                        if encoded.len() > base64::encoded_len(MAX_FILE_BYTES, true).unwrap() {
                            return Err(Error::bad("extension file exceeds 2 MiB"));
                        }
                        Bytes::from(
                            BASE64_STANDARD
                                .decode(encoded)
                                .map_err(|_| Error::bad(format!("invalid base64 for {path}")))?,
                        )
                    }
                    _ => return Err(Error::bad("extension file must be text or {base64}")),
                };
                charge_file(
                    &mut total,
                    large.len() + prepared.len() + 1,
                    &path,
                    bytes.len(),
                )?;
                if bytes.len() <= 64 * 1024 {
                    prepared.insert(path, PackageFile::Prepared(blobs::prepare_small(bytes)?));
                } else {
                    large.insert(path, bytes);
                }
            }
            Ok((permit, manifest_json, prepared, large))
        })
        .await
        .map_err(|e| Error::internal(format!("extension decoding failed: {e}")))??;
        let (_permit, manifest_json, mut prepared, large) = decoded;
        for (path, bytes) in large {
            prepared.insert(path, PackageFile::Prepared(blobs::prepare(bytes).await?));
        }
        Self::new(manifest_json, prepared)
    }
}

pub(super) async fn prepare_builtin(ext: &BuiltinExtension) -> Result<Package> {
    let mut files = BTreeMap::new();
    for file in ext.files {
        let blob = blobs::prepare(Bytes::from_static(file.content())).await?;
        files.insert(file.path.to_owned(), PackageFile::Prepared(blob));
    }
    Package::new(ext.manifest_json().to_owned(), files)
}

pub(super) async fn prepare_builtins() -> Result<Vec<Package>> {
    let mut packages = Vec::with_capacity(BUILTIN_EXTENSIONS.len());
    let mut hashes = BTreeMap::new();
    for ext in BUILTIN_EXTENSIONS {
        let package = prepare_builtin(ext).await?;
        hashes.insert(ext.id, package.hash.clone());
        packages.push(package);
    }
    BUILTIN_HASHES.get_or_init(|| hashes);
    Ok(packages)
}

pub(super) fn builtin_hash(id: &str) -> Option<&'static str> {
    BUILTIN_HASHES.get()?.get(id).map(String::as_str)
}

pub(super) fn read_metadata(
    conn: &Connection,
    id: &str,
    scope: &str,
    manifest_len: usize,
) -> Result<BTreeMap<String, FileMeta>> {
    let mut files = BTreeMap::new();
    let mut total = manifest_len;
    let mut stmt = conn.prepare_cached(
        "SELECT r.slot,r.blob_hash,r.byte_len FROM blob_refs r JOIN extension_files f ON f.ext_id=r.owner_id AND f.path=r.slot
         WHERE r.owner_kind='ext_file' AND r.owner_id=?1 AND r.scope=?2 AND r.expires_at IS NULL AND f.deleted=0
           AND f.content_hash=r.blob_hash AND f.byte_len=r.byte_len ORDER BY r.slot LIMIT ?3",
    )?;
    let mut rows = stmt.query(params![id, ref_scope(scope), MAX_FILES as i64 + 1])?;
    while let Some(r) = rows.next()? {
        let path: String = r.get(0)?;
        let file = FileMeta {
            hash: r.get(1)?,
            len: r.get::<_, u32>(2)? as usize,
        };
        charge_file(&mut total, files.len() + 1, &path, file.len)?;
        files.insert(path, file);
    }
    Ok(files)
}

fn ref_scope(scope: &str) -> &'static str {
    if scope == "cluster" {
        "catalog"
    } else {
        "local"
    }
}

// Local installs and catalog merges both call this inside the owning DbTx. Child metadata may
// arrive before its parent, in which case it cannot create a readable reference yet.
pub fn sync_file_refs(conn: &Connection, id: &str, path: Option<&str>) -> Result<()> {
    if conn.is_autocommit() {
        return Err(Error::internal(
            "extension file refs require an owner transaction",
        ));
    }
    let mut stmt = if path.is_some() {
        conn.prepare_cached(
            "DELETE FROM blob_refs WHERE owner_kind='ext_file' AND owner_id=?1 AND slot=?2",
        )?
    } else {
        conn.prepare_cached("DELETE FROM blob_refs WHERE owner_kind='ext_file' AND owner_id=?1")?
    };
    if let Some(path) = path {
        stmt.execute(params![id, path])?;
    } else {
        stmt.execute([id])?;
    }
    let sql = if path.is_some() {
        "SELECT f.path, f.content_hash, f.byte_len, e.scope FROM extension_files f JOIN extensions e ON e.id=f.ext_id
         WHERE f.ext_id=?1 AND f.path=?2 AND f.deleted=0 AND e.deleted=0"
    } else {
        "SELECT f.path, f.content_hash, f.byte_len, e.scope FROM extension_files f JOIN extensions e ON e.id=f.ext_id
         WHERE f.ext_id=?1 AND f.deleted=0 AND e.deleted=0 LIMIT ?2"
    };
    let mut files = conn.prepare_cached(sql)?;
    let mut rows = if let Some(path) = path {
        files.query(params![id, path])?
    } else {
        files.query(params![id, MAX_FILES as i64 + 1])?
    };
    let mut insert = conn.prepare_cached(
        "INSERT INTO blob_refs(owner_kind,owner_id,slot,blob_hash,byte_len,mime_type,filename,scope,created_at)
         VALUES('ext_file',?1,?2,?3,?4,?5,?6,?7,?8)",
    )?;
    let now = crate::utc::now_ms();
    let (mut count, mut total) = if path.is_some() {
        conn.prepare_cached("SELECT count(*),coalesce(sum(byte_len+length(CAST(slot AS BLOB))+64),0) FROM (
            SELECT byte_len,slot FROM blob_refs WHERE owner_kind='ext_file' AND owner_id=?1 LIMIT ?2)")?
            .query_row(params![id,MAX_FILES as i64+1], |r|Ok((r.get::<_,u32>(0)? as usize,r.get::<_,u32>(1)? as usize)))?
    } else {
        (0, 0)
    };
    let manifest_bytes: u32 = conn.prepare_cached("SELECT coalesce((SELECT length(CAST(manifest_json AS BLOB)) FROM extensions WHERE id=?1),0)")?
        .query_row([id], |r|r.get(0))?;
    total += manifest_bytes as usize;
    while let Some(r) = rows.next()? {
        let path: String = r.get(0)?;
        let hash: [u8; 32] = r.get(1)?;
        let len = r.get::<_, u32>(2)?;
        count += 1;
        charge_file(&mut total, count, &path, len as usize)?;
        let scope: String = r.get(3)?;
        let filename = path.rsplit('/').next().unwrap_or(&path);
        insert.execute(params![
            id,
            path,
            &hash[..],
            len,
            mime_for_path(&path),
            filename,
            ref_scope(&scope),
            now
        ])?;
    }
    Ok(())
}

pub(super) fn replace_files(
    tx: &mut DbTx<'_>,
    id: &str,
    scope: &str,
    ts: &str,
    files: &BTreeMap<String, PackageFile>,
) -> Result<()> {
    let paths = tx
        .prepare_cached("SELECT path FROM extension_files WHERE ext_id=?1 AND deleted=0 LIMIT ?2")?
        .query_map(params![id, MAX_FILES as i64 + 1], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if paths.len() > MAX_FILES {
        return Err(Error::bad("extension has too many files"));
    }
    for path in paths {
        if files.contains_key(&path) {
            continue;
        }
        check_package_scope(scope)?;
        tx.prepare_cached(
            "UPDATE extension_files SET deleted=1, hlc_ts=?3 WHERE ext_id=?1 AND path=?2",
        )?
        .execute(params![id, path, ts])?;
    }
    for (path, file) in files {
        let FileMeta { hash, len } = file.metadata();
        match file {
            PackageFile::Prepared(blob) => {
                blobs::store_prepared(tx, blob)?;
            }
            PackageFile::Local(_) if !blobs::blob_present(tx, &hash, Some(len as i64))? => {
                return Err(Error::conflict("package file bytes unavailable locally"));
            }
            PackageFile::Local(_) => (),
        }
        check_package_scope(scope)?;
        tx.prepare_cached("INSERT INTO extension_files(ext_id,path,content_hash,byte_len,deleted,hlc_ts)
            VALUES(?1,?2,?3,?4,0,?5) ON CONFLICT(ext_id,path) DO UPDATE SET
            content_hash=excluded.content_hash,byte_len=excluded.byte_len,deleted=0,hlc_ts=excluded.hlc_ts")?
            .execute(params![id,path,&hash[..],len as i64,ts])?;
    }
    sync_file_refs(tx, id, None)
}

pub(super) fn check_file_reader(conn: &Connection, principal: &str, scope: &str) -> Result<()> {
    if (principal.starts_with("peer:")
        || crate::delegation::current().is_ok_and(|ctx| ctx.is_remote()))
        && scope != "cluster"
    {
        return Err(Error::forbidden("extension files are local to this node"));
    }
    blobs::require_catalog_read(conn, principal)
}

impl LoadedExtension {
    pub(super) async fn read_file(&self, app: &App, path: &str, principal: &str) -> Result<Bytes> {
        let file = *self
            .files
            .get(path)
            .ok_or_else(|| Error::not_found("extension file not found"))?;
        let read = || {
            let id = self.id.clone();
            let scope = self.scope.clone();
            let package_hash = self.content_hash.clone();
            let path = path.to_owned();
            let principal = principal.to_owned();
            app.db.call(move |s| {
                check_file_reader(&s.conn, &principal, &scope)?;
                let live = s.conn.prepare_cached(
                    "SELECT 1 FROM blob_refs r JOIN extensions e ON e.id=r.owner_id
                     JOIN extension_files f ON f.ext_id=e.id AND f.path=r.slot
                     WHERE r.owner_kind='ext_file' AND r.owner_id=?1 AND r.slot=?2 AND r.blob_hash=?3 AND r.byte_len=?4
                       AND r.scope=?5 AND r.expires_at IS NULL AND e.scope=?6 AND e.content_hash=?7 AND e.deleted=0
                       AND f.deleted=0 AND f.content_hash=r.blob_hash AND f.byte_len=r.byte_len",
                )?.exists(params![id,path,&file.hash[..],file.len as i64,ref_scope(&scope),scope,package_hash])?;
                if !live { return Err(Error::conflict("extension file changed during read")); }
                let bytes = blobs::read_exact_bounded(&s.conn, &file.hash, file.len)?;
                if bytes.as_ref().is_some_and(|data| data.len() != file.len) { return Err(Error::conflict("extension file length mismatch")); }
                Ok(bytes)
            })
        };
        if let Some(bytes) = read().await? {
            return Ok(bytes);
        }
        if self.scope == "cluster" {
            app.cluster
                .ensure_blob_ref(BlobOwnerKind::ExtFile, &self.id, path, file.hash)
                .await?;
            if let Some(bytes) = read().await? {
                return Ok(bytes);
            }
        }
        Err(Error::not_found("extension file bytes unavailable"))
    }

    pub(super) async fn read_files(
        &self,
        app: &App,
        principal: &str,
    ) -> Result<BTreeMap<String, Bytes>> {
        let mut files = BTreeMap::new();
        for path in self.files.keys() {
            files.insert(path.clone(), self.read_file(app, path, principal).await?);
        }
        Ok(files)
    }
}
