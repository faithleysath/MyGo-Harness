use super::*;
use crate::store::Db;
use ::http::StatusCode;
use std::{cell::RefCell, collections::BTreeMap, sync::Arc};

#[derive(Serialize)]
pub struct SkillIssue {
    pub path: String,
    pub entry_id: EntryId,
    pub reason: &'static str,
}

pub struct SkillCatalog {
    pub skills: Vec<SkillSummary>,
    pub conflicts: Vec<SkillIssue>,
    pub fingerprint: String,
    pub(crate) missing: Vec<(RevisionId, [u8; 32])>,
    pub(crate) epoch: i64,
}

#[derive(Default)]
pub(crate) struct SkillCache(RefCell<Option<Arc<SkillCatalog>>>);

impl SkillCache {
    pub(crate) fn install(conn: &Connection) -> Result<Self> {
        conn.execute_batch("CREATE TEMP TABLE skill_epoch(value INTEGER NOT NULL); INSERT INTO skill_epoch VALUES(0)")?;
        for table in ["entries", "entry_heads", "entry_revisions"] {
            for action in ["INSERT", "UPDATE", "DELETE"] {
                let condition = if table == "entries" && action == "UPDATE" {
                    "WHEN OLD.deleted<>NEW.deleted OR OLD.release_through=NEW.release_through"
                } else {
                    ""
                };
                conn.execute_batch(&format!("CREATE TEMP TRIGGER skill_{table}_{action} AFTER {action} ON main.{table} {condition} BEGIN UPDATE skill_epoch SET value=value+1; END"))?;
            }
        }
        conn.execute_batch("CREATE TEMP TRIGGER skill_ready AFTER UPDATE OF ready ON main.blobs
            WHEN OLD.ready=0 AND NEW.ready=1 AND EXISTS(SELECT 1 FROM entry_revisions WHERE blob_hash=NEW.content_hash)
            BEGIN UPDATE skill_epoch SET value=value+1; END")?;
        Ok(Self::default())
    }

    pub(crate) fn epoch(conn: &Connection) -> Result<i64> {
        Ok(conn
            .prepare_cached("SELECT value FROM temp.skill_epoch")?
            .query_row([], |r| r.get(0))?)
    }

    pub(crate) fn for_input(&self, conn: &Connection) -> Result<Option<Arc<SkillCatalog>>> {
        match self.get(conn) {
            Ok(catalog) => Ok(Some(catalog)),
            Err(e)
                if matches!(
                    e.0,
                    StatusCode::BAD_REQUEST | StatusCode::CONFLICT | StatusCode::NOT_FOUND
                ) =>
            {
                tracing::warn!(%e, "skipping unavailable skills catalog");
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    pub(crate) fn get(&self, conn: &Connection) -> Result<Arc<SkillCatalog>> {
        crate::media::require_active_caller(conn, crate::principal::LOCAL_PRINCIPAL)?;
        let epoch = Self::epoch(conn)?;
        if let Some(catalog) = self.0.borrow().as_ref().filter(|c| c.epoch == epoch) {
            return Ok(catalog.clone());
        }
        let catalog = Arc::new(list_skills(conn, epoch)?);
        // A rolled-back savepoint can reuse its epoch. Only publish committed reads.
        if conn.is_autocommit() {
            self.0.replace(Some(catalog.clone()));
        }
        Ok(catalog)
    }
}

const PREFIX: usize = 64 * 1024;
#[derive(Serialize)]
pub struct SkillSummary {
    pub entry_id: EntryId,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub description: String,
    pub path: String,
    pub content_hash: String,
    pub skill_md_hash: String,
    pub updated_at: i64,
    pub files: Vec<String>,
}

fn validate_skill_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
        || !name.as_bytes()[0].is_ascii_alphanumeric()
    {
        return Err(Error::bad("invalid skill name"));
    }
    Ok(())
}

fn meta(text: &str, fallback: &str) -> (Option<String>, String) {
    let text = text.trim_start_matches('\u{feff}');
    let mut name = None;
    let mut description = String::new();
    let mut body = text;
    if let Some(rest) = text
        .strip_prefix("---\n")
        .or_else(|| text.strip_prefix("---\r\n"))
        && let Some((fields, rest)) = rest.split_once("\n---")
    {
        body = rest;
        for line in fields.lines() {
            if let Some((key, v)) = line.trim().split_once(':') {
                let value = v.trim().trim_matches(['\'', '"']).trim();
                if key == "name" && value != fallback && !value.is_empty() {
                    name = Some(value.chars().take(200).collect());
                }
                if key == "description" {
                    description = value.chars().take(1024).collect();
                }
            }
        }
    }
    if description.is_empty() {
        description = body
            .lines()
            .map(|l| l.trim().trim_start_matches('#').trim())
            .find(|l| !l.is_empty())
            .unwrap_or("")
            .chars()
            .take(180)
            .collect();
    }
    (name, description)
}

fn summarize(
    conn: &Connection,
    root: &str,
    entries: &[VfsEntryInfo],
    remaining: &mut usize,
) -> Result<Option<SkillSummary>> {
    let manifest = join(root, "SKILL.md");
    let Some(md) = entries
        .iter()
        .find(|e| e.path == manifest && e.entry_type == "file")
    else {
        return Ok(None);
    };
    let revision = current_revision(md)?;
    let path_prefix = format!("{root}/");
    let name = base_name(root);
    let mut files = Vec::new();
    let mut hash = blake3::Hasher::new();
    let mut updated_at = 0;
    for e in entries.iter().filter(|e| e.entry_type == "file") {
        let rel = e.path.strip_prefix(&path_prefix).unwrap();
        files.push(rel.to_owned());
        updated_at = updated_at.max(e.updated_at);
        hash.update(rel.as_bytes());
        hash.update(b"\0");
        for rev in &e.heads {
            hash.update(rev.as_str().as_bytes());
        }
        if e.heads_truncated {
            hash.update(b"+");
        }
    }
    let max = usize::try_from(md.byte_len)
        .unwrap_or(usize::MAX)
        .min(PREFIX);
    if max > *remaining {
        return Err(Error::bad("skill catalog exceeds its read budget"));
    }
    let source = crate::media::resolve_source(
        conn,
        &crate::media::BlobSource::revision(revision),
        crate::principal::LOCAL_PRINCIPAL,
    )?;
    let (bytes, truncated) = blobs::read_prefix(conn, &source.hash, PREFIX)?
        .ok_or_else(|| Error::conflict("skill manifest unavailable locally"))?;
    *remaining = remaining.saturating_sub(bytes.len());
    let text = match std::str::from_utf8(&bytes) {
        Ok(text) => text,
        // A prefix may end in the middle of a valid multi-byte character.
        Err(e) if truncated && e.error_len().is_none() => {
            std::str::from_utf8(&bytes[..e.valid_up_to()]).expect("valid UTF-8 prefix")
        }
        Err(_) => return Err(Error::bad("invalid UTF-8 skill manifest")),
    };
    if text.contains('\0') {
        return Err(Error::bad("binary skill manifest"));
    }
    let (display_name, description) = meta(text, &name);
    Ok(Some(SkillSummary {
        entry_id: md
            .parent_id
            .ok_or_else(|| Error::conflict("missing skill directory"))?,
        name,
        display_name,
        description,
        path: root.into(),
        content_hash: hash.finalize().to_hex().to_string(),
        skill_md_hash: mygo_base::hex_encode(&source.hash),
        updated_at,
        files,
    }))
}

fn list_skills(conn: &Connection, epoch: i64) -> Result<SkillCatalog> {
    let mut groups: BTreeMap<String, Vec<VfsEntryInfo>> = BTreeMap::new();
    for e in list(conn, "/skills", true)? {
        if e.entry_type != "file" {
            continue;
        }
        let Some((name, _)) = e
            .path
            .strip_prefix("/skills/")
            .and_then(|p| p.split_once('/'))
        else {
            continue;
        };
        if validate_skill_name(name).is_ok() {
            groups.entry(name.into()).or_default().push(e);
        }
    }
    let mut out = Vec::new();
    let mut conflicts = Vec::new();
    let mut missing = Vec::new();
    let mut fetch_budget = MAX_METADATA;
    let mut remaining = MAX_METADATA;
    for (name, entries) in groups {
        let manifest = format!("/skills/{name}/SKILL.md");
        let Some(md) = entries.iter().find(|e| e.path == manifest) else {
            continue;
        };
        let reason = if md.heads.len() > 1 {
            Some("conflicting revisions")
        } else if md.content_hash.is_none() {
            Some("manifest revision unavailable")
        } else {
            None
        };
        if let Some(reason) = reason {
            conflicts.push(SkillIssue {
                path: manifest,
                entry_id: md.entry_id.expect("physical manifest"),
                reason,
            });
            continue;
        }
        if !md.local_present
            && (0..=PREFIX as i64).contains(&md.byte_len)
            && let (Some(rev), Some(hash)) = (md.revision_id, md.content_hash.as_deref())
            && let Some(left) = fetch_budget.checked_sub(md.byte_len as usize)
        {
            missing.push((rev, blobs::hex_decode_32(hash)?));
            fetch_budget = left;
        }
        match summarize(conn, &format!("/skills/{name}"), &entries, &mut remaining) {
            Ok(Some(skill)) => out.push(skill),
            Ok(None) => (),
            Err(e)
                if matches!(
                    e.0,
                    StatusCode::NOT_FOUND | StatusCode::CONFLICT | StatusCode::BAD_REQUEST
                ) =>
            {
                conflicts.push(SkillIssue {
                    path: manifest,
                    entry_id: md.entry_id.expect("physical manifest"),
                    reason: "invalid manifest or catalog limit exceeded",
                });
            }
            Err(e) => return Err(e),
        }
    }
    let fingerprint = skills_catalog_fingerprint(&out, &conflicts);
    Ok(SkillCatalog {
        epoch,
        skills: out,
        conflicts,
        fingerprint,
        missing,
    })
}

fn skills_catalog_fingerprint(skills: &[SkillSummary], conflicts: &[SkillIssue]) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"mygo-skills-v2\0");
    for s in skills {
        for field in [
            s.name.as_str(),
            s.display_name.as_deref().unwrap_or(""),
            &s.description,
            &s.skill_md_hash,
        ] {
            h.update(field.as_bytes());
            h.update(b"\0");
        }
    }
    for c in conflicts {
        h.update(b"conflict\0");
        for field in [&c.path[..], c.entry_id.as_str(), c.reason] {
            h.update(field.as_bytes());
            h.update(b"\0");
        }
    }
    h.finalize().to_hex().to_string()
}

fn one(conn: &Connection, root: &str, entries: &[VfsEntryInfo]) -> Result<SkillSummary> {
    let mut budget = PREFIX;
    summarize(conn, root, entries, &mut budget)?
        .ok_or_else(|| Error::not_found("skill has no SKILL.md"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSkill {
    name: String,
    #[serde(default)]
    description: String,
    content: Option<String>,
    #[serde(default)]
    files: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutFiles {
    files: BTreeMap<String, String>,
    #[serde(default)]
    base_revisions: BTreeMap<String, RevisionId>,
    #[serde(default)]
    delete_missing: bool,
}

async fn prepare_files(files: BTreeMap<String, String>) -> Result<BTreeMap<String, PreparedBlob>> {
    check_count(files.len())?;
    let mut out = BTreeMap::new();
    for (rel, text) in files {
        if rel.is_empty()
            || rel.starts_with('/')
            || normalize_path(&rel)?.strip_prefix('/') != Some(rel.as_str())
        {
            return Err(Error::bad("invalid relative skill path"));
        }
        out.insert(rel, prepare_file(text.into_bytes()).await?);
    }
    Ok(out)
}

impl Db {
    pub async fn ensure_skills(&self, principal: &str) -> Result<()> {
        if !self.presence.has_null_attachments() {
            return Ok(());
        }
        let missing = self.missing_skill_manifests(principal.to_owned()).await?;
        self.fetch_skill_manifests(missing).await;
        Ok(())
    }

    pub(crate) async fn fetch_skill_manifests(&self, missing: Vec<(RevisionId, [u8; 32])>) {
        // Discovery is optional. One shared deadline bounds latency even if
        // every holder is offline. Unavailable manifests remain in the catalog.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            for (rev, hash) in missing {
                if let Err(err) = self.hydrate(hash).await {
                    tracing::debug!(%rev,error=%err,"skill manifest bytes unavailable");
                }
            }
        })
        .await;
    }

    async fn missing_skill_manifests(&self, actor: String) -> Result<Vec<(RevisionId, [u8; 32])>> {
        self.call(move |s| {
            crate::media::require_active_caller(&s.conn, &actor)?;
            Ok(s.skill_cache.get(&s.conn)?.missing.clone())
        })
        .await
    }

    pub async fn skill_catalog(&self, actor: String) -> Result<Arc<SkillCatalog>> {
        self.call(move |s| {
            crate::media::require_active_caller(&s.conn, &actor)?;
            s.skill_cache.get(&s.conn)
        })
        .await
    }

    pub async fn skill_details(&self, name: String, actor: String) -> Result<Value> {
        validate_skill_name(&name)?;
        self.call(move |s| {
            crate::media::require_active_caller(&s.conn, &actor)?;
            let root = format!("/skills/{name}");
            let entries = list(&s.conn, &root, true)?;
            let skill = one(&s.conn, &root, &entries)?;
            let mut files = BTreeMap::new();
            let mut budget = 1024 * 1024;
            for e in entries.iter().filter(|e| e.entry_type == "file") {
                let prefix = if let Some(rev) = e.revision_id {
                    let source = crate::media::resolve_source(&s.conn, &crate::media::BlobSource::revision(rev), &actor)?;
                    blobs::read_prefix(&s.conn, &source.hash, PREFIX.min(budget))?
                } else { None };
                let (text, truncated) = if let Some((bytes, truncated)) = prefix {
                    budget -= bytes.len();
                    (Some(String::from_utf8_lossy(&bytes).into_owned()), truncated)
                } else { (None, true) };
                let mut file = json!({
                    "path": e.path, "entry_id": e.entry_id, "revision_id": e.revision_id, "heads": e.heads,
                    "heads_truncated": e.heads_truncated, "content": text, "truncated": truncated, "content_hash": e.content_hash,
                    "byte_len": e.byte_len,
                });
                if let Some(mime) = &e.mime_type {
                    file["mime_type"] = json!(mime);
                }
                files.insert(&e.path[root.len() + 1..], file);
            }
            Ok(json!({"skill":skill,"files":files}))
        })
        .await
    }

    pub async fn create_skill(&self, req: CreateSkill, actor: String) -> Result<SkillSummary> {
        validate_skill_name(&req.name)?;
        let mut files = req.files;
        files.entry("SKILL.md".into()).or_insert_with(|| {
            req.content.unwrap_or_else(|| {
                format!(
                    "---\nname: {}\ndescription: {}\n---\n\n# {}\n",
                    req.name, req.description, req.name
                )
            })
        });
        let files = prepare_files(files).await?;
        let root = format!("/skills/{}", req.name);
        self.write(
            move |tx| {
                crate::media::require_active_caller(tx, &actor)?;
                if locate(tx.conn, &root)?.is_some() {
                    return Err(Error::conflict("skill directory already exists"));
                }
                for (rel, b) in files {
                    write_prepared_as(tx, &join(&root, &rel), &b, None, &[], &actor)?;
                }
                one(tx.conn, &root, &list(tx.conn, &root, true)?)
            },
            |s, data| {
                s.publish_global("skills.updated", json!({"name":data.name,"op":"create"}));
                Ok(data)
            },
        )
        .await
    }

    pub async fn update_skill_files(
        &self,
        name: String,
        req: PutFiles,
        actor: String,
    ) -> Result<SkillSummary> {
        validate_skill_name(&name)?;
        if req.files.is_empty() {
            return Err(Error::bad("files must not be empty"));
        }
        let files = prepare_files(req.files).await?;
        let root = format!("/skills/{name}");
        self.write(
            move |tx| {
                crate::media::require_active_caller(tx, &actor)?;
                if !stat(tx.conn, &root)?.is_some_and(|e| e.entry_type == "dir") {
                    return Err(Error::not_found("skill directory missing"));
                }
                if req.delete_missing {
                    for e in list(tx.conn, &root, true)?
                        .into_iter()
                        .filter(|e| e.entry_type == "file")
                    {
                        let rel = &e.path[root.len() + 1..];
                        if !files.contains_key(rel) {
                            check_parents(
                                tx,
                                e.entry_id,
                                req.base_revisions.get(rel).copied().as_slice(),
                            )?;
                            remove(tx, &e.path, false)?;
                        }
                    }
                }
                for (rel, b) in files {
                    write_prepared_as(
                        tx,
                        &join(&root, &rel),
                        &b,
                        None,
                        req.base_revisions.get(&rel).copied().as_slice(),
                        &actor,
                    )?;
                }
                one(tx.conn, &root, &list(tx.conn, &root, true)?)
            },
            |s, data| {
                s.publish_global("skills.updated", json!({"name":data.name,"op":"update"}));
                Ok(data)
            },
        )
        .await
    }

    pub async fn delete_skill(
        &self,
        name: String,
        expected_id: Option<EntryId>,
        actor: String,
    ) -> Result<()> {
        validate_skill_name(&name)?;
        let root = format!("/skills/{name}");
        self.write(
            move |tx| {
                crate::media::require_active_caller(tx, &actor)?;
                changes::check_expected_id(tx, &root, expected_id)?;
                remove(tx, &root, true)
            },
            move |s, n| {
                if n > 0 {
                    s.publish_global("skills.updated", json!({"name":name,"op":"delete"}));
                }
                Ok(())
            },
        )
        .await
    }
}
