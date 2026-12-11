use super::*;
use crate::Json;
use crate::principal::BlobOwnerKind;
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, put},
};
use std::{cell::RefCell, collections::BTreeMap, sync::Arc};

#[derive(Serialize)]
pub(crate) struct SkillIssue {
    pub path: String,
    pub entry_id: EntryId,
    pub reason: &'static str,
}

pub(crate) struct SkillCatalog {
    pub skills: Vec<SkillSummary>,
    pub conflicts: Vec<SkillIssue>,
    pub fingerprint: String,
    missing: Vec<(RevisionId, [u8; 32])>,
}

#[derive(Default)]
pub(crate) struct SkillCache(RefCell<Option<(i64, Arc<SkillCatalog>)>>);

impl SkillCache {
    pub fn install(conn: &Connection) -> Result<Self> {
        conn.execute_batch("CREATE TEMP TABLE skill_epoch(value INTEGER NOT NULL); INSERT INTO skill_epoch VALUES(0)")?;
        for table in [
            "entries",
            "entry_heads",
            "entry_revisions",
            "blob_refs",
            "blobs",
        ] {
            for action in ["INSERT", "UPDATE", "DELETE"] {
                let row = if action == "DELETE" { "OLD" } else { "NEW" };
                let condition = match table {
                    "blob_refs" => format!("WHEN {row}.owner_kind='revision'"),
                    "blobs" => format!(
                        "WHEN EXISTS(SELECT 1 FROM blob_refs WHERE blob_hash={row}.content_hash AND owner_kind='revision')"
                    ),
                    _ => String::new(),
                };
                conn.execute_batch(&format!("CREATE TEMP TRIGGER skill_{table}_{action} AFTER {action} ON main.{table} {condition} BEGIN UPDATE skill_epoch SET value=value+1; END"))?;
            }
        }
        Ok(Self::default())
    }

    pub fn get(&self, conn: &Connection) -> Result<Arc<SkillCatalog>> {
        blobs::require_workspace_read(conn, crate::principal::LOCAL_PRINCIPAL)?;
        let epoch = conn
            .prepare_cached("SELECT value FROM temp.skill_epoch")?
            .query_row([], |r| r.get(0))?;
        if let Some((_, catalog)) = self.0.borrow().as_ref().filter(|(n, _)| *n == epoch) {
            return Ok(catalog.clone());
        }
        let catalog = Arc::new(list_skills(conn)?);
        // A rolled-back savepoint can reuse its epoch. Only publish committed reads.
        if conn.is_autocommit() {
            self.0.replace(Some((epoch, catalog.clone())));
        }
        Ok(catalog)
    }
}

const PREFIX: usize = 64 * 1024;
#[derive(Serialize)]
pub struct SkillSummary {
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
    let Some(hex) = md.content_hash.as_ref() else {
        return Err(conflict(md.entry_id, &md.heads, md.heads_truncated));
    };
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
    let bytes = if md.local_present {
        let source = blobs::resolve_source(
            conn,
            &blobs::BlobSource::revision(current_revision(md)?),
            crate::principal::LOCAL_PRINCIPAL,
        )?;
        blobs::read_prefix(conn, &source.hash, PREFIX)?.map_or_else(Bytes::new, |(b, _)| b)
    } else {
        Bytes::new()
    };
    *remaining = remaining.saturating_sub(bytes.len());
    let (display_name, description) = meta(&String::from_utf8_lossy(&bytes), &name);
    Ok(Some(SkillSummary {
        name,
        display_name,
        description,
        path: root.into(),
        content_hash: hash.finalize().to_hex().to_string(),
        skill_md_hash: hex.clone(),
        updated_at,
        files,
    }))
}

fn list_skills(conn: &Connection) -> Result<SkillCatalog> {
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
        } else if md.meta_json.is_null() || md.content_hash.is_none() {
            Some("invalid manifest metadata")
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
                    reason: "manifest cannot be read within catalog limits",
                });
            }
            Err(e) => return Err(e),
        }
    }
    let fingerprint = skills_catalog_fingerprint(&out, &conflicts);
    Ok(SkillCatalog {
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

pub async fn ensure_skills_md_blobs(app: &App) -> Result<()> {
    ensure_for(app, crate::principal::LOCAL_PRINCIPAL).await
}

async fn ensure_for(app: &App, principal: &str) -> Result<()> {
    let actor = principal.to_owned();
    let missing = app
        .db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &actor)?;
            Ok(s.skill_cache.get(&s.conn)?.missing.clone())
        })
        .await?;
    for (rev, hash) in missing {
        if let Err(err) = app
            .cluster
            .ensure_blob_ref(BlobOwnerKind::Revision, rev.as_str(), "", hash)
            .await
        {
            tracing::debug!(%rev, error=%err, "skill manifest bytes unavailable");
        }
    }
    Ok(())
}

fn one(conn: &Connection, root: &str, entries: &[VfsEntryInfo]) -> Result<SkillSummary> {
    let mut budget = PREFIX;
    summarize(conn, root, entries, &mut budget)?
        .ok_or_else(|| Error::not_found("skill has no SKILL.md"))
}

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/skills", get(index).post(create))
        .route("/skills/{name}", get(get_skill).delete(delete))
        .route("/skills/{name}/files", put(put_files))
}

async fn index(
    State(app): State<App>,
    actor: crate::principal::MediaPrincipal,
) -> Result<Json<Value>> {
    ensure_for(&app, &actor.0).await?;
    let data = app
        .db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &actor.0)?;
            s.skill_cache.get(&s.conn)
        })
        .await?;
    Ok(Json(
        json!({"skills":data.skills,"conflicts":data.conflicts,"fingerprint":data.fingerprint}),
    ))
}

async fn get_skill(
    State(app): State<App>,
    actor: crate::principal::MediaPrincipal,
    Path(name): Path<String>,
) -> Result<Json<Value>> {
    validate_skill_name(&name)?;
    let result=app.db.call(move|s|{
        blobs::require_workspace_read(&s.conn,&actor.0)?;
        let root=format!("/skills/{name}");
        let entries=list(&s.conn,&root,true)?;
        let skill=one(&s.conn,&root,&entries)?;
        let mut files=BTreeMap::new();
        let mut budget=1024*1024;
        for e in entries.iter().filter(|e|e.entry_type=="file"){
            let prefix=if let Some(rev)=e.revision_id {
                let source=blobs::resolve_source(&s.conn,&blobs::BlobSource::revision(rev),&actor.0)?;
                blobs::read_prefix(&s.conn,&source.hash,PREFIX.min(budget))?
            } else {None};
            let (text,truncated) = if let Some((bytes,truncated))=prefix {
                budget-=bytes.len();
                (Some(String::from_utf8_lossy(&bytes).into_owned()),truncated)
            } else {(None,true)};
            files.insert(&e.path[root.len()+1..],json!({
                "path": e.path, "entry_id": e.entry_id, "revision_id": e.revision_id, "heads": e.heads,
                "heads_truncated": e.heads_truncated, "content": text, "truncated": truncated, "content_hash": e.content_hash,
                "byte_len": e.byte_len, "mime_type": e.mime_type,
            }));
        }
        Ok(json!({"skill":skill,"files":files}))
    }).await?;
    Ok(Json(result))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateSkill {
    name: String,
    #[serde(default)]
    description: String,
    content: Option<String>,
    #[serde(default)]
    files: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PutFiles {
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

async fn create(
    State(app): State<App>,
    actor: crate::principal::MediaPrincipal,
    Json(req): Json<CreateSkill>,
) -> Result<(StatusCode, Json<SkillSummary>)> {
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
    let data = app
        .db
        .write(
            move |tx| {
                blobs::require_workspace_write(tx, &actor.0)?;
                if locate(tx.conn, &root)?.is_some() {
                    return Err(Error::conflict("skill directory already exists"));
                }
                for (rel, b) in files {
                    write_prepared_as(tx, &join(&root, &rel), &b, None, &[], &actor.0)?;
                }
                one(tx.conn, &root, &list(tx.conn, &root, true)?)
            },
            |s, data| {
                s.publish_global("skills.updated", json!({"name":data.name,"op":"create"}));
                Ok(data)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(data)))
}

async fn put_files(
    State(app): State<App>,
    Path(name): Path<String>,
    actor: crate::principal::MediaPrincipal,
    Json(req): Json<PutFiles>,
) -> Result<Json<SkillSummary>> {
    validate_skill_name(&name)?;
    if req.files.is_empty() {
        return Err(Error::bad("files must not be empty"));
    }
    let files = prepare_files(req.files).await?;
    let root = format!("/skills/{name}");
    let skill = app
        .db
        .write(
            move |tx| {
                blobs::require_workspace_read(tx, &actor.0)?;
                blobs::require_workspace_write(tx, &actor.0)?;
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
                        &actor.0,
                    )?;
                }
                one(tx.conn, &root, &list(tx.conn, &root, true)?)
            },
            |s, data| {
                s.publish_global("skills.updated", json!({"name":data.name,"op":"update"}));
                Ok(data)
            },
        )
        .await?;
    Ok(Json(skill))
}

async fn delete(
    State(app): State<App>,
    actor: crate::principal::MediaPrincipal,
    Path(name): Path<String>,
) -> Result<StatusCode> {
    validate_skill_name(&name)?;
    let root = format!("/skills/{name}");
    app.db
        .write(
            move |tx| {
                blobs::require_workspace_write(tx, &actor.0)?;
                remove(tx, &root, true)
            },
            move |s, n| {
                if n > 0 {
                    s.publish_global("skills.updated", json!({"name":name,"op":"delete"}));
                }
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
