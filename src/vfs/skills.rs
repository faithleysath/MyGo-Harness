use super::*;
use crate::Json;
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, put},
};
use std::collections::BTreeMap;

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
            crate::media::LOCAL_PRINCIPAL,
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

pub fn list_skills(conn: &Connection) -> Result<Vec<SkillSummary>> {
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
    let mut remaining = MAX_METADATA;
    for (name, entries) in groups {
        if let Some(skill) = summarize(conn, &format!("/skills/{name}"), &entries, &mut remaining)?
        {
            out.push(skill);
        }
    }
    Ok(out)
}

pub fn skills_catalog_fingerprint(skills: &[SkillSummary]) -> String {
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
    h.finalize().to_hex().to_string()
}

pub async fn ensure_skills_md_blobs(app: &App) -> Result<()> {
    ensure_for(app, crate::media::LOCAL_PRINCIPAL).await
}

async fn ensure_for(app: &App, principal: &str) -> Result<()> {
    let actor = principal.to_owned();
    let missing = app
        .db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &actor)?;
            let mut refs = Vec::new();
            let mut budget = MAX_METADATA;
            for e in list(&s.conn, "/skills", true)? {
                if e.entry_type == "file"
                    && e.name == "SKILL.md"
                    && e.path.split('/').count() == 4
                    && !e.local_present
                    && (0..=PREFIX as i64).contains(&e.byte_len)
                    && let (Some(rev), Some(hash)) = (e.revision_id, e.content_hash.as_deref())
                    && let Some(left) = budget.checked_sub(e.byte_len as usize)
                {
                    refs.push((rev, blobs::hex_decode_32(hash)?));
                    budget = left;
                }
            }
            Ok(refs)
        })
        .await?;
    for (rev, hash) in missing {
        app.cluster
            .ensure_blob_ref("revision", rev.as_str(), "", hash)
            .await?;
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

async fn index(State(app): State<App>, actor: crate::media::MediaPrincipal) -> Result<Json<Value>> {
    ensure_for(&app, &actor.0).await?;
    let data = app
        .db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &actor.0)?;
            list_skills(&s.conn)
        })
        .await?;
    let fp = skills_catalog_fingerprint(&data);
    Ok(Json(json!({"skills":data,"fingerprint":fp})))
}

async fn get_skill(
    State(app): State<App>,
    actor: crate::media::MediaPrincipal,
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
    actor: crate::media::MediaPrincipal,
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
    actor: crate::media::MediaPrincipal,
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
    actor: crate::media::MediaPrincipal,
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
