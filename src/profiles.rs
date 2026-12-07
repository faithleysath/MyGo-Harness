use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Json, 
    App, Error, Result,
    cluster::ledger::next_catalog_rev,
    id::{ContextNodeId, ModelId, ProfileId, SessionId},
    store::DbTx,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProfileSystemBlock {
    #[serde(default)]
    pub title: String,
    pub text: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProfileContentBlock {
    #[serde(default)]
    pub title: String,
    pub content: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Profile {
    pub id: ProfileId,
    pub name: String,
    pub description: String,
    pub model_id: ModelId,
    pub reasoning_effort: Option<String>,
    pub cache_ttl: Option<String>,
    pub system_blocks: Vec<ProfileSystemBlock>,
    pub content_blocks: Vec<ProfileContentBlock>,
    pub extensions: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateProfileReq {
    name: String,
    #[serde(default)]
    description: String,
    model_id: ModelId,
    #[serde(default)]
    reasoning_effort: Option<String>,
    #[serde(default)]
    cache_ttl: Option<String>,
    #[serde(default)]
    system_blocks: Vec<ProfileSystemBlock>,
    #[serde(default)]
    content_blocks: Vec<ProfileContentBlock>,
    #[serde(default)]
    extensions: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchProfileReq {
    name: Option<String>,
    description: Option<String>,
    model_id: Option<ModelId>,
    reasoning_effort: Option<Option<String>>,
    cache_ttl: Option<Option<String>>,
    system_blocks: Option<Vec<ProfileSystemBlock>>,
    content_blocks: Option<Vec<ProfileContentBlock>>,
    extensions: Option<Vec<Value>>,
}

fn validate_profile_fields(
    conn: &Connection,
    name: &str,
    description: &str,
    model_id: ModelId,
    reasoning_effort: Option<&str>,
    cache_ttl: Option<&str>,
    system_blocks: &[ProfileSystemBlock],
    content_blocks: &[ProfileContentBlock],
    extensions: &[Value],
) -> Result<()> {
    if name.trim().is_empty() || name.len() > 128 || name.contains('\0') {
        return Err(Error::bad(
            "profile name must be nonempty and at most 128 bytes",
        ));
    }
    if description.len() > 2048 || description.contains('\0') {
        return Err(Error::bad("profile description exceeds 2048 bytes"));
    }
    let (modalities, efforts, cache_ttls, protocol) =
        crate::catalog::available_capabilities(conn, model_id)?;
    if let Some(effort) = reasoning_effort
        && !efforts
            .as_array()
            .is_some_and(|opts| opts.iter().any(|v| v.as_str() == Some(effort)))
    {
        return Err(Error::bad(format!(
            "model {model_id} does not support effort {effort}; available: {efforts}"
        )));
    }
    if let Some(ttl) = cache_ttl
        && !cache_ttls
            .as_array()
            .is_some_and(|opts| opts.iter().any(|v| v.as_str() == Some(ttl)))
    {
        return Err(Error::bad(format!(
            "model {model_id} does not support cache_ttl {ttl}; available: {cache_ttls}"
        )));
    }
    if system_blocks.len() > 64 {
        return Err(Error::bad("at most 64 system blocks per profile"));
    }
    for b in system_blocks {
        if b.text.trim().is_empty() || b.text.len() > 256 * 1024 {
            return Err(Error::bad(
                "system block text must be nonempty and at most 256 KiB",
            ));
        }
    }
    if content_blocks.len() > 64 {
        return Err(Error::bad("at most 64 content blocks per profile"));
    }
    for b in content_blocks {
        crate::media::validate_message(conn, &b.content, protocol, &modalities)?;
    }
    if extensions.len() > 64 {
        return Err(Error::bad("at most 64 extensions per profile"));
    }
    for ext in extensions {
        let valid = ext.as_str().is_some_and(|s| !s.trim().is_empty())
            || ext
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty());
        if !valid {
            return Err(Error::bad(
                "each profile extension entry must be a nonempty string id or object with string id",
            ));
        }
    }
    Ok(())
}

fn profile_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Profile> {
    let sys_raw: String = r.get(6)?;
    let content_raw: String = r.get(7)?;
    let ext_raw: String = r.get(8)?;
    Ok(Profile {
        id: r.get(0)?,
        name: r.get(1)?,
        description: r.get(2)?,
        model_id: r.get(3)?,
        reasoning_effort: r.get(4)?,
        cache_ttl: r.get(5)?,
        system_blocks: serde_json::from_str(&sys_raw).unwrap_or_default(),
        content_blocks: serde_json::from_str(&content_raw).unwrap_or_default(),
        extensions: serde_json::from_str(&ext_raw).unwrap_or_default(),
    })
}

pub fn get_profile(conn: &Connection, pid: ProfileId) -> Result<Profile> {
    conn.prepare_cached(
        "SELECT id, name, description, model_id, reasoning_effort, cache_ttl,
                system_blocks_json, content_blocks_json, extensions_json
         FROM profiles WHERE id=?1 AND deleted=0",
    )?
    .query_row([pid], profile_row)
    .optional()?
    .ok_or_else(|| Error(StatusCode::NOT_FOUND, format!("profile {pid} not found")))
}

/// Materializes a profile's initial static system_blocks and content_blocks onto a newly created session.
pub fn materialize_profile_blocks(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    profile: &Profile,
) -> Result<Option<ContextNodeId>> {
    let mut head: Option<ContextNodeId> = None;
    for (idx, sb) in profile.system_blocks.iter().enumerate() {
        let parents: Vec<ContextNodeId> = head.into_iter().collect();
        let payload = json!({ "title": sb.title, "text": sb.text });
        let nid = crate::graph::insert_graph_node(
            tx,
            sid,
            "system_block",
            &parents,
            &payload,
            true,
            true,
            Some((-320.0, (idx as f64) * 140.0)),
        )?;
        head = Some(nid);
    }
    for (idx, cb) in profile.content_blocks.iter().enumerate() {
        let parents: Vec<ContextNodeId> = head.into_iter().collect();
        let payload = json!({ "title": cb.title, "content": cb.content });
        let nid = crate::graph::insert_graph_node(
            tx,
            sid,
            "content_block",
            &parents,
            &payload,
            true,
            true,
            Some((-320.0, ((profile.system_blocks.len() + idx) as f64) * 140.0)),
        )?;
        head = Some(nid);
    }
    Ok(head)
}

pub fn routes() -> Router<App> {
    Router::new()
        .route("/profiles", get(list_profiles).post(create_profile))
        .route(
            "/profiles/{pid}",
            get(read_profile).patch(patch_profile).delete(delete_profile),
        )
}

async fn list_profiles(State(app): State<App>) -> Result<Json<Vec<Profile>>> {
    let list = app
        .db
        .call(|s| {
            let mut stmt = s.conn.prepare_cached(
                "SELECT id, name, description, model_id, reasoning_effort, cache_ttl,
                        system_blocks_json, content_blocks_json, extensions_json
                 FROM profiles WHERE deleted=0 ORDER BY id ASC",
            )?;
            let rows = stmt
                .query_map([], profile_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await?;
    Ok(Json(list))
}

async fn read_profile(
    State(app): State<App>,
    Path(pid): Path<ProfileId>,
) -> Result<Json<Profile>> {
    let profile = app.db.call(move |s| get_profile(&s.conn, pid)).await?;
    Ok(Json(profile))
}

async fn create_profile(
    State(app): State<App>,
    Json(req): Json<CreateProfileReq>,
) -> Result<(StatusCode, Json<Profile>)> {
    let created = app
        .db
        .write(
            move |tx| {
                validate_profile_fields(
                    tx,
                    &req.name,
                    &req.description,
                    req.model_id,
                    req.reasoning_effort.as_deref(),
                    req.cache_ttl.as_deref(),
                    &req.system_blocks,
                    &req.content_blocks,
                    &req.extensions,
                )?;
                let id = ProfileId::new()?;
                let ts = tx.tick_hlc()?;
                let rev = next_catalog_rev(tx)?;
                let sys_json = serde_json::to_string(&req.system_blocks)
                    .map_err(|e| Error::internal(e.to_string()))?;
                let content_json = serde_json::to_string(&req.content_blocks)
                    .map_err(|e| Error::internal(e.to_string()))?;
                let ext_json = serde_json::to_string(&req.extensions)
                    .map_err(|e| Error::internal(e.to_string()))?;
                tx.prepare_cached(
                    "INSERT INTO profiles(
                        id, name, name_ts, description, description_ts,
                        model_id, reasoning_effort, cache_ttl, selection_ts,
                        system_blocks_json, system_blocks_ts,
                        content_blocks_json, content_blocks_ts,
                        extensions_json, extensions_ts,
                        deleted, deleted_ts, sync_rev
                     ) VALUES(?1,?2,?3,?4,?3,?5,?6,?7,?3,?8,?3,?9,?3,?10,?3,0,'',?11)",
                )?
                .execute(params![
                    id,
                    req.name,
                    ts,
                    req.description,
                    req.model_id,
                    req.reasoning_effort,
                    req.cache_ttl,
                    sys_json,
                    content_json,
                    ext_json,
                    rev
                ])?;
                tx.stage_catalog();
                get_profile(tx, id)
            },
            |s, created| {
                s.streams
                    .publish_global_serializable("profile.created", &created);
                Ok(created)
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn patch_profile(
    State(app): State<App>,
    Path(pid): Path<ProfileId>,
    Json(req): Json<PatchProfileReq>,
) -> Result<Json<Profile>> {
    let updated = app
        .db
        .write(
            move |tx| {
                let mut cur = get_profile(tx, pid)?;
                let mut name_changed = false;
                let mut desc_changed = false;
                let mut sel_changed = false;
                let mut sys_changed = false;
                let mut content_changed = false;
                let mut ext_changed = false;
                if let Some(n) = req.name {
                    cur.name = n;
                    name_changed = true;
                }
                if let Some(d) = req.description {
                    cur.description = d;
                    desc_changed = true;
                }
                if let Some(m) = req.model_id {
                    cur.model_id = m;
                    sel_changed = true;
                }
                if let Some(e) = req.reasoning_effort {
                    cur.reasoning_effort = e;
                    sel_changed = true;
                }
                if let Some(t) = req.cache_ttl {
                    cur.cache_ttl = t;
                    sel_changed = true;
                }
                if let Some(sb) = req.system_blocks {
                    cur.system_blocks = sb;
                    sys_changed = true;
                }
                if let Some(cb) = req.content_blocks {
                    cur.content_blocks = cb;
                    content_changed = true;
                }
                if let Some(ex) = req.extensions {
                    cur.extensions = ex;
                    ext_changed = true;
                }
                validate_profile_fields(
                    tx,
                    &cur.name,
                    &cur.description,
                    cur.model_id,
                    cur.reasoning_effort.as_deref(),
                    cur.cache_ttl.as_deref(),
                    &cur.system_blocks,
                    &cur.content_blocks,
                    &cur.extensions,
                )?;
                let ts = tx.tick_hlc()?;
                let rev = next_catalog_rev(tx)?;
                let sys_json = serde_json::to_string(&cur.system_blocks)
                    .map_err(|e| Error::internal(e.to_string()))?;
                let content_json = serde_json::to_string(&cur.content_blocks)
                    .map_err(|e| Error::internal(e.to_string()))?;
                let ext_json = serde_json::to_string(&cur.extensions)
                    .map_err(|e| Error::internal(e.to_string()))?;
                tx.prepare_cached(
                    "UPDATE profiles SET
                        name=?2, name_ts=coalesce(?3, name_ts),
                        description=?4, description_ts=coalesce(?5, description_ts),
                        model_id=?6, reasoning_effort=?7, cache_ttl=?8, selection_ts=coalesce(?9, selection_ts),
                        system_blocks_json=?10, system_blocks_ts=coalesce(?11, system_blocks_ts),
                        content_blocks_json=?12, content_blocks_ts=coalesce(?13, content_blocks_ts),
                        extensions_json=?14, extensions_ts=coalesce(?15, extensions_ts),
                        sync_rev=?16
                     WHERE id=?1 AND deleted=0",
                )?
                .execute(params![
                    pid,
                    cur.name,
                    name_changed.then_some(ts.as_str()),
                    cur.description,
                    desc_changed.then_some(ts.as_str()),
                    cur.model_id,
                    cur.reasoning_effort,
                    cur.cache_ttl,
                    sel_changed.then_some(ts.as_str()),
                    sys_json,
                    sys_changed.then_some(ts.as_str()),
                    content_json,
                    content_changed.then_some(ts.as_str()),
                    ext_json,
                    ext_changed.then_some(ts.as_str()),
                    rev
                ])?;
                tx.stage_catalog();
                get_profile(tx, pid)
            },
            |s, updated| {
                s.streams
                    .publish_global_serializable("profile.updated", &updated);
                Ok(updated)
            },
        )
        .await?;
    Ok(Json(updated))
}

async fn delete_profile(State(app): State<App>, Path(pid): Path<ProfileId>) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                get_profile(tx, pid)?;
                let ts = tx.tick_hlc()?;
                let rev = next_catalog_rev(tx)?;
                tx.prepare_cached(
                    "UPDATE profiles SET deleted=1, deleted_ts=?2, sync_rev=?3 WHERE id=?1 AND deleted=0",
                )?
                .execute(params![pid, ts, rev])?;
                tx.stage_catalog();
                Ok(())
            },
            move |s, ()| {
                s.streams
                    .publish_global_serializable("profile.deleted", &json!({ "id": pid }));
                Ok(())
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
