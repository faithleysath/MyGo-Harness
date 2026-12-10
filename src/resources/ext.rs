use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{entry_heads, entry_kind};
use crate::{
    App, Error, Json, Query, Result, blobs,
    extensions::registry::validate_ext_id,
    id::{EntryId, RevisionId},
    media::MediaPrincipal,
    store::{DbTx, Store},
    utc::now_ms,
    vfs,
};

const PAYLOAD_LIMIT: usize = 32 * 1024;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/entries/ext", post(create_node))
        .route("/entries/{id}/ext", get(get_node).put(put_node))
        .route("/entries/{id}/actions/{action}", post(run_action))
}

pub(super) fn split_kind(kind: &str) -> Result<(&str, &str)> {
    let (extension, node) = kind
        .strip_prefix("ext:")
        .and_then(|s| s.split_once(':'))
        .ok_or_else(|| Error::bad("expected ext:<extension>:<node kind>"))?;
    validate_ext_id(extension)?;
    if node.is_empty()
        || node.len() > 48
        || !node
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return Err(Error::bad("invalid extension node kind"));
    }
    Ok((extension, node))
}

#[derive(Serialize)]
pub(super) struct ExtNode {
    pub id: EntryId,
    pub parent_id: Option<EntryId>,
    pub name: String,
    pub kind: String,
    pub revision_id: RevisionId,
    pub title: String,
    pub props: Value,
}

pub(super) fn node_at(conn: &Connection, id: EntryId, revision: RevisionId) -> Result<ExtNode> {
    conn.prepare_cached(
        "SELECT e.parent_id,e.name,json_extract(e.meta_json,'$.ext_kind'),
                CASE WHEN length(CAST(r.payload_json AS BLOB))<=?3 THEN r.payload_json END
         FROM entries e JOIN entry_revisions r ON r.entry_id=e.id AND r.id=?2
         WHERE e.id=?1 AND e.kind='ext' AND e.deleted=0",
    )?
    .query_row(params![id, revision, PAYLOAD_LIMIT as i64], |r| {
        let name: String = r.get(1)?;
        let payload: Option<Value> = r.get(3)?;
        Ok((r.get(0)?, name, r.get(2)?, payload))
    })
    .optional()?
    .ok_or_else(|| Error::not_found("extension entry revision not found"))
    .and_then(|(parent_id, name, kind, raw)| {
        let mut payload =
            raw.ok_or_else(|| Error::conflict("extension revision exceeds 32 KiB"))?;
        let props = payload
            .get_mut("props")
            .filter(|v| v.is_object())
            .map(Value::take)
            .ok_or_else(|| Error::conflict("invalid extension revision props"))?;
        let title = payload
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or(&name)
            .to_owned();
        Ok(ExtNode {
            id,
            parent_id,
            name,
            kind,
            revision_id: revision,
            title,
            props,
        })
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeQuery {
    rev: Option<RevisionId>,
}

async fn get_node(
    State(app): State<App>,
    Path(id): Path<EntryId>,
    MediaPrincipal(principal): MediaPrincipal,
    Query(q): Query<NodeQuery>,
) -> Result<Json<ExtNode>> {
    let node = app
        .db
        .call(move |s| {
            blobs::require_workspace_read(&s.conn, &principal)?;
            if entry_kind(&s.conn, id)? != "ext" {
                return Err(Error::bad("expected an extension entry"));
            }
            let revision = match q.rev {
                Some(rev) => rev,
                None => super::single_revision(id, &entry_heads(&s.conn, id)?)?,
            };
            node_at(&s.conn, id, revision)
        })
        .await?;
    Ok(Json(node))
}

fn payload(title: Option<&str>, props: &Value) -> Result<String> {
    if !props.is_object() {
        return Err(Error::bad("extension props must be an object"));
    }
    if title.is_some_and(|s| s.len() > 1024) {
        return Err(Error::bad("extension title exceeds 1024 bytes"));
    }
    #[derive(Serialize)]
    struct Payload<'a> {
        title: Option<&'a str>,
        props: &'a Value,
    }
    let raw = serde_json::to_string(&Payload { title, props })
        .map_err(|e| Error::internal(e.to_string()))?;
    if raw.len() > PAYLOAD_LIMIT {
        return Err(Error::bad("extension revision exceeds 32 KiB"));
    }
    Ok(raw)
}

fn append_revision(
    tx: &mut DbTx<'_>,
    id: EntryId,
    parents: &[RevisionId],
    raw: &str,
    principal: &str,
) -> Result<ExtNode> {
    let rev = RevisionId::new()?;
    let now = now_ms();
    tx.prepare_cached("INSERT INTO entry_revisions(id,entry_id,parent_ids_json,mime_type,payload_json,author_principal,created_at) VALUES(?1,?2,?3,'application/json',?4,?5,?6)")?
        .execute(params![rev,id,json!(parents),raw,principal,now])?;
    for parent in parents {
        tx.prepare_cached("DELETE FROM entry_heads WHERE entry_id=?1 AND revision_id=?2")?
            .execute(params![id, parent])?;
    }
    tx.prepare_cached("INSERT INTO entry_heads(entry_id,revision_id) VALUES(?1,?2)")?
        .execute(params![id, rev])?;
    tx.prepare_cached("UPDATE entries SET updated_at=max(updated_at,?2) WHERE id=?1")?
        .execute(params![id, now])?;
    tx.record(crate::cluster::ops::Record::Revision, &[rev.as_str()])?;
    tx.stage_catalog();
    node_at(tx.conn, id, rev)
}

fn check_base(conn: &Connection, id: EntryId, parents: &[RevisionId]) -> Result<()> {
    if entry_kind(conn, id)? != "ext" {
        return Err(Error::bad("expected an extension entry"));
    }
    vfs::check_parents(Some(id), &entry_heads(conn, id)?, parents)
}

fn publish_node(s: &mut Store, node: ExtNode) -> Result<ExtNode> {
    s.publish_global(
        "entry.changed",
        json!({"entry_id":node.id,"revision_id":node.revision_id,"parent_id":node.parent_id}),
    );
    Ok(node)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateNode {
    parent_id: Option<EntryId>,
    name: String,
    ext_kind: String,
    title: Option<String>,
    props: Value,
}

async fn create_node(
    State(app): State<App>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<CreateNode>,
) -> Result<(StatusCode, Json<ExtNode>)> {
    split_kind(&input.ext_kind)?;
    let raw = payload(input.title.as_deref(), &input.props)?;
    let node = app.db.write(move |tx| {
        blobs::require_workspace_write(tx.conn, &principal)?;
        vfs::check_destination(tx.conn, input.parent_id, &input.name)?;
        let id = EntryId::new()?;
        let now = now_ms();
        let ts = tx.tick_hlc()?;
        tx.prepare_cached(
            "INSERT INTO entries(id,kind,parent_id,name,place_ts,mime_type,meta_json,meta_ts,created_at,updated_at)
             VALUES(?1,'ext',?2,?3,?4,'application/json',?5,?4,?6,?6)",
        )?.execute(params![id, input.parent_id, input.name, ts, json!({"ext_kind":input.ext_kind}), now])?;
        tx.record(crate::cluster::ops::Record::Entry,&[id.as_str()])?;
        append_revision(tx, id, &[], &raw, &principal)
    }, publish_node).await?;
    Ok((StatusCode::CREATED, Json(node)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PutNode {
    base_revision: RevisionId,
    parent_ids: Option<Vec<RevisionId>>,
    title: Option<String>,
    props: Value,
}

async fn put_node(
    State(app): State<App>,
    Path(id): Path<EntryId>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<PutNode>,
) -> Result<Json<ExtNode>> {
    let mut parents = input
        .parent_ids
        .unwrap_or_else(|| vec![input.base_revision]);
    if parents.len() > 64 || !parents.contains(&input.base_revision) {
        return Err(Error::bad(
            "parent_ids must include base_revision and contain at most 64 revisions",
        ));
    }
    parents.sort_unstable();
    let node = app
        .db
        .write(
            move |tx| {
                blobs::require_workspace_write(tx.conn, &principal)?;
                check_base(tx.conn, id, &parents)?;
                let base = node_at(tx.conn, id, input.base_revision)?;
                let raw = payload(
                    Some(input.title.as_deref().unwrap_or(&base.title)),
                    &input.props,
                )?;
                append_revision(tx, id, &parents, &raw, &principal)
            },
            publish_node,
        )
        .await?;
    Ok(Json(node))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Action {
    base_revision: RevisionId,
    #[serde(default)]
    args: Value,
}

async fn run_action(
    State(app): State<App>,
    Path((id, action)): Path<(EntryId, String)>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<Action>,
) -> Result<Json<Value>> {
    if action.is_empty() || action.len() > 128 || action.chars().any(char::is_control) {
        return Err(Error::bad("invalid extension action"));
    }
    let base = input.base_revision;
    let actor = principal.clone();
    let node = app
        .db
        .call(move |s| {
            blobs::require_workspace_write(&s.conn, &actor)?;
            blobs::require_workspace_read(&s.conn, &actor)?;
            check_base(&s.conn, id, &[base])?;
            node_at(&s.conn, id, base)
        })
        .await?;
    let (ext_id, sub_kind) = split_kind(&node.kind)?;
    let refresh = action == "refresh";
    let handler = if refresh {
        "refresh_node"
    } else {
        "handle_action"
    };
    let (result, extension_hash) = app
        .extensions
        .run_node_handler(
            &app,
            ext_id,
            handler,
            sub_kind,
            &node,
            (!refresh).then_some(action.as_str()),
            input.args,
        )
        .await?;
    // The worker owns a larger heap. Bound the JSON response before cloning or passing any patch to SQLite.
    if serde_json::to_writer(vec![0u8; 64 * 1024].as_mut_slice(), &result).is_err() {
        return Err(Error::bad("extension action returned more than 64 KiB"));
    }
    let patch = if refresh {
        Some(&result)
    } else {
        result.get("patch")
    };
    let node = if let Some(patch) = patch.filter(|v| v.is_object()) {
        let props = patch
            .get("props")
            .or_else(|| patch.get("data"))
            .unwrap_or(&node.props);
        let title = patch
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or(&node.title);
        let raw = payload(Some(title), props)?;
        let ext_id = ext_id.to_owned();
        let expected_hash = extension_hash.clone();
        app.db.write(move |tx| {
            blobs::require_workspace_write(tx.conn, &principal)?;
            check_base(tx.conn, id, &[base])?;
            let still_active = tx.prepare_cached(
                "SELECT 1 FROM extensions WHERE id=?1 AND content_hash=?2 AND enabled=1 AND deleted=0",
            )?.exists(params![ext_id, expected_hash])?;
            if !still_active {
                return Err(Error::conflict("extension changed while the action was running"));
            }
            append_revision(tx, id, &[base], &raw, &principal)
        }, publish_node).await?
    } else {
        node
    };
    Ok(Json(
        json!({"result":result,"node":node,"extension_hash":extension_hash}),
    ))
}
