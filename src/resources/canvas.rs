use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, patch, post},
};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{directory_key, ensure_directory, entry_heads, next_cursor, page_limit};
use crate::{
    App, Error, Json, Query, Result, blobs,
    id::{BranchId, EntryId, LinkId, MessageId, PlacementId},
    media::MediaPrincipal,
    store::DbTx,
};

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/canvas", get(get_canvas))
        .route("/placements", post(post_placement))
        .route(
            "/placements/{id}",
            patch(patch_placement).delete(delete_placement),
        )
        .route("/canvas/links", post(post_link))
        .route("/canvas/links/{id}", patch(patch_link).delete(delete_link))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CanvasQuery {
    directory_id: Option<EntryId>,
    after_entry: Option<EntryId>,
    after_branch: Option<BranchId>,
    after_placement: Option<PlacementId>,
    after_link: Option<LinkId>,
    limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct PlacementView {
    pub id: PlacementId,
    pub directory_id: String,
    pub target_kind: String,
    pub target_id: String,
    pub x: f64,
    pub y: f64,
    pub w: f64,
    pub h: f64,
    pub collapsed: bool,
    pub color: String,
    pub hlc_ts: String,
}

fn placement_row(row: &Row<'_>) -> rusqlite::Result<PlacementView> {
    Ok(PlacementView {
        id: row.get(0)?,
        directory_id: row.get(1)?,
        target_kind: row.get(2)?,
        target_id: row.get(3)?,
        x: row.get(4)?,
        y: row.get(5)?,
        w: row.get(6)?,
        h: row.get(7)?,
        collapsed: row.get(8)?,
        color: row.get(9)?,
        hlc_ts: row.get(10)?,
    })
}

fn placement(conn: &Connection, id: PlacementId) -> Result<PlacementView> {
    conn.prepare_cached(
        "SELECT id,directory_id,target_kind,target_id,x,y,w,h,collapsed,color,hlc_ts
         FROM placements WHERE id=?1 AND deleted=0",
    )?
    .query_row([id], placement_row)
    .optional()?
    .ok_or_else(|| Error::not_found("placement not found"))
}

#[derive(Serialize)]
struct CanvasLink {
    id: LinkId,
    directory_id: String,
    from_placement_id: PlacementId,
    to_placement_id: PlacementId,
    label: String,
    hlc_ts: String,
}

fn link_row(row: &Row<'_>) -> rusqlite::Result<CanvasLink> {
    Ok(CanvasLink {
        id: row.get(0)?,
        directory_id: row.get(1)?,
        from_placement_id: row.get(2)?,
        to_placement_id: row.get(3)?,
        label: row.get(4)?,
        hlc_ts: row.get(5)?,
    })
}

fn link(conn: &Connection, id: LinkId) -> Result<CanvasLink> {
    conn.prepare_cached(
        "SELECT id,directory_id,from_placement_id,to_placement_id,label,hlc_ts FROM canvas_links WHERE id=?1 AND deleted=0",
    )?.query_row([id], link_row).optional()?.ok_or_else(|| Error::not_found("canvas link not found"))
}

fn canvas_page(conn: &Connection, q: CanvasQuery) -> Result<Value> {
    ensure_directory(conn, q.directory_id)?;
    let dir = directory_key(&q.directory_id);
    let limit = page_limit(q.limit)?;
    let take = limit as i64 + 1;
    let mut entries = conn.prepare_cached(
        "SELECT id,name,kind FROM entries WHERE parent_id IS ?1 AND deleted=0 AND id>coalesce(?2,'') ORDER BY id LIMIT ?3",
    )?.query_map(params![q.directory_id,q.after_entry,take], |r| {
        Ok((r.get::<_,EntryId>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?))
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    let next_entry = next_cursor(&mut entries, limit, |e| e.0);
    let entries = entries
        .into_iter()
        .map(|(id, name, kind)| {
            let heads = entry_heads(conn, id)?;
            Ok(json!({"id":id,"name":name,"kind":kind,"heads":heads}))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut branches = conn.prepare_cached(
        "SELECT id,title FROM branches WHERE directory_id=?1 AND deleted=0 AND id>coalesce(?2,'') ORDER BY id LIMIT ?3",
    )?.query_map(params![dir,q.after_branch,take], |r| Ok((r.get::<_,BranchId>(0)?,r.get::<_,String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_branch = next_cursor(&mut branches, limit, |b| b.0);
    let mut branch_heads = conn.prepare_cached(
        "SELECT message_id FROM branch_heads WHERE branch_id=?1 ORDER BY message_id LIMIT 65",
    )?;
    let branches = branches
        .into_iter()
        .map(|(id, title)| {
            let heads = branch_heads
                .query_map([id], |r| r.get::<_, MessageId>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if heads.len() > 64 {
                return Err(Error::conflict("branch has more than 64 heads"));
            }
            Ok(json!({"id":id,"title":title,"heads":heads}))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut placements = conn.prepare_cached(
        "SELECT id,directory_id,target_kind,target_id,x,y,w,h,collapsed,color,hlc_ts FROM placements
         WHERE directory_id=?1 AND deleted=0 AND id>coalesce(?2,'') ORDER BY id LIMIT ?3",
    )?.query_map(params![dir,q.after_placement,take],placement_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
    let next_placement = next_cursor(&mut placements, limit, |p| p.id);

    // Page the edge index before hiding edges with retired endpoints. Deleting a highly
    // connected card must never make one writer walk every edge on the canvas.
    let mut link_rows = conn.prepare_cached(
        "SELECT l.id,l.directory_id,l.from_placement_id,l.to_placement_id,l.label,l.hlc_ts,
                (f.id IS NOT NULL AND t.id IS NOT NULL)
         FROM canvas_links l
         LEFT JOIN placements f ON f.id=l.from_placement_id AND f.directory_id=l.directory_id AND f.deleted=0
         LEFT JOIN placements t ON t.id=l.to_placement_id AND t.directory_id=l.directory_id AND t.deleted=0
         WHERE l.directory_id=?1 AND l.deleted=0 AND l.id>coalesce(?2,'') ORDER BY l.id LIMIT ?3",
    )?.query_map(params![dir,q.after_link,take],|r| Ok((link_row(r)?,r.get::<_,bool>(6)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next_link = next_cursor(&mut link_rows, limit, |l| l.0.id);
    let links: Vec<_> = link_rows
        .into_iter()
        .filter_map(|(link, visible)| visible.then_some(link))
        .collect();
    Ok(
        json!({"directory_id":dir,"commit_cursor":crate::store::commit_cursor(conn)?,"entries":entries,"branches":branches,"placements":placements,"links":links,
        "next":{"after_entry":next_entry,"after_branch":next_branch,"after_placement":next_placement,"after_link":next_link}}),
    )
}

async fn get_canvas(
    State(app): State<App>,
    MediaPrincipal(principal): MediaPrincipal,
    Query(query): Query<CanvasQuery>,
) -> Result<Json<Value>> {
    Ok(Json(
        app.db
            .call(move |s| {
                blobs::require_workspace_read(&s.conn, &principal)?;
                canvas_page(&s.conn, query)
            })
            .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementInput {
    pub directory_id: Option<EntryId>,
    pub target_kind: String,
    pub target_id: String,
    pub x: f64,
    pub y: f64,
    pub w: f64,
    pub h: f64,
    #[serde(default)]
    pub collapsed: bool,
    #[serde(default)]
    pub color: String,
}

fn validate_layout(x: f64, y: f64, w: f64, h: f64, color: &str) -> Result<()> {
    if ![x, y, w, h].into_iter().all(f64::is_finite) || w <= 0.0 || h <= 0.0 {
        return Err(Error::bad(
            "coordinates must be finite, width and height must be positive",
        ));
    }
    if color.len() > 64 || color.chars().any(char::is_control) {
        return Err(Error::bad("invalid placement color"));
    }
    Ok(())
}

pub fn create_placement(tx: &mut DbTx<'_>, input: &PlacementInput) -> Result<PlacementView> {
    validate_layout(input.x, input.y, input.w, input.h, &input.color)?;
    ensure_directory(tx.conn, input.directory_id)?;
    let lookup = match input.target_kind.as_str() {
        "entry" => "SELECT 1 FROM entries WHERE id=?1 AND deleted=0",
        "branch" => "SELECT 1 FROM branches WHERE id=?1 AND deleted=0",
        "revision" => {
            "SELECT 1 FROM entry_revisions r JOIN entries e ON e.id=r.entry_id WHERE r.id=?1 AND e.deleted=0"
        }
        "run" => {
            "SELECT 1 FROM runs r JOIN branches b ON b.id=r.branch_id WHERE r.id=?1 AND b.deleted=0"
        }
        _ => return Err(Error::bad("unsupported placement target_kind")),
    };
    if !tx.prepare_cached(lookup)?.exists([&input.target_id])? {
        return Err(Error::not_found("placement target not found"));
    }
    let id = PlacementId::new()?;
    let ts = tx.tick_hlc()?;
    tx.prepare_cached(
        "INSERT INTO placements(id,directory_id,target_kind,target_id,x,y,w,h,collapsed,color,hlc_ts)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
    )?.execute(params![id,directory_key(&input.directory_id),input.target_kind,input.target_id,input.x,input.y,input.w,input.h,input.collapsed,input.color,ts])?;
    tx.record(crate::cluster::ops::Record::Placement, &[id.as_str()])?;
    placement(tx.conn, id)
}

fn publish_placement(s: &mut crate::store::Store, p: PlacementView) -> Result<PlacementView> {
    s.publish_global(
        "canvas.changed",
        json!({"directory_id":p.directory_id,"placement_id":p.id}),
    );
    Ok(p)
}

async fn post_placement(
    State(app): State<App>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<PlacementInput>,
) -> Result<(StatusCode, Json<PlacementView>)> {
    let p = app
        .db
        .write(
            move |tx| {
                blobs::require_workspace_write(tx.conn, &principal)?;
                create_placement(tx, &input)
            },
            publish_placement,
        )
        .await?;
    Ok((StatusCode::CREATED, Json(p)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlacementPatch {
    x: Option<f64>,
    y: Option<f64>,
    w: Option<f64>,
    h: Option<f64>,
    collapsed: Option<bool>,
    color: Option<String>,
}

async fn patch_placement(
    State(app): State<App>,
    Path(id): Path<PlacementId>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<PlacementPatch>,
) -> Result<Json<PlacementView>> {
    let p = app
        .db
        .write(
            move |tx| {
                blobs::require_workspace_write(tx.conn, &principal)?;
                let mut p = placement(tx.conn, id)?;
                p.x = input.x.unwrap_or(p.x);
                p.y = input.y.unwrap_or(p.y);
                p.w = input.w.unwrap_or(p.w);
                p.h = input.h.unwrap_or(p.h);
                p.collapsed = input.collapsed.unwrap_or(p.collapsed);
                if let Some(color) = input.color {
                    p.color = color;
                }
                validate_layout(p.x, p.y, p.w, p.h, &p.color)?;
                p.hlc_ts = tx.tick_hlc()?;
                tx.prepare_cached(
                    "UPDATE placements SET x=?2,y=?3,w=?4,h=?5,collapsed=?6,color=?7,hlc_ts=?8
                 WHERE id=?1 AND deleted=0",
                )?
                .execute(params![
                    id,
                    p.x,
                    p.y,
                    p.w,
                    p.h,
                    p.collapsed,
                    p.color,
                    p.hlc_ts
                ])?;
                tx.record(crate::cluster::ops::Record::Placement, &[id.as_str()])?;
                Ok(p)
            },
            publish_placement,
        )
        .await?;
    Ok(Json(p))
}

async fn delete_placement(
    State(app): State<App>,
    Path(id): Path<PlacementId>,
    MediaPrincipal(principal): MediaPrincipal,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                blobs::require_workspace_write(tx.conn, &principal)?;
                let p = placement(tx.conn, id)?;
                let ts = tx.tick_hlc()?;
                tx.prepare_cached(
                    "UPDATE placements SET deleted=1,hlc_ts=?2 WHERE id=?1 AND deleted=0",
                )?
                .execute(params![id, ts])?;
                tx.record(crate::cluster::ops::Record::Placement, &[id.as_str()])?;
                Ok(p)
            },
            publish_placement,
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkInput {
    directory_id: Option<EntryId>,
    from_placement_id: PlacementId,
    to_placement_id: PlacementId,
    #[serde(default)]
    label: String,
}

fn validate_endpoints(
    conn: &Connection,
    dir: &str,
    from: PlacementId,
    to: PlacementId,
) -> Result<()> {
    if from == to {
        return Err(Error::bad("link endpoints must be distinct"));
    }
    let count: i64 = conn
        .prepare_cached(
            "SELECT count(*) FROM placements WHERE id IN (?1,?2) AND directory_id=?3 AND deleted=0",
        )?
        .query_row(params![from, to, dir], |r| r.get(0))?;
    if count != 2 {
        return Err(Error::bad(
            "both endpoints must be active placements in this directory",
        ));
    }
    Ok(())
}

fn validate_label(label: &str) -> Result<()> {
    if label.len() > 1024 {
        return Err(Error::bad("link label exceeds 1024 bytes"));
    }
    Ok(())
}

fn publish_link(s: &mut crate::store::Store, link: CanvasLink) -> Result<CanvasLink> {
    s.publish_global(
        "canvas.changed",
        json!({"directory_id":link.directory_id,"link_id":link.id}),
    );
    Ok(link)
}

async fn post_link(
    State(app): State<App>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<LinkInput>,
) -> Result<(StatusCode, Json<CanvasLink>)> {
    validate_label(&input.label)?;
    let edge = app.db.write(
        move |tx| {
            blobs::require_workspace_write(tx.conn, &principal)?;
            ensure_directory(tx.conn, input.directory_id)?;
            let dir = directory_key(&input.directory_id);
            validate_endpoints(tx.conn, dir, input.from_placement_id, input.to_placement_id)?;
            let id = LinkId::new()?;
            let ts = tx.tick_hlc()?;
            tx.prepare_cached(
                "INSERT INTO canvas_links(id,directory_id,from_placement_id,to_placement_id,label,hlc_ts)
                 VALUES(?1,?2,?3,?4,?5,?6)",
            )?.execute(params![id, dir, input.from_placement_id, input.to_placement_id, input.label, ts])?;
            tx.record(crate::cluster::ops::Record::Link,&[id.as_str()])?;
            link(tx.conn, id)
        },
        publish_link,
    ).await?;
    Ok((StatusCode::CREATED, Json(edge)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkPatch {
    label: String,
}

async fn patch_link(
    State(app): State<App>,
    Path(id): Path<LinkId>,
    MediaPrincipal(principal): MediaPrincipal,
    Json(input): Json<LinkPatch>,
) -> Result<Json<CanvasLink>> {
    validate_label(&input.label)?;
    let edge = app
        .db
        .write(
            move |tx| {
                blobs::require_workspace_write(tx.conn, &principal)?;
                let mut edge = link(tx.conn, id)?;
                validate_endpoints(
                    tx.conn,
                    &edge.directory_id,
                    edge.from_placement_id,
                    edge.to_placement_id,
                )?;
                edge.hlc_ts = tx.tick_hlc()?;
                edge.label = input.label;
                tx.prepare_cached(
                    "UPDATE canvas_links SET label=?2,hlc_ts=?3 WHERE id=?1 AND deleted=0",
                )?
                .execute(params![id, edge.label, edge.hlc_ts])?;
                tx.record(crate::cluster::ops::Record::Link, &[id.as_str()])?;
                Ok(edge)
            },
            publish_link,
        )
        .await?;
    Ok(Json(edge))
}

async fn delete_link(
    State(app): State<App>,
    Path(id): Path<LinkId>,
    MediaPrincipal(principal): MediaPrincipal,
) -> Result<StatusCode> {
    app.db
        .write(
            move |tx| {
                blobs::require_workspace_write(tx.conn, &principal)?;
                let edge = link(tx.conn, id)?;
                let ts = tx.tick_hlc()?;
                tx.prepare_cached(
                    "UPDATE canvas_links SET deleted=1,hlc_ts=?2 WHERE id=?1 AND deleted=0",
                )?
                .execute(params![id, ts])?;
                tx.record(crate::cluster::ops::Record::Link, &[id.as_str()])?;
                Ok(edge)
            },
            publish_link,
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
