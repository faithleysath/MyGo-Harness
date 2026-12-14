use mygo_events::{Hub, Notice};
use std::collections::{BTreeMap, BTreeSet};

use rusqlite::Connection;
use serde::Serialize;
use serde_json::json;
use tokio::sync::broadcast;

use crate::Result;

pub(crate) fn commit_cursor(conn: &Connection) -> Result<i64> {
    Ok(conn
        .prepare_cached("SELECT local_commit_seq FROM local_node WHERE id=1")?
        .query_row([], |row| row.get(0))?)
}

// These connection-local triggers observe only the lifetime of a live workspace stream.
// Reading OLD and NEW in the writer's savepoint covers moves, rollbacks, tools and inbound
// replication without keeping a second durable journal or walking the tree after a commit.
#[derive(Default)]
pub(super) struct Watch(bool);

const KEY_LIMIT: usize = 512;

impl Watch {
    pub(super) fn active(&self) -> bool {
        self.0
    }

    fn start(&mut self, conn: &Connection) -> Result<()> {
        if self.0 {
            return Ok(());
        }
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch("CREATE TEMP TABLE workspace_changes(cursor INTEGER, kind TEXT, key TEXT, PRIMARY KEY(cursor,kind,key)) WITHOUT ROWID")?;
        let mut index = 0;
        let mut watch = |table: &str, action: &str, condition: &str, keys: &str| -> Result<()> {
            index += 1;
            tx.execute_batch(&format!(
                "CREATE TEMP TRIGGER workspace_watch_{index} AFTER {action} ON main.{table}
                 WHEN ({condition}) AND (SELECT count(*) FROM workspace_changes)<={KEY_LIMIT}
                 BEGIN
                   INSERT INTO workspace_changes(cursor,kind,key)
                   SELECT DISTINCT (SELECT local_commit_seq+1 FROM local_node WHERE id=1), kind, coalesce(key,'')
                   FROM ({keys}) WHERE true LIMIT {} ON CONFLICT DO NOTHING;
                 END", KEY_LIMIT + 1))?;
            Ok(())
        };
        for (action, row) in [("INSERT", "NEW"), ("DELETE", "OLD"), ("UPDATE", "NEW")] {
            let entry_changed = if action == "UPDATE" {
                "OLD.parent_id IS NOT NEW.parent_id OR OLD.name<>NEW.name OR OLD.place_ts<>NEW.place_ts OR OLD.deleted<>NEW.deleted OR OLD.updated_at<>NEW.updated_at OR OLD.mime_type<>NEW.mime_type OR OLD.meta_json<>NEW.meta_json"
            } else {
                "1"
            };
            watch(
                "entries",
                action,
                entry_changed,
                &format!(
                    "SELECT 'entry' AS kind,{row}.id AS key UNION ALL SELECT 'tree',{row}.parent_id"
                ),
            )?;
            let structure_changed = if action == "UPDATE" {
                "OLD.parent_id IS NOT NEW.parent_id OR OLD.name<>NEW.name OR OLD.place_ts<>NEW.place_ts OR OLD.deleted<>NEW.deleted"
            } else {
                "1"
            };
            // Moving a directory or changing a same-name winner changes descendant paths. Only
            // walk affected ownership edges. A large subtree falls back to one resync.
            for image in if action == "UPDATE" {
                &["OLD", "NEW"][..]
            } else {
                std::slice::from_ref(&row)
            } {
                let membership_changed = if action == "UPDATE" {
                    "OLD.deleted<>NEW.deleted"
                } else {
                    "1"
                };
                watch("entries", action, structure_changed, &format!(
                    "WITH RECURSIVE affected(id) AS (
                         SELECT {image}.id UNION SELECT id FROM entries WHERE parent_id IS {image}.parent_id AND name={image}.name AND deleted=0
                         UNION SELECT e.id FROM affected a JOIN entries e ON e.parent_id=a.id WHERE e.deleted=0 LIMIT {max}
                     ), ancestors(id,parent_id) AS (
                         SELECT {image}.id,{image}.parent_id UNION SELECT e.id,e.parent_id FROM ancestors a JOIN entries e ON e.id=a.parent_id
                         WHERE e.deleted=0 AND e.kind='dir' AND e.id<>{image}.id LIMIT 4097
                     )
                     SELECT 'overflow' AS kind,'' AS key WHERE (SELECT count(*) FROM affected)>{KEY_LIMIT}
                     UNION ALL SELECT 'tree',{image}.parent_id
                     UNION ALL SELECT 'directory','/_recovered' WHERE ({image}.parent_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ancestors WHERE parent_id IS NULL))
                         OR (({membership_changed}) AND {image}.kind='dir' AND EXISTS(SELECT 1 FROM entries WHERE parent_id={image}.id AND deleted=0))
                     UNION ALL SELECT 'tree',{image}.id WHERE {image}.kind='dir'
                     UNION ALL SELECT 'entry',id FROM affected
                     UNION ALL SELECT 'directory',e.id FROM affected a JOIN entries e ON e.id=a.id WHERE e.kind='dir'", max=KEY_LIMIT+1))?;
                for (table, kind, field) in [
                    ("placements", "canvas", "directory_id"),
                    ("canvas_links", "canvas", "directory_id"),
                    ("comments", "comments", "entry_id"),
                ] {
                    watch(
                        table,
                        action,
                        "1",
                        &format!("SELECT '{kind}' AS kind,{image}.{field} AS key"),
                    )?;
                }
                let branch_canvas_changed = if action == "UPDATE" {
                    "OLD.directory_id<>NEW.directory_id OR OLD.title<>NEW.title OR OLD.deleted<>NEW.deleted"
                } else {
                    "1"
                };
                watch(
                    "branches",
                    action,
                    branch_canvas_changed,
                    &format!("SELECT 'canvas' AS kind,{image}.directory_id AS key"),
                )?;
            }
            watch(
                "branches",
                action,
                if action == "UPDATE" {
                    "OLD.deleted<>NEW.deleted OR (OLD.release_through=NEW.release_through AND OLD.release_skip=NEW.release_skip)"
                } else {
                    "1"
                },
                &format!("SELECT 'branch' AS kind,{row}.id AS key"),
            )?;
            for table in ["inbox", "runs", "branch_subscriptions"] {
                watch(
                    table,
                    action,
                    "1",
                    &format!("SELECT 'branch' AS kind,{row}.branch_id AS key"),
                )?;
            }
            if action != "UPDATE" {
                watch(
                    "entry_heads",
                    action,
                    "1",
                    &format!(
                        "SELECT 'entry' AS kind,{row}.entry_id AS key UNION ALL SELECT 'tree',parent_id FROM entries WHERE id={row}.entry_id
                         UNION ALL SELECT 'directory','/_recovered' FROM entries e WHERE e.id={row}.entry_id AND e.parent_id IS NOT NULL
                           AND NOT EXISTS(SELECT 1 FROM entries p WHERE p.id=e.parent_id AND p.kind='dir' AND p.deleted=0)"
                    ),
                )?;
                watch(
                    "branch_heads",
                    action,
                    "1",
                    &format!(
                        "SELECT 'branch' AS kind,{row}.branch_id AS key UNION ALL SELECT 'canvas',directory_id FROM branches WHERE id={row}.branch_id"
                    ),
                )?;
                watch(
                    "snapshots",
                    action,
                    "1",
                    &format!(
                        "SELECT 'snapshot_entry' AS kind,{row}.root_entry_id AS key UNION ALL SELECT 'snapshot_path',{row}.root_path_hint"
                    ),
                )?;
                watch(
                    "messages",
                    action,
                    "1",
                    &format!("SELECT 'branch' AS kind,{row}.branch_origin_id AS key"),
                )?;
            }
        }
        watch("blobs","UPDATE OF ready","OLD.ready=0 AND NEW.ready=1",
            "SELECT 'entry' AS kind,r.entry_id AS key FROM entry_revisions r JOIN entry_heads h ON h.entry_id=r.entry_id AND h.revision_id=r.id WHERE r.blob_hash=NEW.content_hash
             UNION ALL SELECT 'directory',e.parent_id FROM entry_revisions r JOIN entry_heads h ON h.entry_id=r.entry_id AND h.revision_id=r.id JOIN entries e ON e.id=r.entry_id WHERE r.blob_hash=NEW.content_hash
             UNION ALL SELECT 'snapshot_entry',root_entry_id FROM snapshots WHERE manifest_blob_hash=NEW.content_hash
             UNION ALL SELECT 'snapshot_path',root_path_hint FROM snapshots WHERE manifest_blob_hash=NEW.content_hash")?;
        tx.commit()?;
        self.0 = true;
        Ok(())
    }

    pub(super) fn stop(&mut self, conn: &Connection) -> Result<()> {
        let tx = conn.unchecked_transaction()?;
        let names = tx.prepare("SELECT name FROM sqlite_temp_schema WHERE type='trigger' AND name GLOB 'workspace_watch_[0-9]*'")?
            .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        for name in names {
            tx.execute_batch(&format!("DROP TRIGGER temp.{name}"))?;
        }
        tx.execute_batch("DROP TABLE temp.workspace_changes")?;
        tx.commit()?;
        self.0 = false;
        Ok(())
    }

    pub(super) fn commit(&self, tx: rusqlite::Transaction<'_>, streams: &Hub) -> Result<()> {
        let changes = self.collect(&tx)?;
        tx.commit()?;
        changes.publish(streams);
        Ok(())
    }

    fn collect(&self, conn: &Connection) -> Result<Changes> {
        if !self.0 {
            return Ok(Changes::default());
        }
        let mut stmt = conn.prepare_cached(
            "SELECT cursor,kind,key FROM temp.workspace_changes ORDER BY cursor,kind,key",
        )?;
        let mut rows = stmt.query([])?;
        let mut batches = BTreeMap::<i64, QueryChanges>::new();
        let mut count = 0;
        while let Some(row) = rows.next()? {
            count += 1;
            if count > KEY_LIMIT {
                break;
            }
            let cursor = row.get(0)?;
            let batch = batches.entry(cursor).or_default();
            let key: String = row.get(2)?;
            match row.get::<_, String>(1)?.as_str() {
                "overflow" => {
                    count = KEY_LIMIT + 1;
                    break;
                }
                "entry" => {
                    batch.entry_ids.insert(key);
                }
                "tree" => {
                    batch.directory_ids.insert(key.clone());
                    batch.canvas_directory_ids.insert(key);
                }
                "directory" => {
                    batch.directory_ids.insert(key);
                }
                "canvas" => {
                    batch.canvas_directory_ids.insert(key);
                }
                "comments" => {
                    batch.comment_entry_ids.insert(key);
                }
                "snapshot_entry" => {
                    batch.snapshot_entry_ids.insert(key);
                }
                "snapshot_path" => {
                    batch.snapshot_paths.insert(key);
                }
                "branch" => {
                    batch.branch_ids.insert(key);
                }
                _ => unreachable!("workspace watch supplied an unknown query kind"),
            }
        }
        drop(rows);
        if count > 0 {
            conn.execute("DELETE FROM temp.workspace_changes", [])?;
        }
        if count > KEY_LIMIT {
            return Ok(Changes::Resync(commit_cursor(conn)?));
        }
        Ok(Changes::Queries(batches))
    }
}

#[derive(Serialize, Default)]
pub(super) struct QueryChanges {
    entry_ids: BTreeSet<String>,
    directory_ids: BTreeSet<String>,
    canvas_directory_ids: BTreeSet<String>,
    comment_entry_ids: BTreeSet<String>,
    snapshot_entry_ids: BTreeSet<String>,
    snapshot_paths: BTreeSet<String>,
    branch_ids: BTreeSet<String>,
}

pub(super) enum Changes {
    Queries(BTreeMap<i64, QueryChanges>),
    Resync(i64),
}
impl Default for Changes {
    fn default() -> Self {
        Self::Queries(BTreeMap::new())
    }
}
impl Changes {
    pub(super) fn publish(self, streams: &Hub) {
        #[derive(Serialize)]
        struct Event {
            commit_cursor: i64,
            #[serde(flatten)]
            queries: QueryChanges,
        }
        match self {
            Self::Queries(changes) => {
                for (commit_cursor, queries) in changes {
                    streams.publish_global_serializable(
                        "workspace.changed",
                        &Event {
                            commit_cursor,
                            queries,
                        },
                    );
                }
            }
            Self::Resync(cursor) => {
                streams.publish_global("resync", json!({"commit_cursor":cursor}))
            }
        }
    }
}

impl super::Db {
    pub async fn open_workspace_stream(&self) -> Result<(broadcast::Receiver<Notice>, i64)> {
        self.call(|s| {
            s.workspace_watch.start(&s.conn)?;
            let (_, rx) = s.streams.subscribe_global();
            Ok((rx, commit_cursor(&s.conn)?))
        })
        .await
    }
}
