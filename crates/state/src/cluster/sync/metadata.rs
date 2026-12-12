use super::{blob_state::ScopedBlobRef, index::Scope};
use crate::{
    Error, Result, blobs,
    cluster::{
        identity::assert_membership_gen,
        records::{MergePolicy, Projection},
    },
    store::{Db, DbTx},
};
use mygo_trust::acl::LocalCapCeiling;
use mygo_types::{
    BlobOwnerKind, BlobScope,
    id::{BranchId, CommentId, LinkId, PlacementId, PlanId, RunId, SnapshotId},
};
use rusqlite::{OptionalExtension, params, types::Value as SqlValue};
use serde::Deserialize;
use serde_json::Value;

pub struct RowChange {
    projection: &'static Projection,
    policy: MergePolicy,
    row: Value,
}
impl RowChange {
    pub fn decode(kind: &str, row: Value, scope: Scope) -> Result<Option<Self>> {
        let Some(projection) = crate::cluster::records::projection(scope.name(), kind) else {
            return Ok(None);
        };
        let Some(policy) = projection.merge else {
            return Ok(None);
        };
        let columns = projection.columns;
        let obj = row
            .as_object()
            .ok_or_else(|| Error::bad("metadata must be an object"))?;
        if obj.len() != columns.split(',').count()
            || columns.split(',').any(|k| !obj.contains_key(k))
        {
            return Err(Error::bad("unexpected metadata fields"));
        }
        let id = row["id"].as_str().unwrap_or("");
        let valid = match projection.table {
            "placements" => {
                id.parse::<PlacementId>().is_ok()
                    && row["w"].as_f64().is_some_and(|v| v > 0.0)
                    && row["h"].as_f64().is_some_and(|v| v > 0.0)
                    && row["color"]
                        .as_str()
                        .is_some_and(|s| s.len() <= 64 && !s.chars().any(char::is_control))
                    && ["x", "y", "w", "h"]
                        .iter()
                        .all(|k| row[k].as_f64().is_some_and(f64::is_finite))
            }
            "canvas_links" => id.parse::<LinkId>().is_ok(),
            "comments" => id.parse::<CommentId>().is_ok(),
            "input_plans" => {
                id.parse::<PlanId>().is_ok()
                    && match row["state"].as_str() {
                        Some("staged" | "expired") => row["expires_at"].as_i64().is_some(),
                        Some("committed") => row["expires_at"].is_null(),
                        _ => false,
                    }
            }
            "snapshots" => id.parse::<SnapshotId>().is_ok(),
            "runs" => id.parse::<RunId>().is_ok(),
            "branch_subscriptions" => row["branch_id"]
                .as_str()
                .is_some_and(|s| s.parse::<BranchId>().is_ok()),
            _ => false,
        };
        if !valid {
            return Err(Error::bad("invalid replicated metadata"));
        }
        Ok(Some(Self {
            projection,
            policy,
            row,
        }))
    }
    pub(super) fn apply(
        self,
        tx: &mut DbTx<'_>,
        writer: &str,
        ceiling: &LocalCapCeiling,
    ) -> Result<bool> {
        if self.policy == MergePolicy::SignedRun
            && !crate::cluster::proofs::accept_run(tx, &self.row, ceiling)?
        {
            return Ok(true);
        }
        if matches!(self.policy, MergePolicy::Tombstone | MergePolicy::Clock) {
            tx.observe_hlc(
                self.row["hlc_ts"]
                    .as_str()
                    .ok_or_else(|| Error::bad("missing record clock"))?,
            )?;
        }
        let mut values = Vec::new();
        let mut updates = Vec::new();
        for col in self.projection.columns.split(',') {
            let val = match &self.row[col] {
                Value::Null => SqlValue::Null,
                Value::String(s) if matches!(col, "segments_blob_hash" | "manifest_blob_hash") => {
                    SqlValue::Blob(blobs::hex_decode_32(s)?.to_vec())
                }
                Value::String(s) => SqlValue::Text(s.to_owned()),
                Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        SqlValue::Integer(i)
                    } else {
                        SqlValue::Real(
                            n.as_f64()
                                .filter(|n| n.is_finite())
                                .ok_or_else(|| Error::bad("invalid numeric metadata"))?,
                        )
                    }
                }
                _ => return Err(Error::bad("invalid metadata type")),
            };
            values.push(val);
            if !self.projection.keys.split(',').any(|k| k == col) {
                updates.push(if col == "deleted" {
                    "deleted=max(deleted,excluded.deleted)".into()
                } else if self.policy == MergePolicy::Tombstone {
                    format!(
                        "{col}=CASE WHEN excluded.hlc_ts>hlc_ts THEN excluded.{col} ELSE {col} END"
                    )
                } else {
                    format!("{col}=excluded.{col}")
                });
            }
        }
        if matches!(self.policy, MergePolicy::Immutable | MergePolicy::Plan) {
            self.check_frozen_fields(tx, &values)?;
        }
        let condition = match self.policy {
            MergePolicy::Tombstone => "excluded.hlc_ts>hlc_ts OR excluded.deleted>deleted",
            MergePolicy::Clock => "excluded.hlc_ts>hlc_ts",
            MergePolicy::Plan => {
                "(state='staged' AND excluded.state='expired') OR (state<>'committed' AND excluded.state='committed')"
            }
            MergePolicy::SignedRun => {
                "origin_node_id=excluded.origin_node_id AND outcome='running' AND excluded.outcome<>'running'"
            }
            MergePolicy::Immutable => "0",
        };
        let replica = if self.policy == MergePolicy::SignedRun {
            values.push(SqlValue::Text(writer.to_owned()));
            ",replica_writer"
        } else {
            ""
        };
        let sql = format!(
            "INSERT INTO {}({}{replica}) VALUES({}) ON CONFLICT({}) DO UPDATE SET {} WHERE {condition}",
            self.projection.table,
            self.projection.columns,
            vec!["?"; values.len()].join(","),
            self.projection.keys,
            updates.join(",")
        );
        let changed = tx
            .prepare_cached(&sql)?
            .execute(rusqlite::params_from_iter(&values))?;
        if changed != 0 && self.policy == MergePolicy::Plan && self.row["state"] == "expired" {
            tx.prepare_cached("DELETE FROM blob_refs WHERE owner_kind='plan' AND owner_id=?")?
                .execute([&values[0]])?;
        }
        Ok(true)
    }

    fn check_frozen_fields(&self, tx: &DbTx<'_>, values: &[SqlValue]) -> Result<()> {
        // Both record types have an immutable body. A committed plan clears its staging deadline.
        let fields = self
            .projection
            .columns
            .split(',')
            .enumerate()
            .filter_map(|(index, col)| {
                let n = index + 1;
                match col {
                    "id" | "state" => None,
                    "expires_at" => Some(format!(
                        "(expires_at IS NULL OR ?{n} IS NULL OR expires_at IS ?{n})"
                    )),
                    _ => Some(format!("{col} IS ?{n}")),
                }
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let sql = format!(
            "SELECT 1 FROM {} WHERE id=?1 AND NOT ({fields})",
            self.projection.table
        );
        if tx
            .prepare_cached(&sql)?
            .exists(rusqlite::params_from_iter(values))?
        {
            return Err(Error::conflict(
                "immutable record ID is already bound to different contents",
            ));
        }
        Ok(())
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reference {
    owner_kind: BlobOwnerKind,
    owner_id: String,
    slot: String,
    blob_hash: String,
    byte_len: i64,
    mime_type: String,
    filename: String,
    created_at: i64,
}
impl Reference {
    fn owner_ready(&self, conn: &rusqlite::Connection, hash: &[u8; 32]) -> Result<bool> {
        let index = |s: &str| s.parse::<usize>().ok().filter(|i| i.to_string() == s);
        let matches_owner: Option<bool> = match self.owner_kind.as_str() {
            "inbox_part" => {
                let id = self
                    .owner_id
                    .parse::<mygo_types::id::InboxId>()
                    .map_err(Error::bad)?;
                if index(&self.slot).is_none() {
                    return Err(Error::bad("invalid inbox part index"));
                }
                conn.prepare_cached("SELECT digest=lower(hex(?3)) AND byte_len=?4 AND mime_type=?5 AND filename=?6 FROM queued_media q WHERE q.inbox_id=?1 AND q.slot=?2 AND EXISTS(SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('inbox',q.inbox_id))")?
                    .query_row(params![id,self.slot,hash,self.byte_len,self.mime_type,self.filename],|r|r.get(0)).optional()?
            }
            "message_part" => {
                let id = self
                    .owner_id
                    .parse::<mygo_types::id::MessageId>()
                    .map_err(Error::bad)?;
                if index(&self.slot).is_none() {
                    return Err(Error::bad("invalid message part index"));
                }
                conn.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM json_each(m.payload_json, CASE m.kind
                        WHEN 'tool_result' THEN '$.output'
                        WHEN 'merge_import' THEN CASE m.payload_json->>'$.kind' WHEN 'tool_result' THEN '$.payload.output' ELSE '$.payload.content' END
                        ELSE '$.content' END) p
                        WHERE p.type='object' AND CAST(p.key AS TEXT)=?2 AND p.value->>'$.type' IN ('image','audio','video','file')
                          AND p.value->>'$.source.owner_kind'='message_part' AND p.value->>'$.source.owner_id'=?1 AND p.value->>'$.source.slot'=?2
                          AND p.value->>'$.blob_hash'=lower(hex(?3)) AND p.value->>'$.byte_len'=?4
                          AND p.value->>'$.mime_type'=?5 AND p.value->>'$.filename'=?6)
                     FROM messages m JOIN sync_digests d ON d.scope='workspace' AND d.item_key=json_array('messages',m.id)
                     WHERE m.id=?1 AND EXISTS (SELECT 1 FROM sync_digests b WHERE b.scope='workspace' AND b.item_key=json_array('branches',m.branch_origin_id))",
                )?.query_row(params![id, self.slot, hash, self.byte_len, self.mime_type, self.filename], |r| r.get(0)).optional()?
            }
            "snapshot" => {
                let id = self.owner_id.parse::<SnapshotId>().map_err(Error::bad)?;
                if self.slot == "manifest" {
                    conn.prepare_cached("SELECT manifest_blob_hash=?2 FROM snapshots WHERE id=?1")?
                        .query_row((id, hash), |r| r.get(0))
                        .optional()?
                } else {
                    let revision = self
                        .slot
                        .strip_prefix("entry:")
                        .and_then(|s| s.parse::<mygo_types::id::RevisionId>().ok())
                        .ok_or_else(|| Error::bad("invalid snapshot blob slot"))?;
                    conn.prepare_cached(
                        "SELECT r.blob_hash IS ?3 AND r.byte_len=?4 FROM snapshots s
                         JOIN entry_revisions r ON r.id=?2 WHERE s.id=?1",
                    )?
                    .query_row(params![id, revision, hash, self.byte_len], |r| r.get(0))
                    .optional()?
                }
            }
            "plan" => {
                let id = self.owner_id.parse::<PlanId>().map_err(Error::bad)?;
                if self.slot != "segments"
                    && !self
                        .slot
                        .strip_prefix("media:")
                        .and_then(index)
                        .is_some_and(|i| i < mygo_model::input::MAX_MEDIA)
                {
                    return Err(Error::bad("invalid plan blob slot"));
                }
                conn.prepare_cached(
                    "SELECT ?3<>'segments' OR segments_blob_hash=?4 FROM input_plans WHERE id=?1 AND
                       (state='committed' OR (state='staged' AND expires_at>?2))",
                )?.query_row(params![id, mygo_base::utc::now_ms(), self.slot, hash], |r| r.get(0)).optional()?
            }
            _ => return Err(Error::bad("unknown workspace blob owner")),
        };
        match matches_owner {
            Some(true) => Ok(true),
            None => Ok(false),
            Some(false) => Err(Error::conflict(
                "blob reference differs from its immutable owner",
            )),
        }
    }

    pub async fn prepare(self, db: &Db, mgen: i64) -> Result<Option<(Self, ScopedBlobRef)>> {
        if self.slot.len() > 255 || self.created_at < 0 {
            return Err(Error::bad("invalid workspace blob reference"));
        }
        let hash = blobs::hex_decode_32(&self.blob_hash)?;
        let ready = db
            .call(move |s| {
                assert_membership_gen(&s.conn, mgen)?;
                Ok(self.owner_ready(&s.conn, &hash)?.then_some(self))
            })
            .await?;
        let Some(reference) = ready else {
            return Ok(None);
        };
        let source = blobs::BlobSource {
            owner_kind: reference.owner_kind,
            owner_id: reference.owner_id.clone(),
            slot: reference.slot.clone(),
        };
        let proof = ScopedBlobRef {
            source,
            scope: BlobScope::Workspace,
            hash,
            byte_len: reference.byte_len,
        };
        Ok(Some((reference, proof)))
    }
    pub(super) fn apply(self, tx: &mut DbTx<'_>, bytes: blobs::PreparedBlob) -> Result<bool> {
        if !self.owner_ready(tx, bytes.hash())? {
            return Ok(false);
        }
        let hash = blobs::store_prepared(tx, &bytes)?;
        let reference = mygo_types::ResolvedBlobRef {
            hash,
            byte_len: self.byte_len,
            mime_type: self.mime_type,
            filename: self.filename,
        };
        blobs::insert_ref(
            tx,
            self.owner_kind,
            &self.owner_id,
            &self.slot,
            &reference,
            BlobScope::Workspace,
            None,
            "",
            Some(self.created_at),
        )?;
        Ok(true)
    }
}
