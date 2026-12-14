use super::index::Scope;
use crate::{
    Error, Result, blobs,
    cluster::records::{MergePolicy, Projection},
    store::{DbTx, retention},
};
use mygo_trust::acl::LocalCapCeiling;
use mygo_types::id::{BranchId, CommentId, LinkId, PlacementId, PlanId, RunId, SnapshotId};
use rusqlite::types::Value as SqlValue;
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
                    && row["segments_byte_len"].as_u64().is_some_and(|len| {
                        (1..=crate::plans::MAX_DOCUMENT_BYTES as u64).contains(&len)
                    })
                    && row["media_blobs"].is_string()
                    && match row["state"].as_str() {
                        Some("staged" | "expired") => row["expires_at"].as_i64().is_some(),
                        Some("committed") => row["expires_at"].is_null(),
                        _ => false,
                    }
            }
            "snapshots" => id.parse::<SnapshotId>().is_ok() && row["file_blobs"].is_string(),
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
        let table = self.projection.table;
        let id = self.row["id"].as_str().unwrap_or_default();
        let was_held = table == "input_plans" && retention::plan_held(tx, id)?;
        let mut values = Vec::new();
        let mut updates = Vec::new();
        for col in self.projection.columns.split(',') {
            let val = match &self.row[col] {
                Value::String(s)
                    if table == "input_plans"
                        && col == "state"
                        && s == "staged"
                        && self.row["expires_at"]
                            .as_i64()
                            .is_some_and(|deadline| deadline <= mygo_base::utc::now_ms()) =>
                {
                    SqlValue::Text("expired".into())
                }
                Value::String(s) if col == "media_blobs" => {
                    SqlValue::Blob(retention::decode(s, mygo_model::input::MAX_MEDIA)?)
                }
                Value::String(s) if col == "file_blobs" => {
                    let bytes = retention::decode(s, crate::vfs::MAX_ENTRIES)?;
                    retention::check_snapshot(
                        &bytes,
                        self.row["file_count"]
                            .as_u64()
                            .filter(|n| *n <= crate::vfs::MAX_ENTRIES as u64)
                            .ok_or_else(|| Error::bad("invalid snapshot count"))?
                            as usize,
                        self.row["manifest_byte_len"]
                            .as_u64()
                            .filter(|n| *n <= crate::vfs::MAX_METADATA as u64)
                            .ok_or_else(|| Error::bad("invalid snapshot length"))?
                            as usize,
                    )?;
                    SqlValue::Blob(bytes)
                }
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
        if changed != 0 {
            match table {
                "input_plans" => {
                    retention::plan(tx, id, was_held)?;
                    tx.staged.plan_staged |= self.row["state"] == "staged";
                }
                "snapshots" => retention::snapshot(tx, id)?,
                _ => (),
            }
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
