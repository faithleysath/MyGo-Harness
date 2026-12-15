use crate::{
    Error, Result, blobs,
    cluster::records::{MergePolicy, Projection},
    store::{DbTx, retention},
};
use mygo_types::id::{BranchId, CommentId, EntryId, LinkId, PlacementId, RunId, SnapshotId};
use rusqlite::types::Value as SqlValue;
use rusqlite::{OptionalExtension, types::ValueRef};
use serde_json::Value;

pub struct RowChange {
    projection: &'static Projection,
    policy: MergePolicy,
    row: Value,
}
impl RowChange {
    pub fn decode(kind: &str, row: Value) -> Result<Option<Self>> {
        let Some(projection) = crate::cluster::records::projection(kind) else {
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
                    && match (row["target_kind"].as_str(), row["target_id"].as_str()) {
                        (Some("entry"), Some(id)) => id.parse::<EntryId>().is_ok(),
                        (Some("branch"), Some(id)) => id.parse::<BranchId>().is_ok(),
                        _ => false,
                    }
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
    pub(super) fn apply(self, tx: &mut DbTx<'_>, writer: &str) -> Result<bool> {
        if self.policy == MergePolicy::Run && !accept_run(tx, &self.row, self.projection.columns)? {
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
        let mut values = Vec::new();
        let mut updates = Vec::new();
        for col in self.projection.columns.split(',') {
            let val = match &self.row[col] {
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
                Value::String(s) if col == "manifest_blob_hash" => {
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
        if self.policy == MergePolicy::Immutable {
            self.check_immutable_fields(tx, &values)?;
        }
        let condition = match self.policy {
            MergePolicy::Tombstone => "excluded.hlc_ts>hlc_ts OR excluded.deleted>deleted",
            MergePolicy::Clock => "excluded.hlc_ts>hlc_ts",
            MergePolicy::Run => {
                "origin_node_id=excluded.origin_node_id AND outcome='running' AND excluded.outcome<>'running'"
            }
            MergePolicy::Immutable => "0",
        };
        let replica = if self.policy == MergePolicy::Run {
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
        if changed != 0 && table == "snapshots" {
            retention::snapshot(tx, id)?;
        }
        Ok(true)
    }

    fn check_immutable_fields(&self, tx: &DbTx<'_>, values: &[SqlValue]) -> Result<()> {
        let fields = self
            .projection
            .columns
            .split(',')
            .enumerate()
            .skip(1)
            .map(|(index, col)| format!("{col} IS ?{}", index + 1))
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

fn accept_run(tx: &DbTx<'_>, incoming: &Value, columns: &str) -> Result<bool> {
    let id = incoming["id"]
        .as_str()
        .ok_or_else(|| Error::bad("missing run ID"))?;
    let sql = format!("SELECT {columns} FROM runs WHERE id=?");
    let saved: Option<Value> = tx
        .prepare_cached(&sql)?
        .query_row([id], |r| {
            let mut out = serde_json::Map::new();
            for (i, col) in columns.split(',').enumerate() {
                let v = match r.get_ref(i)? {
                    ValueRef::Integer(n) => Value::from(n),
                    ValueRef::Null => Value::Null,
                    text => Value::from(text.as_str().map_err(rusqlite::Error::from)?),
                };
                out.insert(col.into(), v);
            }
            Ok(Value::Object(out))
        })
        .optional()?;
    let Some(saved) = saved else {
        return Ok(true);
    };
    for col in [
        "branch_id",
        "delegation_json",
        "attempt_no",
        "input_end_position",
        "input_head_message_id",
        "origin_node_id",
        "model_id",
        "reasoning_effort",
        "cache_ttl",
        "started_at",
    ] {
        if saved[col] != incoming[col] {
            return Err(Error::conflict("immutable run attempt changed"));
        }
    }
    // Billing can annotate the frozen tariff with the tier actually used at settlement.
    fn tariff(row: &Value) -> Result<Option<Value>> {
        row["pricing_snapshot"]
            .as_str()
            .map(|raw| {
                let mut value: Value =
                    serde_json::from_str(raw).map_err(|_| Error::bad("invalid frozen tariff"))?;
                if let Some(obj) = value.as_object_mut() {
                    obj.remove("matched_tier_index");
                }
                Ok(value)
            })
            .transpose()
    }
    if tariff(&saved)? != tariff(incoming)? {
        return Err(Error::conflict("immutable run tariff changed"));
    }
    if saved["outcome"] == incoming["outcome"] {
        if columns.split(',').any(|col| saved[col] != incoming[col]) {
            return Err(Error::conflict("immutable run receipt changed"));
        }
        return Ok(false);
    }
    if saved["outcome"] == "running" {
        return Ok(true);
    }
    if incoming["outcome"] == "running" {
        return Ok(false);
    }
    Err(Error::conflict("conflicting final run receipts"))
}
