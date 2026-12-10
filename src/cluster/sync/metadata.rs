use super::*;
use crate::{
    blobs,
    id::{CommentId, LinkId, PlacementId, PlanId, RunId, SnapshotId},
    store::DbTx,
};
use rusqlite::types::Value as SqlValue;
use serde_json::Value;

pub(super) struct RowChange {
    table: &'static str,
    key: &'static str,
    clock: &'static str,
    columns: &'static str,
    row: Value,
}
impl RowChange {
    pub fn decode(kind: &str, row: Value, scope: Scope) -> Result<Option<Self>> {
        let (table, key, clock, columns) = match (scope, kind) {
            (Scope::Workspace, "placement.upsert") => (
                "placements",
                "id",
                "hlc_ts",
                "id,directory_id,target_kind,target_id,x,y,w,h,collapsed,color,deleted,hlc_ts",
            ),
            (Scope::Workspace, "link.upsert") => (
                "canvas_links",
                "id",
                "hlc_ts",
                "id,directory_id,from_placement_id,to_placement_id,label,deleted,hlc_ts",
            ),
            (Scope::Workspace, "comment.upsert") => (
                "comments",
                "id",
                "hlc_ts",
                "id,entry_id,revision_id,anchor_json,author,body,status,reply,resolved_by_message_id,created_at,updated_at,deleted,hlc_ts",
            ),
            (Scope::Workspace, "subscription.upsert") => (
                "branch_subscriptions",
                "branch_id,target_kind,target_id",
                "hlc_ts",
                "branch_id,target_kind,target_id,muted,hlc_ts",
            ),
            (Scope::Workspace, "plan.upsert") => (
                "input_plans",
                "id",
                "state",
                "id,branch_id,head_message_id,inbox_ids_json,model_id,protocol,renderer_version,segments_blob_hash,deps_fingerprint,est_input_tokens,state,expires_at,created_at",
            ),
            (Scope::Workspace, "snapshot.create") => (
                "snapshots",
                "id",
                "",
                "id,root_entry_id,root_path_hint,root_kind,branch_id,label,manifest_blob_hash,file_count,created_at",
            ),
            (Scope::Calls, "run.receipt") => (
                "runs",
                "id",
                "outcome",
                "id,branch_id,plan_id,delegation_json,attempt_no,input_end_position,origin_node_id,outcome,model_id,reasoning_effort,cache_ttl,started_at,finished_at,upstream_response_id,http_status,error_summary,raw_usage,input_uncached_tokens,cache_read_tokens,cache_write_tokens,cache_write_1h_tokens,output_tokens,reasoning_tokens,pricing_snapshot,cost_nano_usd,request_bytes,response_bytes,ttfb_ms,ttft_ms,retry_count,metrics",
            ),
            _ => return Ok(None),
        };
        let obj = row
            .as_object()
            .ok_or_else(|| Error::bad("metadata must be an object"))?;
        if obj.len() != columns.split(',').count()
            || columns.split(',').any(|k| !obj.contains_key(k))
        {
            return Err(Error::bad("unexpected metadata fields"));
        }
        let id = row["id"].as_str().unwrap_or("");
        let valid = match table {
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
            "input_plans" => id.parse::<PlanId>().is_ok(),
            "snapshots" => id.parse::<SnapshotId>().is_ok(),
            "runs" => id.parse::<RunId>().is_ok(),
            "branch_subscriptions" => row["branch_id"]
                .as_str()
                .is_some_and(|s| s.parse::<BranchId>().is_ok()),
            _ => false,
        };
        if !valid {
            return Err(Error::bad(
                "invalid replicated record identity or coordinates",
            ));
        }
        Ok(Some(Self {
            table,
            key,
            clock,
            columns,
            row,
        }))
    }
    pub fn apply(self, tx: &mut DbTx<'_>, writer: &str, certified: bool) -> Result<bool> {
        if self.table == "runs" && !certified && self.row["origin_node_id"] != writer {
            return Err(Error::forbidden("run receipt writer mismatch"));
        }
        if self.clock == "hlc_ts" {
            tx.observe_hlc(
                self.row["hlc_ts"]
                    .as_str()
                    .ok_or_else(|| Error::bad("missing record clock"))?,
            )?;
        }
        let mut values = Vec::new();
        let mut updates = Vec::new();
        for col in self.columns.split(',') {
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
            if !self.key.split(',').any(|k| k == col) {
                updates.push(if col == "deleted" {
                    "deleted=max(deleted,excluded.deleted)".into()
                } else {
                    format!("{col}=excluded.{col}")
                });
            }
        }
        let condition = match self.clock {
            "hlc_ts" => "excluded.hlc_ts>hlc_ts",
            "state" => {
                "state='staged' AND excluded.state='committed' AND segments_blob_hash=excluded.segments_blob_hash"
            }
            "outcome" => {
                "origin_node_id=excluded.origin_node_id AND outcome='running' AND excluded.outcome<>'running'"
            }
            "" => "0",
            _ => unreachable!(),
        };
        let replica = if self.table == "runs" {
            values.push(SqlValue::Text(writer.to_owned()));
            ",replica_writer"
        } else {
            ""
        };
        let sql = format!(
            "INSERT INTO {}({}{replica}) VALUES({}) ON CONFLICT({}) DO UPDATE SET {} WHERE {condition}",
            self.table,
            self.columns,
            vec!["?"; values.len()].join(","),
            self.key,
            updates.join(",")
        );
        tx.prepare_cached(&sql)?
            .execute(rusqlite::params_from_iter(values))?;
        Ok(true)
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Reference {
    owner_kind: String,
    owner_id: String,
    slot: String,
    blob_hash: String,
    byte_len: i64,
    mime_type: String,
    filename: String,
    created_at: i64,
}
impl Reference {
    pub async fn prepare(
        self,
        engine: &SyncEngine,
        peer: &str,
        mgen: i64,
    ) -> Result<(Self, blobs::PreparedBlob)> {
        if !matches!(
            self.owner_kind.as_str(),
            "message_part" | "snapshot" | "plan"
        ) || self.slot.len() > 255
            || self.created_at < 0
        {
            return Err(Error::bad("unknown workspace blob owner"));
        }
        let source = blobs::BlobSource {
            owner_kind: self.owner_kind.clone(),
            owner_id: self.owner_id.clone(),
            slot: self.slot.clone(),
        };
        let blob = engine
            .verify_source_bytes(
                peer,
                mgen,
                source,
                "workspace",
                blobs::hex_decode_32(&self.blob_hash)?,
                self.byte_len,
            )
            .await?;
        Ok((self, blob))
    }
    pub fn apply(self, tx: &mut DbTx<'_>, bytes: blobs::PreparedBlob) -> Result<bool> {
        let hash = blobs::store_prepared(tx, &bytes)?;
        let reference = blobs::ResolvedBlobRef {
            hash,
            byte_len: self.byte_len,
            mime_type: self.mime_type,
            filename: self.filename,
        };
        blobs::put_ref(
            tx,
            &self.owner_kind,
            &self.owner_id,
            &self.slot,
            &reference,
            "workspace",
        )?;
        Ok(true)
    }
}
