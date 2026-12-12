use crate::Result;
use mygo_trust::acl::DataScopes;
use rusqlite::{Connection, params};
use std::sync::LazyLock;

// Bind time, publication requirement, workspace visibility and whether to select only missing bytes.
// Each row binds one durable source to its actual owner. Local-only handles never enter this set.
pub(in crate::cluster) const LIVE_REFS: &str = "SELECT r.* FROM blob_refs r WHERE r.expires_at IS NULL
    AND r.scope='workspace' AND ?3
    AND (NOT ?4 OR NOT EXISTS(SELECT 1 FROM blobs b WHERE b.content_hash=r.blob_hash AND b.byte_len=r.byte_len))
    AND (NOT ?2 OR EXISTS (SELECT 1 FROM sync_digests d WHERE d.scope=r.scope AND d.item_key=CASE r.owner_kind
        WHEN 'revision' THEN json_array('entry_revisions',r.owner_id)
        ELSE json_array('blob_refs',r.owner_kind,r.owner_id,r.slot) END))
    AND CASE r.owner_kind
      WHEN 'revision' THEN r.scope='workspace' AND r.slot='' AND EXISTS (
        SELECT 1 FROM entry_revisions v JOIN entries e ON e.id=v.entry_id WHERE v.id=r.owner_id
          AND e.kind='file' AND v.blob_hash=r.blob_hash AND v.byte_len=r.byte_len
          AND ((?2 AND EXISTS(SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('entries',e.id))) OR (NOT ?2 AND e.deleted=0)))
      WHEN 'inbox_part' THEN r.scope='workspace' AND EXISTS (
        SELECT 1 FROM queued_media q WHERE q.inbox_id=r.owner_id AND q.slot=r.slot
          AND q.digest=lower(hex(r.blob_hash)) AND q.byte_len=r.byte_len AND q.mime_type=r.mime_type AND q.filename=r.filename
          AND (NOT ?2 OR (EXISTS (SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('inbox',q.inbox_id))
            AND EXISTS (SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('branches',q.branch_id)))))
      WHEN 'message_part' THEN r.scope='workspace' AND EXISTS (
        SELECT 1 FROM messages m WHERE m.id=r.owner_id AND (NOT ?2 OR EXISTS (
          SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('messages',m.id)))
        AND ((?2 AND EXISTS (SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('branches',m.branch_origin_id)))
          OR (NOT ?2 AND (EXISTS (SELECT 1 FROM branches b WHERE b.id=m.branch_origin_id AND b.deleted=0)
            OR EXISTS (SELECT 1 FROM branch_context c JOIN branches b ON b.id=c.branch_id WHERE c.message_id=m.id AND b.deleted=0))))
        AND EXISTS (SELECT 1 FROM json_each(m.payload_json, CASE m.kind
          WHEN 'merge_import' THEN CASE json_extract(m.payload_json,'$.kind')
            WHEN 'tool_result' THEN '$.payload.output' ELSE '$.payload.content' END
          WHEN 'tool_result' THEN '$.output' ELSE '$.content' END) p
          WHERE p.type='object' AND CAST(p.key AS TEXT)=r.slot AND p.value->>'$.type' IN ('image','audio','video','file')
            AND p.value->>'$.source.owner_kind'=r.owner_kind AND p.value->>'$.source.owner_id'=r.owner_id
            AND p.value->>'$.source.slot'=r.slot AND p.value->>'$.blob_hash'=lower(hex(r.blob_hash))
            AND p.value->>'$.byte_len'=r.byte_len AND p.value->>'$.mime_type'=r.mime_type
            AND p.value->>'$.filename'=r.filename))
      WHEN 'snapshot' THEN r.scope='workspace' AND EXISTS (
        SELECT 1 FROM snapshots s WHERE s.id=r.owner_id AND (NOT ?2 OR EXISTS (
          SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('snapshots',s.id)))
        AND ((r.slot='manifest' AND s.manifest_blob_hash=r.blob_hash) OR (r.slot GLOB 'entry:*' AND EXISTS (
          SELECT 1 FROM entry_revisions v WHERE v.id=substr(r.slot,7) AND v.blob_hash=r.blob_hash AND v.byte_len=r.byte_len))))
      WHEN 'plan' THEN r.scope='workspace' AND EXISTS (
        SELECT 1 FROM input_plans p WHERE p.id=r.owner_id AND (NOT ?2 OR EXISTS (
          SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('input_plans',p.id)))
        AND (p.state='committed' OR (p.state='staged' AND p.expires_at>?1))
        AND ((r.slot='segments' AND p.segments_blob_hash=r.blob_hash) OR
          (CAST(substr(r.slot,7) AS INTEGER)>=0 AND r.slot=printf('media:%d',CAST(substr(r.slot,7) AS INTEGER)))))
      ELSE 0 END";

pub(in crate::cluster) const PENDING_REVISIONS: &str = "SELECT p.* FROM pending_revision_bytes p
    JOIN entry_revisions v ON v.id=p.revision_id AND v.blob_hash=p.blob_hash AND v.byte_len=p.byte_len
    JOIN entries e ON e.id=v.entry_id AND e.kind='file'
    WHERE ?3 AND ((NOT ?2 AND e.deleted=0) OR (?2 AND
        EXISTS(SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('entries',e.id)) AND
        EXISTS(SELECT 1 FROM sync_digests d WHERE d.scope='workspace' AND d.item_key=json_array('entry_revisions',v.id))))";

pub(in crate::cluster) fn missing_blob_counts(
    conn: &Connection,
    scopes: &DataScopes,
) -> Result<(i64, i64)> {
    if !scopes.sessions_read {
        return Ok((0, 0));
    }
    static SQL: LazyLock<String> = LazyLock::new(|| {
        format!(
            "SELECT count(*),coalesce(sum(byte_len),0) FROM (
               SELECT blob_hash,max(byte_len) AS byte_len FROM (
                 SELECT blob_hash,byte_len FROM ({PENDING_REVISIONS})
                 UNION ALL SELECT blob_hash,byte_len FROM ({LIVE_REFS})
               ) GROUP BY blob_hash)"
        )
    });
    Ok(conn.prepare_cached(&SQL)?.query_row(
        params![mygo_base::utc::now_ms(), true, scopes.sessions_read, true],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?)
}
