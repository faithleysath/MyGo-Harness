use super::*;
use crate::id::{BranchId, EntryId, MessageId};
use std::collections::BTreeSet;

/// Preserve the local unpublished tail before replacing an epoch. Keep configuration
/// receipts in their original scope. Workspace edits additionally receive visible recovery roots.
pub(super) fn preserve(tx: &mut DbTx<'_>, scope: Scope, previous: i64, cut: i64) -> Result<()> {
    tx.execute("INSERT INTO epoch_recovery(cluster_id,scope,epoch,writer_id,seq,op_id,op_type,payload_json,created_at) SELECT (SELECT cluster_id FROM local_node WHERE id=1),scope,epoch,writer_id,seq,op_id,op_type,payload_json,created_at FROM ops WHERE scope=? AND epoch=? AND writer_id=? AND seq>?",params![scope.name(),previous,tx.node_id,cut])?;
    if !matches!(scope, Scope::Workspace) {
        return Ok(());
    }
    let key = params![previous, tx.node_id, cut];
    let files = tx
        .prepare_cached(
            "SELECT DISTINCT r.id,r.entry_id,e.name FROM epoch_recovery o
         JOIN entry_revisions r ON r.id=json_extract(o.payload_json,'$.id')
         JOIN entries e ON e.id=r.entry_id
         WHERE o.cluster_id=(SELECT cluster_id FROM local_node WHERE id=1)
           AND o.scope='workspace' AND o.epoch=? AND o.writer_id=? AND o.seq>?
           AND o.op_type='entry.revision' AND e.kind='file' ORDER BY r.id LIMIT 4097",
        )?
        .query_map(key, |r| {
            Ok((
                r.get::<_, RevisionId>(0)?,
                r.get::<_, EntryId>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let branches=tx.prepare_cached("SELECT DISTINCT b.id FROM epoch_recovery o JOIN branches b ON b.id=coalesce(json_extract(o.payload_json,'$.branch_origin_id'),json_extract(o.payload_json,'$.branch_id'),json_extract(o.payload_json,'$.id')) WHERE o.cluster_id=(SELECT cluster_id FROM local_node WHERE id=1) AND o.scope='workspace' AND o.epoch=? AND o.writer_id=? AND o.seq>? AND o.op_type IN ('branch.upsert','message.append','branch.head_set','inbox.upsert') LIMIT 4097")?.query_map(key,|r|r.get::<_,BranchId>(0))?.collect::<rusqlite::Result<BTreeSet<_>>>()?;
    if files.len() + branches.len() > 4096 {
        return Err(Error::conflict("recovery exceeds object budget"));
    }
    if files.is_empty() && branches.is_empty() {
        return Ok(());
    }
    let dir = format!("/Recovered epoch {previous} {}", EntryId::new()?);
    let recovered = crate::vfs::mkdir(tx, &dir)?
        .entry_id
        .ok_or_else(|| Error::internal("recovery directory missing"))?;
    for (revision, entry, name) in files {
        let root = blobs::lookup_ref(tx, "revision", revision.as_str(), "")?
            .ok_or_else(|| Error::conflict("unpublished revision source unavailable"))?;
        let path = format!("{dir}/{entry}/{revision}/{name}");
        crate::vfs::write_file_from_source(tx, &path, &root, &[])?;
    }
    for branch in branches {
        let tips: Vec<MessageId> = crate::cluster::ledger::probe_heads(tx, branch)?;
        for tip in tips {
            let fork = BranchId::new()?;
            let ts = tx.tick_hlc()?;
            let now = crate::utc::now_ms();
            tx.execute("INSERT INTO branches(id,directory_id,directory_ts,title,title_ts,model_id,reasoning_effort,cache_ttl,selection_ts,attached_extensions_json,attached_extensions_ts,status,status_ts,created_at,updated_at) SELECT ?1,?2,?3,'Recovered: '||title,?3,model_id,reasoning_effort,cache_ttl,?3,attached_extensions_json,?3,'paused',?3,?4,?4 FROM branches WHERE id=?5",params![fork,recovered,ts,now,branch])?;
            crate::graph::apply_head_change(tx, fork, None, Some(tip))?;
        }
    }
    Ok(())
}
