use crate::{Capabilities, Error, Result};
use bytes::Bytes;
use mygo_state::vfs::{
    VfsEntryInfo, current_revision,
    snapshot::{self, Destination, VfsSnapshotView},
};
use mygo_types::{
    BlobOwnerKind,
    id::{BranchId, SnapshotId},
};

pub async fn hydrate(services: &Capabilities, entry: &VfsEntryInfo, hash: [u8; 32]) -> Result<()> {
    if !entry.local_present {
        services
            .attachments
            .ensure_blob_ref(
                BlobOwnerKind::Revision,
                current_revision(entry)?.as_str(),
                "",
                hash,
            )
            .await?;
    }
    Ok(())
}

pub async fn ensure_and_read_file(
    services: &Capabilities,
    path: &str,
    max_bytes: usize,
) -> Result<(VfsEntryInfo, Bytes)> {
    let (mut e, hash) = services
        .db
        .get_readable_file(path, mygo_state::store::principal::LOCAL_PRINCIPAL)
        .await?;
    if e.byte_len < 0 || e.byte_len as u64 > max_bytes as u64 {
        return Err(Error::bad("VFS file exceeds the requested byte budget"));
    }
    hydrate(services, &e, hash).await?;
    let bytes = services
        .db
        .read_local_revision(current_revision(&e)?, hash, max_bytes)
        .await?;
    e.local_present = true;
    Ok((e, bytes))
}

pub async fn create_snapshot(
    services: &Capabilities,
    raw: &str,
    branch_id: Option<BranchId>,
    label: &str,
) -> Result<VfsSnapshotView> {
    snapshot::create_as(
        &services.db,
        raw,
        branch_id,
        label,
        mygo_state::store::principal::LOCAL_PRINCIPAL,
    )
    .await
}

pub(super) async fn ensure_manifest(
    services: &Capabilities,
    id: SnapshotId,
    principal: &str,
) -> Result<snapshot::SnapshotManifest> {
    let manifest = services.db.snapshot_manifest(id, principal).await?;
    if !manifest.present {
        services
            .attachments
            .ensure_blob_ref(
                BlobOwnerKind::Snapshot,
                id.as_str(),
                "manifest",
                manifest.hash,
            )
            .await?;
    }
    Ok(manifest)
}

pub async fn get_snapshot(
    services: &Capabilities,
    id: SnapshotId,
    principal: &str,
) -> Result<VfsSnapshotView> {
    ensure_manifest(services, id, principal)
        .await?
        .load(&services.db, principal)
        .await
}

pub async fn restore_snapshot(
    services: &Capabilities,
    dest: Option<&str>,
    id: SnapshotId,
    principal: &str,
) -> Result<VfsSnapshotView> {
    let manifest = ensure_manifest(services, id, principal).await?;
    Ok(snapshot::materialize(
        &services.db,
        manifest,
        dest,
        Destination::Replace,
        principal,
    )
    .await?
    .0)
}
pub async fn fork_snapshot(
    services: &Capabilities,
    id: SnapshotId,
    dest: &str,
    principal: &str,
) -> Result<usize> {
    let manifest = ensure_manifest(services, id, principal).await?;
    Ok(snapshot::materialize(
        &services.db,
        manifest,
        Some(dest),
        Destination::Vacant,
        principal,
    )
    .await?
    .1)
}
