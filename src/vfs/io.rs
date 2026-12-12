use crate::{App, Error, Result};
use axum::body::Bytes;
use mygo_state::vfs::{
    VfsEntryInfo, current_revision,
    snapshot::{self, Destination, VfsSnapshotView},
};
use mygo_types::{
    BlobOwnerKind,
    id::{BranchId, SnapshotId},
};

pub(super) async fn hydrate(app: &App, entry: &VfsEntryInfo, hash: [u8; 32]) -> Result<()> {
    if !entry.local_present {
        app.cluster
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
    app: &App,
    path: &str,
    max_bytes: usize,
) -> Result<(VfsEntryInfo, Bytes)> {
    let (mut e, hash) = app
        .db
        .get_readable_file(path, mygo_state::store::principal::LOCAL_PRINCIPAL)
        .await?;
    if e.byte_len < 0 || e.byte_len as u64 > max_bytes as u64 {
        return Err(Error::bad("VFS file exceeds the requested byte budget"));
    }
    hydrate(app, &e, hash).await?;
    let bytes = app
        .db
        .read_local_revision(current_revision(&e)?, hash, max_bytes)
        .await?;
    e.local_present = true;
    Ok((e, bytes))
}

pub async fn create_snapshot(
    app: &App,
    raw: &str,
    branch_id: Option<BranchId>,
    label: &str,
) -> Result<VfsSnapshotView> {
    snapshot::create_as(
        &app.db,
        raw,
        branch_id,
        label,
        mygo_state::store::principal::LOCAL_PRINCIPAL,
    )
    .await
}

pub(super) async fn ensure_manifest(
    app: &App,
    id: SnapshotId,
    principal: &str,
) -> Result<snapshot::SnapshotManifest> {
    let manifest = app.db.snapshot_manifest(id, principal).await?;
    if !manifest.present {
        app.cluster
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

pub(super) async fn get_snapshot(
    app: &App,
    id: SnapshotId,
    principal: &str,
) -> Result<VfsSnapshotView> {
    ensure_manifest(app, id, principal)
        .await?
        .load(&app.db, principal)
        .await
}

pub async fn restore_snapshot(
    app: &App,
    dest: Option<&str>,
    id: SnapshotId,
    principal: &str,
) -> Result<VfsSnapshotView> {
    let manifest = ensure_manifest(app, id, principal).await?;
    Ok(
        snapshot::materialize(&app.db, manifest, dest, Destination::Replace, principal)
            .await?
            .0,
    )
}
pub async fn fork_snapshot(
    app: &App,
    id: SnapshotId,
    dest: &str,
    principal: &str,
) -> Result<usize> {
    let manifest = ensure_manifest(app, id, principal).await?;
    Ok(snapshot::materialize(
        &app.db,
        manifest,
        Some(dest),
        Destination::Vacant,
        principal,
    )
    .await?
    .1)
}
