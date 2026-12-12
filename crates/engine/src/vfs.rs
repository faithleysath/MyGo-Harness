mod io;
pub(crate) mod mount;
use crate::{Capabilities, Result};
pub(crate) use io::{create_snapshot, ensure_and_read_file};
pub use io::{fork_snapshot, get_snapshot, hydrate, restore_snapshot};
use mygo_types::BlobOwnerKind;
pub async fn ensure_skills(host: &Capabilities, principal: &str) -> Result<()> {
    let missing = host
        .db
        .missing_skill_manifests(principal.to_owned())
        .await?;
    for (rev, hash) in missing {
        if let Err(err) = host
            .attachments
            .ensure_blob_ref(BlobOwnerKind::Revision, rev.as_str(), "", hash)
            .await
        {
            tracing::debug!(%rev, error=%err, "skill manifest bytes unavailable");
        }
    }
    Ok(())
}
