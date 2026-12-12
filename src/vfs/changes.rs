use super::*;
use crate::store::Db;

pub(super) fn changed(s: &crate::store::Store, path: &str, op: &str, mut event: Value) {
    event["path"] = json!(path);
    event["op"] = json!(op);
    s.publish_global("vfs.updated", event);
    if is_skills_path(path) {
        s.publish_global("skills.updated", json!({"path":path}));
    }
}

impl Db {
    pub(super) async fn remove_vfs(
        &self,
        path: String,
        recursive: bool,
        actor: String,
    ) -> Result<usize> {
        let path = normalize_path(&path)?;
        self.write(
            move |tx| {
                blobs::require_workspace_write(tx, &actor)?;
                let n = remove(tx, &path, recursive)?;
                Ok((n, path))
            },
            |s, (n, p)| {
                if n > 0 {
                    changed(s, &p, "delete", json!({"removed":n}));
                }
                Ok(n)
            },
        )
        .await
    }

    pub(super) async fn create_directory(
        &self,
        path: String,
        actor: String,
    ) -> Result<VfsEntryInfo> {
        self.write(
            move |tx| {
                blobs::require_workspace_write(tx, &actor)?;
                mkdir(tx, &path)
            },
            |s, e| {
                changed(s, &e.path, "mkdir", json!({"entry_id":e.entry_id}));
                Ok(e)
            },
        )
        .await
    }

    pub(super) async fn transfer_vfs(
        &self,
        from: String,
        to: String,
        moving: bool,
        actor: String,
    ) -> Result<usize> {
        let from = normalize_path(&from)?;
        let to = normalize_path(&to)?;
        self.write(
            move |tx| {
                let n = if moving {
                    blobs::require_workspace_write(tx, &actor)?;
                    move_tree(tx, &from, &to)?
                } else {
                    copy_tree_as(tx, &from, &to, &actor)?
                };
                Ok((n, from, to))
            },
            move |s, (n, from, to)| {
                changed(
                    s,
                    &to,
                    if moving { "move" } else { "copy" },
                    json!({"from":from,"count":n}),
                );
                if moving && is_skills_path(&from) && !is_skills_path(&to) {
                    s.publish_global("skills.updated", json!({"path":from}));
                }
                Ok(n)
            },
        )
        .await
    }

    pub(super) async fn import_file(
        &self,
        target: String,
        b: PreparedBlob,
        mime: String,
        base_revision: Option<RevisionId>,
        actor: String,
    ) -> Result<VfsEntryInfo> {
        self.write(
            move |tx| {
                Ok(write_prepared_as(
                    tx,
                    &target,
                    &b,
                    Some(&mime),
                    base_revision.as_slice(),
                    &actor,
                )?
                .entry)
            },
            |s, e| {
                changed(
                    s,
                    &e.path,
                    "import_nodefs",
                    json!({"entry_id":e.entry_id,"revision_id":e.revision_id}),
                );
                Ok(e)
            },
        )
        .await
    }
}
