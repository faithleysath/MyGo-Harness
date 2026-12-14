use super::*;
use crate::store::Db;
use tokio_util::sync::CancellationToken;

fn check_transfer(
    conn: &Connection,
    ceiling: &mygo_trust::acl::LocalCapCeiling,
    actor: &str,
    moving: bool,
    cancel: Option<&CancellationToken>,
) -> Result<()> {
    if let Some(token) = cancel {
        if token.is_cancelled() {
            return Err(Error::conflict("task cancelled"));
        }
        let mut ctx = (*crate::delegation::current()?).clone();
        crate::delegation::refresh(&mut ctx, conn, ceiling)?;
        ctx.require_exec()?;
        if !ctx.data_scopes.sessions_write || (!moving && !ctx.data_scopes.sessions_read) {
            return Err(Error::forbidden(
                "workspace transfer outside delegated scope",
            ));
        }
    }
    crate::media::require_workspace_write(conn, actor)?;
    if !moving {
        crate::media::require_workspace_read(conn, actor)?;
    }
    Ok(())
}

pub(super) fn changed(s: &crate::store::Store, path: &str, op: &str, mut event: Value) {
    event["path"] = json!(path);
    event["op"] = json!(op);
    s.publish_global("vfs.updated", event);
    if is_skills_path(path) {
        s.publish_global("skills.updated", json!({"path":path}));
    }
}

impl Db {
    pub async fn remove_vfs(&self, path: String, recursive: bool, actor: String) -> Result<usize> {
        let path = normalize_path(&path)?;
        self.write(
            move |tx| {
                crate::media::require_workspace_write(tx, &actor)?;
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

    pub async fn create_directory(&self, path: String, actor: String) -> Result<VfsEntryInfo> {
        self.write(
            move |tx| {
                crate::media::require_workspace_write(tx, &actor)?;
                mkdir(tx, &path)
            },
            |s, e| {
                changed(s, &e.path, "mkdir", json!({"entry_id":e.entry_id}));
                Ok(e)
            },
        )
        .await
    }

    pub async fn transfer_vfs(
        &self,
        from: String,
        to: String,
        moving: bool,
        actor: String,
    ) -> Result<usize> {
        self.transfer_checked(from, to, moving, actor, None).await
    }

    pub(crate) async fn transfer_checked(
        &self,
        from: String,
        to: String,
        moving: bool,
        actor: String,
        cancel: Option<CancellationToken>,
    ) -> Result<usize> {
        let from = normalize_path(&from)?;
        let to = normalize_path(&to)?;
        let expected = if !moving && self.presence.has_null_attachments() {
            let (source, dest, reader, token) =
                (from.clone(), to.clone(), actor.clone(), cancel.clone());
            let (entries, parts) = self
                .call(move |s| {
                    check_transfer(&s.conn, &s.ceiling, &reader, false, token.as_ref())?;
                    if locate(&s.conn, &dest)?.is_some() {
                        return Err(Error::conflict("destination already exists"));
                    }
                    let entries = snapshot::freeze(&s.conn, &source, false)?;
                    let parts = snapshot::file_parts(&entries)?;
                    Ok((entries, parts))
                })
                .await?;
            self.hydrate_missing(parts).await?;
            Some(entries)
        } else {
            None
        };
        self.write(
            move |tx| {
                check_transfer(tx, tx.ceiling, &actor, moving, cancel.as_ref())?;
                let n = if moving {
                    move_tree(tx, &from, &to)?
                } else {
                    destination(tx, &from, &to)?;
                    let manifest = snapshot::freeze(tx, &from, false)?;
                    if expected.is_some_and(|before| before != manifest) {
                        return Err(Error::conflict("copy source changed during preparation"));
                    }
                    snapshot::apply(tx, &manifest, &to, snapshot::Destination::Vacant, &actor)?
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

    pub async fn import_file(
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
