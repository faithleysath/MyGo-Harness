use super::{Cluster, Error, Result, run_crypto};
use mygo_state::cluster::gov::OwnerSnapshot;
use mygo_trust::{
    gov::{Member, Membership, Verified, Worker},
    vault::OwnerVault,
};
use zeroize::Zeroizing;

pub(super) enum Revision {
    Admit(Member),
    Remove(String),
    Resolve,
    Restore(String),
    Transfer(String),
    Worker(Worker),
    RemoveWorker(String),
}

fn local_vault(base: &OwnerSnapshot) -> Result<&str> {
    if base.local.node_id != base.list.owner_node_id {
        return Err(Error::forbidden("Owner node required"));
    }
    base.vault
        .as_deref()
        .ok_or_else(|| Error::conflict("missing Owner vault"))
}

impl Cluster {
    pub(super) async fn sign_revision(
        &self,
        password: Zeroizing<String>,
        revision: Revision,
    ) -> Result<(OwnerSnapshot, Verified)> {
        let base = self.db.owner_snapshot().await?;
        self.sign_snapshot(base, password, revision).await
    }

    async fn sign_snapshot(
        &self,
        base: OwnerSnapshot,
        password: Zeroizing<String>,
        revision: Revision,
    ) -> Result<(OwnerSnapshot, Verified)> {
        run_crypto(move || {
            if base.local.conflict_digest.is_some() != matches!(revision, Revision::Resolve)
                && !matches!(revision, Revision::Restore(_))
            {
                return Err(Error::conflict("check membership conflict before signing"));
            }
            let text = match &revision {
                Revision::Restore(text) => text.as_str(),
                _ => local_vault(&base)?,
            };
            let vault = OwnerVault::parse(text, base.list.owner_pubkey)?;
            let list = &base.list;
            let version = list
                .version
                .checked_add(1)
                .ok_or_else(|| Error::conflict("membership version exhausted"))?;
            let mut members = list.members.clone();
            let mut workers = list.workers.clone();
            let mut owner = list.owner_node_id.clone();
            match revision {
                Revision::Admit(member) => members.push(member),
                Revision::Remove(id) => {
                    if id == owner || list.member(&id).is_none() {
                        return Err(Error::bad("cannot remove Owner or absent member"));
                    }
                    members.retain(|m| m.node_id != id);
                }
                Revision::Restore(_) => owner = base.local.node_id.clone(),
                Revision::Transfer(id) => owner = id,
                Revision::Resolve => {}
                Revision::Worker(w) => {
                    workers.retain(|p| p.node_id != w.node_id);
                    workers.push(w)
                }
                Revision::RemoveWorker(id) => {
                    workers.retain(|p| p.node_id != id);
                    if workers.len() == list.workers.len() {
                        return Err(Error::bad("unknown Worker"));
                    }
                }
            }
            let key = vault.unlock(&password)?;
            drop(password);
            let next = Membership::sign(&key, version, members, owner, workers)?;
            drop(key);
            Ok((base, next))
        })
        .await
    }

    pub(super) async fn finish_revision(&self, base: OwnerSnapshot, next: Verified) -> Result<()> {
        let vault = if next.list().owner_node_id == base.local.node_id {
            base.vault.clone()
        } else {
            None
        };
        let revoked = next.list().members.len() < base.list.members.len()
            || next.list().workers.len() < base.list.workers.len();
        let notification = revoked.then(|| (next.list().clone(), base.list.workers.clone()));
        let change = self.db.commit_owner(base, Some(next), vault).await?;
        self.net.apply_change(change)?;
        if let Some((list, workers)) = notification {
            let net = self.net.clone();
            self.workers.spawn(async move {
                super::worker::push(&net, &list, &workers).await;
            });
        }
        Ok(())
    }
    pub async fn import_vault(&self, password: Zeroizing<String>, vault: String) -> Result<()> {
        let (base, next) = self
            .sign_revision(password, Revision::Restore(vault.clone()))
            .await?;
        self.net
            .apply_change(self.db.commit_owner(base, Some(next), Some(vault)).await?)?;
        Ok(())
    }
    pub async fn export_vault(&self, password: Zeroizing<String>) -> Result<String> {
        let base = self.db.owner_snapshot().await?;
        run_crypto(move || {
            let text = local_vault(&base)?;
            drop(OwnerVault::parse(text, base.list.owner_pubkey)?.unlock(&password)?);
            Ok(text.to_owned())
        })
        .await
    }
    pub async fn change_password(
        &self,
        password: Zeroizing<String>,
        new_password: Zeroizing<String>,
    ) -> Result<()> {
        let base = self.db.owner_snapshot().await?;
        let vault = OwnerVault::parse(local_vault(&base)?, base.list.owner_pubkey)?;
        let text = run_crypto(move || {
            let key = vault.unlock(&password)?;
            drop(password);
            Ok(OwnerVault::seal(&key, &new_password)?)
        })
        .await?;
        self.db.commit_owner(base, None, Some(text)).await?;
        Ok(())
    }
    pub async fn transfer_owner(&self, password: Zeroizing<String>, id: String) -> Result<()> {
        let _guard = self.transfer_gate.lock().await;
        if id == self.local.node_id || !self.net.is_peer_online(&id) {
            return Err(Error::conflict("select an online member"));
        }
        let base = self.db.owner_snapshot().await?;
        if base.list.member(&id).is_none() || base.local.conflict_digest.is_some() {
            return Err(Error::forbidden(
                "inactive transfer target or membership conflict",
            ));
        }
        let vault = local_vault(&base)?.to_owned();
        let (base, next) = self
            .sign_snapshot(base, password, Revision::Transfer(id.clone()))
            .await?;
        self.sync
            .transfer_owner(&id, base.local.membership_gen, next.list().clone(), vault)
            .await?;
        self.finish_revision(base, next).await
    }
    pub async fn set_worker(&self, password: Zeroizing<String>, worker: Worker) -> Result<()> {
        let (base, next) = self
            .sign_revision(password, Revision::Worker(worker))
            .await?;
        self.finish_revision(base, next).await
    }
    pub async fn remove_worker(&self, password: Zeroizing<String>, id: String) -> Result<()> {
        let (base, next) = self
            .sign_revision(password, Revision::RemoveWorker(id))
            .await?;
        self.finish_revision(base, next).await
    }
}
