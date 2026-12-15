use super::{Cluster, Error, Result, run_crypto};
use mygo_state::cluster::gov::OwnerSnapshot;
use mygo_trust::{
    gov::{Verified, Worker},
    vault::{SignedVault, validate_password},
};
use zeroize::Zeroizing;

pub(super) enum Revision {
    Admit(String),
    Remove(String),
    Worker(Worker),
    RemoveWorker(String),
}

fn local_vault(base: &OwnerSnapshot) -> Result<&str> {
    base.vault
        .as_deref()
        .ok_or_else(|| Error::conflict("missing Owner vault"))
}

// Pending tickets also need distinct stamps even before their entries are installed.
pub(super) fn tick(observed: u64) -> Result<u64> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = mygo_base::utc::now_ms().max(0) as u64;
    let mut last = LAST.load(Ordering::Relaxed);
    loop {
        let next = last
            .max(observed)
            .checked_add(1)
            .ok_or_else(|| Error::conflict("roster clock exhausted"))?
            .max(now);
        match LAST.compare_exchange_weak(last, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Ok(next),
            Err(value) => last = value,
        }
    }
}

impl Cluster {
    pub(super) async fn sign_revision<T: Send + 'static>(
        &self,
        password: Zeroizing<String>,
        revision: Revision,
        finish: impl FnOnce(&iroh::SecretKey, &OwnerSnapshot, &Verified) -> Result<T> + Send + 'static,
    ) -> Result<(OwnerSnapshot, Verified, T)> {
        let base = self.db.owner_snapshot().await?;
        run_crypto(move || {
            let vault = SignedVault::parse(local_vault(&base)?, base.list.owner_pubkey)?;
            let (id, worker, active) = match revision {
                Revision::Admit(id) => (id, None, true),
                Revision::Remove(id) => {
                    if id == base.local.node_id {
                        return Err(Error::bad("cannot remove self"));
                    }
                    (id, None, false)
                }
                Revision::Worker(w) => (w.node_id.clone(), Some(w), true),
                Revision::RemoveWorker(id) => {
                    let worker = base
                        .list
                        .entry(&id)
                        .and_then(|e| e.worker.clone())
                        .ok_or_else(|| Error::bad("unknown Worker"))?;
                    (id, Some(worker), false)
                }
            };
            let key = vault.unlock(&password)?;
            drop(password);
            let next =
                base.list
                    .clone()
                    .revise(&key, id, worker, active, tick(base.list.clock())?)?;
            let result = finish(&key, &base, &next)?;
            drop(key);
            Ok((base, next, result))
        })
        .await
    }

    pub(super) async fn revise(
        &self,
        password: Zeroizing<String>,
        revision: Revision,
    ) -> Result<()> {
        let (base, next, ()) = self
            .sign_revision(password, revision, |_, _, _| Ok(()))
            .await?;
        self.finish_revision(base, next).await
    }
    pub(super) async fn finish_revision(&self, base: OwnerSnapshot, next: Verified) -> Result<()> {
        let workers = base.list.workers();
        let revoked = next.list().members().len() < base.list.members().len()
            || next.list().workers().len() < workers.len();
        let notification = revoked.then(|| next.list().clone());
        let change = self.db.commit_owner(base, Some(next), None).await?;
        self.net.apply_change(change)?;
        if let Some(list) = notification {
            let net = self.net.clone();
            self.workers.spawn(async move {
                super::worker::push(&net, &list, &workers).await;
            });
        }
        Ok(())
    }
    pub async fn import_vault(&self, vault: String) -> Result<()> {
        let base = self.db.owner_snapshot().await?;
        self.db.commit_owner(base, None, Some(vault)).await?;
        Ok(())
    }
    pub async fn export_vault(&self) -> Result<String> {
        Ok(local_vault(&self.db.owner_snapshot().await?)?.to_owned())
    }
    pub async fn change_password(
        &self,
        password: Zeroizing<String>,
        new_password: Zeroizing<String>,
    ) -> Result<()> {
        validate_password(&new_password)?;
        let base = self.db.owner_snapshot().await?;
        let vault = SignedVault::parse(local_vault(&base)?, base.list.owner_pubkey)?;
        let text = run_crypto(move || {
            let epoch = vault
                .epoch()
                .checked_add(1)
                .ok_or_else(|| Error::conflict("vault epoch exhausted"))?;
            let key = vault.unlock(&password)?;
            drop(password);
            Ok(SignedVault::seal(&key, epoch, &new_password)?)
        })
        .await?;
        self.db.commit_owner(base, None, Some(text)).await?;
        Ok(())
    }
    pub async fn set_worker(&self, password: Zeroizing<String>, worker: Worker) -> Result<()> {
        self.revise(password, Revision::Worker(worker)).await
    }
    pub async fn remove_worker(&self, password: Zeroizing<String>, id: String) -> Result<()> {
        self.revise(password, Revision::RemoveWorker(id)).await
    }
}
