use super::{Cluster, Error, Result, run_crypto};
use mygo_state::cluster::gov::OwnerSnapshot;
use mygo_trust::{
    gov::Verified,
    vault::{SignedVault, validate_password},
};
use zeroize::Zeroizing;

pub(super) enum Revision {
    Admit(String),
    Remove(String),
}

fn local_vault(base: &OwnerSnapshot) -> Result<&str> {
    base.vault
        .as_deref()
        .ok_or_else(|| Error::conflict("missing Owner vault"))
}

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
            let (id, active) = match revision {
                Revision::Admit(id) => (id, true),
                Revision::Remove(id) => {
                    if id == base.local.node_id {
                        return Err(Error::bad("cannot remove self"));
                    }
                    (id, false)
                }
            };
            let key = vault.unlock(&password)?;
            drop(password);
            let next = base
                .list
                .clone()
                .revise(&key, id, active, tick(base.list.clock())?)?;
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
        let change = self.db.commit_owner(base, Some(next), None).await?;
        self.net.apply_change(change)?;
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
}
