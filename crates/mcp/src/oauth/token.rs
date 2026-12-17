use super::OAuthRefreshStatus;
use super::{
    Account, Binding,
    client::{self, OAuthHttp},
};
use mygo_state::store::mcp::oauth::{
    Access, Authorization, RefreshSave, StoredCredentials, now_epoch_secs,
};
use std::{sync::Arc, time::Duration};
pub(super) enum TokenError {
    ReauthRequired,
    Transient,
    Uncertain,
    Retired,
}

// Both local and single-hop requests hold this generation's gate. Move it
// into the worker before persisting intent so caller cancellation is harmless.
pub(super) async fn owner(
    auth: Arc<Authorization>,
    guard: tokio::sync::OwnedMutexGuard<()>,
    workers: &tokio_util::task::TaskTracker,
    hash: Option<[u8; 32]>,
) -> Result<(OAuthRefreshStatus, String), TokenError> {
    if !auth.is_refresher {
        return Err(TokenError::ReauthRequired);
    }
    let access = auth
        .account
        .load_credentials()
        .await
        .map_err(|_| TokenError::Transient)?
        .ok_or(TokenError::ReauthRequired)?;
    let at = &access
        .creds
        .token_response
        .as_ref()
        .ok_or(TokenError::ReauthRequired)?
        .access_token;
    if hash.is_some_and(|h| h != *blake3::hash(at.as_bytes()).as_bytes())
        || (hash.is_none() && !access.needs_refresh(true))
    {
        return Ok((OAuthRefreshStatus::UpToDate, at.clone()));
    }
    if access.pending {
        return Err(TokenError::Uncertain);
    }
    workers
        .spawn(async move {
            let _guard = guard;
            let binding = auth.binding.as_ref().ok_or(TokenError::ReauthRequired)?;
            let base = super::flow::discovery_base(&auth.endpoint)
                .map_err(|_| TokenError::ReauthRequired)?;
            let http = OAuthHttp::new(&base).map_err(|_| TokenError::Transient)?;
            tokio::time::timeout(
                Duration::from_secs(45),
                refresh(&http, binding, &auth.account, access),
            )
            .await
            .map_err(|_| TokenError::Uncertain)?
            .map(|token| (OAuthRefreshStatus::Refreshed, token))
        })
        .await
        .map_err(|_| TokenError::Uncertain)?
}

async fn refresh(
    oauth_http: &OAuthHttp,
    binding: &Binding,
    account: &Account,
    access: Access,
) -> Result<String, TokenError> {
    if access.creds.client_id != binding.client_id || access.creds.issuer != binding.metadata.issuer
    {
        return Err(TokenError::ReauthRequired);
    }
    let previous = account
        .prepare_refresh(&access)
        .await
        .map_err(|_| TokenError::Transient)?
        .ok_or(TokenError::Transient)?;
    let creds = access.creds;
    let refresh = &previous.refresh_token;
    let next_token = match oauth_http.refresh_token(binding, refresh).await {
        Ok(tok) => tok,
        Err(client::RefreshError::Rejected) => {
            let _ = account.on_refresh_token_rejected(previous).await;
            return Err(TokenError::ReauthRequired);
        }
        Err(client::RefreshError::Transient) => {
            account
                .release_refresh(previous)
                .await
                .map_err(|_| TokenError::Uncertain)?;
            return Err(TokenError::Transient);
        }
        Err(client::RefreshError::Uncertain) => return Err(TokenError::Uncertain),
    };
    let access_token = next_token.access_token.clone();
    let granted_scopes = next_token
        .scope
        .as_deref()
        .map(|s| s.split_whitespace().map(str::to_owned).collect())
        .unwrap_or_else(|| creds.granted_scopes.clone());
    let next_creds = StoredCredentials {
        client_id: binding.client_id.clone(),
        token_response: Some(next_token),
        granted_scopes,
        token_received_at: Some(now_epoch_secs()),
        issuer: binding.metadata.issuer.clone(),
    };
    match account.save_refresh(previous, next_creds).await {
        Ok(RefreshSave::Current) => Ok(access_token),
        Ok(RefreshSave::Retired) => Err(TokenError::Retired),
        Ok(RefreshSave::Superseded) => Err(TokenError::ReauthRequired),
        Err(_) => Err(TokenError::Uncertain),
    }
}
