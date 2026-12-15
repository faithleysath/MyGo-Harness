use super::{
    Account, Binding,
    client::{self, OAuthHttp},
};
use mygo_state::store::mcp::oauth::{
    RefreshSave, StoredCredentials, needs_refresh, now_epoch_secs,
};
pub(super) enum TokenError {
    ReauthRequired,
    Transient,
    Uncertain,
    Retired,
}

pub(super) async fn acquire_valid_token(
    oauth_http: &OAuthHttp,
    binding: &Binding,
    account: &Account,
) -> std::result::Result<String, TokenError> {
    let Some((creds, rejected)) = account
        .load_credentials()
        .await
        .map_err(|_| TokenError::Transient)?
    else {
        return Err(TokenError::ReauthRequired);
    };
    let Some(token_resp) = &creds.token_response else {
        return Err(TokenError::ReauthRequired);
    };
    if creds.client_id != binding.client_id {
        return Err(TokenError::ReauthRequired);
    }
    if !needs_refresh(&creds, rejected) {
        return Ok(token_resp.access_token.clone());
    }
    let Some(refresh) = token_resp.refresh_token.as_deref() else {
        return Err(TokenError::ReauthRequired);
    };
    let previous = account
        .prepare_refresh(&creds, rejected)
        .await
        .map_err(|_| TokenError::Transient)?
        .ok_or(TokenError::Transient)?;
    let next_token = match oauth_http.refresh_token(binding, refresh).await {
        Ok(tok) => tok,
        Err(client::RefreshError::Rejected) => {
            let _ = account.on_refresh_token_rejected(refresh, previous).await;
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
