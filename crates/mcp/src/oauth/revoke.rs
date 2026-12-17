use super::{
    Binding,
    client::{ClientAuth, OAuthHttp},
    decode, flow, validate_endpoint,
};
use mygo_state::store::mcp::oauth::{Grant, StoredCredentials};
use mygo_state::store::{Db, Error, Result};
use mygo_types::id::McpServerId;
use reqwest::StatusCode;
use reqwest::Url;
use std::time::Duration;

fn incomplete(reason: &str) -> Error {
    Error::new(
        StatusCode::BAD_GATEWAY,
        format!(
            "OAuth credentials cleared locally; shared logout will sync to peers. {reason}. Revoke the grant at the authorization server."
        ),
    )
}

fn endpoint(binding: &Binding) -> Result<Option<Url>> {
    let meta = &binding.metadata;
    let Some(raw) = meta.additional_fields.get("revocation_endpoint") else {
        return Ok(None);
    };
    let invalid = || {
        incomplete("The stored revocation endpoint is invalid or outside the authorized origins")
    };
    let url = raw
        .as_str()
        .and_then(|s| Url::parse(s).ok())
        .ok_or_else(invalid)?;
    validate_endpoint(&url).map_err(|_| invalid())?;
    let trusted = [meta.issuer.as_deref(), Some(meta.token_endpoint.as_str())]
        .into_iter()
        .flatten()
        .filter_map(|s| Url::parse(s).ok())
        .any(|bound| bound.origin() == url.origin());
    if !trusted {
        return Err(invalid());
    }
    Ok(Some(url))
}

async fn send_revocation(
    oauth_http: &OAuthHttp,
    endpoint: &Url,
    client_id: &str,
    auth: ClientAuth<'_>,
    token: &str,
    hint: &str,
    timeout: Duration,
) -> Result<()> {
    let status = oauth_http
        .revoke_token(endpoint, client_id, auth, token, hint, timeout)
        .await
        .map_err(|()| incomplete("Remote token revocation could not be confirmed"))?;
    if !matches!(status, StatusCode::OK | StatusCode::NO_CONTENT) {
        return Err(incomplete(&format!(
            "Token revocation returned HTTP {}",
            status.as_u16()
        )));
    }
    Ok(())
}

pub(super) async fn logout(db: &Db, id: McpServerId, expected: Option<String>) -> Result<()> {
    let (generation, gate, timeout) = db.mcp_logout_gate(id).await?;
    // Reject stale views before waiting; take_mcp_grant checks the same generation
    // again in the write transaction, including for unconditional callers.
    if expected.is_some() && expected != generation {
        return Err(Error::conflict(
            "OAuth login changed; refresh before signing out",
        ));
    }
    // A refresh that already sent its request may rotate both tokens. Wait outside
    // SQLite for its save. On timeout the generation-guarded revocation still wins.
    let guard = match gate {
        Some(gate) => tokio::time::timeout(timeout, gate.lock_owned()).await.ok(),
        None => None,
    };
    let refresh_in_flight = generation.is_some() && guard.is_none();
    let grant = db.take_mcp_grant(id, generation, timeout).await?;
    drop(guard);
    remote(grant, refresh_in_flight).await
}

async fn remote(grant: Grant, refresh_in_flight: bool) -> Result<()> {
    let Some(raw) = grant.credentials else {
        return Ok(());
    };
    let invalid = || incomplete("The stored OAuth grant could not be verified");
    let creds: StoredCredentials = decode(&raw).map_err(|_| invalid())?;
    let Some(tokens) = creds.token_response else {
        return Ok(());
    };
    let binding: Binding = decode(
        grant
            .binding
            .as_deref()
            .ok_or_else(|| incomplete("Only the refresher can revoke upstream"))?,
    )
    .map_err(|_| invalid())?;
    if binding.client_id != creds.client_id
        || creds
            .issuer
            .as_ref()
            .is_some_and(|i| binding.metadata.issuer.as_ref() != Some(i))
    {
        return Err(invalid());
    }
    if let Some(endpoint) = endpoint(&binding)? {
        let base_str = grant.endpoint.as_deref().unwrap_or(&binding.resource);
        let base = flow::discovery_base(base_str).map_err(|_| invalid())?;
        let oauth_http = OAuthHttp::new(&base)
            .map_err(|_| incomplete("Remote token revocation could not be initialized"))?;
        let auth = ClientAuth::select(&binding, "revocation_endpoint_auth_methods_supported")
            .ok_or_else(|| {
                incomplete(
                    "The authorization server's advertised revocation authentication methods cannot be used with this client",
                )
            })?;
        let access = send_revocation(
            &oauth_http,
            &endpoint,
            &binding.client_id,
            auth,
            &tokens.access_token,
            "access_token",
            grant.timeout,
        );
        if let Some(refresh) = grant.refresh_token.as_deref() {
            // RFC 7009 accepts already-revoked tokens. Attempt both even if one fails.
            let (refresh, access) = tokio::join!(
                send_revocation(
                    &oauth_http,
                    &endpoint,
                    &binding.client_id,
                    auth,
                    refresh,
                    "refresh_token",
                    grant.timeout,
                ),
                access
            );
            refresh?;
            access?;
        } else {
            access.await?;
        }
    } else {
        return Err(incomplete("No revocation endpoint advertised"));
    }
    if grant.refresh_pending || (refresh_in_flight && grant.refresh_token.is_some()) {
        return Err(incomplete(
            "A concurrent token request may have rotated the refresh token",
        ));
    }
    Ok(())
}
