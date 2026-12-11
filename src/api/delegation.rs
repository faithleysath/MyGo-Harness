use crate::{
    App, Error, Result,
    cluster::gov::CapPrimitive,
    delegation::{ActorKind, DelegationContext, scope},
};
use axum::{extract::Request, middleware::Next, response::Response};
use std::sync::Arc;
pub async fn dispatch(
    axum::extract::State(app): axum::extract::State<App>,
    mut req: Request,
    next: Next,
) -> Result<Response> {
    let mut ctx = req
        .extensions()
        .get::<DelegationContext>()
        .ok_or_else(|| Error::forbidden("missing request delegation"))?
        .checked(&app)
        .await?;
    match (
        req.headers().get("x-mygo-extension-id"),
        req.headers().get("x-mygo-extension-hash"),
    ) {
        (None, None) => {}
        (Some(id), Some(hash)) => {
            let id = id
                .to_str()
                .map_err(|_| Error::bad("invalid extension id"))?
                .to_owned();
            crate::principal::validate_ext_id(&id)?;
            let hash = hash
                .to_str()
                .map_err(|_| Error::bad("invalid extension hash"))?
                .to_owned();
            ctx.require_cap(CapPrimitive::Ext)?;
            ctx = ctx
                .narrow(
                    ActorKind::ExtIframe {
                        ext_id: id.clone(),
                        content_hash: hash,
                    },
                    &ctx.effective_caps,
                    None,
                )?
                .checked(&app)
                .await?;
            req.extensions_mut()
                .insert(crate::principal::MediaPrincipal(format!("ext:{id}")));
        }
        _ => {
            return Err(Error::bad(
                "iframe requests require both extension id and content hash",
            ));
        }
    }
    Ok(scope(Arc::new(ctx), next.run(req)).await)
}
