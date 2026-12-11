use crate::{App, Error, Result, principal::MediaPrincipal};
use axum::{
    body::Body,
    http::{Method, Request, Uri, request::Builder},
    response::Response,
};
use tower::ServiceExt;

pub(crate) fn internal_request(
    path: &str,
    method: Method,
    principal: MediaPrincipal,
) -> Result<Builder> {
    let uri: Uri = path
        .parse()
        .map_err(|_| Error::bad("invalid mygo.request path"))?;
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.bytes().any(|b| b.is_ascii_control() || b == b' ')
        || uri.scheme().is_some()
        || uri.authority().is_some()
    {
        return Err(Error::bad(
            "mygo.request requires a relative path starting with '/'",
        ));
    }
    Ok(Request::builder()
        .method(method)
        .uri(uri)
        .extension((*crate::delegation::current()?).clone())
        .extension(principal))
}

pub(crate) async fn dispatch_internal(app: &App, request: Request<Body>) -> Result<Response> {
    let router = app
        .internal_router
        .upgrade()
        .ok_or_else(|| Error::internal("internal router stopped"))?;
    Ok(router
        .as_ref()
        .clone()
        .oneshot(request)
        .await
        .unwrap_or_else(|never| match never {}))
}
