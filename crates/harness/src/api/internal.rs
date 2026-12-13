use crate::api::principal::MediaPrincipal;
use crate::{Error, Result};
use axum::{
    body::Body,
    http::{Request, Response},
};
use futures_util::{TryStreamExt, future::BoxFuture};
use mygo_engine::{InternalApi, InternalBody, MediaActor};
use mygo_host::http::{BoxBodyStream, HttpCtx};
use tower::ServiceExt;

#[derive(Default)]
pub(crate) struct InternalRouter(std::sync::OnceLock<axum::Router>);
impl InternalRouter {
    pub(super) fn bind(&self, router: axum::Router) {
        self.0.set(router).expect("internal router already bound");
    }
}
impl InternalApi for InternalRouter {
    fn dispatch<'a>(
        &'a self,
        request: Request<InternalBody>,
        caller: MediaActor<'a>,
        target: String,
    ) -> BoxFuture<'a, Result<Response<BoxBodyStream>>> {
        Box::pin(async move {
            let router = self
                .0
                .get()
                .ok_or_else(|| Error::internal("internal router stopped"))?;
            let mut request = request.map(|body| match body {
                InternalBody::Empty => Body::empty(),
                InternalBody::Bytes(data) => Body::from(data),
                InternalBody::Upload(stream) => Body::from_stream(stream),
            });
            request
                .extensions_mut()
                .insert(MediaPrincipal(caller.principal()));
            let response = router
                .clone()
                .oneshot(request)
                .await
                .unwrap_or_else(|never| match never {});
            Ok(response.map(|body| -> BoxBodyStream {
                Box::pin(body.into_data_stream().map_err(move |e| {
                    HttpCtx::new("mygo.request", Some(&target)).err("EHTTP", "body", &e.to_string())
                }))
            }))
        })
    }
}
