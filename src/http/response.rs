use crate::Error;
use axum::{
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;

#[inline(never)]
pub(crate) fn json_into_response(res: serde_json::Result<Vec<u8>>) -> Response {
    match res {
        Ok(bytes) => ([(header::CONTENT_TYPE, "application/json")], bytes).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
    }
}

#[derive(Serialize)]
pub(crate) struct ErrorBody {
    pub(crate) error: String,
}

pub(crate) struct ApiError(pub(crate) Error);

impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        Self(error)
    }
}

impl From<mygo_trust::Error> for ApiError {
    fn from(error: mygo_trust::Error) -> Self {
        Self(error.into())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let Self(err) = self;
        let body = if let Some(mut details) = err.2 {
            details.insert("error".into(), err.1.into());
            serde_json::to_vec(&details)
        } else {
            serde_json::to_vec(&ErrorBody { error: err.1 })
        };
        (err.0, json_into_response(body)).into_response()
    }
}
