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

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let body = if let Some(mut details) = self.2 {
            details.insert("error".into(), self.1.into());
            serde_json::to_vec(&details)
        } else {
            serde_json::to_vec(&ErrorBody { error: self.1 })
        };
        (self.0, json_into_response(body)).into_response()
    }
}
