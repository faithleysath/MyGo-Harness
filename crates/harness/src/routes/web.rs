use super::{App, Route, one};
use axum::{
    Json,
    body::to_bytes,
    extract::Request,
    http::header,
    response::{IntoResponse, Response},
};
use mygo_state::Error::{self, *};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::Mutex,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;

#[derive(Default)]
pub(crate) struct Access {
    tickets: Mutex<Pool>,
    sessions: Mutex<Pool>,
}

#[derive(Default)]
struct Pool(VecDeque<(String, Instant)>);
impl Pool {
    fn issue(&mut self, cap: usize, seconds: u64) -> Result<String, Error> {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|_| Storage)?;
        let key = mygo_foundation::hex_encode(&bytes);
        if self.0.len() >= cap {
            self.0.pop_front();
        }
        self.0
            .push_back((key.clone(), Instant::now() + Duration::from_secs(seconds)));
        Ok(key)
    }
    fn find(&self, key: &str) -> Option<usize> {
        let now = Instant::now();
        self.0
            .iter()
            .position(|(s, expiry)| *expiry > now && bool::from(s.as_bytes().ct_eq(key.as_bytes())))
    }
}
impl Access {
    pub(super) fn accepts(&self, key: &str) -> bool {
        self.sessions.lock().unwrap().find(key).is_some()
    }
}

pub(super) async fn exchange(app: &App, route: Route, req: Request) -> Result<Response, Error> {
    let addr = app.runtime["listen"].as_str().ok_or(Storage)?;
    let body = if matches!(route, Route::WebTicket) {
        let ticket = app.web.tickets.lock().unwrap().issue(16, 30)?;
        json!({"listen":addr,"ticket":ticket})
    } else {
        if one(req.headers(), "host") != Some(addr)
            || one(req.headers(), "origin") != Some(format!("http://{addr}").as_str())
        {
            return Err(Forbidden);
        }
        let data = to_bytes(req.into_body(), 256).await.map_err(|_| Limit)?;
        let body: Value = serde_json::from_slice(&data).map_err(|_| Invalid)?;
        let key = body["ticket"].as_str().ok_or(Invalid)?;
        {
            let mut pool = app.web.tickets.lock().unwrap();
            let index = pool.find(key).ok_or(Forbidden)?;
            pool.0.remove(index);
        }
        let session = app.web.sessions.lock().unwrap().issue(32, 12 * 3600)?;
        json!({"session":session})
    };
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(body)).into_response())
}
