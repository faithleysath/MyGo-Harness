use super::*;
use axum::extract::{
    FromRequestParts, WebSocketUpgrade,
    ws::{Message, WebSocket},
};
use mygo_ports::{Network, Source};
use mygo_state::Error::*;
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(crate) struct Ticket {
    target: String,
    source: Source,
    service: String,
    expires: Instant,
}
pub(crate) type Tickets = Arc<Mutex<HashMap<String, Ticket>>>;
pub(crate) fn sweep(tickets: &Tickets) {
    tickets
        .lock()
        .unwrap()
        .retain(|_, t| t.expires > Instant::now())
}
pub(super) fn issue(app: &App, target: String, args: V) -> Result<Response, Error> {
    let service = args["service"]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .ok_or(Invalid)?;
    if target != "local" && target != app.mesh.id && !app.mesh.connected().contains(&target) {
        return Err(Missing);
    }
    let mut random = [0; 32];
    getrandom::fill(&mut random).map_err(|_| Storage)?;
    let key = mygo_foundation::hex_encode(&random);
    let mut tickets = app.tickets.lock().unwrap();
    if tickets.len() >= 256 {
        return Err(Limit);
    }
    tickets.insert(
        key.clone(),
        Ticket {
            target,
            source: Source::local(&app.mesh.id),
            service: service.into(),
            expires: Instant::now() + Duration::from_secs(20),
        },
    );
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({"ticket":key})),
    )
        .into_response())
}
pub(super) async fn upgrade(app: App, req: Request) -> Result<Response, Error> {
    let addr = app.runtime["listen"].as_str().ok_or(Storage)?;
    if one(req.headers(), "origin") != Some(format!("http://{addr}").as_str())
        || one(req.headers(), "host") != Some(addr)
    {
        return Err(Forbidden);
    }
    let key = req
        .uri()
        .query()
        .and_then(|q| q.strip_prefix("ticket="))
        .ok_or(Forbidden)?;
    let ticket = app.tickets.lock().unwrap().remove(key).ok_or(Forbidden)?;
    if ticket.expires <= Instant::now()
        || ticket.target != req.uri().path().split('/').nth(3).ok_or(Invalid)?
        || ticket.source.node != app.mesh.id
    {
        return Err(Forbidden);
    }
    let ws = WebSocketUpgrade::from_request_parts(&mut req.into_parts().0, &())
        .await
        .map_err(|_| Invalid)?;
    let pipe = app
        .mesh
        .channel(ticket.target, ticket.service, ticket.source)
        .await
        .ok_or(Missing)?;
    Ok(ws
        .protocols(["mygo.pull"])
        .max_message_size(65536)
        .max_frame_size(65536)
        .on_upgrade(move |ws| forward(ws, pipe)))
}
async fn forward(ws: WebSocket, pipe: mygo_ports::LiveChannel) {
    use futures_util::SinkExt;
    let pull = ws.protocol().is_some();
    let (credit, mut demand) = tokio::sync::mpsc::channel(1);
    let (mut sink, mut stream) = ws.split();
    let (mut read, mut write) = tokio::io::split(pipe.stream);
    let incoming = async {
        while let Some(Ok(msg)) = stream.next().await {
            match msg {
                Message::Binary(bytes) => {
                    tokio::time::timeout(Duration::from_secs(15), write.write_all(&bytes))
                        .await
                        .ok()?
                        .ok()?
                }
                Message::Text(s) if pull && s == "read" => credit.try_send(()).ok()?,
                Message::Ping(_) | Message::Pong(_) => continue,
                _ => break,
            }
        }
        Some(())
    };
    let outgoing = async {
        let mut buf = vec![0; 65536];
        loop {
            if pull {
                demand.recv().await?;
            }
            let n = read.read(&mut buf).await.ok()?;
            if n == 0 {
                sink.send(Message::Close(None)).await.ok()?;
                break;
            }
            tokio::time::timeout(
                Duration::from_secs(15),
                sink.send(Message::Binary(buf[..n].to_vec().into())),
            )
            .await
            .ok()?
            .ok()?;
        }
        Some(())
    };
    tokio::select! {_=incoming=>(),_=outgoing=>()}
}
