use aws_lc_rs::digest::{SHA256, digest};
use base64::prelude::{BASE64_URL_SAFE_NO_PAD as B64, Engine as _};
use mygo_foundation::utc::now_ms;
use mygo_ports::{Grants, Network};
use reqwest::{Client, Response};
use serde_json::{Value as V, json};
use url::Url;

fn client() -> Option<Client> {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .ok()
}
fn endpoint(s: &V) -> Option<Url> {
    let u = Url::parse(s.as_str()?).ok()?;
    if u.password().is_some() || !u.username().is_empty() || u.fragment().is_some() {
        return None;
    }
    (u.scheme() == "https"
        || u.scheme() == "http" && matches!(u.host_str()?, "localhost" | "127.0.0.1" | "[::1]"))
    .then_some(u)
}
fn random() -> Option<String> {
    let mut b = [0; 32];
    getrandom::fill(&mut b).ok()?;
    Some(B64.encode(b))
}
async fn body(mut response: Response) -> Option<V> {
    let mut data = vec![];
    while let Some(chunk) = response.chunk().await.ok()? {
        if data.len() + chunk.len() > 2 << 20 {
            return None;
        }
        data.extend_from_slice(&chunk)
    }
    serde_json::from_slice(&data).ok()
}
pub async fn oauth(db: &dyn Grants, id: &str, op: &str, args: V) -> Option<V> {
    let mut current = db.state("inspect", id.into(), V::Null).await?;
    let config = current["server"]["oauth"].clone();
    match op {
        "start" => {
            let verifier = random()?;
            let state = random()?;
            let redirect = endpoint(&config["redirectUri"])?;
            let mut u = endpoint(&config["authorizationEndpoint"])?;
            u.query_pairs_mut()
                .append_pair("response_type", "code")
                .append_pair("client_id", config["clientId"].as_str()?)
                .append_pair("redirect_uri", redirect.as_str())
                .append_pair("state", &state)
                .append_pair("code_challenge_method", "S256")
                .append_pair(
                    "code_challenge",
                    &B64.encode(digest(&SHA256, verifier.as_bytes())),
                )
                .append_pair("scope", config["scope"].as_str().unwrap_or_default());
            current["verifier"] = json!(verifier);
            current["auth"] = json!(state);
            current["redirect"] = json!(redirect.as_str());
            db.state("start", id.into(), current).await?;
            Some(json!({"authorizationUrl":u.as_str(),"state":state}))
        }
        "callback" => {
            let pending = db.state("callback", id.into(), args.clone()).await?;
            exchange(db, id, pending, Some(args["code"].as_str()?), None).await
        }
        _ => None,
    }
}
async fn exchange(
    db: &dyn Grants,
    id: &str,
    mut current: V,
    code: Option<&str>,
    refresh: Option<&str>,
) -> Option<V> {
    let cfg = &current["server"]["oauth"];
    let mut pairs = vec![("client_id", cfg["clientId"].as_str()?)];
    if let Some(code) = code {
        pairs.extend([
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", current["redirect"].as_str()?),
            ("code_verifier", current["verifier"].as_str()?),
        ]);
    } else {
        pairs.extend([("grant_type", "refresh_token"), ("refresh_token", refresh?)])
    }
    let data = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    let response = client()?
        .post(endpoint(&cfg["tokenEndpoint"])?)
        .header("content-type", "application/x-www-form-urlencoded")
        .body(data)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?;
    let token = body(response).await?;
    let value = token["access_token"].as_str()?;
    if !token["token_type"].as_str()?.eq_ignore_ascii_case("bearer")
        || value.is_empty()
        || value.len() > 16384
    {
        return None;
    }
    let ttl = token["expires_in"].as_i64()?.clamp(1, 86400);
    current["access"] = json!({"token":value,"expires":now_ms()+ttl*1000});
    current["refresh"] = json!(token["refresh_token"].as_str().or(refresh));
    db.state(
        if code.is_some() { "login" } else { "renew" },
        id.into(),
        current,
    )
    .await
}
pub async fn renew(db: &dyn Grants, args: V) -> Option<V> {
    let id = args["id"].as_str()?;
    let current = db.state("inspect", id.into(), V::Null).await?;
    if current["auth"] != args["auth"] || current["generation"] != args["generation"] {
        return None;
    }
    if current["access"]["expires"].as_i64()? > now_ms() + 5000 {
        return Some(json!({"ok":true}));
    }
    let refresh = db.state("reserve", id.into(), current.clone()).await?;
    exchange(db, id, current, None, Some(refresh.as_str()?)).await
}
pub async fn call(db: &dyn Grants, net: &dyn Network, v: V) -> Option<V> {
    let args = &v["args"];
    let id = db
        .state(
            "resolve",
            args["server"].as_str()?.into(),
            json!({"space":v["space"]}),
        )
        .await?
        .as_str()?
        .to_string();
    let mut current = db.state("inspect", id.clone(), V::Null).await?;
    if current["server"]["oauth"].is_object()
        && current["access"]["expires"].as_i64()? <= now_ms() + 5000
    {
        let target = current["node"].as_str()?;
        let req = json!({"id":id,"auth":current["auth"],"generation":current["generation"]});
        if target == net.local_id() {
            renew(db, req).await?;
        } else {
            let grant = net
                .request(target.into(), json!({"op":"refresh","args":req}))
                .await?;
            db.state("accept", id.clone(), grant).await?;
        }
        current = db.state("inspect", id, V::Null).await?;
    }
    let token = if current["server"]["oauth"].is_object() {
        if current["access"]["expires"].as_i64()? <= now_ms() {
            return None;
        }
        Some(current["access"]["token"].as_str()?)
    } else {
        None
    };
    let url = endpoint(&current["server"]["url"])?;
    let method = args["method"].as_str()?;
    let params = match method {
        "tools/list" => json!({}),
        "tools/call" => json!({"name":args["name"].as_str()?,"arguments":args["arguments"]}),
        _ => return None,
    };
    let client = client()?;
    let mut session = None;
    for (i,mut msg) in [
 json!({"id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"mygo","version":"2"}}}),
 json!({"method":"notifications/initialized"}),
 json!({"id":2,"method":method,"params":params})
 ].into_iter().enumerate(){
 msg["jsonrpc"]=json!("2.0");
 let mut req=client.post(url.clone()).header("content-type","application/json").header("accept","application/json, text/event-stream").header("mcp-protocol-version","2025-06-18").body(msg.to_string());
 if let Some(t)=token{req=req.bearer_auth(t)}
 if let Some(s)=session.as_ref(){req=req.header("mcp-session-id",s)}
 let resp=req.send().await.ok()?.error_for_status().ok()?;
 if i==0{session=resp.headers().get("mcp-session-id").cloned()}
 if i==1{continue}
 let response=body(resp).await?;
 if response["id"]!=msg["id"]||response.get("error").is_some(){return None}
 if i==2{return Some(json!({"value":response["result"]}))}
 }
    None
}
