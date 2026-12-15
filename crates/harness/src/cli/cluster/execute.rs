use super::display::{print_json, print_status, short_id};
use super::display::{v_arr, v_bool, v_str};
use super::prompt::{confirm_action, obtain_password, obtain_public_token};
use super::{Command, Options};
use crate::cli::{
    daemon_client::{ApiClient, Endpoint, run_cli_async},
    style::Style,
};
use serde_json::{Value, json};
use std::{process::ExitCode, time::Duration};

async fn send_required(
    client: &ApiClient,
    method: reqwest::Method,
    path: &str,
    body: Option<&Value>,
) -> Result<Value, String> {
    client
        .send_opt_value(method, path, body)
        .await?
        .ok_or_else(|| format!("empty response from {path}"))
}

fn resolve_by_query<'a>(
    items: &'a [Value],
    query: &str,
    id_key: &str,
    name_of: impl Fn(&'a Value) -> Option<&'a str>,
    noun: &str,
    name_kind: &str,
    id_kind: &str,
) -> Result<&'a Value, String> {
    let q = query.trim();
    if let Some(hit) = items.iter().find(|item| v_str(item, id_key) == q) {
        return Ok(hit);
    }
    let name_hits: Vec<&Value> = items
        .iter()
        .filter(|item| name_of(item) == Some(q))
        .collect();
    if name_hits.len() == 1 {
        return Ok(name_hits[0]);
    }
    if name_hits.len() > 1 {
        let choices: Vec<String> = name_hits
            .iter()
            .map(|item| format!("{} ({})", name_of(item).unwrap_or(""), v_str(item, id_key)))
            .collect();
        return Err(format!(
            "ambiguous {name_kind} {q:?}; specify {id_kind}: {}",
            choices.join(", ")
        ));
    }
    let prefix_hits: Vec<&Value> = items
        .iter()
        .filter(|item| v_str(item, id_key).starts_with(q))
        .collect();
    if prefix_hits.len() == 1 {
        return Ok(prefix_hits[0]);
    }
    if prefix_hits.len() > 1 {
        return Err(format!(
            "ambiguous {id_kind} prefix {q:?}; provide more characters"
        ));
    }
    Err(format!("{noun} {q:?} not found in cluster"))
}

fn resolve_peer<'a>(status: &'a Value, query: &str) -> Result<&'a Value, String> {
    resolve_by_query(
        v_arr(status, "peers"),
        query,
        "node_id",
        |p| Some(v_str(p, "name")),
        "device",
        "device name",
        "node_id",
    )
}

impl Options {
    pub fn run(self) -> ExitCode {
        let endpoint = match self.connect.resolve_endpoint() {
            Ok(ep) => ep,
            Err(e) => {
                eprintln!("{} {e}", Style::stderr().error("error:"));
                return ExitCode::FAILURE;
            }
        };
        let res = match run_cli_async(run_async(self, endpoint)) {
            Ok(r) => r,
            Err(msg) => Err(msg),
        };
        match res {
            Ok(()) => ExitCode::SUCCESS,
            Err(msg) => {
                eprintln!("{} {msg}", Style::stderr().error("error:"));
                ExitCode::FAILURE
            }
        }
    }
}

async fn owner_request(
    client: &ApiClient,
    method: reqwest::Method,
    path: &str,
    password: &str,
    new_password: Option<&str>,
    fields: Value,
) -> Result<Value, String> {
    #[derive(serde::Serialize)]
    struct Body<'a> {
        password: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        new_password: Option<&'a str>,
        #[serde(flatten)]
        fields: Value,
    }
    struct Encoded(zeroize::Zeroizing<Vec<u8>>);
    impl AsRef<[u8]> for Encoded {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    let mut bytes = zeroize::Zeroizing::new(Vec::with_capacity(16384));
    serde_json::to_writer(
        &mut *bytes,
        &Body {
            password,
            new_password,
            fields,
        },
    )
    .map_err(|_| "invalid Owner request")?;
    let res = client
        .request(method, path)
        .header("Content-Type", "application/json")
        .body(axum::body::Bytes::from_owner(Encoded(bytes)))
        .send()
        .await
        .map_err(|_| "Owner request failed")?;
    if !res.status().is_success() {
        return Err(ApiClient::read_api_error(res).await);
    }
    if res.status() == reqwest::StatusCode::NO_CONTENT {
        return Ok(json!({"ok":true}));
    }
    serde_json::from_slice(&res.bytes().await.map_err(|_| "invalid Owner response")?)
        .map_err(|_| "invalid Owner response".into())
}
async fn run_async(opts: Options, ep: Endpoint) -> Result<(), String> {
    if !matches!(opts.command, Command::Status) {
        let url = reqwest::Url::parse(&ep.base_url).map_err(|_| "invalid local URL")?;
        if !url.host_str().is_some_and(|h| {
            h.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
        }) || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("cluster management requires a loopback daemon URL".into());
        }
    }
    let client = ApiClient::new(ep, Some(Duration::from_secs(60)))?;
    let json_out = opts.json;
    let se = Style::stderr();
    let output = |v: &Value| {
        if json_out {
            print_json(v);
        }
        json_out
    };

    match opts.command {
        Command::Status => {
            let val = client.get_value("/cluster").await?;
            if !output(&val) {
                print_status(&val);
            }
            Ok(())
        }
        Command::SelfMeta {
            name,
            description,
            eager_seed,
        } => {
            let mut body = serde_json::Map::new();
            if let Some(enabled) = eager_seed {
                body.insert("eager_seed".into(), json!(enabled));
            }
            for (k, v) in [("name", name), ("description", description)] {
                if let Some(v) = v {
                    body.insert(k.into(), json!(v));
                }
            }
            let resp = send_required(
                &client,
                reqwest::Method::PATCH,
                "/cluster/self",
                Some(&Value::Object(body)),
            )
            .await?;
            if output(&resp) {
                return Ok(());
            }
            println!(
                "Updated this node: name={}, eager_seed={}",
                v_str(&resp, "name"),
                v_bool(&resp, "eager_seed")
            );
            Ok(())
        }
        Command::Identity => {
            let val = client.get_value("/cluster/identity").await?;
            if output(&val) {
                return Ok(());
            }
            let id_str = val["identity"]
                .as_str()
                .ok_or_else(|| "missing identity in response".to_owned())?;
            println!("{id_str}");
            Ok(())
        }
        Command::Manage {
            operation,
            argument,
            password_stdin,
        } => {
            if operation == "owner-export" {
                let resp = send_required(
                    &client,
                    reqwest::Method::POST,
                    "/cluster/owner/export",
                    None,
                )
                .await?;
                let text = resp["vault"].as_str().ok_or("missing vault")?;
                if let Some(path) = argument.filter(|p| p != "-") {
                    use std::io::Write;
                    let mut options = std::fs::OpenOptions::new();
                    #[cfg(unix)]
                    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
                    let mut file = options
                        .create_new(true)
                        .write(true)
                        .open(&path)
                        .map_err(|e| e.to_string())?;
                    file.write_all(text.as_bytes())
                        .and_then(|_| file.sync_all())
                        .map_err(|e| e.to_string())?;
                    if !output(&json!({"file":path})) {
                        println!("Saved {path}")
                    }
                } else if !output(&resp) {
                    println!("{text}")
                }
                return Ok(());
            }
            if operation == "owner-import" {
                use std::io::Read;
                let vault = match argument.as_deref() {
                    None | Some("-") => obtain_public_token(argument, "Encrypted Owner vault: ")?,
                    Some(value) if value.starts_with("mygo-owner-vault-") => value.to_owned(),
                    Some(path) => {
                        let mut text = String::new();
                        std::fs::File::open(path)
                            .and_then(|f| f.take(515).read_to_string(&mut text))
                            .map_err(|e| e.to_string())?;
                        if text.len() > 514 {
                            return Err("vault file too large".into());
                        }
                        text.trim().to_owned()
                    }
                };
                client
                    .send_opt_value(
                        reqwest::Method::POST,
                        "/cluster/owner/import",
                        Some(&json!({"vault":vault})),
                    )
                    .await?;
                if !output(&json!({"ok":true})) {
                    println!("Imported")
                }
                return Ok(());
            }
            let pass = obtain_password(password_stdin, "Owner password: ")?;
            let mut new_password = None;
            let mut method = reqwest::Method::POST;
            let arg = argument.unwrap_or_default();
            let (path, fields) = match operation.as_str() {
                "init" => ("/cluster/init".to_owned(), json!({})),

                "owner-password" => {
                    eprintln!("Old encrypted copies remain readable with the old password.");
                    new_password = Some(obtain_password(password_stdin, "New password: ")?);
                    ("/cluster/owner/password".into(), json!({}))
                }
                "worker-add" => (
                    "/cluster/workers".into(),
                    json!({"worker":crate::cli::worker::target(&arg)?}),
                ),
                "worker-remove" if mygo_trust::crypto::is_valid_node_id(&arg) => {
                    method = reqwest::Method::DELETE;
                    (format!("/cluster/workers/{arg}"), json!({}))
                }

                _ => return Err("invalid device ID".into()),
            };
            let resp = owner_request(
                &client,
                method,
                &path,
                &pass,
                new_password.as_ref().map(|s| s.as_str()),
                fields,
            )
            .await?;
            if !output(&resp) {
                if let Some(id) = resp["cluster_id"].as_str() {
                    println!("Cluster created {id}")
                } else {
                    println!("Done")
                }
            }
            Ok(())
        }
        Command::Join { token, force } => {
            let tok = obtain_public_token(token, "Paste invite ticket or offline grant: ")?;
            let body = json!({"token":tok,"force":force});
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/join", Some(&body)).await?;
            if output(&resp) {
                return Ok(());
            }
            let peer_name = resp["peer"]["name"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| resp["peer"]["node_id"].as_str())
                .unwrap_or("peer");
            println!(
                "Joined cluster {} via {peer_name}.",
                v_str(&resp, "cluster_id")
            );
            if let Some(node_ren) = resp["renamed"]["node"].as_object()
                && let (Some(from), Some(to)) = (
                    node_ren.get("from").and_then(Value::as_str),
                    node_ren.get("to").and_then(Value::as_str),
                )
            {
                println!("  Auto-renamed node: {from} -> {to}");
            }
            Ok(())
        }
        Command::Leave { yes } => {
            confirm_action(
                "Leave the current cluster and return to standalone mode? (local data is kept)",
                yes,
            )?;
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/leave", None).await?;
            if output(&resp) {
                return Ok(());
            }
            println!("Left cluster and returned to standalone mode.");
            Ok(())
        }
        Command::Sync { branch_id } => {
            let body = branch_id.map_or_else(|| json!({}), |bid| json!({ "branch_id": bid }));
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/sync", Some(&body)).await?;
            if output(&resp) {
                return Ok(());
            }
            println!(
                "Synced: {} peer(s) queried, {} catalog row(s) updated, graph updated: {}.",
                resp["peers_queried"].as_u64().unwrap_or(0),
                resp["catalog_rows_updated"].as_u64().unwrap_or(0),
                resp["graph_updated"].as_bool().unwrap_or(false)
            );
            Ok(())
        }
        Command::Issue {
            target_identity,
            password_stdin,
            offline,
            ticket_ttl_secs,
        } => {
            let (key, path) = if offline {
                ("grant", "/cluster/grants")
            } else {
                ("ticket", "/cluster/tickets")
            };
            let target = obtain_public_token(
                target_identity,
                "Paste target device identity (mygo-identity-v2:...): ",
            )?;
            let pass = obtain_password(password_stdin, "Owner password: ")?;
            let mut body = json!({"target_identity":target});
            if let Some(ttl) = ticket_ttl_secs {
                body["ticket_ttl_secs"] = json!(ttl);
            }
            let resp =
                owner_request(&client, reqwest::Method::POST, path, &pass, None, body).await?;
            if output(&resp) {
                return Ok(());
            }
            let token = resp[key]
                .as_str()
                .ok_or_else(|| format!("missing {key} in response"))?;
            let hint = if !offline {
                "Single-use ticket issued."
            } else {
                "Offline grant issued."
            };
            eprintln!(
                "{}",
                se.dim(&format!("{hint} Paste with 'mygo cluster join':"))
            );
            println!("{token}");
            Ok(())
        }

        Command::Revoke {
            target,
            yes,
            password_stdin,
        } => {
            let st = client.get_value("/cluster").await?;
            let peer = resolve_peer(&st, &target)?;
            let (nid, name) = (v_str(peer, "node_id"), v_str(peer, "name"));
            confirm_action(
                &format!(
                    "Remove and disconnect device '{name}' ({})? Rejoining requires Owner approval.",
                    short_id(nid)
                ),
                yes,
            )?;
            let pass = obtain_password(password_stdin, "Owner password: ")?;
            owner_request(
                &client,
                reqwest::Method::DELETE,
                &format!("/cluster/nodes/{nid}"),
                &pass,
                None,
                json!({}),
            )
            .await?;
            if json_out {
                print_json(&json!({ "revoked": true, "node_id": nid }));
                return Ok(());
            }
            println!("Revoked device {name} ({}).", short_id(nid));
            Ok(())
        }
    }
}
