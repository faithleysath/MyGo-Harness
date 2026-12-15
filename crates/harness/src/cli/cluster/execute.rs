use super::display::{print_json, print_status, short_id};
use super::display::{v_arr, v_bool, v_str};
use super::prompt::{confirm_action, obtain_owner_key, obtain_public_token};
use super::{Command, ExpirySpec, Options};
use crate::cli::{
    daemon_client::{ApiClient, Endpoint, run_cli_async},
    style::Style,
};
use mygo_trust::acl::{AclPreset, NodeAcl};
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

async fn send_or_ok(
    client: &ApiClient,
    method: reqwest::Method,
    path: &str,
    body: Option<&Value>,
) -> Result<Value, String> {
    Ok(client
        .send_opt_value(method, path, body)
        .await?
        .unwrap_or_else(|| json!({ "ok": true })))
}

fn insert_expiry_field(
    body: &mut serde_json::Map<String, Value>,
    expires: ExpirySpec,
    current_expires_at: Option<i64>,
) {
    match expires {
        ExpirySpec::Keep => {
            body.insert("expires_at".into(), json!(current_expires_at));
        }
        ExpirySpec::Never => {
            body.insert("expires_at".into(), Value::Null);
        }
        ExpirySpec::Secs(s) => {
            body.insert("expires_in_secs".into(), json!(s));
        }
    }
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

fn parse_peer_acl(peer: &Value) -> Result<(AclPreset, NodeAcl), String> {
    let preset: AclPreset = serde_json::from_value(peer["preset"].clone())
        .map_err(|e| format!("parse peer preset: {e}"))?;
    let acl: NodeAcl =
        serde_json::from_value(peer["acl"].clone()).map_err(|e| format!("parse peer acl: {e}"))?;
    Ok((preset, acl))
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

async fn run_async(opts: Options, ep: Endpoint) -> Result<(), String> {
    let client = ApiClient::new(ep, Some(Duration::from_secs(60)))?;
    let json_out = opts.json;
    let se = Style::stderr();

    match opts.command {
        Command::Status => {
            let val = client.get_value("/cluster").await?;
            if json_out {
                print_json(&val);
            } else {
                print_status(&val);
            }
            Ok(())
        }
        Command::SelfMeta {
            name,
            description,
            domain,
            eager_seed,
        } => {
            let mut body = serde_json::Map::new();
            if let Some(enabled) = eager_seed {
                body.insert("eager_seed".into(), json!(enabled));
            }
            for (k, v) in [
                ("name", name),
                ("description", description),
                ("domain", domain),
            ] {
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
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let domain = v_str(&resp, "domain");
            println!(
                "Updated this node: name={}{}, eager_seed={}",
                v_str(&resp, "name"),
                if domain.is_empty() {
                    String::new()
                } else {
                    format!(", domain={domain}")
                },
                v_bool(&resp, "eager_seed")
            );
            Ok(())
        }
        Command::Identity => {
            let val = client.get_value("/cluster/identity").await?;
            if json_out {
                print_json(&val);
                return Ok(());
            }
            let id_str = val["identity"]
                .as_str()
                .ok_or_else(|| "missing identity in response".to_owned())?;
            println!("{id_str}");
            Ok(())
        }
        Command::Init => {
            let body = json!({});
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/init", Some(&body)).await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let so = Style::stdout();
            println!("Cluster created.");
            println!("  Cluster ID:   {}", v_str(&resp, "cluster_id"));
            println!(
                "{}",
                so.heading("Save the Owner key offline. It is shown only once.")
            );
            println!("{}", v_str(&resp, "owner_key"));
            Ok(())
        }
        Command::Join {
            token,
            force,
            import_existing,
        } => {
            let tok = obtain_public_token(token, "Paste invite ticket or offline grant: ")?;
            let body = json!({"token":tok,"force":force,"import_existing":import_existing});
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/join", Some(&body)).await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let peer_name = resp["peer"]["name"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| resp["peer"]["node_id"].as_str())
                .unwrap_or("peer");
            println!(
                "Joined cluster {} via {peer_name} (role: {}).",
                v_str(&resp, "cluster_id"),
                resp["preset"].as_str().unwrap_or("custom")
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
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!("Left cluster and returned to standalone mode.");
            Ok(())
        }
        Command::Sync { branch_id } => {
            let body = branch_id.map_or_else(|| json!({}), |bid| json!({ "branch_id": bid }));
            let resp =
                send_required(&client, reqwest::Method::POST, "/cluster/sync", Some(&body)).await?;
            if json_out {
                print_json(&resp);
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
        Command::Ticket {
            target_identity,
            acl: acl_ov,
            node_expires_secs,
            ticket_ttl_secs,
            owner_key_stdin,
        } => {
            let target = obtain_public_token(Some(target_identity), "")?;
            let (preset, acl) = acl_ov.build(AclPreset::Worker, None);
            let pass = obtain_owner_key(owner_key_stdin)?;
            let body = json!({
                "owner_key": &*pass,
                "target_identity": target,
                "preset": preset,
                "acl": acl,
                "node_expires_in_secs": node_expires_secs,
                "ticket_ttl_secs": ticket_ttl_secs,
            });
            drop(pass);
            let resp = send_required(
                &client,
                reqwest::Method::POST,
                "/cluster/tickets",
                Some(&body),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let ticket = resp["ticket"]
                .as_str()
                .ok_or_else(|| "missing ticket in response".to_owned())?;
            let ttl_min = (ticket_ttl_secs.unwrap_or(600) / 60).max(1);
            eprintln!("{}", se.dim(&format!(
                "Single-use ticket issued (role: {}, valid for {ttl_min}m). Paste with 'mygo cluster join':",
                preset.as_str()
            )));
            println!("{ticket}");
            Ok(())
        }
        Command::Grant {
            target_identity,
            acl: acl_ov,
            node_expires_secs,
            owner_key_stdin,
        } => {
            let target_id = obtain_public_token(
                target_identity,
                "Paste target device identity (mygo-identity-v2:...): ",
            )?;
            let (preset, acl) = acl_ov.build(AclPreset::Worker, None);
            let pass = obtain_owner_key(owner_key_stdin)?;
            let body = json!({
                "owner_key": &*pass,
                "target_identity": target_id,
                "preset": preset,
                "acl": acl,
                "node_expires_in_secs": node_expires_secs,
            });
            drop(pass);
            let resp = send_required(
                &client,
                reqwest::Method::POST,
                "/cluster/grants",
                Some(&body),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            let grant = resp["grant"]
                .as_str()
                .ok_or_else(|| "missing grant in response".to_owned())?;
            eprintln!(
                "{}",
                se.dim(&format!(
                    "Offline grant issued for {} (role: {}). Paste with 'mygo cluster join':",
                    short_id(v_str(&resp, "target_node_id")),
                    preset.as_str()
                ))
            );
            println!("{grant}");
            Ok(())
        }
        Command::Acl {
            target,
            acl: acl_ov,
            expires,
            owner_key_stdin,
        } => {
            let st = client.get_value("/cluster").await?;
            let peer = resolve_peer(&st, &target)?;
            let (cur_preset, cur_acl) = parse_peer_acl(peer)?;
            let (preset, acl) = acl_ov.build(cur_preset, Some(cur_acl));
            let pass = obtain_owner_key(owner_key_stdin)?;
            let mut body = serde_json::Map::new();
            body.insert("owner_key".into(), json!(&*pass));
            body.insert("preset".into(), json!(preset));
            body.insert("acl".into(), json!(acl));
            insert_expiry_field(&mut body, expires, peer["expires_at"].as_i64());
            drop(pass);
            let nid = v_str(peer, "node_id");
            let resp = send_or_ok(
                &client,
                reqwest::Method::PATCH,
                &format!("/cluster/nodes/{nid}/acl"),
                Some(&Value::Object(body)),
            )
            .await?;
            if json_out {
                print_json(&resp);
                return Ok(());
            }
            println!(
                "Updated permissions for {} ({}) -> role: {}.",
                v_str(peer, "name"),
                short_id(nid),
                preset.as_str()
            );
            Ok(())
        }
        Command::Revoke {
            target,
            yes,
            owner_key_stdin,
        } => {
            let st = client.get_value("/cluster").await?;
            let peer = resolve_peer(&st, &target)?;
            let (nid, name) = (v_str(peer, "node_id"), v_str(peer, "name"));
            confirm_action(
                &format!("Permanently revoke device '{name}' ({})?", short_id(nid)),
                yes,
            )?;
            let pass = obtain_owner_key(owner_key_stdin)?;
            let body = json!({ "owner_key": &*pass });
            drop(pass);
            let _ = client
                .send_opt_value(
                    reqwest::Method::DELETE,
                    &format!("/cluster/nodes/{nid}"),
                    Some(&body),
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
