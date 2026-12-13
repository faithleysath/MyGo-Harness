use crate::cli::style::Style;
use serde_json::Value;

pub(super) fn short_id(id: &str) -> String {
    if id.len() > 14 {
        format!("{}…", &id[..14])
    } else {
        id.to_owned()
    }
}

pub(super) fn print_json(v: &Value) {
    println!(
        "{}",
        serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string())
    );
}

pub(super) fn print_status(st: &Value) {
    let s = Style::stdout();
    let mode = v_str(st, "mode");
    let me = &st["self"];
    let role_str = if mode != "cluster" {
        "standalone"
    } else if v_bool(me, "revoked") {
        "revoked"
    } else if v_bool(me, "is_active_admin") {
        "admin"
    } else {
        v_str(me, "preset")
    };
    println!(
        "{} {} {}",
        s.heading(v_str(me, "name")),
        s.dim(&format!("[{role_str}]")),
        s.dim(&format!("({}/{})", v_str(me, "os"), v_str(me, "arch")))
    );
    println!("  Node ID:    {}", v_str(me, "node_id"));
    if mode == "cluster" {
        println!(
            "  Cluster ID: {} {}",
            v_str(st, "cluster_id"),
            s.dim(&format!(
                "(gov rev #{})",
                st["gov_rev"].as_i64().unwrap_or(0)
            ))
        );
    } else {
        println!("  Mode:       standalone");
    }
    let p2p = match me["p2p_port"].as_u64() {
        Some(port) => format!("UDP :{port}"),
        None => format!(
            "standby (default UDP :{})",
            me["default_p2p_port"].as_u64().unwrap_or(0)
        ),
    };
    let mut net_flags = Vec::new();
    if v_bool(me, "local_only") {
        net_flags.push("local-only");
    }
    if v_bool(&me["cap_ceiling"], "worker_mode") {
        net_flags.push("worker-mode");
    }
    if net_flags.is_empty() {
        println!("  P2P:        {p2p}");
    } else {
        println!("  P2P:        {p2p} [{}]", net_flags.join(", "));
    }
    println!(
        "  Eager seed: {} ({} missing blobs, {} bytes)",
        if v_bool(me, "eager_seed") {
            "on"
        } else {
            "off"
        },
        me["missing_blobs"].as_u64().unwrap_or(0),
        me["missing_bytes"].as_u64().unwrap_or(0),
    );
    let domain = v_str(me, "domain");
    if !domain.is_empty() {
        println!("  Domain:     {domain}");
    }
    let pub_addrs: Vec<&str> = v_arr(me, "public_addrs")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    if !pub_addrs.is_empty() {
        println!("  Public:     {}", pub_addrs.join(", "));
    }
    if let Some(pm) = me["net"]["port_map"].as_object() {
        let proto = pm.get("protocol").and_then(Value::as_str).unwrap_or("?");
        let ext = pm.get("external_v4").and_then(Value::as_str);
        let global = pm
            .get("v4_is_global")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let v6_pin = pm
            .get("ipv6_pinhole")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let w_ports = pm
            .get("witness_ports_mapped")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let mut parts = Vec::new();
        if let Some(addr) = ext {
            if global {
                parts.push(addr.to_owned());
            } else {
                parts.push(format!("{addr} (cgnat)"));
            }
        }
        if w_ports {
            parts.push("+witness-ports".to_owned());
        }
        if v6_pin {
            parts.push("ipv6-pinhole".to_owned());
        }
        if !parts.is_empty() {
            println!("  PortMap:    {proto} {}", parts.join(", "));
        }
    }
    if let Some(nat4) = me["net"]["nat4_profile"].as_str().filter(|v| !v.is_empty()) {
        println!("  NAT4:       {nat4}");
    }
    let nat_filter = me["net"]["nat_filter"].as_str().filter(|v| !v.is_empty());
    let witness_ok = me["net"]["witness_capable"].as_bool().unwrap_or(false);
    if nat_filter.is_some() || witness_ok {
        let mut tags = Vec::new();
        if let Some(f) = nat_filter {
            tags.push(f);
        }
        if witness_ok {
            tags.push("witness-ready");
        }
        println!("  NATFilter:  {}", tags.join(", "));
    }
    let desc = v_str(me, "description");
    if !desc.is_empty() {
        println!("  Desc:       {desc}");
    }
    if mode != "cluster" {
        return;
    }
    let admins = v_arr(st, "admins");
    let peers = v_arr(st, "peers");
    let active_admins = admins.iter().filter(|a| !v_bool(a, "revoked")).count();
    let active_peers: Vec<&Value> = peers.iter().filter(|p| !v_bool(p, "revoked")).collect();
    let revoked_count = peers.len() - active_peers.len();
    let online_peers = active_peers
        .iter()
        .filter(|p| v_bool(p, "online") && !v_bool(p, "expired"))
        .count();
    let ticket_cnt = st["active_ticket_count"].as_u64().unwrap_or(0);
    println!(
        "  Summary:    {}/{} devices online, {} active admin(s){}",
        online_peers + 1,
        active_peers.len() + 1,
        active_admins,
        if ticket_cnt > 0 {
            format!(", {ticket_cnt} pending ticket(s)")
        } else {
            String::new()
        }
    );

    if active_peers.is_empty() {
        println!("\n{}", s.dim("No other devices in this cluster yet."));
    } else {
        s.section("Devices:");
        for p in active_peers {
            let online = v_bool(p, "online");
            let expired = v_bool(p, "expired");
            let dot = if online && !expired { "●" } else { "○" };
            let state = if expired {
                "expired".to_owned()
            } else if online {
                if let Some(c) = p["connection"].as_object() {
                    let pt = c.get("path_type").and_then(Value::as_str).unwrap_or("");
                    let strat = c
                        .get("nat4_strategy")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty());
                    let label = match strat {
                        Some(st) if pt == "direct_nat4" => format!("{pt}({st})"),
                        _ => pt.to_owned(),
                    };
                    match c.get("rtt_ms").and_then(Value::as_f64) {
                        Some(ms) => format!("online {label} {ms:.0}ms"),
                        None => format!("online {label}"),
                    }
                } else {
                    "online".to_owned()
                }
            } else {
                "offline".to_owned()
            };
            let role = if v_bool(p, "is_admin") {
                "admin"
            } else {
                v_str(p, "preset")
            };
            let p_os = v_str(p, "os");
            let os = if p_os.is_empty() {
                String::new()
            } else {
                format!(" {p_os}/{}", v_str(p, "arch"))
            };
            println!(
                "  {dot} {:<18} {:<9} {:<20} {}{}",
                v_str(p, "name"),
                role,
                state,
                s.dim(&short_id(v_str(p, "node_id"))),
                s.dim(&os)
            );
            let sync = &p["sync"];
            if let Some(at) = sync["last_sync_at"].as_i64() {
                println!(
                    "    Last reconciliation {} ({} ms), {}",
                    mygo_base::utc::format_rfc3339_ms(at),
                    sync["last_sync_duration_ms"].as_u64().unwrap_or(0),
                    sync["last_sync_error"].as_str().unwrap_or("OK"),
                );
            }
        }
    }
    if revoked_count > 0 {
        println!(
            "\n{}",
            s.dim(&format!(
                "({revoked_count} revoked device(s) hidden; use --json to view all)"
            ))
        );
    }
}

pub(super) fn print_admins(st: &Value) {
    let s = Style::stdout();
    let admins = v_arr(st, "admins");
    if admins.is_empty() {
        println!("{}", s.dim("No admin keys recorded."));
        return;
    }
    let self_id = v_str(&st["self"], "node_id");
    s.section("Cluster Admins:");
    for a in admins {
        let state = if v_bool(a, "revoked") {
            "revoked"
        } else {
            "active"
        };
        let bound = v_str(a, "bound_node_id");
        let self_tag = if bound == self_id {
            " (this device)"
        } else {
            ""
        };
        println!(
            "  {:<18} {:<8} root#{:<3} {} -> {}{}",
            v_str(a, "label"),
            state,
            a["granted_root_seq"].as_u64().unwrap_or(0),
            short_id(v_str(a, "admin_key_id")),
            short_id(bound),
            s.dim(self_tag)
        );
    }
}

pub(super) fn print_mnemonic_grid(phrase: &str) {
    let words: Vec<&str> = phrase.split_whitespace().collect();
    for row in 0..6 {
        let mut cols = Vec::with_capacity(4);
        for col in 0..4 {
            let idx = row * 4 + col;
            if let Some(w) = words.get(idx) {
                cols.push(format!("{:>2}. {:<12}", idx + 1, w));
            }
        }
        println!("  {}", cols.join(" "));
    }
}

pub(super) fn v_str<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or("")
}

pub(super) fn v_bool(v: &Value, key: &str) -> bool {
    v.get(key).and_then(Value::as_bool).unwrap_or(false)
}

pub(super) fn v_arr<'a>(v: &'a Value, key: &str) -> &'a [Value] {
    v.get(key)
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}
