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
    let me = &st["self"];
    let mode = v_str(st, "mode");
    let port = me["p2p_port"].as_u64().map_or_else(
        || format!("standby ({})", me["default_p2p_port"]),
        |p| p.to_string(),
    );
    println!("{mode}  {}  {}", v_str(me, "name"), v_str(me, "node_id"));
    println!(
        "UDP {port}  missing={} ({} bytes)",
        me["missing_blobs"], me["missing_bytes"]
    );
    if v_bool(me, "revoked") {
        println!("Device revoked");
    }
    if mode != "cluster" {
        return;
    }
    println!(
        "Owner {}  public key {}",
        v_str(st, "owner_node_id"),
        v_str(st, "owner_pubkey")
    );
    for w in v_arr(st, "workers") {
        println!(
            "Worker {}  {}  {}",
            v_str(w, "name"),
            v_str(w, "node_id"),
            w["addrs"]
        );
    }
    let peers = v_arr(st, "peers");
    let online = peers.iter().filter(|p| v_bool(p, "online")).count();
    println!(
        "Cluster {}  v{}  online {}/{} (including self)",
        v_str(st, "cluster_id"),
        st["version"],
        online + 1,
        peers.len() + 1
    );
    if !st["conflict_digest"].is_null() {
        println!("Membership conflict. Review the list before resolving.");
    }
    for p in peers {
        let c = &p["connection"];
        let path = if !v_bool(p, "online") {
            "offline"
        } else {
            c["path_type"].as_str().unwrap_or("online")
        };
        let rtt = c["rtt_ms"]
            .as_f64()
            .map(|ms| format!("{ms:.1} ms"))
            .unwrap_or_default();
        println!(
            "{:<18} {:<16} {:<8} {rtt}",
            v_str(p, "name"),
            short_id(v_str(p, "node_id")),
            path
        );
        if let Some(err) = p["sync"]["last_sync_error"].as_str() {
            println!("  Last sync error: {err}");
        }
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
