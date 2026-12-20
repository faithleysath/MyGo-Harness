use super::*;
fn row(db: &Db, table: &str, id: &str) -> Result<Option<V>> {
    let (_, pk, cols) = PROJECTIONS.iter().find(|p| p.0 == table).ok_or(Invalid)?;
    db.query_row(
        &format!("select json_array({cols}) from {table} where {pk}=?"),
        [id],
        |r| r.get(0),
    )
    .optional()?
    .map(|s: String| serde_json::from_str(&normalized(db, table, id, &s)?).map_err(|_| Storage))
    .transpose()
}
fn refs(table: &str, v: &V) -> Result<Vec<String>> {
    let mut hashes = vec![];
    let mut add = |i: usize| -> Result<()> {
        hashes.push(v[i].as_str().ok_or(Invalid)?.to_owned());
        Ok(())
    };
    let idx = match table {
        "file_revisions" => {
            add(3)?;
            None
        }
        "snapshots" => {
            add(3)?;
            Some(5)
        }
        "inbox" if v[10] == 0 => Some(5),
        "records" => Some(3),
        _ => None,
    };
    if let Some(i) = idx {
        let body: V = serde_json::from_str(v[i].as_str().ok_or(Invalid)?).map_err(|_| Invalid)?;
        let parts = if table == "snapshots" {
            &body
        } else {
            &body["parts"]
        };
        for p in parts.as_array().into_iter().flatten() {
            if (table == "snapshots" || matches!(p["type"].as_str(), Some("ref" | "blob")))
                && let Some(h) = p["hash"].as_str()
            {
                hashes.push(h.to_owned())
            }
        }
    }
    Ok(hashes)
}
fn entries(db: &Db, local: &V, v: &mut V) -> Result<()> {
    let parse = |v: &V, i: usize| {
        serde_json::from_str::<V>(v[i].as_str().ok_or(Invalid)?).map_err(|_| Invalid)
    };
    let mut clocks = parse(v, 6)?;
    let mut meta = parse(v, 5)?;
    for k in [
        "placement",
        "config",
        "default_canvas",
        "pause",
        "subscriptions",
    ] {
        let rank = |c: &V| {
            (
                c[0].as_i64().unwrap_or_default(),
                c[1].as_str().unwrap_or_default().to_owned(),
            )
        };
        let remote = rank(&clocks[k]);
        db.execute(
            "update local_node set hlc_high_water=?1 where hlc_high_water<?1",
            [remote.0],
        )?;
        if local.is_null() {
            continue;
        }
        let old = parse(local, 6)?;
        if rank(&old[k]) > remote {
            clocks[k] = old[k].clone();
            let m = parse(local, 5)?;
            if let Some(x) = m.get(k) {
                meta[k] = x.clone()
            } else {
                meta.as_object_mut().ok_or(Invalid)?.remove(k);
            }
            if k == "config" && local[4] == "mygo/mount" {
                meta = parse(local, 5)?;
            }
            if k == "placement" {
                for i in [1, 2] {
                    v[i] = local[i].clone()
                }
            }
        }
    }
    if local[7] == 1 && (v[7] != 1 || local[8].as_i64() > v[8].as_i64()) {
        v[7] = json!(1);
        v[8] = local[8].clone()
    }
    v[5] = json!(meta.to_string());
    v[6] = json!(clocks.to_string());
    Ok(())
}
fn repair_cycle(db: &Db, id: &str) -> Result<()> {
    let mut path = std::collections::BTreeMap::<String, usize>::new();
    let mut next = Some(id.to_owned());
    while let Some(node) = next {
        let n = path.len();
        if let Some(start) = path.get(&node) {
            // Cut the same non-reserved edge everywhere; advancing the placement clock prevents resurrection.
            let victim = path
                .iter()
                .filter(|(_, i)| *i >= start)
                .find_map(|(raw, _)| raw.parse::<EntryId>().ok().filter(|x| !x.is_reserved()))
                .ok_or(Conflict)?;
            let clock = content::info(db, victim)?["clocks"]["placement"][0]
                .as_i64()
                .and_then(|v| v.checked_add(1))
                .ok_or(Conflict)?;
            db.execute("update entries set parent_id=?,field_clocks=json_set(field_clocks,'$.placement',json_array(?,'cycle')) where id=?",params![EntryId::root().as_str(),clock,victim.as_str()])?;
            db.execute(
                "update local_node set hlc_high_water=max(hlc_high_water,?)",
                [clock],
            )?;
            return touch(db, "entries", victim.as_str());
        }
        next = db
            .query_row(
                "select parent_id from entries where id=? and not deleted",
                [&node],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        path.insert(node, n);
    }
    Ok(())
}
fn apply(db: &Db, package: V) -> Result<()> {
    let key = field(&package, "key")?;
    let (table, id) = key.split_once(':').ok_or(Invalid)?;
    let (_, pk, cols) = PROJECTIONS.iter().find(|p| p.0 == table).ok_or(Invalid)?;
    let mut v = package["row"].clone();
    let names = cols.split(',').collect::<Vec<_>>();
    if v.as_array().is_none_or(|a| a.len() != names.len())
        || v[names.iter().position(|c| c == pk).ok_or(Invalid)?] != id
    {
        return Err(Invalid);
    }
    let old = row(db, table, id)?.unwrap_or_default();
    if old == v {
        return Ok(());
    }
    if table == "cluster_membership" {
        let roster: V = serde_json::from_str(v[3].as_str().ok_or(Invalid)?).map_err(|_| Invalid)?;
        cluster::merge(db, roster, v[4].as_str().map(str::to_owned), false)?;
        return Ok(());
    }
    if table == "entries" {
        entries(db, &old, &mut v)?
    } else if !old.is_null() {
        let cmp = |i: usize| (v[i].as_i64(), v.to_string()) > (old[i].as_i64(), old.to_string());
        let win = match table {
            "runs" => old[7] == "running" && v[7] != "running",
            "stream_heads" => old[3] == 0 && v[3] == 1,
            "inbox" => {
                if old[1] != v[1] || old[3] != v[3] || old[4] != v[4] {
                    return Err(Conflict);
                }
                let rank = |r: &V| -> Result<_> {
                    let payload: V =
                        serde_json::from_str(r[5].as_str().ok_or(Invalid)?).map_err(|_| Invalid)?;
                    Ok((
                        r[10].as_i64(),
                        payload["_delivery_epoch"].as_u64().unwrap_or_default(),
                        r[7].is_string(),
                        r.to_string(),
                    ))
                };
                rank(&v)? > rank(&old)?
            }
            "providers" | "models" | "shared_secrets" => cmp(names.len() - 1),
            "mcp_grants" => {
                (v[1].as_i64(), v[7].as_i64(), v[2].as_str(), v[8].as_i64())
                    > (
                        old[1].as_i64(),
                        old[7].as_i64(),
                        old[2].as_str(),
                        old[8].as_i64(),
                    )
            }
            _ => false,
        };
        if !win {
            return Ok(());
        }
    }
    if old == v {
        return Ok(());
    }
    if !old.is_null() {
        for h in refs(table, &old)? {
            media::retain(db, &h, -1)?
        }
    }
    for h in refs(table, &v)? {
        media::retain(db, &h, 1)?
    }
    if let Some(i) = secret(table)
        && let Some(s) = v[i].as_str()
    {
        let owner = if table == "shared_secrets" {
            v[2].as_str().ok_or(Invalid)?
        } else {
            id
        };
        v[i] = json!(protect::seal(db, owner, s)?)
    }
    if let Some(i) = names.iter().position(|k| *k == "hlc") {
        db.execute(
            "update local_node set hlc_high_water=max(hlc_high_water,?)",
            [&v[i]],
        )?;
    }
    let values = (0..names.len())
        .map(|i| format!("json_extract(?1,'$[{i}]')"))
        .collect::<Vec<_>>()
        .join(",");
    let update = names
        .iter()
        .map(|n| format!("{n}=excluded.{n}"))
        .collect::<Vec<_>>()
        .join(",");
    db.execute(
        &format!(
            "insert into {table}({cols}) values({values}) on conflict({pk}) do update set {update}"
        ),
        [&v],
    )?;
    touch(db, table, id)?;
    if table == "mcp_grants" {
        db.execute(
            "delete from mcp_pending_login where server_entry_id=? and previous_generation!=?",
            params![id, v[1]],
        )?;
        db.execute("delete from local_mcp_oauth where server_entry_id=? and (generation!=? or auth_ref!=? or ? or ?!=(select node_id from local_node))",params![id,v[1],v[2].as_str(),v[7],v[4].as_str()])?;
    }
    if table == "file_revisions" {
        db.execute(
            "delete from file_heads where revision_id in (select value from json_each(?))",
            [v[2].as_str()],
        )?;
        db.execute("insert into file_heads select ?1,?2 where not exists(select 1 from file_revisions r,json_each(r.parents) p where r.entry_id=?1 and p.value=?2)",params![v[1].as_str(),id])?;
    } else if table == "entries" && v[3] == "dir" {
        repair_cycle(db, id)?
    }
    Ok(())
}
impl Ledger {
    pub async fn reconcile(&self) -> Result<()> {
        self.run(true,|db|{
            for id in many(db,"select entry_id from file_heads join entries on id=entry_id where ext_type in ('mygo/canvas','mygo/annotations') and not deleted group by entry_id having count(*)=2",[])?{
                structured::reconcile(db,id.parse().map_err(|_|Storage)?)?;
            }
            Ok(())
        }).await
    }
    pub async fn projection(&self, args: V) -> Result<V> {
        self.run(false,move|db|{
 if let Some(key)=args["key"].as_str(){
 let (table,id)=key.split_once(':').ok_or(Invalid)?;
 let v=row(db,table,id)?.ok_or(Missing)?;
 let mut blobs=std::collections::BTreeMap::new();
 for h in refs(table,&v)?{
 let len:i64=db.query_row("select byte_len from blobs where content_hash=? and ready",[&h],|r|r.get(0))?;
 blobs.insert(h,len);
 }
 return Ok(json!({"key":key,"row":v,"blobs":blobs}))
 }
 if let Some(hash)=args["blob"].as_str(){
 let pos=args["offset"].as_u64().ok_or(Invalid)? as usize;
 let (row,len):(i64,i64)=db.query_row("select rowid,byte_len from blobs where content_hash=? and ready and ref_count>0",[hash],|r|Ok((r.get(0)?,r.get(1)?)))?;
 let mut buf=vec![0;(len as usize).checked_sub(pos).ok_or(Invalid)?.min(256*1024)];
 db.blob_open("main","blobs","data",row,true)?.read_at_exact(&mut buf,pos)?;
 return Ok(json!(B64.encode(buf)))
 }
 if let Some(h)=args["have"].as_str(){
 return Ok(json!(db.query_row("select exists(select 1 from blobs where content_hash=? and ready)",[h],|r|r.get::<_,bool>(0))?))
 }
 if let Some(p)=args["prefix"].as_str(){
 if p.len()!=2||!p.bytes().all(|b|b.is_ascii_hexdigit()){return Err(Invalid)}
 return rows(db,"select json_array(path,item_key,state_hash) from sync_digests where path glob ? and path>? order by path limit 128",params![format!("{p}*"),args["after"].as_str().unwrap_or_default()])
 }
 if let Some(items)=args["items"].as_array(){
 let mut out=vec![];
 for item in items.iter().take(128){
 if !db.query_row("select exists(select 1 from sync_digests where item_key=? and state_hash=?)",params![item[1].as_str(),item[2].as_str()],|r|r.get::<_,bool>(0))?{out.push(&item[1])}
 }
 return Ok(json!(out))
 }
 Ok(db.query_row("select json_group_object(prefix,hex(fingerprint)||':'||item_count) from sync_prefixes where item_count>0",[],|r|r.get(0))?)
 }).await
    }
    pub async fn import(&self, package: V) -> Result<()> {
        self.run(true, move |db| apply(db, package)).await
    }
}
