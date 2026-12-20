use super::*;

#[derive(Clone, Copy)]
pub enum Collection {
    Providers,
    Models,
    Secrets,
}
use Collection::*;

impl Ledger {
    pub async fn catalog(&self, kind: Collection, method: String, v: V) -> Result<V> {
        self.run(method != "GET", move |db| catalog(db, kind, &method, v))
            .await
    }
}
fn catalog(db: &Db, kind: Collection, method: &str, v: V) -> Result<V> {
    if method == "GET" {
        return match kind {
            Providers => rows(
                db,
                "select json_object('id',id,'name',name,'baseUrl',base_url,'protocol',protocol,'archived',archived) from providers where archived=0 order by name",
                [],
            ),
            Models => rows(
                db,
                "select json_object('id',id,'providerId',provider_id,'modelKey',model_key,'contextWindow',context_window,'maxOutput',max_output,'reasoningOptions',json(reasoning_options),'cacheOptions',json(cache_options)) from models where archived=0 order by model_key",
                [],
            ),
            Secrets => Err(Forbidden),
        };
    }
    let hlc = content::clock(db)?[0].as_i64().ok_or(Storage)?;
    let delete = method == "DELETE";
    if matches!(kind, Secrets) {
        let owner = field(&v, "providerId")?;
        let endpoint: String = db
            .query_row(
                "select endpoint_ref from providers where id=?",
                [owner],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(Missing)?;
        let shared = v["shared"] == true;
        let id = if shared {
            let digest = blake3::derive_key("MyGo provider credential identity", owner.as_bytes());
            SecretId::from_bytes(*digest.first_chunk().ok_or(Storage)?)
        } else {
            new::<Secret>()?
        };
        let key = if delete { "" } else { field(&v, "value")? };
        if key.len() > 8192 || !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Invalid);
        }
        let key = protect::seal(db, owner, key)?;
        if shared {
            let key_id:String=db.query_row("insert into shared_secrets values(?,'provider',?,?,?,?,?) on conflict(owner_id) do update set endpoint_binding=excluded.endpoint_binding,protected_value=excluded.protected_value,revoked=excluded.revoked,hlc=excluded.hlc returning id",params![id.as_str(),owner,endpoint,key,delete,hlc],|r|r.get(0))?;
            sync::touch(db, "shared_secrets", &key_id)?;
        } else if delete {
            db.execute("delete from local_secrets where owner_id=?", [owner])?;
        } else {
            db.execute("insert into local_secrets values(?,'provider',?,?,?) on conflict(owner_id) do update set endpoint_binding=excluded.endpoint_binding,protected_value=excluded.protected_value",params![id.as_str(),owner,endpoint,key])?;
        }
        return Ok(json!({"configured":!delete}));
    }
    let provider = matches!(kind, Providers);
    let table = if provider { "providers" } else { "models" };
    let id = if method == "POST" {
        if provider {
            new::<Provider>()?.to_string()
        } else {
            new::<Model>()?.to_string()
        }
    } else {
        let id = field(&v, "id")?;
        if !db.query_row(
            &format!("select exists(select 1 from {table} where id=?)"),
            [id],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(Missing);
        }
        id.to_owned()
    };
    if delete {
        db.execute(
            &format!("update {table} set archived=1,hlc=? where id=?"),
            params![hlc, id],
        )?;
    } else if provider {
        let url = field(&v, "baseUrl")?;
        if !matches!(
            field(&v, "protocol")?,
            "anthropic-messages" | "openai-chat" | "openai-responses"
        ) {
            return Err(Invalid);
        }
        db.execute("insert into providers values(?,?,?,?,?,0,?) on conflict(id) do update set name=excluded.name,base_url=excluded.base_url,protocol=excluded.protocol,endpoint_ref=excluded.endpoint_ref,archived=0,hlc=excluded.hlc",params![id,field(&v,"name")?,url,field(&v,"protocol")?,url,hlc])?;
    } else {
        let owner = field(&v, "providerId")?;
        let context = v["contextWindow"].as_i64().unwrap_or(200000);
        let output = v["maxOutput"].as_i64().unwrap_or(4096);
        if !(1..context).contains(&output) || context > 10000000 {
            return Err(Invalid);
        }
        if db.execute("insert into models select ?,id,?,?,?,'[\"text\"]',?,?,0,? from providers where id=? and archived=0 on conflict(id) do update set provider_id=excluded.provider_id,model_key=excluded.model_key,context_window=excluded.context_window,max_output=excluded.max_output,reasoning_options=excluded.reasoning_options,cache_options=excluded.cache_options,archived=0,hlc=excluded.hlc",params![id,field(&v,"modelKey")?,context,output,v["reasoningOptions"].to_string(),v["cacheOptions"].to_string(),hlc,owner])?!=1{return Err(Missing)}
    }
    sync::touch(db, table, &id)?;
    Ok(json!({"id":id}))
}
pub(super) fn settings(db: &Db, id: &str) -> Result<V> {
    let mut v:V=db.query_row("select json_object('modelId',m.id,'model',m.model_key,'provider',p.id,'protocol',p.protocol,'url',p.base_url,'max',m.max_output,'window',m.context_window,'thinking',json(m.reasoning_options),'cache',json(m.cache_options),'key',coalesce(l.protected_value,s.protected_value)) from models m join providers p on p.id=m.provider_id
 left join local_secrets l on l.owner_id=p.id and l.endpoint_binding=p.endpoint_ref
 left join shared_secrets s on s.owner_id=p.id and s.endpoint_binding=p.endpoint_ref and s.revoked=0
 where m.id=? and m.archived=0 and p.archived=0",[id],|r|r.get(0)).optional()?.ok_or(Missing)?;
    if let Some(s) = v["key"].as_str() {
        v["key"] = json!(protect::open(db, field(&v, "provider")?, s)?)
    }
    Ok(v)
}
