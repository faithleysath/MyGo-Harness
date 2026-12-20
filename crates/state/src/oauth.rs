use super::*;
impl Ledger {
    pub async fn oauth(&self, op: &'static str, id: String, v: V) -> Result<V> {
        self.run(!matches!(op,"list"|"inspect"|"resolve"),move|db|{
 if op=="list"{return rows(db,"select json_object('id',e.id,'name',e.name,'enabled',coalesce(i.enabled,0),'generation',g.generation,'revoked',g.revoked,'refresherNode',g.refresher_node) from entries e left join local_installations i on i.kind='mcp' and i.subject_id=e.id left join mcp_grants g on e.id=g.server_entry_id where e.ext_type='mygo/mcp' and not e.deleted",[])}
 if op=="resolve"{
 let scope=space::inherited(db,field(&v,"space")?)?;
 let server=&scope["mcp"][&id];
 return Ok(json!(field(server,"entryId")?))
 }
 let doc=content::query(db,Query::Read,&json!({"id":id}))?;
 if doc["extType"]!="mygo/mcp"{return Err(Invalid)}
 let text=field(&doc,"text")?;
 let fp=blake3::hash(text.as_bytes()).to_hex().to_string();
 let declaration:V=serde_json::from_str(text).map_err(|_|Invalid)?;
 let node:String=db.query_row("select node_id from local_node",[],|r|r.get(0))?;
 let grant:V=db.query_row("select json_object('generation',generation,'auth',auth_ref,'fp',auth_fingerprint,'node',refresher_node,'access',access_credentials,'revoked',revoked,'refreshable',refreshable) from mcp_grants where server_entry_id=?",[&id],|r|r.get(0)).optional()?.unwrap_or_default();
 let generation=grant["generation"].as_i64().unwrap_or_default();
 let clear=|s:&str|->Result<V>{serde_json::from_str(&protect::open(db,&id,s)?).map_err(|_|Storage)};
 let seal=|v:&V|protect::seal(db,&id,&v.to_string());
 if op=="revoke"{
 db.execute("delete from mcp_pending_login where server_entry_id=?",[&id])?;
 db.execute("delete from local_mcp_oauth where server_entry_id=?",[&id])?;
 db.execute("insert or replace into mcp_grants values(?,?,?,?,?,null,0,1,?)",params![id,generation.checked_add(1).ok_or(Conflict)?,new::<Login>()?.as_str(),fp,node,content::clock(db)?[0]])?;
 sync::touch(db,"mcp_grants",&id)?;
 return Ok(json!({"revoked":true}))
 }
 if !db.query_row("select exists(select 1 from local_installations where kind='mcp' and enabled and subject_id=?)",[&id],|r|r.get::<_,bool>(0))?{return Err(Forbidden)}
 if op=="inspect"{
 let mut result=json!({"server":declaration,"fp":fp,"generation":generation});
 if grant["fp"]==fp&&grant["revoked"]==0{
 result["node"]=grant["node"].clone();result["auth"]=grant["auth"].clone();
 if let Some(s)=grant["access"].as_str(){result["access"]=clear(s)?}
 }
 return Ok(result)
 }
 if op=="callback"{
 let s:String=db.query_row("update mcp_pending_login set binding='exchanging' where server_entry_id=? and login_id=? and auth_fingerprint=? and previous_generation=? and binding!='exchanging' and expires_at>? returning pending",params![id,field(&v,"state")?,fp,generation,now_ms()],|r|r.get(0)).optional()?.ok_or(Forbidden)?;
 return clear(&s)
 }
 if v["fp"]!=fp||v["generation"]!=generation{return Err(Conflict)}
 let auth=field(&v,"auth")?;
 match op{
 "start"=>{
 db.execute("insert or replace into mcp_pending_login values(?,?,?,?,?,?,?,?)",params![id,auth,generation,auth,fp,node,seal(&v)?,now_ms()+600000])?;
 }
 "reserve"=>{
 if grant["node"]!=node||grant["auth"]!=auth||grant["revoked"]!=0{return Err(Forbidden)}
 let s:String=db.query_row("update local_mcp_oauth set pending_refresh=1 where server_entry_id=? and generation=? and auth_ref=? and auth_fingerprint=? and not rejected and not pending_refresh and refresh_token is not null returning refresh_token",params![id,generation,auth,fp],|r|r.get(0)).optional()?.ok_or(Conflict)?;
 return clear(&s)
 }
 "login"|"renew"=>{
 if op=="login" && db.execute("delete from mcp_pending_login where server_entry_id=? and auth_ref=? and previous_generation=? and auth_fingerprint=? and binding='exchanging' and expires_at>?",params![id,auth,generation,fp,now_ms()])?!=1{return Err(Conflict)}
 let next=generation.checked_add(i64::from(op=="login")).ok_or(Conflict)?;
 if op=="renew"&&(grant["node"]!=node||grant["auth"]!=auth||grant["revoked"]!=0){return Err(Conflict)}
 let refresh=v["refresh"].as_str().map(|_|seal(&v["refresh"])).transpose()?;
 db.execute("insert or replace into local_mcp_oauth values(?,?,?,?,?,?,0,0,null)",params![id,next,auth,fp,node,refresh])?;
 db.execute("insert or replace into mcp_grants values(?,?,?,?,?,?,?,0,?)",params![id,next,auth,fp,node,seal(&v["access"])?,refresh.is_some(),content::clock(db)?[0]])?;
 sync::touch(db,"mcp_grants",&id)?;
 }
 _=>return Err(Invalid)
 }
 Ok(json!({"ok":true}))
 }).await
    }
}
