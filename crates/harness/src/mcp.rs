use crate::routes::App;
use mygo_ports::{Grants, Reply};
use mygo_state::{Error, Ledger, Result};
use serde_json::Value as V;

pub struct Store(pub Ledger);
impl Grants for Store {
    fn state(&self, op: &'static str, id: String, args: V) -> Reply {
        let db = self.0.clone();
        Box::pin(async move {
            if op == "accept" {
                if args["key"] != format!("mcp_grants:{id}") {
                    return None;
                }
                db.import(args).await.ok()?;
                return Some(V::Null);
            }
            db.oauth(op, id, args).await.ok()
        })
    }
}
pub async fn handle(app: &App, id: String, action: Option<String>, args: V) -> Result<V> {
    let store = Store(app.db.clone());
    match (id.as_str(), action.as_deref()) {
        ("servers", None) => app.db.oauth("list", id, args).await,
        (_, Some("revoke")) => app.db.oauth("revoke", id, args).await,
        (_, Some(op)) => mygo_mcp::oauth(&store, &id, op, args)
            .await
            .ok_or(Error::Forbidden),
        _ => Err(Error::Invalid),
    }
}
