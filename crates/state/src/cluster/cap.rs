use crate::{Error, Result, store::Db};
use mygo_trust::access::AccessScope;
impl Db {
    pub async fn authorize_capability(
        &self,
        target: String,
        scope: AccessScope,
    ) -> Result<AccessScope> {
        self.call(move |s| {
            if target != s.local_node_id {
                return Err(Error::forbidden("wrong capability target"));
            }
            crate::access::refresh(&scope, &s.conn)?;
            Ok(scope)
        })
        .await
    }
}
