use crate::{Error, Result, store::Db};
use mygo_trust::delegation::AccessScope;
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
            crate::delegation::refresh(&scope, &s.conn)?;
            Ok(scope)
        })
        .await
    }
}
