use crate::{
    Error, Result,
    store::{Db, delegation},
};
use mygo_trust::delegation::AccessScope;
impl Db {
    pub async fn authorize_capability(
        &self,
        caller: String,
        target: String,
        scope: AccessScope,
    ) -> Result<AccessScope> {
        let ctx = scope.forwarded(&caller)?;
        self.call(move |s| {
            if target != s.local_node_id {
                return Err(Error::forbidden("wrong capability target"));
            }
            delegation::refresh(&ctx, &s.conn)?;
            Ok(ctx)
        })
        .await
    }
}
