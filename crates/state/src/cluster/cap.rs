use crate::{
    Error, Result,
    store::{
        Db,
        delegation::{self, DelegationContext},
    },
};
use mygo_tools::CapPrimitive;

impl Db {
    pub async fn authorize_capability(
        &self,
        caller_id: String,
        target: String,
        mut restrictions: DelegationContext,
        primitive: CapPrimitive,
    ) -> Result<Option<DelegationContext>> {
        self.call(move |s| {
            let local_id = &s.local_node_id;
            if target != *local_id
                || restrictions.target_node_id != caller_id
                || restrictions.is_remote()
            {
                return Err(Error::forbidden("invalid capability delegation target"));
            }
            restrictions.target_node_id = target;
            let authenticated = delegation::remote(&s.conn, &caller_id, local_id, &s.ceiling)?;
            restrictions.intersect(&authenticated)?;
            restrictions.require_target(local_id)?;
            delegation::refresh(&mut restrictions, &s.conn, &s.ceiling)?;
            Ok(restrictions
                .effective_caps
                .allows(primitive)
                .then_some(restrictions))
        })
        .await
    }
}
