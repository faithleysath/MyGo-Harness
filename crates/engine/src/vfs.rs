mod io;
pub(crate) mod mount;
use crate::{Capabilities, Result};
pub(crate) use io::{create_snapshot, ensure_and_read_file};
pub use io::{fork_snapshot, get_snapshot, hydrate, restore_snapshot};
pub async fn ensure_skills(host: &Capabilities, principal: &str) -> Result<()> {
    host.db.ensure_skills(principal).await
}
