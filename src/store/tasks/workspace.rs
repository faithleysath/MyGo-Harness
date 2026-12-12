use crate::{
    blobs::PreparedBlob,
    graph::Observation,
    id::{EntryId, MessageId, RevisionId},
    resources,
    store::{Db, DbTx, Store},
    vfs,
};
use mygo_tools::HostError;
use serde_json::json;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

// Only a successfully committed delivery acknowledges these reads. Reads from other
// concurrent host calls can arrive during the transaction and belong to a later delivery.
#[derive(Clone)]
pub(crate) struct Observations {
    state: Arc<Mutex<PendingReads>>,
    budget: Arc<tokio::sync::Semaphore>,
}

impl Default for Observations {
    fn default() -> Self {
        Self {
            state: Arc::default(),
            budget: Arc::new(tokio::sync::Semaphore::new(256 * 1024)),
        }
    }
}

#[derive(Default)]
struct PendingReads {
    generation: u64,
    entries: Vec<(u64, ReservedRead)>,
}

struct ReservedRead {
    fact: Observation,
    _budget: tokio::sync::OwnedSemaphorePermit,
}

impl Observations {
    fn reserve(&self, fact: Observation) -> Result<ReservedRead, HostError> {
        // A minimum charge bounds the number of small observations as well.
        let bytes = serde_json::to_vec(&fact)
            .map_err(|e| HostError::coded("EIO", e.to_string()))?
            .len()
            .max(1024);
        let budget = u32::try_from(bytes)
            .ok()
            .and_then(|n| self.budget.clone().try_acquire_many_owned(n).ok())
            .ok_or_else(|| {
                HostError::coded(
                    "E2BIG",
                    "resource observations exceed the task delivery budget",
                )
            })?;
        Ok(ReservedRead {
            fact,
            _budget: budget,
        })
    }

    fn record(&self, read: ReservedRead) {
        let mut state = self.state.lock().unwrap();
        if let Some(i) = state.entries.iter().position(|(_, old)| {
            old.fact.target_kind == read.fact.target_kind
                && old.fact.target_id == read.fact.target_id
        }) {
            state.entries.swap_remove(i);
        }
        state.generation += 1;
        let generation = state.generation;
        state.entries.push((generation, read));
    }

    fn reserve_file(
        &self,
        info: &vfs::VfsEntryInfo,
        revision: Option<RevisionId>,
    ) -> Result<Option<ReservedRead>, HostError> {
        info.entry_id
            .zip(revision)
            .map(|(id, rev)| {
                self.reserve(resources::file_read_observation(
                    id,
                    rev,
                    &info.heads,
                    info.heads_truncated,
                ))
            })
            .transpose()
    }

    pub(crate) fn file(&self, info: &vfs::VfsEntryInfo) -> Result<(), HostError> {
        if let Some(read) = self.reserve_file(info, info.revision_id)? {
            self.record(read);
        }
        Ok(())
    }

    pub(crate) fn rendered(&self, resource: &resources::RenderedResource) -> Result<(), HostError> {
        self.record(self.reserve(resource.observation())?);
        Ok(())
    }
    pub(super) fn deliver<T>(
        &self,
        store: &mut Store,
        write: impl FnOnce(&mut DbTx<'_>, &[Observation]) -> crate::Result<T>,
    ) -> crate::Result<T> {
        let (through, facts) = {
            let state = self.state.lock().unwrap();
            (
                state.generation,
                state
                    .entries
                    .iter()
                    .map(|(_, read)| read.fact.clone())
                    .collect::<Vec<_>>(),
            )
        };
        let result = store.transaction(|tx| write(tx, &facts))?;
        self.state
            .lock()
            .unwrap()
            .entries
            .retain(|(generation, _)| *generation > through);
        Ok(result)
    }
}

fn changed(store: &Store, path: &str, operation: &str) {
    store.publish_global("vfs.updated", json!({"path":path,"op":operation}));
    if path == "/skills" || path.starts_with("/skills/") {
        store.publish_global("skills.updated", json!({"path":path}));
    }
}

pub(crate) struct TaskWrite {
    pub origin: MessageId,
    pub path: String,
    pub blob: PreparedBlob,
    pub mime: Option<String>,
    pub parents: Vec<RevisionId>,
    pub observations: Observations,
    pub cancel: CancellationToken,
}
impl Db {
    pub(crate) async fn write_task_file(
        &self,
        request: TaskWrite,
    ) -> crate::Result<vfs::WrittenFile> {
        let TaskWrite {
            origin,
            path,
            blob,
            mime,
            parents,
            observations,
            cancel,
        } = request;
        let principal = super::media_principal(origin);
        self.write(
            move |tx| {
                if cancel.is_cancelled() {
                    return Err(crate::Error::conflict("task cancelled"));
                }
                let written = vfs::write_prepared_as(
                    tx,
                    &path,
                    &blob,
                    mime.as_deref(),
                    &parents,
                    &principal,
                )?;
                // Reject quota exhaustion before COMMIT. The postcommit callback can
                // acknowledge the written revision even if the caller disconnects.
                let read = observations
                    .reserve_file(&written.entry, Some(written.new_revision))
                    .map_err(|e| crate::Error::bad(e.message()))?;
                Ok((written, read, observations))
            },
            |s, (written, read, observations)| {
                if let Some(read) = read {
                    observations.record(read);
                }
                changed(s, &written.entry.path, "write");
                Ok(written)
            },
        )
        .await
    }
    pub(crate) async fn render_task_resource(
        &self,
        id: EntryId,
        revision: Option<RevisionId>,
    ) -> crate::Result<resources::RenderedResource> {
        self.call(move |s| resources::render_resource(&s.conn, id, revision))
            .await
    }
    pub(crate) async fn stat_task_file(
        &self,
        path: String,
    ) -> crate::Result<Option<vfs::VfsEntryInfo>> {
        self.call(move |s| vfs::stat(&s.conn, &path)).await
    }
    pub(crate) async fn list_task_files(
        &self,
        path: String,
        glob: bool,
        recursive: bool,
    ) -> crate::Result<Vec<vfs::VfsEntryInfo>> {
        self.call(move |s| {
            if glob {
                vfs::glob(&s.conn, &path)
            } else {
                vfs::list(&s.conn, &path, recursive)
            }
        })
        .await
    }
    pub(crate) async fn make_task_dir(&self, path: String) -> crate::Result<vfs::VfsEntryInfo> {
        self.write(
            move |tx| vfs::mkdir(tx, &path),
            |s, info| {
                changed(s, &info.path, "mkdir");
                Ok(info)
            },
        )
        .await
    }
    pub(crate) async fn remove_task_path(
        &self,
        path: String,
        recursive: bool,
    ) -> crate::Result<usize> {
        self.write(
            move |tx| {
                let n = vfs::remove(tx, &path, recursive)?;
                Ok((n, path))
            },
            |s, (n, path)| {
                if n > 0 {
                    changed(s, &path, "delete");
                }
                Ok(n)
            },
        )
        .await
    }
    pub(crate) async fn transfer_task_path(
        &self,
        from: String,
        to: String,
        moving: bool,
    ) -> crate::Result<usize> {
        self.write(
            move |tx| {
                let n = if moving {
                    vfs::move_tree(tx, &from, &to)?
                } else {
                    vfs::copy_tree_as(tx, &from, &to, crate::principal::LOCAL_PRINCIPAL)?
                };
                Ok((n, from, to))
            },
            move |s, (n, from, to)| {
                if n > 0 {
                    if moving {
                        changed(s, &from, "move");
                    }
                    changed(s, &to, if moving { "move" } else { "copy" });
                }
                Ok(n)
            },
        )
        .await
    }
    pub(crate) async fn task_snapshots(
        &self,
        path: String,
    ) -> crate::Result<Vec<vfs::VfsSnapshotView>> {
        self.call(move |s| vfs::list_snapshots(&s.conn, &path))
            .await
    }
    pub(crate) async fn task_nodes(
        &self,
        online: Vec<String>,
    ) -> crate::Result<Vec<serde_json::Value>> {
        self.call(move |s| {
            crate::cluster::identity::list_cluster_nodes(&s.conn, &s.ceiling, &online)
        })
        .await
    }
    pub(crate) async fn task_target(
        &self,
        target: String,
    ) -> crate::Result<Result<crate::cluster::identity::ResolvedNode, (&'static str, String)>> {
        self.call(move |s| {
            Ok(crate::cluster::identity::resolve_node_target(
                &s.conn, &target,
            ))
        })
        .await
    }
}
