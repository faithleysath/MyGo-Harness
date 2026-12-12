use super::{Host, HostError, Reply, VmSlot};
use crate::{
    blobs::{self, PreparedBlob},
    delegation,
    native_ops::live::LiveState,
};
use axum::body::Bytes;
use mygo_sandbox::{Identity, OutputBlob, Request};
use mygo_tools::JsMemorySnapshot;
use std::sync::{Arc, Mutex};

impl OutputBlob for PreparedBlob {
    fn prepare(bytes: Bytes) -> Result<Self, String> {
        blobs::prepare_on_worker(bytes).map_err(|e| e.to_string())
    }

    fn valid_mime(kind: &str, mime: &str) -> bool {
        crate::mime_types::any_concrete_mime(mime)
            .is_ok_and(|m| kind == "file" || m.type_().as_str() == kind)
    }
}

impl mygo_sandbox::Host for Host {
    type Blob = PreparedBlob;
    type Permit = VmSlot;

    fn identity(&self) -> Identity<'_> {
        Identity {
            branch: self.cap.bid,
            directory: &self.directory_id,
            task: (!self.trigger).then(|| self.cap.origin.task_id()),
        }
    }

    async fn call(&self, request: Request<PreparedBlob>) -> Result<Reply, HostError> {
        let ctx = delegation::checked(&self.delegation, &self.cap.app)
            .await
            .map_err(|e| HostError::coded("EACCES", e.1))?;
        delegation::scope(Arc::new(ctx), self.dispatch(request)).await
    }

    fn close(&self, id: u32) {
        self.cap.streams.close(id);
    }

    fn log(&self, line: Option<&[u8]>) {
        self.cap.live.lock().unwrap().log(line);
    }

    fn console_output(&self, failed: bool) -> Option<String> {
        self.cap.live.lock().unwrap().console_output(failed)
    }

    fn memory_usage(&self, usage: JsMemorySnapshot) {
        self.cap.live.lock().unwrap().js_memory = Some(usage);
    }
}

struct IoSlot<'a>(&'a Mutex<LiveState>);
impl Drop for IoSlot<'_> {
    fn drop(&mut self) {
        let mut live = self.0.lock().unwrap();
        live.io_slots_used = live.io_slots_used.saturating_sub(1);
    }
}

impl Host {
    async fn dispatch(&self, request: Request<PreparedBlob>) -> Result<Reply, HostError> {
        match request {
            Request::Emit(blocks) => {
                let id = self.emit(blocks).await?;
                Ok(Reply::value(serde_json::json!({"event_id":id})))
            }
            Request::Detach(blocks) => Ok(Reply::value(self.detach(blocks).await?)),
            Request::Io {
                op,
                args,
                data,
                counted,
            } => {
                {
                    let mut live = self.cap.live.lock().unwrap();
                    if counted {
                        live.io_slots_used = live.io_slots_used.saturating_add(1);
                    }
                    live.record_host_call(&op, data.as_ref().map_or(0, |b| b.len() as u64));
                }
                let _slot = counted.then(|| IoSlot(&self.cap.live));
                let reply = self.io(op, args, data).await?;
                if let Some(bytes) = &reply.data {
                    let mut live = self.cap.live.lock().unwrap();
                    live.host_calls.io_bytes =
                        live.host_calls.io_bytes.saturating_add(bytes.len() as u64);
                }
                Ok(reply)
            }
        }
    }
}
