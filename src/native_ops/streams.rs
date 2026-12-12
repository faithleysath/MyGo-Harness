use super::{HostError, Reply};
use futures_util::StreamExt;
use mygo_tools::limits::STREAMS_PER_TASK;
use serde_json::{Value, json};
use std::{
    borrow::Cow,
    collections::HashMap,
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
};
use tokio::{
    fs::{File, ReadDir},
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, SemaphorePermit, mpsc},
    time::Instant,
};
use tokio_util::{
    bytes::{BufMut, Bytes, BytesMut},
    sync::CancellationToken,
};

pub(crate) const CHUNK: usize = 64 * 1024;
static HANDLES: Semaphore = Semaphore::const_new(128);

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(crate) trait ByteReader: Send {
    fn next_chunk(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, HostError>>;
}

pub(crate) trait ByteWriter: Send {
    fn write_chunk<'a>(&'a mut self, bytes: &'a [u8]) -> BoxFuture<'a, Result<(), HostError>>;
    fn finish(&mut self) -> BoxFuture<'_, Result<(), HostError>>;
}

pub(crate) type DirEntryItem = (String, Cow<'static, str>);

pub(crate) trait DirReader: Send {
    fn next_entry(&mut self) -> BoxFuture<'_, Result<Option<DirEntryItem>, HostError>>;
}

struct AsyncByteReader {
    reader: Pin<Box<dyn AsyncRead + Send>>,
    buffer: BytesMut,
}

impl ByteReader for AsyncByteReader {
    fn next_chunk(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, HostError>> {
        Box::pin(async move {
            // After the VM's charged copy, split_to's allocation is unique again.
            // Idle readers retain at most one CHUNK each, bounded by HANDLES.
            if !self.buffer.try_reclaim(CHUNK) {
                self.buffer = BytesMut::with_capacity(CHUNK);
            }
            let n = self
                .reader
                .read_buf(&mut (&mut self.buffer).limit(CHUNK))
                .await?;
            Ok((n != 0).then(|| self.buffer.split_to(n).freeze()))
        })
    }
}

pub(crate) fn async_reader(reader: impl AsyncRead + Send + 'static) -> Box<dyn ByteReader> {
    Box::new(AsyncByteReader {
        reader: Box::pin(reader),
        buffer: BytesMut::new(),
    })
}

pub(super) struct HttpReader {
    pub stream: super::BoxBodyStream,
    pub pending: Bytes,
}

impl ByteReader for HttpReader {
    fn next_chunk(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, HostError>> {
        Box::pin(async move {
            while self.pending.is_empty() {
                let Some(bytes) = self.stream.next().await else {
                    return Ok(None);
                };
                self.pending = bytes?;
            }
            Ok(Some(self.pending.split_to(CHUNK.min(self.pending.len()))))
        })
    }
}

impl ByteWriter for File {
    fn write_chunk<'a>(&'a mut self, bytes: &'a [u8]) -> BoxFuture<'a, Result<(), HostError>> {
        Box::pin(async move {
            self.write_all(bytes).await?;
            Ok(())
        })
    }

    fn finish(&mut self) -> BoxFuture<'_, Result<(), HostError>> {
        Box::pin(async move {
            self.flush().await?;
            Ok(())
        })
    }
}

impl DirReader for ReadDir {
    fn next_entry(
        &mut self,
    ) -> BoxFuture<'_, Result<Option<(String, Cow<'static, str>)>, HostError>> {
        Box::pin(async move {
            Ok(super::files::next_dir_entry(self)
                .await?
                .map(|(name, kind)| (name, Cow::Borrowed(kind))))
        })
    }
}

pub(crate) enum Resource {
    Reader(Box<dyn ByteReader>),
    Writer(Box<dyn ByteWriter>),
    Directory(Box<dyn DirReader>),
    Upload {
        sender: mpsc::Sender<Option<Vec<u8>>>,
        receiver: Option<mpsc::Receiver<Option<Vec<u8>>>>,
    },
}

struct Entry {
    resource: AsyncMutex<Resource>,
    closed: CancellationToken,
    deadline: Option<(Instant, String)>,
    _permits: (OwnedSemaphorePermit, SemaphorePermit<'static>),
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.closed.cancel();
    }
}

#[derive(Default)]
struct Table {
    last_id: u32,
    entries: HashMap<u32, Arc<Entry>>,
}

#[derive(Clone)]
pub(crate) struct Streams {
    table: Arc<Mutex<Table>>,
    slots: Arc<Semaphore>,
}

impl Default for Streams {
    fn default() -> Self {
        Self {
            table: Arc::default(),
            slots: Arc::new(Semaphore::new(STREAMS_PER_TASK)),
        }
    }
}

pub(crate) struct Reservation<'a> {
    streams: &'a Streams,
    id: u32,
    permits: (OwnedSemaphorePermit, SemaphorePermit<'static>),
}

impl Reservation<'_> {
    pub fn insert(self, resource: Resource) -> u64 {
        self.insert_with_deadline(resource, None)
    }

    pub fn insert_with_deadline(
        self,
        resource: Resource,
        deadline: Option<(Instant, String)>,
    ) -> u64 {
        let entry = Arc::new(Entry {
            resource: AsyncMutex::new(resource),
            closed: CancellationToken::new(),
            deadline,
            _permits: self.permits,
        });
        self.streams
            .table
            .lock()
            .unwrap()
            .entries
            .insert(self.id, entry);
        self.id.into()
    }
}

impl Streams {
    fn sweep_expired(&self) {
        let now = Instant::now();
        let expired: Vec<Arc<Entry>> = {
            let mut table = self.table.lock().unwrap();
            let ids: Vec<u32> = table
                .entries
                .iter()
                .filter_map(|(&id, entry)| {
                    entry
                        .deadline
                        .as_ref()
                        .filter(|(at, _)| now >= *at)
                        .map(|_| id)
                })
                .collect();
            ids.into_iter()
                .filter_map(|id| table.entries.remove(&id))
                .collect()
        };
        for entry in expired {
            entry.closed.cancel();
        }
    }

    // Reserve before opening files or issuing HTTP requests with side effects.
    pub fn reserve(&self) -> Result<Reservation<'_>, HostError> {
        let local = match self.slots.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                self.sweep_expired();
                self.slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| "task stream handle limit reached")?
            }
        };
        let global = match HANDLES.try_acquire() {
            Ok(permit) => permit,
            Err(_) => {
                self.sweep_expired();
                HANDLES
                    .try_acquire()
                    .map_err(|_| "global stream handle limit reached")?
            }
        };
        let mut table = self.table.lock().unwrap();
        let id = table
            .last_id
            .checked_add(1)
            .ok_or("stream ID space exhausted")?;
        table.last_id = id;
        Ok(Reservation {
            streams: self,
            id,
            permits: (local, global),
        })
    }

    fn get(&self, id: &Value) -> Result<(u32, Arc<Entry>), HostError> {
        let id = id
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or("invalid stream ID")?;
        let table = self.table.lock().unwrap();
        let entry = table.entries.get(&id).cloned().ok_or("stream closed")?;
        Ok((id, entry))
    }

    pub fn close(&self, id: u32) {
        let removed = self.table.lock().unwrap().entries.remove(&id);
        if let Some(entry) = removed {
            entry.closed.cancel();
            drop(entry);
        }
    }

    pub async fn execute(
        &self,
        op: &str,
        id: &Value,
        data: Option<Vec<u8>>,
    ) -> Result<Reply, HostError> {
        if op == "upload.open" {
            let (sender, receiver) = mpsc::channel(1);
            let id = self.reserve()?.insert(Resource::Upload {
                sender,
                receiver: Some(receiver),
            });
            return Ok(Reply::value(json!(id)));
        }
        let (stream_id, entry) = self.get(id)?;
        if let Some((at, message)) = &entry.deadline
            && Instant::now() >= *at
        {
            self.close(stream_id);
            return Err(HostError::coded("ETIMEDOUT", message.clone()));
        }
        let operation = async {
            let mut resource = entry.resource.lock().await;
            let value = match (op, &mut *resource) {
                ("stream.next", Resource::Reader(reader)) => match reader.next_chunk().await? {
                    Some(chunk) => {
                        return Ok(Reply {
                            value: Value::Null,
                            data: Some(chunk),
                        });
                    }
                    None => Value::Null,
                },
                ("stream.next", Resource::Directory(dir)) => match dir.next_entry().await? {
                    Some((name, kind)) => json!({"name": name, "type": kind}),
                    None => Value::Null,
                },
                ("stream.write", Resource::Writer(writer)) => {
                    let bytes = chunk(data)?;
                    writer.write_chunk(&bytes).await?;
                    Value::Null
                }
                ("stream.finish", Resource::Writer(writer)) => {
                    writer.finish().await?;
                    Value::Null
                }
                ("stream.write" | "stream.finish", Resource::Upload { sender, .. }) => {
                    let part = if op == "stream.write" {
                        Some(chunk(data)?)
                    } else {
                        None
                    };
                    let sender = sender.clone();
                    drop(resource);
                    // An early HTTP response can close the body before its producer is done.
                    json!(sender.send(part).await.is_ok())
                }
                _ => return Err("invalid operation for stream".into()),
            };
            Ok(Reply::value(value))
        };
        let deadline = async {
            match &entry.deadline {
                Some((at, _)) => tokio::time::sleep_until(*at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            _ = deadline => {
                self.close(stream_id);
                Err(HostError::coded(
                    "ETIMEDOUT",
                    entry.deadline.as_ref().unwrap().1.clone(),
                ))
            }
            _ = entry.closed.cancelled() => Err("stream closed".into()),
            result = operation => result,
        }
    }

    pub async fn upload_stream(
        &self,
        id: &Value,
        cancel: CancellationToken,
    ) -> Result<
        (
            impl futures_util::Stream<Item = std::result::Result<Vec<u8>, io::Error>> + Send + 'static,
            CancellationToken,
        ),
        HostError,
    > {
        let (_, entry) = self.get(id)?;
        let receiver = match &mut *entry.resource.lock().await {
            Resource::Upload { receiver, .. } => {
                receiver.take().ok_or("upload already consumed")?
            }
            _ => return Err("expected an upload stream".into()),
        };
        let closed = entry.closed.clone();
        let stream = futures_util::stream::unfold(
            Some((receiver, cancel, entry.closed.clone())),
            |state| async move {
                let (mut receiver, cancel, closed) = state?;
                let part = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => None,
                    _ = closed.cancelled() => None,
                    part = receiver.recv() => part,
                };
                match part {
                    Some(Some(bytes)) => Some((Ok(bytes), Some((receiver, cancel, closed)))),
                    Some(None) => None,
                    None => Some((
                        Err(io::Error::new(io::ErrorKind::Interrupted, "upload stopped")),
                        None,
                    )),
                }
            },
        );
        Ok((stream, closed))
    }
}

fn chunk(data: Option<Vec<u8>>) -> Result<Vec<u8>, HostError> {
    data.filter(|bytes| bytes.len() <= CHUNK)
        .ok_or_else(|| "expected a stream chunk up to 64 KiB".into())
}
