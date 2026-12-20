//! One business connection. Replies never leave the writer before COMMIT.
mod audit;
mod cluster;
mod package;
mod protect;
mod space;
pub use space::valid_type;
mod branch;
mod catalog;
mod execution;
mod oauth;
mod structured;
pub use catalog::Collection;
mod content;
mod media;
mod stream;
pub use stream::Sweep;
mod sync;

use mygo_foundation::{id::*, utc::now_ms};
use rusqlite::{Connection as Db, OptionalExtension, params};
use serde_json::{Value as V, json};
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, Clone, Copy)]
pub enum Error {
    DeliveryUnknown,
    Invalid,
    Missing,
    Conflict,
    Forbidden,
    Limit,
    Storage,
    Rollback,
    Version,
}
use Error::*;
pub type Result<T> = std::result::Result<T, Error>;
impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Storage
    }
}
impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Storage
    }
}

fn new<K: Prefix>() -> Result<Id<K>> {
    Id::new().map_err(|_| Storage)
}
fn field<'a>(v: &'a V, k: &str) -> Result<&'a str> {
    v[k].as_str().filter(|s| !s.is_empty()).ok_or(Invalid)
}
fn many(db: &Db, sql: &str, p: impl rusqlite::Params) -> Result<Vec<String>> {
    Ok(db
        .prepare(sql)?
        .query_map(p, |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}
fn rows(db: &Db, sql: &str, p: impl rusqlite::Params) -> Result<V> {
    let mut a = vec![];
    let mut size = 0;
    let mut stmt = db.prepare(sql)?;
    let mut q = stmt.query(p)?;
    while let Some(r) = q.next()? {
        let s: String = r.get(0)?;
        size += s.len();
        if size > 4 * 1024 * 1024 || a.len() >= 4096 {
            return Err(Limit);
        }
        a.push(serde_json::from_str::<V>(&s).map_err(|_| Storage)?);
    }
    Ok(V::Array(a))
}
fn request_hash(op: Command, args: &V) -> Result<String> {
    Ok(match op {
        Command::Upload => format!("upload:{}", field(args, "hash")?),
        _ => blake3::hash(&serde_json::to_vec(&(format!("{op:?}"), args)).map_err(|_| Invalid)?)
            .to_hex()
            .to_string(),
    })
}
fn receipt(db: &Db, key: &str, hash: &str) -> Result<Option<V>> {
    let prior=db.query_row(
                "select request_hash,result from command_receipts where principal='admin' and command_id=?",
                [key],|r|Ok((r.get::<_,String>(0)?,r.get::<_,V>(1)?))
            ).optional()?;

    match prior {
        Some((old, v)) if old == hash => Ok(Some(v)),
        Some(_) => Err(Conflict),
        None => Ok(None),
    }
}
fn version(db: &Db) -> Result<i64> {
    Ok(db.query_row("pragma user_version", [], |r| r.get(0))?)
}
fn mark(db: &Db) -> Result<(String, i64)> {
    Ok(
        db.query_row("select db_epoch,wal_mark from local_node", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?,
    )
}
fn sentinel(db: &Db, path: &Path) -> Result<()> {
    let (epoch, n) = mark(db)?;
    let temp = path.with_extension("next");
    fs::write(&temp, format!("{epoch} {n}"))?;
    fs::rename(temp, path.with_extension("mark"))?;
    Ok(())
}
fn connect(path: &Path, allow: bool) -> Result<Db> {
    let fresh = !path.try_exists()?;
    let db = Db::open(path)?;
    db.busy_timeout(Duration::ZERO)?;
    if !fresh && version(&db)? != 32 {
        return Err(Version);
    }
    db.execute_batch("pragma locking_mode=exclusive; pragma journal_mode=wal; pragma synchronous=normal; begin exclusive;")?;
    if fresh {
        db.execute_batch(include_str!("../schema.sql"))?;
        let key = mygo_foundation::trust::crypto::generate_random_32().map_err(|_| Storage)?;
        let id = mygo_foundation::trust::SecretKey::from_bytes(&key)
            .public()
            .to_string();
        db.execute("insert into local_node(node_id,iroh_secret_key,db_epoch) values(?,?,lower(hex(randomblob(16))))",params![id,key.as_slice()])?;
        content::insert(&db, EntryId::root(), None, "", "dir", None)?;
    } else {
        let (epoch, n) = mark(&db)?;
        match fs::read_to_string(path.with_extension("mark")) {
            Ok(s) => {
                let (e, m) = s.split_once(' ').ok_or(Storage)?;
                if e == epoch && n < m.parse().map_err(|_| Storage)? {
                    let wal = path.with_file_name(format!(
                        "{}-wal",
                        path.file_name().ok_or(Storage)?.to_string_lossy()
                    ));
                    if wal.try_exists()? {
                        fs::copy(wal, path.with_extension(format!("rescue-{}", now_ms())))?;
                    }
                    if !allow {
                        return Err(Rollback);
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
    }
    execution::recover(&db)?;
    db.execute_batch("update local_node set wal_mark=wal_mark+1; commit")?;
    sentinel(&db, path)?;
    Ok(db)
}

pub fn offline(path: &Path) -> Result<u64> {
    let db = Db::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    if version(&db)? != 32 {
        return Err(Version);
    }
    audit::check(&db)
}

#[derive(Clone)]
pub struct ControlTicket {
    key: String,
    hash: String,
}
impl ControlTicket {
    fn record(&self, db: &Db, id: Option<&str>, result: &V) -> Result<()> {
        db.execute(
            "insert into command_receipts select 'admin',?1,?2,?3,?4,local_commit_seq+1,?5 from local_node",
            params![self.key,self.hash,id,result,now_ms()]
        )?;
        Ok(())
    }
}

type Reply = Box<dyn FnOnce(bool) + Send>;
type Work = Box<dyn FnOnce(&Db) -> (bool, Reply) + Send>;
struct Job {
    write: bool,
    work: Work,
}
#[derive(Clone)]
pub struct Ledger(mpsc::Sender<Option<Job>>, pub Semantics);

#[derive(Clone, Copy)]
pub struct Semantics {
    pub context: fn(&V) -> Result<String>,
    pub edit: fn(&mut V, &V, &V) -> Result<V>,
    pub anchor: fn(&V, &V) -> Result<V>,
    pub environment: fn(V) -> Result<String>,
    pub manifest: fn(&str, &str) -> Result<V>,
}
fn worker(db: Db, path: PathBuf, mut rx: mpsc::Receiver<Option<Job>>) -> Result<()> {
    let mut last = std::time::Instant::now();
    let mut dirty = false;
    let mut pending = None;
    while let Some(job) = pending.take().or_else(|| rx.blocking_recv()).flatten() {
        if !job.write {
            (job.work)(&db).1(true);
            continue;
        }
        let before = db.total_changes();
        let tx = db.unchecked_transaction()?;
        let mut replies = Vec::new();
        let mut next = Some(job);
        while let Some(j) = next {
            if !j.write || replies.len() == 32 {
                pending = Some(Some(j));
                break;
            }
            tx.execute_batch("savepoint ticket")?;
            let (ok, reply) = (j.work)(&tx);
            if !ok {
                tx.execute_batch("rollback to ticket")?
            }
            tx.execute_batch("release ticket")?;
            replies.push(reply);
            next = match rx.try_recv() {
                Ok(Some(job)) => Some(job),
                Ok(None) => {
                    pending = Some(None);
                    None
                }
                Err(_) => None,
            };
        }
        let changed = tx.total_changes() != before;
        if changed {
            tx.execute_batch(
                "update local_node set wal_mark=wal_mark+1,local_commit_seq=local_commit_seq+1",
            )?;
        }
        let committed = tx.commit().is_ok();
        for reply in replies {
            reply(committed)
        }
        if !committed {
            return Err(Storage);
        }
        dirty |= changed;
        if dirty && last.elapsed() >= Duration::from_secs(5) {
            sentinel(&db, &path)?;
            last = std::time::Instant::now();
            dirty = false;
        }
    }
    if dirty {
        sentinel(&db, &path)?;
    }
    Ok(())
}
pub type Writer = std::thread::JoinHandle<Result<()>>;
impl Ledger {
    pub fn open(path: PathBuf, allow: bool, semantics: Semantics) -> Result<(Self, Writer)> {
        let db = connect(&path, allow)?;
        let (tx, rx) = mpsc::channel(128);
        Ok((
            Self(tx, semantics),
            std::thread::spawn(move || worker(db, path, rx)),
        ))
    }
    async fn run<T: Send + 'static>(
        &self,
        write: bool,
        f: impl FnOnce(&Db) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        let work: Work = Box::new(move |db| {
            let result = f(db);
            (
                result.is_ok(),
                Box::new(move |ok| {
                    let _ = tx.send(if ok { result } else { Err(Storage) });
                }),
            )
        });
        self.0
            .send(Some(Job { write, work }))
            .await
            .map_err(|_| Storage)?;
        rx.await.map_err(|_| Storage)?
    }
    pub async fn shutdown(self) -> Result<()> {
        self.0.send(None).await.map_err(|_| Storage)
    }
    pub async fn doctor(&self) -> Result<u64> {
        self.run(false, audit::check).await
    }
    pub async fn query(&self, op: Query, args: V) -> Result<V> {
        self.run(false, move |db| content::query(db, op, &args))
            .await
    }
    pub async fn execute(&self, op: Command, args: V, key: String) -> Result<V> {
        if matches!(op, Command::Upload) {
            return Err(Invalid);
        }
        self.commit(op, args, key, None, V::Null)
            .await
            .map(|(v, _)| v)
    }
    pub async fn control(
        &self,
        args: V,
        key: String,
        admission: Result<bool>,
    ) -> Result<(V, Option<ControlTicket>)> {
        self.commit(Command::Call, args, key, Some(admission), V::Null)
            .await
    }
    pub async fn confirm(&self, id: EntryId, ticket: ControlTicket, receipt: V) -> Result<V> {
        self.run(true, move |db| {
            ticket.record(db, Some(id.as_str()), &receipt)?;
            Ok(receipt)
        })
        .await
    }
    pub async fn enqueue_receipt(&self, args: &V, key: String) -> Result<Option<V>> {
        let hash = request_hash(Command::Call, args)?;
        self.run(false, move |db| receipt(db, &key, &hash)).await
    }
    pub async fn enqueue(&self, args: V, key: String, refs: V) -> Result<V> {
        self.commit(Command::Call, args, key, None, refs)
            .await
            .map(|r| r.0)
    }
    async fn commit(
        &self,
        op: Command,
        args: V,
        key: String,
        control: Option<Result<bool>>,
        refs: V,
    ) -> Result<(V, Option<ControlTicket>)> {
        if key.is_empty() || key.len() > 128 || !key.bytes().all(|c| c.is_ascii_graphic()) {
            return Err(Invalid);
        }
        let hash = request_hash(op, &args)?;
        // Compute the diff outside the writer; the savepoint rechecks both receipt and head.
        let merge = if matches!(op, Command::Write) && args["merge"] == true {
            let path = field(&args, "uri")?.to_owned();
            let base = args["baseRevision"].as_str().unwrap_or_default().to_owned();
            let text = args["text"].as_str().ok_or(Invalid)?.to_owned();
            let input = self
                .run(false, move |db| content::merge_input(db, &path, &base))
                .await;
            Some(match input {
                Ok((head, ancestor, current)) => tokio::task::spawn_blocking(move || {
                    diffy::merge(&ancestor, &current, &text)
                        .map(|merged| (head, merged))
                        .map_err(|_| Conflict)
                })
                .await
                .map_err(|_| Storage)?,
                Err(e) => Err(e),
            })
        } else {
            None
        };
        let semantics = self.1;
        self.run(true, move |db| {
            if let Some(v) = receipt(db, &key, &hash)? {
                if matches!(op, Command::Upload) {
                    media::discard(db, field(&args, "uploadId")?)?;
                }
                return Ok((v, None));
            }
            if let Some(admission) = control {
                let intent = execution::intent(db, &args, admission?)?;
                return Ok((intent, Some(ControlTicket { key, hash })));
            }
            let out = match op {
                Command::Call => stream::call(db, &args, &key, &hash, semantics, &refs)?,
                Command::Install => space::install(db, &args, semantics)?,
                Command::Snapshot => media::snapshot(db, &args)?,
                Command::Upload => media::finish(db, &args)?,
                Command::Write => content::write(db, &args, merge, semantics)?,
                _ => content::change(db, op, &args)?,
            };
            ControlTicket { key, hash }.record(db, out["entryId"].as_str(), &out)?;
            Ok((out, None))
        })
        .await
    }
    pub async fn maintain(&self, cursor: Sweep) -> Result<Sweep> {
        self.run(true, move |db| stream::collect(db, cursor)).await
    }
}
#[derive(Clone, Copy, Debug)]
pub enum Command {
    Write,
    Mkdir,
    Move,
    Copy,
    Delete,
    Call,
    Install,
    Snapshot,
    Upload,
}
#[derive(Clone, Copy)]
pub enum Query {
    Read,
    List,
    Stat,
    Glob,
    Entry,
    Revisions,
    Records,
    Inbox,
    Snapshots,
    Status,
}
