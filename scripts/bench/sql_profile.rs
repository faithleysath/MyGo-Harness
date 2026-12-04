//! SQLite timings for a separate, instrumented loopback run. No SQL text or bound values are logged.
//! The regular latency samples run the unmodified binary with no observer loaded.
use std::ffi::{CStr, c_char, c_int, c_void};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::ptr;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

type Db = *mut c_void;
type Stmt = *mut c_void;
type Open = unsafe extern "C" fn(*const c_char, *mut Db, c_int, *const c_char) -> c_int;
type Trace = unsafe extern "C" fn(u32, *mut c_void, Stmt, *mut c_void) -> c_int;
#[link(name = "sqlite3")]
unsafe extern "C" {
    fn sqlite3_open_v2(name: *const c_char, db: *mut Db, flags: c_int, vfs: *const c_char)
    -> c_int;
    fn sqlite3_trace_v2(db: Db, mask: u32, cb: Trace, arg: *mut c_void) -> c_int;
    fn sqlite3_sql(stmt: Stmt) -> *const c_char;
    fn sqlite3_expanded_sql(stmt: Stmt) -> *mut c_char;
    fn sqlite3_free(value: *mut c_void);
    fn sqlite3_db_handle(stmt: Stmt) -> Db;
    fn sqlite3_prepare_v2(
        db: Db,
        sql: *const c_char,
        size: c_int,
        stmt: *mut Stmt,
        tail: *mut *const c_char,
    ) -> c_int;
    fn sqlite3_step(stmt: Stmt) -> c_int;
    fn sqlite3_column_int(stmt: Stmt, col: c_int) -> c_int;
    fn sqlite3_column_text(stmt: Stmt, col: c_int) -> *const c_char;
    fn sqlite3_finalize(stmt: Stmt) -> c_int;
    fn sqlite3_libversion_number() -> c_int;
    fn clock_gettime(clock: c_int, ts: *mut [i64; 2]) -> c_int;
}

static LOG: OnceLock<File> = OnceLock::new();
static MEASURED: AtomicBool = AtomicBool::new(false);

fn record(kind: u8, value: i32) {
    let mut ts = [0i64; 2];
    let monotonic = if cfg!(target_os = "macos") { 6 } else { 1 };
    unsafe { clock_gettime(monotonic, &mut ts) };
    let ns = (ts[0] * 1_000_000_000 + ts[1]) as u64;
    let mut row = [0u8; 24];
    row[..8].copy_from_slice(&ns.to_ne_bytes());
    row[8..16].copy_from_slice(&(kind as u64).to_ne_bytes());
    row[16..].copy_from_slice(&(value as u64).to_ne_bytes());
    if let Some(mut file) = LOG.get() {
        file.write_all(&row).expect("write benchmark observation");
    }
}

unsafe fn setting(db: Db, sql: &CStr, text: bool) -> i32 {
    let mut stmt = ptr::null_mut();
    let mut result = -1;
    unsafe {
        if sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut()) == 0
            && sqlite3_step(stmt) == 100
        {
            result = if text {
                i32::from(CStr::from_ptr(sqlite3_column_text(stmt, 0)).to_bytes() == b"wal")
            } else {
                sqlite3_column_int(stmt, 0)
            };
        }
        sqlite3_finalize(stmt);
    }
    result
}

unsafe extern "C" fn trace(event: u32, _: *mut c_void, stmt: Stmt, _: *mut c_void) -> c_int {
    let ptr = unsafe { sqlite3_sql(stmt) };
    if ptr.is_null() {
        return 0;
    }
    let sql = unsafe { CStr::from_ptr(ptr) }.to_bytes();
    let has = |term: &[u8]| sql.windows(term.len()).any(|w| w == term);
    if !MEASURED.load(Ordering::Relaxed)
        && event == 2
        && has(b"FROM local_node")
        && !MEASURED.swap(true, Ordering::Relaxed)
    {
        unsafe {
            let db = sqlite3_db_handle(stmt);
            record(b'W', setting(db, c"PRAGMA journal_mode", true));
            record(b'S', setting(db, c"PRAGMA synchronous", false));
            record(b'F', setting(db, c"PRAGMA fullfsync", false));
            record(b'L', sqlite3_libversion_number());
        }
    }
    // Resume validation walks active history, unpublished receipts and finally pending inputs.
    if event == 1 && sql.starts_with(b"SELECT i.id,i.kind,i.payload FROM active_context") {
        record(b'V', 0);
    } else if event == 2 && sql.starts_with(b"SELECT i.id,i.kind,i.payload FROM pending_inputs") {
        record(b'v', 0);
    } else if event == 1 && sql.starts_with(b"INSERT INTO llm_calls(") {
        record(b'B', 0);
    } else if event == 1
        && sql.starts_with(b"SELECT c.position,i.kind,i.payload,i.llm_call_id FROM active_context")
    {
        // Only this known SELECT is expanded. Emit the numeric history cursor alone.
        unsafe {
            let values = sqlite3_expanded_sql(stmt);
            if !values.is_null() {
                let raw = CStr::from_ptr(values).to_bytes();
                let key = b"c.position>";
                if let Some(pos) = raw.windows(key.len()).position(|part| part == key) {
                    let num = &raw[pos + key.len()..];
                    let end = num
                        .iter()
                        .position(|d| !d.is_ascii_digit())
                        .unwrap_or(num.len());
                    if let Ok(n) = std::str::from_utf8(&num[..end])
                        .unwrap_or("")
                        .parse::<i32>()
                    {
                        record(b'H', n);
                    }
                }
                sqlite3_free(values.cast());
            }
        }
    } else if has(b"ORDER BY origin_seq") && has(b"origin_seq>?3") && (has(b"LIMIT ?4") || has(b"LIMIT (?4+0)")) {
        record(if event == 1 { b'M' } else { b'm' }, 0);
    } else if event == 1 && sql.starts_with(b"SELECT rowid FROM items WHERE id=") {
        record(b'C', 0);
    } else if event == 1 && sql.eq_ignore_ascii_case(b"SAVEPOINT merge_session_delta") {
        record(b'A', 0);
    }
    0
}

fn attach(db: Db) {
    let Some(path) = std::env::var_os("MYGO_BENCH_SQL_PROFILE") else {
        return;
    };
    LOG.get_or_init(|| {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .expect("create private benchmark trace")
    });
    unsafe { sqlite3_trace_v2(db, 1 | 2, trace, ptr::null_mut()) };
}

// Register the supported per-connection trace as soon as rusqlite opens the benchmark DB.
#[cfg(target_os = "macos")]
unsafe extern "C" fn open_profiled(
    name: *const c_char,
    db: *mut Db,
    flags: c_int,
    vfs: *const c_char,
) -> c_int {
    let result = unsafe { sqlite3_open_v2(name, db, flags, vfs) };
    if result == 0
        && !name.is_null()
        && unsafe { CStr::from_ptr(name) }
            .to_bytes()
            .ends_with(b"mygo.sqlite3")
    {
        attach(unsafe { *db });
    }
    result
}
#[cfg(target_os = "macos")]
#[used]
#[unsafe(link_section = "__DATA,__interpose")]
static PROFILE_DB_OPEN: [Open; 2] = [open_profiled, sqlite3_open_v2];

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    unsafe extern "C" {
        fn sqlite3_auto_extension(
            callback: unsafe extern "C" fn(Db, *mut *mut c_char, *const c_void) -> c_int,
        ) -> c_int;
    }
    unsafe extern "C" fn opened(db: Db, _: *mut *mut c_char, _: *const c_void) -> c_int {
        attach(db);
        0
    }
    extern "C" fn init() {
        unsafe {
            sqlite3_auto_extension(opened);
        }
    }
    #[used]
    #[unsafe(link_section = ".init_array")]
    static INIT: extern "C" fn() = init;
}
