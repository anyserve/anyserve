//! Dedicated OS-thread SQLite journal writer backed directly by `libsqlite3-sys`.
//!
//! Eliminates `sqlx-sqlite`'s per-statement async channel hops, pre-prepares all
//! hot SQL statements once, pre-serializes JSON outside the SQLite write lock,
//! coalesces concurrent writers using microsecond kernel futex waits (no Tokio
//! timer-wheel quantization), and disables `wal_autocheckpoint` in favor of
//! non-blocking asynchronous `PASSIVE` checkpoints so `COMMIT` never stalls.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::ffi::{CStr, CString, c_int};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::AHashSet;
use anyhow::{Context, Result, anyhow};
use libsqlite3_sys as ffi;
use parking_lot::{Condvar, Mutex};
use tokio::sync::{Notify, oneshot};

use super::{
    AcceptRecord, AttemptStartRecord, BatchMetrics, CommitOutcome, JournalOp, OpBatchKey,
    ROLE_INPUT, ROLE_OUTPUT, ROLE_PARAMS, StoredSpecRef, TerminalRecord, finish_batch,
    op_batch_key, state_text,
};
use crate::error::RuntimeError;
use crate::runtime::api::{Object, WorkerRecord};

/// Terminal jobs deleted per retention purge transaction.
pub(super) const PURGE_BATCH: usize = 500;
/// Terminal jobs deleted per `max_bytes` eviction batch.
const MAX_BYTES_PURGE_BATCH: usize = 32;
/// Target utilization percentage of `max_bytes` after eviction.
pub(super) const MAX_BYTES_TARGET_PCT: u64 = 85;
/// Cap emergency batches per `SQLITE_FULL` event so live commits are not starved.
const EMERGENCY_PURGE_MAX_BATCHES: usize = 64;

/// Short tail gap once a batch has reached `prev_batch_size`, allowing smooth
/// ramp-up when concurrency increases without adding dead air in steady state.
const COALESCE_TAIL_GAP: Duration = Duration::from_micros(60);
/// Maximum coalesce window when waiting for woken peers (`ops.len() < prev_batch_size`)
/// so out-of-phase closed-loop waves merge back into one full batch per fsync.
const COALESCE_MAX_WINDOW: Duration = Duration::from_micros(1_600);
/// Only coalesce when the previous batch completed recently, so an isolated
/// request arriving after an idle gap pays zero coalescing wait.
const COALESCE_ACTIVE_WINDOW: Duration = Duration::from_millis(20);

/// Trigger an asynchronous `PRAGMA wal_checkpoint(PASSIVE)` after this many
/// committed write operations.
const CHECKPOINT_OP_THRESHOLD: u64 = 2_000;
/// Also trigger a passive checkpoint if the WAL file grows past 16 MiB.
const CHECKPOINT_WAL_BYTES_THRESHOLD: u64 = 16 * 1024 * 1024;
const CHECKPOINT_WAL_CHECK_BATCHES: u64 = 32;

static EMPTY_BLOB: [u8; 1] = [0];

pub(super) struct SqliteWriterConfig {
    pub path: PathBuf,
    pub full_sync: bool,
    pub queue_capacity: usize,
    pub max_batch: usize,
    pub max_bytes: Option<u64>,
    pub page_size: u64,
}

enum WriterCommand {
    Op {
        op: JournalOp,
        reply: oneshot::Sender<CommitOutcome>,
    },
    Purge {
        before_ms: u64,
        reply: oneshot::Sender<Result<usize>>,
    },
    PurgeOverCap {
        reply: oneshot::Sender<Result<usize>>,
    },
    Close {
        reply: oneshot::Sender<()>,
    },
}

struct QueueState {
    items: VecDeque<WriterCommand>,
    closed: bool,
    exited: bool,
}

struct SharedQueue {
    inner: Mutex<QueueState>,
    not_empty: Condvar,
    capacity: usize,
}

impl SharedQueue {
    fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(QueueState {
                items: VecDeque::with_capacity(capacity.min(1024)),
                closed: false,
                exited: false,
            }),
            not_empty: Condvar::new(),
            capacity: capacity.max(1),
        }
    }

    fn close_on_drop(&self) {
        let mut state = self.inner.lock();
        if !state.closed {
            state.closed = true;
            self.not_empty.notify_one();
        }
    }
}

pub(super) struct SqliteWriter {
    queue: Arc<SharedQueue>,
    metrics: Arc<BatchMetrics>,
}

impl Drop for SqliteWriter {
    fn drop(&mut self) {
        self.queue.close_on_drop();
    }
}

impl SqliteWriter {
    pub(super) fn spawn(
        config: SqliteWriterConfig,
        metrics: Arc<BatchMetrics>,
        checkpoint_notify: Arc<Notify>,
        lock: File,
    ) -> Result<Self> {
        let queue = Arc::new(SharedQueue::new(config.queue_capacity));
        let thread_queue = Arc::clone(&queue);
        let thread_metrics = Arc::clone(&metrics);
        let (init_tx, init_rx) = std::sync::mpsc::sync_channel::<Result<()>>(1);

        std::thread::Builder::new()
            .name("anyserve-sqlite-writer".to_string())
            .spawn(move || {
                let conn = match WriterConn::open(
                    &config.path,
                    config.full_sync,
                    config.max_bytes,
                    config.page_size,
                ) {
                    Ok(conn) => {
                        let _ = init_tx.send(Ok(()));
                        conn
                    }
                    Err(err) => {
                        let _ = init_tx.send(Err(err));
                        return;
                    }
                };
                let mut wal_path = config.path.into_os_string();
                wal_path.push("-wal");
                writer_loop(
                    conn,
                    thread_queue,
                    config.max_batch.max(1),
                    config.max_bytes,
                    config.page_size,
                    thread_metrics,
                    checkpoint_notify,
                    PathBuf::from(wal_path),
                    lock,
                );
            })
            .context("spawn SQLite writer thread")?;

        init_rx
            .recv()
            .map_err(|_| anyhow!("SQLite writer thread exited during startup"))??;

        Ok(Self { queue, metrics })
    }

    pub(super) fn enqueue(
        &self,
        op: JournalOp,
    ) -> std::result::Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
        let (reply, receiver) = oneshot::channel();
        let mut state = self.queue.inner.lock();
        if state.closed {
            return Err(RuntimeError::unavailable("journal is closed"));
        }
        if state.items.len() >= self.queue.capacity {
            return Err(RuntimeError::exhausted("journal commit queue is full"));
        }
        let was_empty = state.items.is_empty();
        state.items.push_back(WriterCommand::Op { op, reply });
        self.metrics.inc_pending();
        drop(state);
        if was_empty {
            self.queue.not_empty.notify_one();
        }
        Ok(receiver)
    }

    pub(super) async fn purge_age(&self, before_ms: u64) -> Result<usize> {
        let (reply, receiver) = oneshot::channel();
        {
            let mut state = self.queue.inner.lock();
            if state.closed {
                return Err(anyhow!("journal is closed"));
            }
            let was_empty = state.items.is_empty();
            state
                .items
                .push_back(WriterCommand::Purge { before_ms, reply });
            if was_empty {
                self.queue.not_empty.notify_one();
            }
        }
        receiver.await.map_err(|_| anyhow!("journal is closed"))?
    }

    pub(super) async fn purge_over_cap(&self) -> Result<usize> {
        let (reply, receiver) = oneshot::channel();
        {
            let mut state = self.queue.inner.lock();
            if state.closed {
                return Err(anyhow!("journal is closed"));
            }
            let was_empty = state.items.is_empty();
            state.items.push_back(WriterCommand::PurgeOverCap { reply });
            if was_empty {
                self.queue.not_empty.notify_one();
            }
        }
        receiver.await.map_err(|_| anyhow!("journal is closed"))?
    }

    pub(super) async fn close(&self) {
        let (reply, receiver) = oneshot::channel();
        let wait = {
            let mut state = self.queue.inner.lock();
            if state.exited {
                false
            } else {
                state.closed = true;
                state.items.push_back(WriterCommand::Close { reply });
                self.queue.not_empty.notify_one();
                true
            }
        };
        if wait {
            let _ = receiver.await;
        }
    }
}

// ------------------------------------------------------------ RAII SQLite FFI

struct RawDb {
    ptr: *mut ffi::sqlite3,
}

impl Drop for RawDb {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            // SAFETY: `self.ptr` is exclusively owned by this thread and all
            // prepared statements are dropped before `RawDb`.
            let code = unsafe { ffi::sqlite3_close(self.ptr) };
            debug_assert_eq!(code, ffi::SQLITE_OK, "sqlite3_close failed: {code}");
        }
    }
}

fn path_to_cstring(path: &Path) -> Result<CString> {
    #[cfg(unix)]
    let bytes = std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str());
    #[cfg(not(unix))]
    let bytes = path
        .to_str()
        .ok_or_else(|| anyhow!("non-UTF-8 SQLite path {}", path.display()))?
        .as_bytes();
    CString::new(bytes).with_context(|| format!("invalid NUL byte in path {}", path.display()))
}

impl RawDb {
    fn open(path: &Path) -> Result<Self> {
        let c_path = path_to_cstring(path)?;
        let mut ptr = std::ptr::null_mut();
        let flags = ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE | ffi::SQLITE_OPEN_NOMUTEX;
        // SAFETY: `c_path` is a valid NUL-terminated path and `ptr` receives
        // the newly opened handle (closed below on error).
        let code =
            unsafe { ffi::sqlite3_open_v2(c_path.as_ptr(), &mut ptr, flags, std::ptr::null()) };
        if code != ffi::SQLITE_OK {
            let msg = if !ptr.is_null() {
                let err = unsafe { sqlite_errmsg(ptr, code) };
                unsafe {
                    ffi::sqlite3_close(ptr);
                }
                err
            } else {
                format!("SQLite open failed (code: {code})")
            };
            return Err(anyhow!("open SQLite writer {}: {msg}", path.display()));
        }
        Ok(Self { ptr })
    }

    fn exec(&self, sql: &CStr) -> std::result::Result<(), String> {
        let mut errmsg = std::ptr::null_mut();
        // SAFETY: `self.ptr` is live and exclusively owned by this thread;
        // `sql` is a valid NUL-terminated UTF-8 string.
        let code = unsafe {
            ffi::sqlite3_exec(
                self.ptr,
                sql.as_ptr(),
                None,
                std::ptr::null_mut(),
                &mut errmsg,
            )
        };
        if code == ffi::SQLITE_OK {
            return Ok(());
        }
        let msg = if !errmsg.is_null() {
            // SAFETY: SQLite allocated `errmsg` as a NUL-terminated UTF-8 string.
            let text = unsafe { CStr::from_ptr(errmsg).to_string_lossy().into_owned() };
            unsafe {
                ffi::sqlite3_free(errmsg.cast());
            }
            format!("{text} (code: {code})")
        } else {
            self.last_error(code)
        };
        Err(msg)
    }

    fn prepare(&self, sql: &'static CStr) -> Result<PreparedStmt> {
        let mut stmt = std::ptr::null_mut();
        // SAFETY: `self.ptr` is live and `sql` is NUL-terminated.
        let code = unsafe {
            ffi::sqlite3_prepare_v2(self.ptr, sql.as_ptr(), -1, &mut stmt, std::ptr::null_mut())
        };
        if code != ffi::SQLITE_OK || stmt.is_null() {
            return Err(anyhow!(
                "prepare SQLite statement {:?}: {}",
                sql,
                self.last_error(code)
            ));
        }
        Ok(PreparedStmt { ptr: stmt })
    }

    fn changes(&self) -> i32 {
        // SAFETY: `self.ptr` is live and exclusively owned by this thread.
        unsafe { ffi::sqlite3_changes(self.ptr) }
    }

    fn in_autocommit(&self) -> bool {
        // SAFETY: `self.ptr` is live and exclusively owned by this thread.
        unsafe { ffi::sqlite3_get_autocommit(self.ptr) != 0 }
    }

    fn last_error(&self, code: i32) -> String {
        // SAFETY: `self.ptr` is live and exclusively owned by this thread.
        unsafe { sqlite_errmsg(self.ptr, code) }
    }
}

unsafe fn sqlite_errmsg(db: *mut ffi::sqlite3, code: i32) -> String {
    let raw = unsafe { ffi::sqlite3_errmsg(db) };
    let msg = if raw.is_null() {
        Cow::Borrowed("SQLite error")
    } else {
        unsafe { CStr::from_ptr(raw).to_string_lossy() }
    };
    let ext = unsafe { ffi::sqlite3_extended_errcode(db) };
    let reported = if ext != 0 { ext } else { code };
    format!("{msg} (code: {reported})")
}

struct PreparedStmt {
    ptr: *mut ffi::sqlite3_stmt,
}

impl Drop for PreparedStmt {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            // SAFETY: `self.ptr` is exclusively owned by this thread and dropped
            // before `RawDb`.
            unsafe {
                ffi::sqlite3_finalize(self.ptr);
            }
        }
    }
}

/// Resets and clears all bindings on drop so `SQLITE_STATIC` borrows never
/// outlive the statement execution scope.
struct BoundStmt<'stmt, 'db> {
    stmt: &'stmt mut PreparedStmt,
    db: &'db RawDb,
}

impl Drop for BoundStmt<'_, '_> {
    fn drop(&mut self) {
        // SAFETY: `self.stmt.ptr` is live and exclusively owned by this thread.
        unsafe {
            ffi::sqlite3_reset(self.stmt.ptr);
            ffi::sqlite3_clear_bindings(self.stmt.ptr);
        }
    }
}

impl PreparedStmt {
    fn bind<'stmt, 'db>(&'stmt mut self, db: &'db RawDb) -> BoundStmt<'stmt, 'db> {
        BoundStmt { stmt: self, db }
    }

    fn exec_done(&mut self, db: &RawDb) -> std::result::Result<(), String> {
        self.bind(db).step_done()
    }
}

impl BoundStmt<'_, '_> {
    fn check(&self, code: c_int) -> std::result::Result<(), String> {
        if code == ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(self.db.last_error(code))
        }
    }

    fn bind_i64(&mut self, idx: c_int, value: i64) -> std::result::Result<(), String> {
        let code = unsafe { ffi::sqlite3_bind_int64(self.stmt.ptr, idx, value) };
        self.check(code)
    }

    fn bind_text(&mut self, idx: c_int, value: &str) -> std::result::Result<(), String> {
        let (ptr, len) = if value.is_empty() {
            (c"".as_ptr(), 0)
        } else {
            let len = c_int::try_from(value.len())
                .map_err(|_| "text parameter exceeds SQLite length limit".to_string())?;
            (value.as_ptr().cast(), len)
        };
        // SAFETY: `Drop` clears all bindings before `value` can be dropped.
        let code =
            unsafe { ffi::sqlite3_bind_text(self.stmt.ptr, idx, ptr, len, ffi::SQLITE_STATIC()) };
        self.check(code)
    }

    fn bind_opt_text(
        &mut self,
        idx: c_int,
        value: Option<&str>,
    ) -> std::result::Result<(), String> {
        match value {
            Some(s) => self.bind_text(idx, s),
            None => {
                let code = unsafe { ffi::sqlite3_bind_null(self.stmt.ptr, idx) };
                self.check(code)
            }
        }
    }

    fn bind_blob(&mut self, idx: c_int, value: &[u8]) -> std::result::Result<(), String> {
        let (ptr, len) = if value.is_empty() {
            (EMPTY_BLOB.as_ptr().cast(), 0)
        } else {
            let len = c_int::try_from(value.len())
                .map_err(|_| "blob parameter exceeds SQLite length limit".to_string())?;
            (value.as_ptr().cast(), len)
        };
        // SAFETY: `Drop` clears all bindings before `value` can be dropped.
        let code =
            unsafe { ffi::sqlite3_bind_blob(self.stmt.ptr, idx, ptr, len, ffi::SQLITE_STATIC()) };
        self.check(code)
    }

    fn bind_opt_blob(
        &mut self,
        idx: c_int,
        value: Option<&[u8]>,
    ) -> std::result::Result<(), String> {
        match value {
            Some(b) => self.bind_blob(idx, b),
            None => {
                let code = unsafe { ffi::sqlite3_bind_null(self.stmt.ptr, idx) };
                self.check(code)
            }
        }
    }

    fn step_done(&mut self) -> std::result::Result<(), String> {
        // SAFETY: `self.stmt.ptr` is live and exclusively owned by this thread.
        loop {
            match unsafe { ffi::sqlite3_step(self.stmt.ptr) } {
                ffi::SQLITE_DONE => return Ok(()),
                ffi::SQLITE_ROW => continue,
                code => return Err(self.db.last_error(code)),
            }
        }
    }

    fn step_opt_i64(&mut self) -> std::result::Result<Option<i64>, String> {
        // SAFETY: `self.stmt.ptr` is live and exclusively owned by this thread.
        match unsafe { ffi::sqlite3_step(self.stmt.ptr) } {
            ffi::SQLITE_ROW => Ok(Some(unsafe { ffi::sqlite3_column_int64(self.stmt.ptr, 0) })),
            ffi::SQLITE_DONE => Ok(None),
            code => Err(self.db.last_error(code)),
        }
    }

    fn step_opt_string(&mut self) -> std::result::Result<Option<String>, String> {
        // SAFETY: `self.stmt.ptr` is live and exclusively owned by this thread.
        match unsafe { ffi::sqlite3_step(self.stmt.ptr) } {
            ffi::SQLITE_ROW => Ok(self.read_text_col(0)),
            ffi::SQLITE_DONE => Ok(None),
            code => Err(self.db.last_error(code)),
        }
    }

    fn query_strings(&mut self) -> std::result::Result<Vec<String>, String> {
        let mut out = Vec::new();
        loop {
            match unsafe { ffi::sqlite3_step(self.stmt.ptr) } {
                ffi::SQLITE_ROW => {
                    if let Some(s) = self.read_text_col(0) {
                        out.push(s);
                    }
                }
                ffi::SQLITE_DONE => return Ok(out),
                code => return Err(self.db.last_error(code)),
            }
        }
    }

    fn read_text_col(&self, col: c_int) -> Option<String> {
        // SAFETY: Caller only invokes this immediately after `SQLITE_ROW`.
        unsafe {
            if ffi::sqlite3_column_type(self.stmt.ptr, col) == ffi::SQLITE_NULL {
                return None;
            }
            let ptr = ffi::sqlite3_column_text(self.stmt.ptr, col);
            let len = ffi::sqlite3_column_bytes(self.stmt.ptr, col);
            if ptr.is_null() || len <= 0 {
                return Some(String::new());
            }
            let bytes = std::slice::from_raw_parts(ptr, len as usize);
            Some(String::from_utf8_lossy(bytes).into_owned())
        }
    }
}

struct PreparedStmts {
    begin_immediate: PreparedStmt,
    commit: PreparedStmt,
    rollback: PreparedStmt,
    insert_job: PreparedStmt,
    insert_object: PreparedStmt,
    update_attempt_start: PreparedStmt,
    update_terminal: PreparedStmt,
    probe: PreparedStmt,
    upsert_worker: PreparedStmt,
    delete_worker: PreparedStmt,
    verify_accept: PreparedStmt,
    verify_start: PreparedStmt,
    verify_terminal: PreparedStmt,
    verify_worker_upsert: PreparedStmt,
    verify_worker_forget: PreparedStmt,
    select_purge_age: PreparedStmt,
    select_purge_oldest: PreparedStmt,
    delete_job_objects: PreparedStmt,
    delete_job: PreparedStmt,
    pragma_page_count: PreparedStmt,
    pragma_freelist_count: PreparedStmt,
}

impl PreparedStmts {
    fn prepare(db: &RawDb) -> Result<Self> {
        Ok(Self {
            begin_immediate: db.prepare(c"BEGIN IMMEDIATE")?,
            commit: db.prepare(c"COMMIT")?,
            rollback: db.prepare(c"ROLLBACK")?,
            insert_job: db.prepare(
                c"INSERT INTO journal_jobs (
                    job_id, namespace, state, spec_hash, spec_json, attempt_count,
                    max_attempts, created_at_ms, updated_at_ms, last_attempt_id, last_worker_id
                  ) VALUES (?1, ?2, 'queued', ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            )?,
            insert_object: db.prepare(
                c"INSERT INTO journal_objects (job_id, role, idx, uri, content, metadata_json)
                  VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?,
            update_attempt_start: db.prepare(
                c"UPDATE journal_jobs
                  SET attempt_count = attempt_count + 1,
                      updated_at_ms = ?1,
                      last_attempt_id = COALESCE(?2, last_attempt_id),
                      last_worker_id = COALESCE(?3, last_worker_id)
                  WHERE job_id = ?4 AND state = 'queued'",
            )?,
            update_terminal: db.prepare(
                c"UPDATE journal_jobs
                  SET state = ?1,
                      updated_at_ms = ?2,
                      error_json = ?3,
                      winning_lease_id = ?4,
                      result_digest = ?5,
                      last_attempt_id = ?6,
                      last_worker_id = ?7
                  WHERE job_id = ?8 AND state = 'queued'",
            )?,
            probe: db.prepare(c"UPDATE journal_meta SET value = value WHERE key = 'generation'")?,
            upsert_worker: db.prepare(
                c"INSERT INTO journal_workers (namespace, worker_id, record_json, updated_at_ms)
                  VALUES (?1, ?2, ?3, ?4)
                  ON CONFLICT(namespace, worker_id) DO UPDATE SET
                      record_json = excluded.record_json,
                      updated_at_ms = excluded.updated_at_ms",
            )?,
            delete_worker: db
                .prepare(c"DELETE FROM journal_workers WHERE namespace = ?1 AND worker_id = ?2")?,
            verify_accept: db.prepare(c"SELECT COUNT(*) FROM journal_jobs WHERE job_id = ?1")?,
            verify_start: db
                .prepare(c"SELECT attempt_count FROM journal_jobs WHERE job_id = ?1")?,
            verify_terminal: db.prepare(c"SELECT state FROM journal_jobs WHERE job_id = ?1")?,
            verify_worker_upsert: db.prepare(
                c"SELECT record_json FROM journal_workers WHERE namespace = ?1 AND worker_id = ?2",
            )?,
            verify_worker_forget: db.prepare(
                c"SELECT COUNT(*) FROM journal_workers WHERE namespace = ?1 AND worker_id = ?2",
            )?,
            select_purge_age: db.prepare(
                c"SELECT job_id FROM journal_jobs
                  WHERE state IN ('succeeded', 'failed', 'cancelled') AND updated_at_ms < ?1
                  LIMIT ?2",
            )?,
            select_purge_oldest: db.prepare(
                c"SELECT job_id FROM journal_jobs
                  WHERE state IN ('succeeded', 'failed', 'cancelled')
                  ORDER BY updated_at_ms ASC, job_id ASC
                  LIMIT ?1",
            )?,
            delete_job_objects: db.prepare(c"DELETE FROM journal_objects WHERE job_id = ?1")?,
            delete_job: db.prepare(c"DELETE FROM journal_jobs WHERE job_id = ?1")?,
            pragma_page_count: db.prepare(c"PRAGMA page_count")?,
            pragma_freelist_count: db.prepare(c"PRAGMA freelist_count")?,
        })
    }
}

struct WriterConn {
    // Field drop order matters: finalize every statement before closing `db`.
    stmts: PreparedStmts,
    db: RawDb,
}

impl WriterConn {
    fn open(path: &Path, full_sync: bool, max_bytes: Option<u64>, page_size: u64) -> Result<Self> {
        let db = RawDb::open(path)?;
        db.exec(c"PRAGMA busy_timeout = 5000;")
            .map_err(|e| anyhow!("configure SQLite busy_timeout: {e}"))?;
        db.exec(c"PRAGMA journal_mode = WAL;")
            .map_err(|e| anyhow!("configure SQLite journal_mode: {e}"))?;
        db.exec(if full_sync {
            c"PRAGMA synchronous = FULL;"
        } else {
            c"PRAGMA synchronous = NORMAL;"
        })
        .map_err(|e| anyhow!("configure SQLite synchronous: {e}"))?;
        db.exec(c"PRAGMA cache_size = -8192;")
            .map_err(|e| anyhow!("configure SQLite cache_size: {e}"))?;
        db.exec(c"PRAGMA temp_store = MEMORY;")
            .map_err(|e| anyhow!("configure SQLite temp_store: {e}"))?;
        db.exec(c"PRAGMA mmap_size = 67108864;")
            .map_err(|e| anyhow!("configure SQLite mmap_size: {e}"))?;
        db.exec(c"PRAGMA wal_autocheckpoint = 0;")
            .map_err(|e| anyhow!("configure SQLite wal_autocheckpoint: {e}"))?;
        if let Some(cap) = max_bytes {
            let max_pages = (cap / page_size).max(1);
            let pragma = CString::new(format!("PRAGMA max_page_count = {max_pages};"))
                .expect("ASCII pragma");
            db.exec(&pragma)
                .map_err(|e| anyhow!("configure SQLite max_page_count: {e}"))?;
        }
        let stmts = PreparedStmts::prepare(&db)?;
        Ok(Self { stmts, db })
    }

    fn wal_checkpoint_passive(&self) {
        let _ = self.db.exec(c"PRAGMA wal_checkpoint(PASSIVE);");
    }

    fn wal_checkpoint_truncate(&self) {
        let _ = self.db.exec(c"PRAGMA wal_checkpoint(TRUNCATE);");
    }
}

// ------------------------------------------------------ Pre-serialized batches

enum PreparedOp {
    Accept {
        record: Box<AcceptRecord>,
        spec_json: String,
        input_meta_jsons: Vec<Cow<'static, str>>,
    },
    AttemptStart(AttemptStartRecord),
    Terminal {
        record: Box<TerminalRecord>,
        error_json: Option<String>,
        output_meta_jsons: Vec<Cow<'static, str>>,
    },
    WorkerUpsert {
        record: Box<WorkerRecord>,
        record_json: String,
    },
    WorkerForget {
        namespace: String,
        worker_id: String,
    },
    Probe,
}

fn object_meta_jsons(objects: &[Object]) -> std::result::Result<Vec<Cow<'static, str>>, String> {
    let mut out = Vec::with_capacity(objects.len());
    for obj in objects {
        let meta = obj.metadata();
        if meta.is_empty() {
            out.push(Cow::Borrowed("{}"));
        } else {
            out.push(Cow::Owned(
                serde_json::to_string(meta).map_err(|e| e.to_string())?,
            ));
        }
    }
    Ok(out)
}

fn prepare_op(op: JournalOp) -> std::result::Result<PreparedOp, String> {
    Ok(match op {
        JournalOp::Accept(record) => {
            let stored = StoredSpecRef {
                demand: &record.spec.demand,
                policy: &record.spec.policy,
                metadata: &record.spec.metadata,
            };
            let spec_json = serde_json::to_string(&stored).map_err(|e| e.to_string())?;
            let input_meta_jsons = object_meta_jsons(&record.spec.inputs)?;
            PreparedOp::Accept {
                record,
                spec_json,
                input_meta_jsons,
            }
        }
        JournalOp::AttemptStart(record) => PreparedOp::AttemptStart(record),
        JournalOp::Terminal(record) => {
            let error_json = record
                .error
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| e.to_string())?;
            let output_meta_jsons = object_meta_jsons(&record.outputs)?;
            PreparedOp::Terminal {
                record,
                error_json,
                output_meta_jsons,
            }
        }
        JournalOp::WorkerUpsert(record) => {
            let record_json = serde_json::to_string(record.as_ref()).map_err(|e| e.to_string())?;
            PreparedOp::WorkerUpsert {
                record,
                record_json,
            }
        }
        JournalOp::WorkerForget {
            namespace,
            worker_id,
        } => PreparedOp::WorkerForget {
            namespace,
            worker_id,
        },
        JournalOp::Probe => PreparedOp::Probe,
    })
}

fn insert_objects(
    conn: &mut WriterConn,
    job_id: &str,
    role: &str,
    objects: &[Object],
    meta_jsons: &[Cow<'static, str>],
) -> std::result::Result<(), String> {
    for (idx, (object, meta_json)) in objects.iter().zip(meta_jsons.iter()).enumerate() {
        let (uri, content) = match object {
            Object::Inline { data, .. } => (None, Some(&data[..])),
            Object::Uri { uri, .. } => (Some(uri.as_str()), None),
        };
        let mut bound = conn.stmts.insert_object.bind(&conn.db);
        bound.bind_text(1, job_id)?;
        bound.bind_text(2, role)?;
        bound.bind_i64(3, idx as i64)?;
        bound.bind_opt_text(4, uri)?;
        bound.bind_opt_blob(5, content)?;
        bound.bind_text(6, meta_json.as_ref())?;
        bound.step_done()?;
    }
    Ok(())
}

fn apply_prepared_op(conn: &mut WriterConn, op: &PreparedOp) -> std::result::Result<(), String> {
    match op {
        PreparedOp::Accept {
            record,
            spec_json,
            input_meta_jsons,
        } => {
            let namespace = crate::runtime::identity::decode_scoped_id(&record.job_id).0;
            let (attempt_count, last_attempt_id, last_worker_id) = match &record.initial_attempt {
                Some(start) => (
                    1i64,
                    Some(start.attempt_id.as_str()),
                    Some(start.worker_id.as_str()),
                ),
                None => (0i64, None, None),
            };
            {
                let mut bound = conn.stmts.insert_job.bind(&conn.db);
                bound.bind_text(1, &record.job_id)?;
                bound.bind_text(2, namespace)?;
                bound.bind_text(3, &record.spec_hash)?;
                bound.bind_text(4, spec_json)?;
                bound.bind_i64(5, attempt_count)?;
                bound.bind_i64(6, i64::from(record.max_attempts))?;
                bound.bind_i64(7, record.created_at_ms as i64)?;
                bound.bind_i64(8, record.created_at_ms as i64)?;
                bound.bind_opt_text(9, last_attempt_id)?;
                bound.bind_opt_text(10, last_worker_id)?;
                bound.step_done()?;
            }
            insert_objects(
                conn,
                &record.job_id,
                ROLE_INPUT,
                &record.spec.inputs,
                input_meta_jsons,
            )?;
            if !record.spec.params.is_empty() {
                let mut bound = conn.stmts.insert_object.bind(&conn.db);
                bound.bind_text(1, &record.job_id)?;
                bound.bind_text(2, ROLE_PARAMS)?;
                bound.bind_i64(3, 0)?;
                bound.bind_opt_text(4, None)?;
                bound.bind_opt_blob(5, Some(&record.spec.params[..]))?;
                bound.bind_text(6, "{}")?;
                bound.step_done()?;
            }
        }
        PreparedOp::AttemptStart(record) => {
            {
                let mut bound = conn.stmts.update_attempt_start.bind(&conn.db);
                bound.bind_i64(1, record.at_ms as i64)?;
                bound.bind_opt_text(2, record.attempt_id.as_deref())?;
                bound.bind_opt_text(3, record.worker_id.as_deref())?;
                bound.bind_text(4, &record.job_id)?;
                bound.step_done()?;
            }
            if conn.db.changes() != 1 {
                return Err(format!(
                    "job '{}' is not open in the journal",
                    record.job_id
                ));
            }
        }
        PreparedOp::Terminal {
            record,
            error_json,
            output_meta_jsons,
        } => {
            {
                let mut bound = conn.stmts.update_terminal.bind(&conn.db);
                bound.bind_text(1, state_text(record.state))?;
                bound.bind_i64(2, record.at_ms as i64)?;
                bound.bind_opt_text(3, error_json.as_deref())?;
                bound.bind_opt_text(4, record.winning_lease_id.as_deref())?;
                bound.bind_opt_text(5, record.outcome_digest.as_deref())?;
                bound.bind_opt_text(6, record.attempt_id.as_deref())?;
                bound.bind_opt_text(7, record.worker_id.as_deref())?;
                bound.bind_text(8, &record.job_id)?;
                bound.step_done()?;
            }
            if conn.db.changes() != 1 {
                return Err(format!(
                    "job '{}' is not open in the journal",
                    record.job_id
                ));
            }
            insert_objects(
                conn,
                &record.job_id,
                ROLE_OUTPUT,
                &record.outputs,
                output_meta_jsons,
            )?;
        }
        PreparedOp::Probe => {
            conn.stmts.probe.exec_done(&conn.db)?;
        }
        PreparedOp::WorkerUpsert {
            record,
            record_json,
        } => {
            let mut bound = conn.stmts.upsert_worker.bind(&conn.db);
            bound.bind_text(1, &record.namespace)?;
            bound.bind_text(2, &record.worker_id)?;
            bound.bind_text(3, record_json)?;
            bound.bind_i64(4, record.updated_at_ms() as i64)?;
            bound.step_done()?;
        }
        PreparedOp::WorkerForget {
            namespace,
            worker_id,
        } => {
            let mut bound = conn.stmts.delete_worker.bind(&conn.db);
            bound.bind_text(1, namespace)?;
            bound.bind_text(2, worker_id)?;
            bound.step_done()?;
        }
    }
    Ok(())
}

fn verify_prepared(conn: &mut WriterConn, op: &PreparedOp) -> std::result::Result<bool, String> {
    Ok(match op {
        PreparedOp::Accept { record, .. } => {
            let mut bound = conn.stmts.verify_accept.bind(&conn.db);
            bound.bind_text(1, &record.job_id)?;
            bound.step_opt_i64()?.unwrap_or(0) > 0
        }
        PreparedOp::AttemptStart(record) => {
            let mut bound = conn.stmts.verify_start.bind(&conn.db);
            bound.bind_text(1, &record.job_id)?;
            bound
                .step_opt_i64()?
                .is_some_and(|count| count >= i64::from(record.attempt_number))
        }
        PreparedOp::Terminal { record, .. } => {
            let mut bound = conn.stmts.verify_terminal.bind(&conn.db);
            bound.bind_text(1, &record.job_id)?;
            bound
                .step_opt_string()?
                .is_some_and(|state| state == state_text(record.state))
        }
        PreparedOp::Probe => false,
        PreparedOp::WorkerUpsert {
            record,
            record_json,
        } => {
            let mut bound = conn.stmts.verify_worker_upsert.bind(&conn.db);
            bound.bind_text(1, &record.namespace)?;
            bound.bind_text(2, &record.worker_id)?;
            bound
                .step_opt_string()?
                .is_some_and(|stored| stored == *record_json)
        }
        PreparedOp::WorkerForget {
            namespace,
            worker_id,
        } => {
            let mut bound = conn.stmts.verify_worker_forget.bind(&conn.db);
            bound.bind_text(1, namespace)?;
            bound.bind_text(2, worker_id)?;
            bound.step_opt_i64()?.unwrap_or(1) == 0
        }
    })
}

enum Failure {
    /// `BEGIN IMMEDIATE` failed before any op ran; do not amplify timeouts by splitting.
    Begin(String),
    /// A statement inside the transaction failed; the transaction was rolled back.
    Statement(String),
    /// `COMMIT` itself failed; the outcome of each op must be verified.
    Commit(String),
}

fn apply_batch(conn: &mut WriterConn, ops: &[PreparedOp]) -> std::result::Result<(), Failure> {
    conn.stmts
        .begin_immediate
        .exec_done(&conn.db)
        .map_err(Failure::Begin)?;
    for op in ops {
        if let Err(err) = apply_prepared_op(conn, op) {
            if !conn.db.in_autocommit() {
                let _ = conn.stmts.rollback.exec_done(&conn.db);
            }
            return Err(Failure::Statement(err));
        }
    }
    if let Err(err) = conn.stmts.commit.exec_done(&conn.db) {
        if !conn.db.in_autocommit() {
            let _ = conn.stmts.rollback.exec_done(&conn.db);
        }
        return Err(Failure::Commit(err));
    }
    Ok(())
}

fn resolve_commit_failure(
    conn: &mut WriterConn,
    ops: &[PreparedOp],
    error: &str,
) -> Vec<CommitOutcome> {
    let mut outcomes = Vec::with_capacity(ops.len());
    for op in ops {
        outcomes.push(match verify_prepared(conn, op) {
            Ok(true) => CommitOutcome::Committed,
            Ok(false) => CommitOutcome::RolledBack(error.to_string()),
            Err(verify_error) => CommitOutcome::Unknown(format!(
                "commit failed ({error}) and could not be verified: {verify_error}"
            )),
        });
    }
    outcomes
}

fn commit_prepared_batch(conn: &mut WriterConn, ops: &[PreparedOp]) -> Option<Vec<CommitOutcome>> {
    match apply_batch(conn, ops) {
        Ok(()) => None,
        Err(Failure::Begin(error)) => Some(vec![CommitOutcome::RolledBack(error); ops.len()]),
        Err(Failure::Commit(error)) => Some(resolve_commit_failure(conn, ops, &error)),
        Err(Failure::Statement(error)) if ops.len() == 1 => {
            Some(vec![CommitOutcome::RolledBack(error)])
        }
        // Isolate the failing operation so it cannot sink the others.
        Err(Failure::Statement(_)) => {
            let mut outcomes = Vec::with_capacity(ops.len());
            for op in ops {
                let single = std::slice::from_ref(op);
                outcomes.push(match apply_batch(conn, single) {
                    Ok(()) => CommitOutcome::Committed,
                    Err(Failure::Begin(error) | Failure::Statement(error)) => {
                        CommitOutcome::RolledBack(error)
                    }
                    Err(Failure::Commit(error)) => {
                        resolve_commit_failure(conn, single, &error).remove(0)
                    }
                });
            }
            Some(outcomes)
        }
    }
}

fn is_sqlite_full(reason: &str) -> bool {
    reason.contains("database or disk is full")
        || reason.contains("SQLITE_FULL")
        || reason.contains("(code: 13)")
}

fn db_used_bytes(conn: &mut WriterConn, page_size: u64) -> Result<u64> {
    let page_count = conn
        .stmts
        .pragma_page_count
        .bind(&conn.db)
        .step_opt_i64()
        .map_err(|e| anyhow!("PRAGMA page_count: {e}"))?
        .unwrap_or(0);
    let freelist_count = conn
        .stmts
        .pragma_freelist_count
        .bind(&conn.db)
        .step_opt_i64()
        .map_err(|e| anyhow!("PRAGMA freelist_count: {e}"))?
        .unwrap_or(0);
    let used_pages = u64::try_from(page_count.saturating_sub(freelist_count).max(0)).unwrap_or(0);
    Ok(used_pages.saturating_mul(page_size))
}

fn delete_job_ids_in_tx(
    conn: &mut WriterConn,
    removed: &[String],
) -> std::result::Result<(), String> {
    for job_id in removed {
        let mut del_objs = conn.stmts.delete_job_objects.bind(&conn.db);
        del_objs.bind_text(1, job_id)?;
        del_objs.step_done()?;
    }
    for job_id in removed {
        let mut del_job = conn.stmts.delete_job.bind(&conn.db);
        del_job.bind_text(1, job_id)?;
        del_job.step_done()?;
    }
    Ok(())
}

fn purge_age(conn: &mut WriterConn, before_ms: u64) -> Result<usize> {
    conn.stmts
        .begin_immediate
        .exec_done(&conn.db)
        .map_err(|e| anyhow!("begin purge tx: {e}"))?;
    let res = (|| -> std::result::Result<usize, String> {
        let removed = {
            let mut bound = conn.stmts.select_purge_age.bind(&conn.db);
            bound.bind_i64(1, before_ms as i64)?;
            bound.bind_i64(2, PURGE_BATCH as i64)?;
            bound.query_strings()?
        };
        if removed.is_empty() {
            return Ok(0);
        }
        delete_job_ids_in_tx(conn, &removed)?;
        Ok(removed.len())
    })();
    match res {
        Ok(0) => {
            if !conn.db.in_autocommit() {
                let _ = conn.stmts.rollback.exec_done(&conn.db);
            }
            Ok(0)
        }
        Ok(count) => {
            conn.stmts
                .commit
                .exec_done(&conn.db)
                .map_err(|e| anyhow!("commit purge tx: {e}"))?;
            conn.wal_checkpoint_passive();
            Ok(count)
        }
        Err(err) => {
            if !conn.db.in_autocommit() {
                let _ = conn.stmts.rollback.exec_done(&conn.db);
            }
            Err(anyhow!("purge journal: {err}"))
        }
    }
}

fn purge_over_cap_batch(
    conn: &mut WriterConn,
    max_bytes: u64,
    page_size: u64,
    force: bool,
) -> Result<usize> {
    let target = max_bytes.saturating_mul(MAX_BYTES_TARGET_PCT) / 100;
    if !force && db_used_bytes(conn, page_size)? <= target {
        return Ok(0);
    }
    conn.stmts
        .begin_immediate
        .exec_done(&conn.db)
        .map_err(|e| anyhow!("begin over-cap purge tx: {e}"))?;
    let res = (|| -> std::result::Result<usize, String> {
        let removed = {
            let mut bound = conn.stmts.select_purge_oldest.bind(&conn.db);
            bound.bind_i64(1, MAX_BYTES_PURGE_BATCH as i64)?;
            bound.query_strings()?
        };
        if removed.is_empty() {
            return Ok(0);
        }
        delete_job_ids_in_tx(conn, &removed)?;
        Ok(removed.len())
    })();
    match res {
        Ok(0) => {
            if !conn.db.in_autocommit() {
                let _ = conn.stmts.rollback.exec_done(&conn.db);
            }
            Ok(0)
        }
        Ok(count) => {
            conn.stmts
                .commit
                .exec_done(&conn.db)
                .map_err(|e| anyhow!("commit over-cap purge tx: {e}"))?;
            conn.wal_checkpoint_passive();
            Ok(count)
        }
        Err(err) => {
            if !conn.db.in_autocommit() {
                let _ = conn.stmts.rollback.exec_done(&conn.db);
            }
            Err(anyhow!("purge journal over cap: {err}"))
        }
    }
}

fn emergency_purge_on_full(conn: &mut WriterConn, max_bytes: u64, page_size: u64) {
    let mut total = 0usize;
    for batch_idx in 0..EMERGENCY_PURGE_MAX_BATCHES {
        match purge_over_cap_batch(conn, max_bytes, page_size, batch_idx == 0) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(error) => {
                tracing::warn!(%error, "emergency SQLite max_bytes purge failed");
                break;
            }
        }
    }
    if total > 0 {
        tracing::info!(
            removed = total,
            "purged oldest terminal journal jobs after SQLITE_FULL"
        );
    }
}

struct FlushResult {
    committed: u64,
    hit_full: bool,
}

fn flush_batch(
    conn: &mut WriterConn,
    raw_ops: &mut Vec<JournalOp>,
    replies: &mut Vec<oneshot::Sender<CommitOutcome>>,
    prepared_buf: &mut Vec<PreparedOp>,
    metrics: &BatchMetrics,
) -> FlushResult {
    // Pre-serialize JSON BEFORE starting the SQLite transaction.
    prepared_buf.clear();
    let mut prep_errors: Option<Vec<(usize, String)>> = None;
    for (idx, op) in raw_ops.drain(..).enumerate() {
        match prepare_op(op) {
            Ok(prepared) => prepared_buf.push(prepared),
            Err(err) => prep_errors.get_or_insert_with(Vec::new).push((idx, err)),
        }
    }

    let started = Instant::now();
    let outcomes = match prep_errors {
        None => commit_prepared_batch(conn, prepared_buf),
        Some(errors) => {
            let total = prepared_buf.len() + errors.len();
            let valid_outcomes = if prepared_buf.is_empty() {
                None
            } else {
                commit_prepared_batch(conn, prepared_buf)
            };
            let mut valid_iter = valid_outcomes.map(IntoIterator::into_iter);
            let mut err_iter = errors.into_iter().peekable();
            let mut merged = Vec::with_capacity(total);
            for i in 0..total {
                if err_iter.peek().is_some_and(|(idx, _)| *idx == i) {
                    let (_, msg) = err_iter.next().expect("peeked");
                    merged.push(CommitOutcome::RolledBack(msg));
                } else {
                    let outcome = valid_iter
                        .as_mut()
                        .and_then(Iterator::next)
                        .unwrap_or(CommitOutcome::Committed);
                    merged.push(outcome);
                }
            }
            Some(merged)
        }
    };
    prepared_buf.clear();
    let elapsed = started.elapsed();

    let batch_len = replies.len();
    let (committed, hit_full) = match &outcomes {
        None => (batch_len as u64, false),
        Some(list) => {
            let mut committed = 0u64;
            let mut hit_full = false;
            for o in list {
                match o {
                    CommitOutcome::Committed => committed += 1,
                    CommitOutcome::RolledBack(reason) if is_sqlite_full(reason) => hit_full = true,
                    _ => {}
                }
            }
            (committed, hit_full)
        }
    };
    finish_batch(metrics, replies.drain(..), outcomes, elapsed);
    FlushResult {
        committed,
        hit_full,
    }
}

/// Pops compatible `Op` items from the front of `items`, enforcing unique
/// `OpBatchKey` per batch and `max_batch`. Returns `true` if draining stopped
/// early due to a non-`Op` command or duplicate key at the head of the queue.
fn pop_compatible_ops(
    items: &mut VecDeque<WriterCommand>,
    ops: &mut Vec<JournalOp>,
    replies: &mut Vec<oneshot::Sender<CommitOutcome>>,
    seen_keys: &mut AHashSet<OpBatchKey>,
    max_batch: usize,
) -> bool {
    while ops.len() < max_batch {
        let Some(front) = items.front() else {
            return false;
        };
        let WriterCommand::Op { op, .. } = front else {
            return true;
        };
        if let Some(key) = op_batch_key(op) {
            if seen_keys.contains(&key) {
                return true;
            }
            seen_keys.insert(key);
        }
        let Some(WriterCommand::Op { op, reply }) = items.pop_front() else {
            unreachable!()
        };
        ops.push(op);
        replies.push(reply);
    }
    false
}

#[allow(clippy::too_many_arguments)]
fn writer_loop(
    mut conn: WriterConn,
    queue: Arc<SharedQueue>,
    max_batch: usize,
    max_bytes: Option<u64>,
    page_size: u64,
    metrics: Arc<BatchMetrics>,
    checkpoint_notify: Arc<Notify>,
    wal_path: PathBuf,
    lock: File,
) {
    let mut ops: Vec<JournalOp> = Vec::with_capacity(max_batch);
    let mut replies: Vec<oneshot::Sender<CommitOutcome>> = Vec::with_capacity(max_batch);
    let mut prepared_buf: Vec<PreparedOp> = Vec::with_capacity(max_batch);
    let mut seen_keys: AHashSet<OpBatchKey> = AHashSet::with_capacity(max_batch);
    let mut prev_batch_size = 0usize;
    let mut last_commit_done: Option<Instant> = None;
    let mut ops_since_checkpoint = 0u64;
    let mut batches_since_wal_check = 0u64;
    let mut close_replies: Vec<oneshot::Sender<()>> = Vec::new();

    loop {
        let next = {
            let mut state = queue.inner.lock();
            while state.items.is_empty() {
                if state.closed {
                    break;
                }
                queue.not_empty.wait(&mut state);
            }
            match state.items.pop_front() {
                None => break,
                Some(WriterCommand::Op { op, reply }) => {
                    seen_keys.clear();
                    if let Some(key) = op_batch_key(&op) {
                        seen_keys.insert(key);
                    }
                    ops.push(op);
                    replies.push(reply);
                    let mut blocked = pop_compatible_ops(
                        &mut state.items,
                        &mut ops,
                        &mut replies,
                        &mut seen_keys,
                        max_batch,
                    );
                    let active =
                        last_commit_done.is_some_and(|at| at.elapsed() < COALESCE_ACTIVE_WINDOW);
                    if prev_batch_size > 1
                        && active
                        && !blocked
                        && ops.len() < max_batch
                        && !state.closed
                    {
                        let deadline = Instant::now() + COALESCE_MAX_WINDOW;
                        while ops.len() < max_batch && !blocked && !state.closed {
                            let now = Instant::now();
                            if now >= deadline {
                                break;
                            }
                            let remaining = deadline - now;
                            let wait = if ops.len() < prev_batch_size {
                                remaining
                            } else {
                                COALESCE_TAIL_GAP.min(remaining)
                            };
                            let res = queue.not_empty.wait_for(&mut state, wait);
                            if state.items.is_empty() {
                                if res.timed_out() {
                                    break;
                                }
                                continue;
                            }
                            blocked = pop_compatible_ops(
                                &mut state.items,
                                &mut ops,
                                &mut replies,
                                &mut seen_keys,
                                max_batch,
                            );
                        }
                    }
                    None
                }
                Some(other) => Some(other),
            }
        };

        if let Some(cmd) = next {
            match cmd {
                WriterCommand::Purge { before_ms, reply } => {
                    let _ = reply.send(purge_age(&mut conn, before_ms));
                }
                WriterCommand::PurgeOverCap { reply } => {
                    let res = match max_bytes {
                        Some(cap) => purge_over_cap_batch(&mut conn, cap, page_size, false),
                        None => Ok(0),
                    };
                    let _ = reply.send(res);
                }
                WriterCommand::Close { reply } => {
                    close_replies.push(reply);
                    // Drain everything queued before Close in compatible batches.
                    let remaining: VecDeque<WriterCommand> = {
                        let mut state = queue.inner.lock();
                        std::mem::take(&mut state.items)
                    };
                    let mut remaining = remaining;
                    while let Some(item) = remaining.pop_front() {
                        match item {
                            WriterCommand::Op { op, reply } => {
                                seen_keys.clear();
                                if let Some(key) = op_batch_key(&op) {
                                    seen_keys.insert(key);
                                }
                                ops.push(op);
                                replies.push(reply);
                                let _ = pop_compatible_ops(
                                    &mut remaining,
                                    &mut ops,
                                    &mut replies,
                                    &mut seen_keys,
                                    max_batch,
                                );
                                let _ = flush_batch(
                                    &mut conn,
                                    &mut ops,
                                    &mut replies,
                                    &mut prepared_buf,
                                    &metrics,
                                );
                            }
                            WriterCommand::Close { reply } => close_replies.push(reply),
                            WriterCommand::Purge { before_ms, reply } => {
                                let _ = reply.send(purge_age(&mut conn, before_ms));
                            }
                            WriterCommand::PurgeOverCap { reply } => {
                                let res = match max_bytes {
                                    Some(cap) => {
                                        purge_over_cap_batch(&mut conn, cap, page_size, false)
                                    }
                                    None => Ok(0),
                                };
                                let _ = reply.send(res);
                            }
                        }
                    }
                    break;
                }
                WriterCommand::Op { .. } => unreachable!(),
            }
            continue;
        }

        let flushed = ops.len();
        let res = flush_batch(
            &mut conn,
            &mut ops,
            &mut replies,
            &mut prepared_buf,
            &metrics,
        );
        prev_batch_size = flushed;
        last_commit_done = Some(Instant::now());
        if res.hit_full
            && let Some(cap) = max_bytes
        {
            emergency_purge_on_full(&mut conn, cap, page_size);
        }
        ops_since_checkpoint = ops_since_checkpoint.saturating_add(res.committed);
        batches_since_wal_check += 1;
        let wal_exceeded = batches_since_wal_check >= CHECKPOINT_WAL_CHECK_BATCHES && {
            batches_since_wal_check = 0;
            std::fs::metadata(&wal_path).is_ok_and(|m| m.len() >= CHECKPOINT_WAL_BYTES_THRESHOLD)
        };
        if ops_since_checkpoint >= CHECKPOINT_OP_THRESHOLD || wal_exceeded {
            ops_since_checkpoint = 0;
            checkpoint_notify.notify_one();
        }
    }

    // Run a clean TRUNCATE checkpoint and close DB + lock BEFORE waking close waiters.
    conn.wal_checkpoint_truncate();
    drop(conn);
    drop(lock);
    {
        let mut state = queue.inner.lock();
        state.exited = true;
        for item in state.items.drain(..) {
            if let WriterCommand::Close { reply } = item {
                close_replies.push(reply);
            }
        }
    }
    for reply in close_replies {
        let _ = reply.send(());
    }
}

#[cfg(test)]
pub(super) fn verify_on_path(path: &Path, op: JournalOp) -> Result<bool> {
    let mut conn = WriterConn::open(path, true, None, 4096)?;
    let prepared = prepare_op(op).map_err(|e| anyhow!(e))?;
    verify_prepared(&mut conn, &prepared).map_err(|e| anyhow!(e))
}

#[cfg(test)]
pub(super) fn apply_ops_for_test(path: &Path, ops: Vec<JournalOp>) -> Result<()> {
    let mut conn = WriterConn::open(path, false, None, 4096)?;
    let prepared: Vec<PreparedOp> = ops
        .into_iter()
        .map(prepare_op)
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| anyhow!(e))?;
    apply_batch(&mut conn, &prepared).map_err(|e| match e {
        Failure::Begin(s) | Failure::Statement(s) | Failure::Commit(s) => anyhow!(s),
    })
}
