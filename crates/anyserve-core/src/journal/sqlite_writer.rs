use std::borrow::Cow;
use std::collections::VecDeque;
use std::ffi::{CStr, CString, c_int};
use std::fs::File;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use libsqlite3_sys as ffi;
use parking_lot::{Condvar, Mutex};
use tokio::sync::{Notify, oneshot};

use super::{
    AcceptRecord, AttemptStartRecord, BatchKeyIndex, BatchMetrics, CommitOutcome, JournalOp,
    ROLE_INPUT, ROLE_OUTPUT, ROLE_PARAMS, StoredSpecRef, TerminalRecord, finish_batch, state_text,
};
use crate::error::RuntimeError;
use crate::runtime::api::{Object, WorkerRecord};

pub(super) const PURGE_BATCH: usize = 500;
const MAX_BYTES_PURGE_BATCH: usize = 32;
const MAX_BYTES_TARGET_PCT: u64 = 85;
const EMERGENCY_PURGE_MAX_BATCHES: usize = 64;

const COALESCE_TAIL_GAP: Duration = Duration::from_micros(60);
const COALESCE_MAX_WINDOW: Duration = Duration::from_micros(1_600);
const COALESCE_ACTIVE_WINDOW: Duration = Duration::from_millis(20);

const CHECKPOINT_OP_THRESHOLD: u64 = 2_000;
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
                writer_loop(
                    conn,
                    config,
                    thread_queue,
                    thread_metrics,
                    checkpoint_notify,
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

    async fn send_purge(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<usize>>) -> WriterCommand,
    ) -> Result<usize> {
        let (reply, receiver) = oneshot::channel();
        {
            let mut state = self.queue.inner.lock();
            if state.closed {
                return Err(anyhow!("journal is closed"));
            }
            let was_empty = state.items.is_empty();
            state.items.push_back(make(reply));
            if was_empty {
                self.queue.not_empty.notify_one();
            }
        }
        receiver.await.map_err(|_| anyhow!("journal is closed"))?
    }

    pub(super) async fn purge_age(&self, before_ms: u64) -> Result<usize> {
        self.send_purge(|reply| WriterCommand::Purge { before_ms, reply })
            .await
    }

    pub(super) async fn purge_over_cap(&self) -> Result<usize> {
        self.send_purge(|reply| WriterCommand::PurgeOverCap { reply })
            .await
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

struct RawDb {
    ptr: *mut ffi::sqlite3,
}

impl Drop for RawDb {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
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
    fn open(path: &Path) -> Result<Rc<Self>> {
        let c_path = path_to_cstring(path)?;
        let mut ptr = std::ptr::null_mut();
        let flags = ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE | ffi::SQLITE_OPEN_NOMUTEX;
        let code =
            unsafe { ffi::sqlite3_open_v2(c_path.as_ptr(), &mut ptr, flags, std::ptr::null()) };
        if code != ffi::SQLITE_OK {
            let msg = if !ptr.is_null() {
                let err = unsafe { sqlite_errmsg(ptr, code) };
                unsafe { ffi::sqlite3_close(ptr) };
                err
            } else {
                format!("SQLite open failed (code: {code})")
            };
            return Err(anyhow!("open SQLite writer {}: {msg}", path.display()));
        }
        Ok(Rc::new(Self { ptr }))
    }

    fn exec(&self, sql: &CStr) -> std::result::Result<(), String> {
        let mut errmsg = std::ptr::null_mut();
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
            let text = unsafe { CStr::from_ptr(errmsg).to_string_lossy().into_owned() };
            unsafe { ffi::sqlite3_free(errmsg.cast()) };
            format!("{text} (code: {code})")
        } else {
            self.last_error(code)
        };
        Err(msg)
    }

    fn prepare(self: &Rc<Self>, sql: &'static CStr) -> Result<PreparedStmt> {
        let mut stmt = std::ptr::null_mut();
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
        Ok(PreparedStmt {
            ptr: stmt,
            db: Rc::clone(self),
        })
    }

    fn changes(&self) -> i32 {
        unsafe { ffi::sqlite3_changes(self.ptr) }
    }

    fn in_autocommit(&self) -> bool {
        unsafe { ffi::sqlite3_get_autocommit(self.ptr) != 0 }
    }

    fn last_error(&self, code: i32) -> String {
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
    format!("{msg} (code: {})", if ext != 0 { ext } else { code })
}

struct PreparedStmt {
    ptr: *mut ffi::sqlite3_stmt,
    db: Rc<RawDb>,
}

impl Drop for PreparedStmt {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe { ffi::sqlite3_finalize(self.ptr) };
        }
    }
}

struct BoundStmt<'stmt, 'bind> {
    stmt: &'stmt mut PreparedStmt,
    _bound: PhantomData<&'bind [u8]>,
}

impl Drop for BoundStmt<'_, '_> {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_reset(self.stmt.ptr);
            ffi::sqlite3_clear_bindings(self.stmt.ptr);
        }
    }
}

struct StepRow<'a>(&'a PreparedStmt);

impl StepRow<'_> {
    fn read_i64_col(&self, col: c_int) -> i64 {
        unsafe { ffi::sqlite3_column_int64(self.0.ptr, col) }
    }

    fn read_text_col(&self, col: c_int) -> Option<String> {
        unsafe {
            if ffi::sqlite3_column_type(self.0.ptr, col) == ffi::SQLITE_NULL {
                return None;
            }
            let ptr = ffi::sqlite3_column_text(self.0.ptr, col);
            let len = ffi::sqlite3_column_bytes(self.0.ptr, col);
            if ptr.is_null() || len <= 0 {
                return Some(String::new());
            }
            Some(
                String::from_utf8_lossy(std::slice::from_raw_parts(ptr, len as usize)).into_owned(),
            )
        }
    }
}

impl PreparedStmt {
    fn bind<'stmt, 'bind>(&'stmt mut self) -> BoundStmt<'stmt, 'bind> {
        BoundStmt {
            stmt: self,
            _bound: PhantomData,
        }
    }

    fn exec_done(&mut self) -> std::result::Result<(), String> {
        self.bind().step_done()
    }
}

impl<'bind> BoundStmt<'_, 'bind> {
    fn check(&self, code: c_int) -> std::result::Result<(), String> {
        if code == ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(self.stmt.db.last_error(code))
        }
    }

    fn bind_i64(&mut self, idx: c_int, value: i64) -> std::result::Result<(), String> {
        self.check(unsafe { ffi::sqlite3_bind_int64(self.stmt.ptr, idx, value) })
    }

    fn bind_text(&mut self, idx: c_int, value: &'bind str) -> std::result::Result<(), String> {
        let (ptr, len) = if value.is_empty() {
            (c"".as_ptr(), 0)
        } else {
            let len = c_int::try_from(value.len())
                .map_err(|_| "text parameter exceeds SQLite length limit".to_string())?;
            (value.as_ptr().cast(), len)
        };
        self.check(unsafe {
            ffi::sqlite3_bind_text(self.stmt.ptr, idx, ptr, len, ffi::SQLITE_STATIC())
        })
    }

    fn bind_opt_text(
        &mut self,
        idx: c_int,
        value: Option<&'bind str>,
    ) -> std::result::Result<(), String> {
        match value {
            Some(s) => self.bind_text(idx, s),
            None => self.check(unsafe { ffi::sqlite3_bind_null(self.stmt.ptr, idx) }),
        }
    }

    fn bind_opt_blob(
        &mut self,
        idx: c_int,
        value: Option<&'bind [u8]>,
    ) -> std::result::Result<(), String> {
        let Some(value) = value else {
            return self.check(unsafe { ffi::sqlite3_bind_null(self.stmt.ptr, idx) });
        };
        let (ptr, len) = if value.is_empty() {
            (EMPTY_BLOB.as_ptr().cast(), 0)
        } else {
            let len = c_int::try_from(value.len())
                .map_err(|_| "blob parameter exceeds SQLite length limit".to_string())?;
            (value.as_ptr().cast(), len)
        };
        self.check(unsafe {
            ffi::sqlite3_bind_blob(self.stmt.ptr, idx, ptr, len, ffi::SQLITE_STATIC())
        })
    }

    fn step_row(&mut self) -> std::result::Result<Option<StepRow<'_>>, String> {
        match unsafe { ffi::sqlite3_step(self.stmt.ptr) } {
            ffi::SQLITE_ROW => Ok(Some(StepRow(self.stmt))),
            ffi::SQLITE_DONE => Ok(None),
            code => Err(self.stmt.db.last_error(code)),
        }
    }

    fn step_done(&mut self) -> std::result::Result<(), String> {
        while self.step_row()?.is_some() {}
        Ok(())
    }

    fn step_opt_i64(&mut self) -> std::result::Result<Option<i64>, String> {
        Ok(self.step_row()?.map(|r| r.read_i64_col(0)))
    }

    fn step_opt_string(&mut self) -> std::result::Result<Option<String>, String> {
        Ok(self.step_row()?.and_then(|r| r.read_text_col(0)))
    }

    fn query_strings(&mut self) -> std::result::Result<Vec<String>, String> {
        let mut out = Vec::new();
        while let Some(row) = self.step_row()? {
            if let Some(s) = row.read_text_col(0) {
                out.push(s);
            }
        }
        Ok(out)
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
    fn prepare(db: &Rc<RawDb>) -> Result<Self> {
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
                  SET attempt_count = attempt_count + 1, updated_at_ms = ?1,
                      last_attempt_id = COALESCE(?2, last_attempt_id),
                      last_worker_id = COALESCE(?3, last_worker_id)
                  WHERE job_id = ?4 AND state = 'queued'",
            )?,
            update_terminal: db.prepare(
                c"UPDATE journal_jobs
                  SET state = ?1, updated_at_ms = ?2, error_json = ?3, winning_lease_id = ?4,
                      result_digest = ?5, last_attempt_id = ?6, last_worker_id = ?7
                  WHERE job_id = ?8 AND state = 'queued'",
            )?,
            probe: db.prepare(c"UPDATE journal_meta SET value = value WHERE key = 'generation'")?,
            upsert_worker: db.prepare(
                c"INSERT INTO journal_workers (namespace, worker_id, record_json, updated_at_ms)
                  VALUES (?1, ?2, ?3, ?4)
                  ON CONFLICT(namespace, worker_id) DO UPDATE SET
                      record_json = excluded.record_json, updated_at_ms = excluded.updated_at_ms",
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
                  ORDER BY updated_at_ms ASC, job_id ASC LIMIT ?1",
            )?,
            delete_job_objects: db.prepare(c"DELETE FROM journal_objects WHERE job_id = ?1")?,
            delete_job: db.prepare(c"DELETE FROM journal_jobs WHERE job_id = ?1")?,
            pragma_page_count: db.prepare(c"PRAGMA page_count")?,
            pragma_freelist_count: db.prepare(c"PRAGMA freelist_count")?,
        })
    }
}

struct WriterConn {
    db: Rc<RawDb>,
    stmts: PreparedStmts,
}

impl WriterConn {
    fn open(path: &Path, full_sync: bool, max_bytes: Option<u64>, page_size: u64) -> Result<Self> {
        let db = RawDb::open(path)?;
        let sync_pragma = if full_sync {
            c"PRAGMA synchronous = FULL;"
        } else {
            c"PRAGMA synchronous = NORMAL;"
        };
        for pragma in [
            c"PRAGMA busy_timeout = 5000;",
            c"PRAGMA journal_mode = WAL;",
            sync_pragma,
            c"PRAGMA cache_size = -32768;",
            c"PRAGMA temp_store = MEMORY;",
            c"PRAGMA mmap_size = 67108864;",
            c"PRAGMA wal_autocheckpoint = 0;",
        ] {
            db.exec(pragma)
                .map_err(|e| anyhow!("configure SQLite {:?}: {e}", pragma))?;
        }
        if let Some(cap) = max_bytes {
            let max_pages = (cap / page_size).max(1);
            let pragma = CString::new(format!("PRAGMA max_page_count = {max_pages};"))
                .expect("ASCII pragma");
            db.exec(&pragma)
                .map_err(|e| anyhow!("configure SQLite max_page_count: {e}"))?;
        }
        let stmts = PreparedStmts::prepare(&db)?;
        Ok(Self { db, stmts })
    }

    fn rollback_if_active(&mut self) {
        if !self.db.in_autocommit() {
            let _ = self.stmts.rollback.exec_done();
        }
    }
}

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
    objects
        .iter()
        .map(|obj| {
            let meta = obj.metadata();
            if meta.is_empty() {
                Ok(Cow::Borrowed("{}"))
            } else {
                serde_json::to_string(meta)
                    .map(Cow::Owned)
                    .map_err(|e| e.to_string())
            }
        })
        .collect()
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
    for (idx, (object, meta_json)) in objects.iter().zip(meta_jsons).enumerate() {
        let (uri, content) = match object {
            Object::Inline { data, .. } => (None, Some(&data[..])),
            Object::Uri { uri, .. } => (Some(uri.as_str()), None),
        };
        let mut b = conn.stmts.insert_object.bind();
        b.bind_text(1, job_id)?;
        b.bind_text(2, role)?;
        b.bind_i64(3, idx as i64)?;
        b.bind_opt_text(4, uri)?;
        b.bind_opt_blob(5, content)?;
        b.bind_text(6, meta_json.as_ref())?;
        b.step_done()?;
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
            let (attempt_count, last_attempt, last_worker) = match &record.initial_attempt {
                Some(s) => (
                    1i64,
                    Some(s.attempt_id.as_str()),
                    Some(s.worker_id.as_str()),
                ),
                None => (0i64, None, None),
            };
            {
                let mut b = conn.stmts.insert_job.bind();
                b.bind_text(1, &record.job_id)?;
                b.bind_text(2, namespace)?;
                b.bind_text(3, &record.spec_hash)?;
                b.bind_text(4, spec_json)?;
                b.bind_i64(5, attempt_count)?;
                b.bind_i64(6, i64::from(record.max_attempts))?;
                b.bind_i64(7, record.created_at_ms as i64)?;
                b.bind_i64(8, record.created_at_ms as i64)?;
                b.bind_opt_text(9, last_attempt)?;
                b.bind_opt_text(10, last_worker)?;
                b.step_done()?;
            }
            insert_objects(
                conn,
                &record.job_id,
                ROLE_INPUT,
                &record.spec.inputs,
                input_meta_jsons,
            )?;
            if !record.spec.params.is_empty() {
                let mut b = conn.stmts.insert_object.bind();
                b.bind_text(1, &record.job_id)?;
                b.bind_text(2, ROLE_PARAMS)?;
                b.bind_i64(3, 0)?;
                b.bind_opt_text(4, None)?;
                b.bind_opt_blob(5, Some(&record.spec.params[..]))?;
                b.bind_text(6, "{}")?;
                b.step_done()?;
            }
        }
        PreparedOp::AttemptStart(r) => {
            {
                let mut b = conn.stmts.update_attempt_start.bind();
                b.bind_i64(1, r.at_ms as i64)?;
                b.bind_opt_text(2, r.attempt_id.as_deref())?;
                b.bind_opt_text(3, r.worker_id.as_deref())?;
                b.bind_text(4, &r.job_id)?;
                b.step_done()?;
            }
            if conn.db.changes() != 1 {
                return Err(format!("job '{}' is not open in the journal", r.job_id));
            }
        }
        PreparedOp::Terminal {
            record: r,
            error_json,
            output_meta_jsons,
        } => {
            {
                let mut b = conn.stmts.update_terminal.bind();
                b.bind_text(1, state_text(r.state))?;
                b.bind_i64(2, r.at_ms as i64)?;
                b.bind_opt_text(3, error_json.as_deref())?;
                b.bind_opt_text(4, r.winning_lease_id.as_deref())?;
                b.bind_opt_text(5, r.outcome_digest.as_deref())?;
                b.bind_opt_text(6, r.attempt_id.as_deref())?;
                b.bind_opt_text(7, r.worker_id.as_deref())?;
                b.bind_text(8, &r.job_id)?;
                b.step_done()?;
            }
            if conn.db.changes() != 1 {
                return Err(format!("job '{}' is not open in the journal", r.job_id));
            }
            insert_objects(conn, &r.job_id, ROLE_OUTPUT, &r.outputs, output_meta_jsons)?;
        }
        PreparedOp::Probe => conn.stmts.probe.exec_done()?,
        PreparedOp::WorkerUpsert {
            record,
            record_json,
        } => {
            let mut b = conn.stmts.upsert_worker.bind();
            b.bind_text(1, &record.namespace)?;
            b.bind_text(2, &record.worker_id)?;
            b.bind_text(3, record_json)?;
            b.bind_i64(4, record.updated_at_ms() as i64)?;
            b.step_done()?;
        }
        PreparedOp::WorkerForget {
            namespace,
            worker_id,
        } => {
            let mut b = conn.stmts.delete_worker.bind();
            b.bind_text(1, namespace)?;
            b.bind_text(2, worker_id)?;
            b.step_done()?;
        }
    }
    Ok(())
}

fn verify_prepared(conn: &mut WriterConn, op: &PreparedOp) -> std::result::Result<bool, String> {
    Ok(match op {
        PreparedOp::Accept { record, .. } => {
            let mut b = conn.stmts.verify_accept.bind();
            b.bind_text(1, &record.job_id)?;
            b.step_opt_i64()?.unwrap_or(0) > 0
        }
        PreparedOp::AttemptStart(r) => {
            let mut b = conn.stmts.verify_start.bind();
            b.bind_text(1, &r.job_id)?;
            b.step_opt_i64()?
                .is_some_and(|c| c >= i64::from(r.attempt_number))
        }
        PreparedOp::Terminal { record, .. } => {
            let mut b = conn.stmts.verify_terminal.bind();
            b.bind_text(1, &record.job_id)?;
            b.step_opt_string()?
                .is_some_and(|s| s == state_text(record.state))
        }
        PreparedOp::Probe => false,
        PreparedOp::WorkerUpsert {
            record,
            record_json,
        } => {
            let mut b = conn.stmts.verify_worker_upsert.bind();
            b.bind_text(1, &record.namespace)?;
            b.bind_text(2, &record.worker_id)?;
            b.step_opt_string()?
                .is_some_and(|stored| stored == *record_json)
        }
        PreparedOp::WorkerForget {
            namespace,
            worker_id,
        } => {
            let mut b = conn.stmts.verify_worker_forget.bind();
            b.bind_text(1, namespace)?;
            b.bind_text(2, worker_id)?;
            b.step_opt_i64()?.unwrap_or(1) == 0
        }
    })
}

enum Failure {
    Begin(String),
    Statement(String),
    Commit(String),
}

fn apply_batch(conn: &mut WriterConn, ops: &[PreparedOp]) -> std::result::Result<(), Failure> {
    conn.stmts
        .begin_immediate
        .exec_done()
        .map_err(Failure::Begin)?;
    for op in ops {
        if let Err(err) = apply_prepared_op(conn, op) {
            conn.rollback_if_active();
            return Err(Failure::Statement(err));
        }
    }
    if let Err(err) = conn.stmts.commit.exec_done() {
        conn.rollback_if_active();
        return Err(Failure::Commit(err));
    }
    Ok(())
}

fn resolve_commit_failure(
    conn: &mut WriterConn,
    ops: &[PreparedOp],
    error: &str,
) -> Vec<CommitOutcome> {
    ops.iter()
        .map(|op| match verify_prepared(conn, op) {
            Ok(true) => CommitOutcome::Committed,
            Ok(false) => CommitOutcome::RolledBack(error.to_string()),
            Err(verify_err) => CommitOutcome::Unknown(format!(
                "commit failed ({error}) and could not be verified: {verify_err}"
            )),
        })
        .collect()
}

fn commit_prepared_batch(conn: &mut WriterConn, ops: &[PreparedOp]) -> Option<Vec<CommitOutcome>> {
    match apply_batch(conn, ops) {
        Ok(()) => None,
        Err(Failure::Begin(error)) => Some(vec![CommitOutcome::RolledBack(error); ops.len()]),
        Err(Failure::Commit(error)) => Some(resolve_commit_failure(conn, ops, &error)),
        Err(Failure::Statement(error)) if ops.len() == 1 => {
            Some(vec![CommitOutcome::RolledBack(error)])
        }
        Err(Failure::Statement(_)) => Some(
            ops.iter()
                .map(|op| {
                    let single = std::slice::from_ref(op);
                    match apply_batch(conn, single) {
                        Ok(()) => CommitOutcome::Committed,
                        Err(Failure::Begin(e) | Failure::Statement(e)) => {
                            CommitOutcome::RolledBack(e)
                        }
                        Err(Failure::Commit(e)) => {
                            resolve_commit_failure(conn, single, &e).remove(0)
                        }
                    }
                })
                .collect(),
        ),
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
        .bind()
        .step_opt_i64()
        .map_err(|e| anyhow!("PRAGMA page_count: {e}"))?
        .unwrap_or(0);
    let freelist = conn
        .stmts
        .pragma_freelist_count
        .bind()
        .step_opt_i64()
        .map_err(|e| anyhow!("PRAGMA freelist_count: {e}"))?
        .unwrap_or(0);
    Ok(u64::try_from(page_count.saturating_sub(freelist).max(0))
        .unwrap_or(0)
        .saturating_mul(page_size))
}

fn run_purge_tx(
    conn: &mut WriterConn,
    label: &str,
    select: impl FnOnce(&mut WriterConn) -> std::result::Result<Vec<String>, String>,
) -> Result<usize> {
    conn.stmts
        .begin_immediate
        .exec_done()
        .map_err(|e| anyhow!("begin {label} tx: {e}"))?;
    let res = (|| -> std::result::Result<usize, String> {
        let removed = select(conn)?;
        if removed.is_empty() {
            return Ok(0);
        }
        for job_id in &removed {
            let mut b = conn.stmts.delete_job_objects.bind();
            b.bind_text(1, job_id)?;
            b.step_done()?;
        }
        for job_id in &removed {
            let mut b = conn.stmts.delete_job.bind();
            b.bind_text(1, job_id)?;
            b.step_done()?;
        }
        Ok(removed.len())
    })();
    match res {
        Ok(0) => {
            conn.rollback_if_active();
            Ok(0)
        }
        Ok(count) => {
            conn.stmts
                .commit
                .exec_done()
                .map_err(|e| anyhow!("commit {label} tx: {e}"))?;
            let _ = conn.db.exec(c"PRAGMA wal_checkpoint(PASSIVE);");
            Ok(count)
        }
        Err(err) => {
            conn.rollback_if_active();
            Err(anyhow!("{label}: {err}"))
        }
    }
}

fn purge_age(conn: &mut WriterConn, before_ms: u64) -> Result<usize> {
    run_purge_tx(conn, "purge journal", |conn| {
        let mut b = conn.stmts.select_purge_age.bind();
        b.bind_i64(1, before_ms as i64)?;
        b.bind_i64(2, PURGE_BATCH as i64)?;
        b.query_strings()
    })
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
    run_purge_tx(conn, "purge journal over cap", |conn| {
        let mut b = conn.stmts.select_purge_oldest.bind();
        b.bind_i64(1, MAX_BYTES_PURGE_BATCH as i64)?;
        b.query_strings()
    })
}

fn flush_batch(
    conn: &mut WriterConn,
    raw_ops: &mut Vec<JournalOp>,
    replies: &mut Vec<oneshot::Sender<CommitOutcome>>,
    prepared_buf: &mut Vec<PreparedOp>,
    metrics: &BatchMetrics,
) -> (u64, bool) {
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
            let valid = (!prepared_buf.is_empty())
                .then(|| commit_prepared_batch(conn, prepared_buf))
                .flatten();
            let mut valid_iter = valid.map(IntoIterator::into_iter);
            let mut err_iter = errors.into_iter().peekable();
            Some(
                (0..total)
                    .map(|i| {
                        if err_iter.peek().is_some_and(|(idx, _)| *idx == i) {
                            CommitOutcome::RolledBack(err_iter.next().expect("peeked").1)
                        } else {
                            valid_iter
                                .as_mut()
                                .and_then(Iterator::next)
                                .unwrap_or(CommitOutcome::Committed)
                        }
                    })
                    .collect(),
            )
        }
    };
    prepared_buf.clear();
    let elapsed = started.elapsed();
    let batch_len = replies.len();
    let (committed, hit_full) = match &outcomes {
        None => (batch_len as u64, false),
        Some(list) => list.iter().fold((0u64, false), |(c, full), o| match o {
            CommitOutcome::Committed => (c + 1, full),
            CommitOutcome::RolledBack(r) if is_sqlite_full(r) => (c, true),
            _ => (c, full),
        }),
    };
    finish_batch(metrics, replies.drain(..), outcomes, elapsed);
    (committed, hit_full)
}

fn pop_compatible_ops(
    items: &mut VecDeque<WriterCommand>,
    ops: &mut Vec<JournalOp>,
    replies: &mut Vec<oneshot::Sender<CommitOutcome>>,
    seen_keys: &mut BatchKeyIndex,
    max_batch: usize,
) -> bool {
    while ops.len() < max_batch {
        let Some(WriterCommand::Op { op, .. }) = items.front() else {
            return !items.is_empty();
        };
        if !seen_keys.try_admit(ops, op) {
            return true;
        }
        let Some(WriterCommand::Op { op, reply }) = items.pop_front() else {
            unreachable!()
        };
        ops.push(op);
        replies.push(reply);
    }
    false
}

fn handle_purge_cmd(
    conn: &mut WriterConn,
    cmd: WriterCommand,
    max_bytes: Option<u64>,
    page_size: u64,
) {
    match cmd {
        WriterCommand::Purge { before_ms, reply } => {
            let _ = reply.send(purge_age(conn, before_ms));
        }
        WriterCommand::PurgeOverCap { reply } => {
            let res = max_bytes.map_or(Ok(0), |cap| {
                purge_over_cap_batch(conn, cap, page_size, false)
            });
            let _ = reply.send(res);
        }
        _ => unreachable!(),
    }
}

fn writer_loop(
    mut conn: WriterConn,
    config: SqliteWriterConfig,
    queue: Arc<SharedQueue>,
    metrics: Arc<BatchMetrics>,
    checkpoint_notify: Arc<Notify>,
    lock: File,
) {
    let max_batch = config.max_batch.max(1);
    let (max_bytes, page_size) = (config.max_bytes, config.page_size);
    let mut wal_path = config.path.into_os_string();
    wal_path.push("-wal");
    let wal_path = PathBuf::from(wal_path);
    let mut ops = Vec::with_capacity(max_batch);
    let mut replies = Vec::with_capacity(max_batch);
    let mut prepared_buf = Vec::with_capacity(max_batch);
    let mut seen_keys = BatchKeyIndex::with_capacity(max_batch);
    let (mut prev_batch_size, mut ops_since_cp, mut batches_since_wal_check) = (0usize, 0u64, 0u64);
    let mut last_commit_done: Option<Instant> = None;
    let mut close_replies = Vec::new();

    loop {
        let next = {
            let mut state = queue.inner.lock();
            while state.items.is_empty() && !state.closed {
                queue.not_empty.wait(&mut state);
            }
            match state.items.pop_front() {
                None => break,
                Some(WriterCommand::Op { op, reply }) => {
                    seen_keys.clear();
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
                WriterCommand::Close { reply } => {
                    close_replies.push(reply);
                    let mut remaining = std::mem::take(&mut queue.inner.lock().items);
                    while let Some(item) = remaining.pop_front() {
                        match item {
                            WriterCommand::Op { op, reply } => {
                                seen_keys.clear();
                                ops.push(op);
                                replies.push(reply);
                                pop_compatible_ops(
                                    &mut remaining,
                                    &mut ops,
                                    &mut replies,
                                    &mut seen_keys,
                                    max_batch,
                                );
                                flush_batch(
                                    &mut conn,
                                    &mut ops,
                                    &mut replies,
                                    &mut prepared_buf,
                                    &metrics,
                                );
                            }
                            WriterCommand::Close { reply } => close_replies.push(reply),
                            other => handle_purge_cmd(&mut conn, other, max_bytes, page_size),
                        }
                    }
                    break;
                }
                other => handle_purge_cmd(&mut conn, other, max_bytes, page_size),
            }
            continue;
        }

        let flushed = ops.len();
        let (committed, hit_full) = flush_batch(
            &mut conn,
            &mut ops,
            &mut replies,
            &mut prepared_buf,
            &metrics,
        );
        prev_batch_size = flushed;
        last_commit_done = Some(Instant::now());
        if hit_full && let Some(cap) = max_bytes {
            for i in 0..EMERGENCY_PURGE_MAX_BATCHES {
                if !matches!(purge_over_cap_batch(&mut conn, cap, page_size, i == 0), Ok(n) if n > 0)
                {
                    break;
                }
            }
        }
        ops_since_cp = ops_since_cp.saturating_add(committed);
        batches_since_wal_check += 1;
        let wal_exceeded = batches_since_wal_check >= CHECKPOINT_WAL_CHECK_BATCHES && {
            batches_since_wal_check = 0;
            std::fs::metadata(&wal_path).is_ok_and(|m| m.len() >= CHECKPOINT_WAL_BYTES_THRESHOLD)
        };
        if ops_since_cp >= CHECKPOINT_OP_THRESHOLD || wal_exceeded {
            ops_since_cp = 0;
            checkpoint_notify.notify_one();
        }
    }

    let _ = conn.db.exec(c"PRAGMA wal_checkpoint(TRUNCATE);");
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
