//! Dual-backend (`SqliteJournal` + `PgJournal`) and PostgreSQL failover/fencing tests.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyserve_client::execution::{Attempt as ClientAttempt, WorkerSession};
use anyserve_proto::v2 as pb;
use anyserve_proto::v2::client_server::ClientServer;
use bytes::Bytes;
use futures::StreamExt;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use super::PgJournal;
use crate::client_service::ClientGrpcService;
use crate::journal::{AcceptRecord, CommitOutcome, JournalBackend, JournalOp};
use crate::runtime::Runtime;
use crate::runtime::api::*;
use crate::worker_service::WorkerGrpcService;

const TIMEOUT: Duration = Duration::from_secs(15);

struct GrpcHarness {
    runtime: Runtime,
    endpoint: String,
    _stop: tokio::sync::oneshot::Sender<()>,
}

async fn start_grpc(runtime: Runtime) -> GrpcHarness {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let client = ClientServer::new(ClientGrpcService::new(runtime.clone()));
    let worker = WorkerGrpcService::server(runtime.clone());
    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(client)
            .add_service(worker)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                let _ = rx.await;
            })
            .await;
    });
    GrpcHarness {
        runtime,
        endpoint: format!("http://{addr}"),
        _stop: tx,
    }
}

struct TestSchema {
    url: String,
    schema: String,
}

impl TestSchema {
    async fn create(prefix: &str) -> Self {
        let url = std::env::var("ANYSERVE_TEST_POSTGRES_URL")
            .expect("ANYSERVE_TEST_POSTGRES_URL must be set for ignored postgres_ tests");
        let schema = format!(
            "as_{prefix}_{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        );
        Self { url, schema }
    }

    fn journal_config(&self, lease_ms: u64, poll_ms: u64) -> JournalConfig {
        let mut cfg = JournalConfig::postgres(self.url.clone());
        let pg = cfg.postgres.as_mut().unwrap();
        pg.schema = self.schema.clone();
        pg.lease_duration = Duration::from_millis(lease_ms);
        pg.poll_interval = Duration::from_millis(poll_ms);
        pg.max_connections = 4;
        cfg
    }

    async fn drop_schema(&self) {
        if let Ok(pool) = PgPoolOptions::new()
            .max_connections(1)
            .connect(&self.url)
            .await
        {
            let _ = sqlx::query(&format!(
                "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
                self.schema
            ))
            .execute(&pool)
            .await;
            pool.close().await;
        }
    }
}

fn durable_spec(interface: &str, payload: &[u8]) -> JobSpec {
    let mut spec = JobSpec::default();
    spec.demand.interface = interface.to_string();
    spec.policy.durability = Some(Durability::Durable);
    spec.inputs
        .push(Object::inline(Bytes::copy_from_slice(payload)));
    spec
}

async fn spawn_echo_worker(
    endpoint: &str,
    worker_id: &str,
    interface: &str,
) -> tokio::task::JoinHandle<()> {
    let mut session = WorkerSession::connect(
        endpoint,
        None,
        pb::Hello {
            worker_id: worker_id.to_string(),
            interfaces: vec![interface.to_string()],
            max_concurrency: 4,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let welcome = match session.messages.message().await.unwrap().unwrap().msg {
        Some(pb::server_message::Msg::Welcome(w)) => w,
        other => panic!("expected Welcome, got {other:?}"),
    };
    let limits = welcome.limits.unwrap();
    let hb = Duration::from_millis(u64::from(welcome.heartbeat_timeout_ms));
    tokio::spawn(async move {
        while let Ok(Some(msg)) = session.messages.message().await {
            let Some(pb::server_message::Msg::Assign(assign)) = msg.msg else {
                continue;
            };
            let mut attempt = ClientAttempt::open(&mut session.data, &assign, &limits, hb)
                .await
                .unwrap();
            let data = assign
                .inline_inputs
                .first()
                .and_then(|o| match &o.body {
                    Some(pb::object::Body::Inline(d)) => Some(d.clone()),
                    _ => None,
                })
                .unwrap_or_default();
            let _ = attempt
                .finish(
                    &[pb::Object {
                        body: Some(pb::object::Body::Inline(data)),
                        ..Default::default()
                    }],
                    pb::finish::Outcome::Succeeded(pb::Succeeded {}),
                )
                .await;
            let _ = session
                .control
                .send(pb::WorkerMessage {
                    msg: Some(pb::worker_message::Msg::Credit(pb::Credit {
                        free_slots: 4,
                    })),
                })
                .await;
        }
    })
}

async fn wait_succeeded(runtime: &Runtime, job_id: &str) -> JobView {
    tokio::time::timeout(TIMEOUT, async {
        let mut stream = runtime.watch(job_id, 0).unwrap();
        while let Some(ev) = stream.next().await {
            if let EventKind::Finished { state, error, .. } = ev.unwrap().kind {
                assert_eq!(state, JobState::Succeeded, "job {job_id} failed: {error:?}");
                break;
            }
        }
        runtime.get_job(job_id, true).await.unwrap()
    })
    .await
    .unwrap()
}

async fn run_unified_backend_suite(make_journal: impl Fn() -> JournalConfig) {
    let config = || RuntimeConfig {
        journal: Some(make_journal()),
        max_terminal_jobs: 4,
        ..Default::default()
    };

    // 1. Submit while no worker is connected, then restart and verify recovery.
    let rt1 = Runtime::start(config()).await.unwrap();
    for i in 0..4 {
        let out = rt1
            .submit(SubmitRequest {
                job_id: Some(format!("rec-{i}")),
                spec: durable_spec("echo.v1", format!("payload-{i}").as_bytes()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(out.created);
    }
    rt1.shutdown().await;

    let rt2 = Runtime::start(config()).await.unwrap();
    let harness = start_grpc(rt2.clone()).await;
    let worker = spawn_echo_worker(&harness.endpoint, "w1", "echo.v1").await;
    for i in 0..4 {
        let view = wait_succeeded(&harness.runtime, &format!("rec-{i}")).await;
        assert_eq!(
            view.outputs.unwrap()[0],
            Object::inline(format!("payload-{i}"))
        );
    }
    worker.abort();
    harness.runtime.shutdown().await;
}

#[tokio::test]
async fn sqlite_unified_backend_scheduling_and_recovery_suite() {
    let dir = std::env::temp_dir().join(format!("anyserve-unified-{}", uuid::Uuid::new_v4()));
    let path: PathBuf = dir.join("journal.sqlite");
    run_unified_backend_suite(|| JournalConfig::new(&path)).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[ignore = "requires ANYSERVE_TEST_POSTGRES_URL"]
async fn postgres_unified_backend_scheduling_and_recovery_suite() {
    let schema = TestSchema::create("unified").await;
    run_unified_backend_suite(|| schema.journal_config(5_000, 50)).await;
    schema.drop_schema().await;
}

#[tokio::test]
#[ignore = "requires ANYSERVE_TEST_POSTGRES_URL"]
async fn postgres_standby_gate_and_graceful_relinquish_takeover() {
    let schema = TestSchema::create("takeover").await;
    let cfg = || RuntimeConfig {
        journal: Some(schema.journal_config(3_000, 50)),
        ..Default::default()
    };
    let r1 = Runtime::start(cfg()).await.unwrap();
    let r2 = Runtime::start(cfg()).await.unwrap();
    assert!(r1.is_leader_active() && !r2.is_leader_active());
    assert!(r2.ensure_active_leader().is_err());

    let mut sub = r2.subscribe_leadership();
    r1.shutdown().await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !*sub.borrow_and_update() {
            sub.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(r2.is_leader_active() && r2.generation() > 1);
    r2.shutdown().await;
    schema.drop_schema().await;
}

#[tokio::test]
#[ignore = "requires ANYSERVE_TEST_POSTGRES_URL"]
async fn postgres_stalled_leader_fenced_on_single_statement_write_and_exits() {
    let schema = TestSchema::create("fence").await;
    let cfg = schema.journal_config(800, 50);
    let j1 = PgJournal::open_concrete(&cfg).await.unwrap();
    let l1 = j1.try_acquire_leadership().await.unwrap().unwrap();
    j1.set_pause_renewal(true);

    let j2 = PgJournal::open_concrete(&cfg).await.unwrap();
    let l2 = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if let Some(l) = j2.try_acquire_leadership().await.unwrap() {
                return l;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(l2.term > l1.term);

    let rx = j1.enqueue(l1.term, JournalOp::Probe).unwrap();
    assert!(matches!(rx.await.unwrap(), CommitOutcome::Fenced(_)));
    l2.lease.relinquish().await;
    j1.close().await;
    j2.close().await;
    schema.drop_schema().await;
}

#[tokio::test]
#[ignore = "requires ANYSERVE_TEST_POSTGRES_URL"]
async fn postgres_for_key_share_does_not_starve_lease_renewal_and_blocks_takeover_until_commit() {
    let schema = TestSchema::create("lock_matrix").await;
    let cfg = schema.journal_config(2_000, 50);
    let j1 = PgJournal::open_concrete(&cfg).await.unwrap();
    let l1 = j1.try_acquire_leadership().await.unwrap().unwrap();

    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect(&schema.url)
        .await
        .unwrap();
    let set_path = format!("SET LOCAL search_path = \"{}\", pg_catalog", schema.schema);

    let mut tx_writer = pool.begin().await.unwrap();
    sqlx::query(&set_path)
        .execute(&mut *tx_writer)
        .await
        .unwrap();
    let locked: Option<i32> =
        sqlx::query_scalar("SELECT 1 FROM scheduler_lease WHERE id = 1 FOR KEY SHARE")
            .fetch_optional(&mut *tx_writer)
            .await
            .unwrap();
    assert_eq!(locked, Some(1));

    // Renewal (FOR NO KEY UPDATE) must not block on FOR KEY SHARE.
    let mut tx_renew = pool.begin().await.unwrap();
    sqlx::query(&set_path)
        .execute(&mut *tx_renew)
        .await
        .unwrap();
    sqlx::query("SET LOCAL lock_timeout = '300ms'")
        .execute(&mut *tx_renew)
        .await
        .unwrap();
    let updated = sqlx::query(
        "UPDATE scheduler_lease SET expires_at = clock_timestamp() + interval '5 seconds' WHERE id = 1",
    )
    .execute(&mut *tx_renew)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    tx_renew.commit().await.unwrap();

    // Takeover (FOR UPDATE) must block while FOR KEY SHARE is held.
    let mut tx_takeover = pool.begin().await.unwrap();
    sqlx::query(&set_path)
        .execute(&mut *tx_takeover)
        .await
        .unwrap();
    sqlx::query("SET LOCAL lock_timeout = '150ms'")
        .execute(&mut *tx_takeover)
        .await
        .unwrap();
    assert!(
        sqlx::query_scalar::<_, i64>(
            "SELECT generation FROM scheduler_lease WHERE id = 1 FOR UPDATE",
        )
        .fetch_one(&mut *tx_takeover)
        .await
        .is_err()
    );
    let _ = tx_takeover.rollback().await;

    tx_writer.commit().await.unwrap();
    pool.close().await;
    l1.lease.relinquish().await;
    j1.close().await;
    schema.drop_schema().await;
}

#[tokio::test]
#[ignore = "requires ANYSERVE_TEST_POSTGRES_URL"]
async fn postgres_v6_shards_isolate_leases_and_durable_rows() {
    let schema = TestSchema::create("v6_shards").await;
    let make_cfg = |shard_id| {
        let mut cfg = schema.journal_config(3_000, 50);
        let pg = cfg.postgres.as_mut().unwrap();
        pg.shard_count = 2;
        pg.shard_id = shard_id;
        cfg
    };
    let (cfg0, cfg1) = (make_cfg(0), make_cfg(1));
    let (j0, j1) = tokio::join!(
        PgJournal::open_concrete(&cfg0),
        PgJournal::open_concrete(&cfg1),
    );
    let (j0, j1) = (j0.unwrap(), j1.unwrap());
    let (l0, l1) = (
        j0.try_acquire_leadership().await.unwrap().unwrap(),
        j1.try_acquire_leadership().await.unwrap().unwrap(),
    );
    for (j, l, sid) in [(&j0, &l0, 0u32), (&j1, &l1, 1u32)] {
        let ns = (0..1000)
            .map(|i| format!("t-{i}"))
            .find(|n| crate::sharding::shard_of(n, 2) == sid)
            .unwrap();
        let job_id = crate::runtime::identity::encode_scoped_id(&ns, "job-1");
        let rx = j
            .enqueue(
                l.term,
                JournalOp::Accept(Box::new(AcceptRecord {
                    job_id: job_id.clone(),
                    spec_hash: format!("h-{sid}"),
                    spec: Arc::new(JobSpec::default()),
                    max_attempts: 1,
                    created_at_ms: crate::now_ms(),
                    initial_attempt: None,
                })),
            )
            .unwrap();
        assert_eq!(rx.await.unwrap(), CommitOutcome::Committed);
        assert_eq!(
            j.spec_hash(&job_id).await.unwrap(),
            Some(format!("h-{sid}"))
        );
    }
    l0.lease.relinquish().await;
    l1.lease.relinquish().await;
    j0.close().await;
    j1.close().await;
    schema.drop_schema().await;
}
