//! Single-leader PostgreSQL journal backend.
//!
//! Only the active leader holding `scheduler_lease` mutates durable state.
//! Every write batch executes as a single implicit-transaction SQL statement
//! (`WITH lease AS (... FOR SHARE), ... UNNEST(...)`) in one round-trip so a
//! stalled or crashed leader never holds an open interactive transaction across
//! network waits.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use futures::TryStreamExt;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPoolOptions};
use sqlx::{Connection, PgPool, Postgres as Pg, QueryBuilder, Row};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot, watch};

use crate::error::RuntimeError;
use crate::journal::{
    BoxFuture, CommitOutcome, JournalBackend, JournalOp, Leadership, LeaseDeadline, LeaseHandle,
    MAX_RECOVERED_WORKERS, Recovery, StoredJob, StoredJobPreview, StoredSpecRef, TerminalRecovery,
    decode_worker_records, job_from_row, lease_clock_nanos, lease_safety_margin, metadata_to_json,
    object_from_row, state_text,
};
use crate::runtime::api::{
    INSPECTION_PREVIEW_BYTES, JobState, JournalConfig, JournalStats, Object, ObjectPreview,
    PostgresConfig,
};
use crate::runtime::events::{ByteBudget, Permit, budgeted_bytes};
use crate::runtime::identity::{decode_scoped_id, encode_scoped_id};

const SCHEMA_VERSION: i64 = 5;
const SHARDED_SCHEMA_VERSION: i64 = 6;
const RECOVERY_BATCH: i64 = 256;
const PURGE_BATCH: i64 = 500;
const LEADER_ENDPOINT_CACHE_TTL: Duration = Duration::from_millis(500);

const MIGRATE_V3_TO_V4_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS workers (
    namespace TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    record_json TEXT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (namespace, worker_id)
);
CREATE INDEX IF NOT EXISTS workers_updated
    ON workers(updated_at_ms DESC);
INSERT INTO cluster_schema VALUES (4) ON CONFLICT DO NOTHING;
"#;

const MIGRATE_V4_TO_V5_SQL: &str = r#"
ALTER TABLE scheduler_lease
    ADD COLUMN IF NOT EXISTS advertise_endpoint TEXT;
CREATE TABLE IF NOT EXISTS cluster_settings (
    id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    settings_json TEXT NOT NULL,
    updated_at_ms BIGINT NOT NULL
);
INSERT INTO cluster_schema VALUES (5) ON CONFLICT DO NOTHING;
"#;

const MIGRATE_V5_TO_V6_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS cluster_config (
    id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    shard_count INT NOT NULL CHECK (shard_count >= 1 AND shard_count <= 1024),
    hash_algorithm TEXT NOT NULL DEFAULT 'xxhash3_64',
    resharding_state TEXT NOT NULL DEFAULT 'ready'
        CHECK (resharding_state IN ('ready', 'resharding')),
    updated_at_ms BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS cluster_nodes (
    node_id TEXT PRIMARY KEY,
    advertise_endpoint TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'draining')),
    last_heartbeat_at TIMESTAMPTZ NOT NULL
);
ALTER TABLE scheduler_lease DROP CONSTRAINT IF EXISTS scheduler_lease_id_check;
ALTER TABLE scheduler_lease ALTER COLUMN id DROP DEFAULT;
ALTER TABLE scheduler_lease RENAME COLUMN id TO shard_id;
ALTER TABLE scheduler_lease ALTER COLUMN shard_id TYPE INT;
ALTER TABLE scheduler_lease
    ADD COLUMN IF NOT EXISTS acquired_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    ADD COLUMN IF NOT EXISTS handoff_target TEXT,
    ADD COLUMN IF NOT EXISTS handoff_until TIMESTAMPTZ;
UPDATE scheduler_lease
SET shard_id = 0,
    generation = generation + 1,
    expires_at = clock_timestamp() - interval '1 millisecond',
    acquired_at = clock_timestamp(),
    handoff_target = NULL,
    handoff_until = NULL
WHERE shard_id = 1;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS shard_id INT NOT NULL DEFAULT 0;
ALTER TABLE workers ADD COLUMN IF NOT EXISTS shard_id INT NOT NULL DEFAULT 0;
ALTER TABLE cluster_settings ALTER COLUMN settings_json DROP NOT NULL;
ALTER TABLE cluster_settings ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1;
INSERT INTO cluster_settings (id, settings_json, version, updated_at_ms)
VALUES (1, NULL, 1, 0)
ON CONFLICT (id) DO NOTHING;
CREATE INDEX IF NOT EXISTS jobs_shard_recovery
    ON jobs(shard_id, created_at_ms, job_id)
    WHERE state = 'queued';
CREATE INDEX IF NOT EXISTS jobs_shard_retention
    ON jobs(shard_id, updated_at_ms)
    WHERE state IN ('succeeded', 'failed', 'cancelled');
CREATE INDEX IF NOT EXISTS workers_shard
    ON workers(shard_id, updated_at_ms DESC);
DROP INDEX IF EXISTS jobs_recovery;
DROP INDEX IF EXISTS jobs_retention;
INSERT INTO cluster_schema VALUES (6) ON CONFLICT DO NOTHING;
"#;

const SAVE_CLUSTER_SETTINGS_SQL: &str = r#"
WITH lease AS (
    SELECT 1 AS ok
    FROM scheduler_lease
    WHERE id = 1
      AND holder_id = $1
      AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
),
upserted AS (
    INSERT INTO cluster_settings (id, settings_json, updated_at_ms)
    SELECT 1, $3, $4
    WHERE EXISTS (SELECT 1 FROM lease)
    ON CONFLICT (id) DO UPDATE SET
        settings_json = EXCLUDED.settings_json,
        updated_at_ms = EXCLUDED.updated_at_ms
    RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM lease) AS lease_ok
"#;

const DELETE_CLUSTER_SETTINGS_SQL: &str = r#"
WITH lease AS (
    SELECT 1 AS ok
    FROM scheduler_lease
    WHERE id = 1
      AND holder_id = $1
      AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
),
deleted AS (
    DELETE FROM cluster_settings
    WHERE id = 1
      AND EXISTS (SELECT 1 FROM lease)
    RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM lease) AS lease_ok
"#;

const SAVE_CLUSTER_SETTINGS_SHARDED_SQL: &str = r#"
WITH lease AS (
    SELECT 1 AS ok
    FROM scheduler_lease
    WHERE shard_id = $5
      AND holder_id = $1
      AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
), upserted AS (
    INSERT INTO cluster_settings (id, settings_json, updated_at_ms, version)
    SELECT 1, $3, $4, 1
    WHERE EXISTS (SELECT 1 FROM lease)
    ON CONFLICT (id) DO UPDATE SET
        settings_json = EXCLUDED.settings_json,
        updated_at_ms = EXCLUDED.updated_at_ms,
        version = cluster_settings.version + 1
    RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM lease) AS lease_ok
"#;

const CLEAR_CLUSTER_SETTINGS_SHARDED_SQL: &str = r#"
WITH lease AS (
    SELECT 1 AS ok
    FROM scheduler_lease
    WHERE shard_id = $3
      AND holder_id = $1
      AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
), cleared AS (
    UPDATE cluster_settings
    SET settings_json = NULL,
        updated_at_ms = $4,
        version = version + 1
    WHERE id = 1 AND EXISTS (SELECT 1 FROM lease)
    RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM lease) AS lease_ok
"#;

const SAVE_CLUSTER_SETTINGS_CAS_SQL: &str = r#"
WITH lease AS (
    SELECT 1 AS ok FROM scheduler_lease
    WHERE shard_id = $5 AND holder_id = $1 AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
), upserted AS (
    INSERT INTO cluster_settings (id, settings_json, updated_at_ms, version)
    SELECT 1, $3, $4, 1 WHERE EXISTS (SELECT 1 FROM lease)
    ON CONFLICT (id) DO UPDATE SET
        settings_json = EXCLUDED.settings_json,
        updated_at_ms = EXCLUDED.updated_at_ms,
        version = cluster_settings.version + 1
    WHERE $6::bigint IS NULL OR cluster_settings.version = $6
    RETURNING version
)
SELECT EXISTS (SELECT 1 FROM lease) AS lease_ok,
       (SELECT version FROM upserted) AS version
"#;

const CLEAR_CLUSTER_SETTINGS_CAS_SQL: &str = r#"
WITH lease AS (
    SELECT 1 AS ok FROM scheduler_lease
    WHERE shard_id = $3 AND holder_id = $1 AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
), cleared AS (
    UPDATE cluster_settings
    SET settings_json = NULL, updated_at_ms = $4, version = version + 1
    WHERE id = 1 AND ($5::bigint IS NULL OR version = $5)
      AND EXISTS (SELECT 1 FROM lease)
    RETURNING version
)
SELECT EXISTS (SELECT 1 FROM lease) AS lease_ok,
       (SELECT version FROM cleared) AS version
"#;

const BATCH_WRITE_SQL: &str = r#"
WITH lease AS (
    SELECT 1 AS ok
    FROM scheduler_lease
    WHERE id = 1
      AND holder_id = $1
      AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
),
ins_jobs AS (
    INSERT INTO jobs (
        job_id, namespace, state, spec_hash, spec_json,
        attempt_count, max_attempts, created_at_ms, updated_at_ms
    )
    SELECT u.job_id, u.namespace, 'queued', u.spec_hash, u.spec_json,
           0, u.max_attempts, u.created_at_ms, u.created_at_ms
    FROM UNNEST(
        $3::text[], $4::text[], $5::text[], $6::text[], $7::bigint[], $8::bigint[]
    ) AS u(job_id, namespace, spec_hash, spec_json, max_attempts, created_at_ms)
    WHERE EXISTS (SELECT 1 FROM lease)
    RETURNING job_id
),
upd_starts AS (
    UPDATE jobs AS j
    SET attempt_count = j.attempt_count + 1,
        updated_at_ms = u.at_ms,
        last_attempt_id = COALESCE(u.attempt_id, j.last_attempt_id),
        last_worker_id = COALESCE(u.worker_id, j.last_worker_id)
    FROM UNNEST(
        $9::text[], $10::bigint[], $11::text[], $12::text[]
    ) AS u(job_id, at_ms, attempt_id, worker_id)
    WHERE EXISTS (SELECT 1 FROM lease)
      AND j.job_id = u.job_id
      AND j.state = 'queued'
    RETURNING j.job_id
),
upd_terms AS (
    UPDATE jobs AS j
    SET state = u.state,
        updated_at_ms = u.at_ms,
        error_json = u.error_json,
        winning_lease_id = u.winning_lease_id,
        result_digest = u.result_digest,
        last_attempt_id = u.attempt_id,
        last_worker_id = u.worker_id
    FROM UNNEST(
        $13::text[], $14::text[], $15::bigint[], $16::text[],
        $17::text[], $18::text[], $19::text[], $20::text[]
    ) AS u(job_id, state, at_ms, error_json, winning_lease_id, result_digest, attempt_id, worker_id)
    WHERE EXISTS (SELECT 1 FROM lease)
      AND j.job_id = u.job_id
      AND j.state = 'queued'
    RETURNING j.job_id
),
ins_objs AS (
    INSERT INTO objects (job_id, role, idx, uri, content, metadata_json)
    SELECT o.job_id, o.role, o.idx, o.uri, o.content, o.metadata_json
    FROM UNNEST(
        $21::text[], $22::text[], $23::bigint[], $24::text[], $25::bytea[], $26::text[]
    ) AS o(job_id, role, idx, uri, content, metadata_json)
    WHERE EXISTS (SELECT 1 FROM lease)
      AND (
          o.role IN ('input', 'params')
          OR EXISTS (SELECT 1 FROM upd_terms ut WHERE ut.job_id = o.job_id)
      )
    RETURNING 1
),
ups_workers AS (
    INSERT INTO workers (namespace, worker_id, record_json, updated_at_ms)
    SELECT u.namespace, u.worker_id, u.record_json, u.updated_at_ms
    FROM UNNEST(
        $27::text[], $28::text[], $29::text[], $30::bigint[]
    ) AS u(namespace, worker_id, record_json, updated_at_ms)
    WHERE EXISTS (SELECT 1 FROM lease)
    ON CONFLICT (namespace, worker_id) DO UPDATE SET
        record_json = EXCLUDED.record_json,
        updated_at_ms = EXCLUDED.updated_at_ms
    RETURNING 1
),
del_workers AS (
    DELETE FROM workers AS w
    USING UNNEST($31::text[], $32::text[]) AS u(namespace, worker_id)
    WHERE EXISTS (SELECT 1 FROM lease)
      AND w.namespace = u.namespace
      AND w.worker_id = u.worker_id
    RETURNING 1
)
SELECT
    EXISTS (SELECT 1 FROM lease) AS lease_ok,
    ARRAY(SELECT job_id FROM ins_jobs) AS accepted_ids,
    ARRAY(SELECT job_id FROM upd_starts) AS started_ids,
    ARRAY(SELECT job_id FROM upd_terms) AS terminal_ids
"#;

const BATCH_WRITE_SHARDED_SQL: &str = r#"
WITH lease AS (
    SELECT 1 AS ok
    FROM scheduler_lease
    WHERE shard_id = $33
      AND holder_id = $1
      AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
),
ins_jobs AS (
    INSERT INTO jobs (
        job_id, namespace, state, spec_hash, spec_json,
        attempt_count, max_attempts, created_at_ms, updated_at_ms, shard_id
    )
    SELECT u.job_id, u.namespace, 'queued', u.spec_hash, u.spec_json,
           0, u.max_attempts, u.created_at_ms, u.created_at_ms, $33
    FROM UNNEST(
        $3::text[], $4::text[], $5::text[], $6::text[], $7::bigint[], $8::bigint[]
    ) AS u(job_id, namespace, spec_hash, spec_json, max_attempts, created_at_ms)
    WHERE EXISTS (SELECT 1 FROM lease)
    RETURNING job_id
),
upd_starts AS (
    UPDATE jobs AS j
    SET attempt_count = j.attempt_count + 1,
        updated_at_ms = u.at_ms,
        last_attempt_id = COALESCE(u.attempt_id, j.last_attempt_id),
        last_worker_id = COALESCE(u.worker_id, j.last_worker_id)
    FROM UNNEST(
        $9::text[], $10::bigint[], $11::text[], $12::text[]
    ) AS u(job_id, at_ms, attempt_id, worker_id)
    WHERE EXISTS (SELECT 1 FROM lease)
      AND j.shard_id = $33
      AND j.job_id = u.job_id
      AND j.state = 'queued'
    RETURNING j.job_id
),
upd_terms AS (
    UPDATE jobs AS j
    SET state = u.state,
        updated_at_ms = u.at_ms,
        error_json = u.error_json,
        winning_lease_id = u.winning_lease_id,
        result_digest = u.result_digest,
        last_attempt_id = u.attempt_id,
        last_worker_id = u.worker_id
    FROM UNNEST(
        $13::text[], $14::text[], $15::bigint[], $16::text[],
        $17::text[], $18::text[], $19::text[], $20::text[]
    ) AS u(job_id, state, at_ms, error_json, winning_lease_id, result_digest, attempt_id, worker_id)
    WHERE EXISTS (SELECT 1 FROM lease)
      AND j.shard_id = $33
      AND j.job_id = u.job_id
      AND j.state = 'queued'
    RETURNING j.job_id
),
ins_objs AS (
    INSERT INTO objects (job_id, role, idx, uri, content, metadata_json)
    SELECT o.job_id, o.role, o.idx, o.uri, o.content, o.metadata_json
    FROM UNNEST(
        $21::text[], $22::text[], $23::bigint[], $24::text[], $25::bytea[], $26::text[]
    ) AS o(job_id, role, idx, uri, content, metadata_json)
    WHERE EXISTS (SELECT 1 FROM lease)
      AND (
          o.role IN ('input', 'params')
          OR EXISTS (SELECT 1 FROM upd_terms ut WHERE ut.job_id = o.job_id)
      )
    RETURNING 1
),
ups_workers AS (
    INSERT INTO workers (namespace, worker_id, record_json, updated_at_ms, shard_id)
    SELECT u.namespace, u.worker_id, u.record_json, u.updated_at_ms, $33
    FROM UNNEST(
        $27::text[], $28::text[], $29::text[], $30::bigint[]
    ) AS u(namespace, worker_id, record_json, updated_at_ms)
    WHERE EXISTS (SELECT 1 FROM lease)
    ON CONFLICT (namespace, worker_id) DO UPDATE SET
        record_json = EXCLUDED.record_json,
        updated_at_ms = EXCLUDED.updated_at_ms
    WHERE workers.shard_id = $33
    RETURNING 1
),
del_workers AS (
    DELETE FROM workers AS w
    USING UNNEST($31::text[], $32::text[]) AS u(namespace, worker_id)
    WHERE EXISTS (SELECT 1 FROM lease)
      AND w.shard_id = $33
      AND w.namespace = u.namespace
      AND w.worker_id = u.worker_id
    RETURNING 1
)
SELECT
    EXISTS (SELECT 1 FROM lease) AS lease_ok,
    ARRAY(SELECT job_id FROM ins_jobs) AS accepted_ids,
    ARRAY(SELECT job_id FROM upd_starts) AS started_ids,
    ARRAY(SELECT job_id FROM upd_terms) AS terminal_ids
"#;

const PURGE_BATCH_SQL: &str = r#"
WITH lease AS (
    SELECT 1
    FROM scheduler_lease
    WHERE id = 1
      AND holder_id = $1
      AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
),
victim AS (
    SELECT job_id
    FROM jobs
    WHERE EXISTS (SELECT 1 FROM lease)
      AND state IN ('succeeded', 'failed', 'cancelled')
      AND updated_at_ms < $3
    LIMIT $4
),
deleted AS (
    DELETE FROM jobs
    WHERE job_id IN (SELECT job_id FROM victim)
    RETURNING 1
)
SELECT
    EXISTS (SELECT 1 FROM lease) AS lease_ok,
    (SELECT COUNT(*) FROM deleted)::bigint AS removed
"#;

const PURGE_BATCH_SHARDED_SQL: &str = r#"
WITH lease AS (
    SELECT 1
    FROM scheduler_lease
    WHERE shard_id = $5
      AND holder_id = $1
      AND generation = $2
      AND expires_at > clock_timestamp()
    FOR KEY SHARE
),
victim AS (
    SELECT job_id
    FROM jobs
    WHERE EXISTS (SELECT 1 FROM lease)
      AND shard_id = $5
      AND state IN ('succeeded', 'failed', 'cancelled')
      AND updated_at_ms < $3
    LIMIT $4
),
deleted AS (
    DELETE FROM jobs
    WHERE shard_id = $5
      AND job_id IN (SELECT job_id FROM victim)
    RETURNING 1
)
SELECT
    EXISTS (SELECT 1 FROM lease) AS lease_ok,
    (SELECT COUNT(*) FROM deleted)::bigint AS removed
"#;

const JOB_COLUMNS: &str = "SELECT job_id, state, spec_hash, spec_json, attempt_count,
    max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
    result_digest, last_attempt_id, last_worker_id FROM jobs";
const JOB_BY_ID_SQL: &str = "SELECT job_id, state, spec_hash, spec_json, attempt_count,
    max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
    result_digest, last_attempt_id, last_worker_id FROM jobs WHERE job_id = $1";
const RECOVERY_FIRST_SQL: &str = "SELECT job_id, state, spec_hash, spec_json, attempt_count,
    max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
    result_digest, last_attempt_id, last_worker_id FROM jobs
    WHERE state = 'queued' ORDER BY created_at_ms, job_id LIMIT $1";
const RECOVERY_NEXT_SQL: &str = "SELECT job_id, state, spec_hash, spec_json, attempt_count,
    max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
    result_digest, last_attempt_id, last_worker_id FROM jobs
    WHERE state = 'queued' AND (created_at_ms, job_id) > ($1, $2)
    ORDER BY created_at_ms, job_id LIMIT $3";
const RECOVERY_TERMINAL_SQL: &str = "SELECT job_id, state, spec_hash, spec_json, attempt_count,
    max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
    result_digest, last_attempt_id, last_worker_id FROM jobs
    WHERE state IN ('succeeded', 'failed', 'cancelled') AND updated_at_ms >= $1
    ORDER BY updated_at_ms DESC, job_id DESC LIMIT $2";
const RECOVERY_FIRST_SHARDED_SQL: &str =
    "SELECT job_id, state, spec_hash, spec_json, attempt_count,
    max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
    result_digest, last_attempt_id, last_worker_id FROM jobs
    WHERE shard_id = $1 AND state = 'queued' ORDER BY created_at_ms, job_id LIMIT $2";
const RECOVERY_NEXT_SHARDED_SQL: &str = "SELECT job_id, state, spec_hash, spec_json, attempt_count,
    max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
    result_digest, last_attempt_id, last_worker_id FROM jobs
    WHERE shard_id = $1 AND state = 'queued' AND (created_at_ms, job_id) > ($2, $3)
    ORDER BY created_at_ms, job_id LIMIT $4";
const RECOVERY_TERMINAL_SHARDED_SQL: &str =
    "SELECT job_id, state, spec_hash, spec_json, attempt_count,
    max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
    result_digest, last_attempt_id, last_worker_id FROM jobs
    WHERE shard_id = $1 AND state IN ('succeeded', 'failed', 'cancelled') AND updated_at_ms >= $2
    ORDER BY updated_at_ms DESC, job_id DESC LIMIT $3";

enum WriteRequest {
    Op {
        term: u64,
        op: JournalOp,
        reply: oneshot::Sender<CommitOutcome>,
    },
    Close {
        reply: oneshot::Sender<()>,
    },
}

type ActiveTermSender = Mutex<Option<(u64, watch::Sender<bool>)>>;

type LeaderEndpointCache = Mutex<Option<(Instant, Option<String>)>>;

struct SharedPools {
    read: PgPool,
    write: PgPool,
    lease: PgPool,
}

static POOL_CACHE: OnceLock<AsyncMutex<HashMap<String, Weak<SharedPools>>>> = OnceLock::new();

fn pool_cache() -> &'static AsyncMutex<HashMap<String, Weak<SharedPools>>> {
    POOL_CACHE.get_or_init(|| AsyncMutex::new(HashMap::new()))
}

pub(crate) struct PgJournal {
    _pools: Arc<SharedPools>,
    read_pool: PgPool,
    write_pool: PgPool,
    lease_pool: PgPool,
    config: PostgresConfig,
    terminal_recovery: TerminalRecovery,
    holder_id: String,
    tx: mpsc::Sender<WriteRequest>,
    pending: Arc<AtomicUsize>,
    stats: Arc<Mutex<JournalStats>>,
    active_lost_tx: Arc<ActiveTermSender>,
    leader_endpoint_cache: Arc<LeaderEndpointCache>,
    shard_id: Option<u32>,
    #[cfg(test)]
    pause_renewal: Arc<std::sync::atomic::AtomicBool>,
}

async fn reject_read_only_standby(conn: &mut PgConnection) -> std::result::Result<(), sqlx::Error> {
    let in_recovery: bool = sqlx::query_scalar("SELECT pg_is_in_recovery()")
        .fetch_one(conn)
        .await?;
    if in_recovery {
        return Err(sqlx::Error::Protocol(
            "PostgreSQL server is in read-only recovery mode".into(),
        ));
    }
    Ok(())
}

impl PgJournal {
    pub(crate) async fn open_with_recovery(
        journal: &JournalConfig,
        terminal_recovery: TerminalRecovery,
    ) -> Result<Arc<dyn JournalBackend>> {
        Ok(Self::open_concrete_with_recovery(journal, terminal_recovery).await?)
    }

    #[cfg(test)]
    pub(crate) async fn open_concrete(journal: &JournalConfig) -> Result<Arc<Self>> {
        Self::open_concrete_with_recovery(journal, TerminalRecovery::default()).await
    }

    pub(crate) async fn open_concrete_with_recovery(
        journal: &JournalConfig,
        terminal_recovery: TerminalRecovery,
    ) -> Result<Arc<Self>> {
        let config = journal
            .postgres
            .as_ref()
            .context("PostgreSQL config missing")?;
        let valid_schema = !config.schema.is_empty()
            && config.schema.len() <= 63
            && config.schema.bytes().enumerate().all(|(i, b)| {
                b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit())
            });
        if !valid_schema || config.schema.starts_with("pg_") {
            bail!("PostgreSQL schema must be a non-reserved SQL identifier of 1..63 bytes");
        }
        let lease_ms = u64::try_from(config.lease_duration.as_millis()).unwrap_or(u64::MAX);
        let poll_ms = u64::try_from(config.poll_interval.as_millis()).unwrap_or(u64::MAX);
        if !(500..=300_000).contains(&lease_ms)
            || poll_ms < 10
            || poll_ms > lease_ms / 2
            || config.max_connections < 2
            || journal.queue_capacity == 0
            || journal.max_batch == 0
            || !journal.full_sync
            || journal.max_bytes.is_some()
        {
            bail!(
                "invalid PostgreSQL lease/poll/pool configuration; full_sync must be true and max_bytes is SQLite-only"
            );
        }

        let base_options: PgConnectOptions = config
            .url
            .parse()
            .map_err(|_| anyhow!("invalid PostgreSQL connection URL"))?;
        let read_base_options: PgConnectOptions = config
            .read_url
            .as_deref()
            .unwrap_or(&config.url)
            .parse()
            .map_err(|_| anyhow!("invalid PostgreSQL read connection URL"))?;
        let holder_id = uuid::Uuid::new_v4().to_string();
        let search_path = format!("\"{}\",pg_catalog", config.schema);

        let stmt_timeout_ms = lease_ms.clamp(500, 10_000);
        let idle_tx_ms = (lease_ms * 3 / 10).clamp(250, 5_000);
        let write_lock_ms = (lease_ms / 2).clamp(250, 5_000);
        let acquire_lock_ms = (lease_ms / 4).clamp(100, 500);

        let read_options = read_base_options
            .clone()
            .application_name(&format!("anyserve-read:{holder_id}"))
            .options([
                ("search_path", search_path.clone()),
                ("statement_timeout", format!("{stmt_timeout_ms}")),
                ("lock_timeout", format!("{write_lock_ms}")),
                (
                    "idle_in_transaction_session_timeout",
                    format!("{idle_tx_ms}"),
                ),
            ]);
        let write_options = base_options
            .clone()
            .application_name(&format!("anyserve-write:{holder_id}"))
            .options([
                ("search_path", search_path.clone()),
                ("synchronous_commit", "on".to_string()),
                ("statement_timeout", format!("{stmt_timeout_ms}")),
                ("lock_timeout", format!("{write_lock_ms}")),
                (
                    "idle_in_transaction_session_timeout",
                    format!("{idle_tx_ms}"),
                ),
            ]);
        let lease_options = base_options
            .application_name(&format!("anyserve-lease:{holder_id}"))
            .options([
                ("search_path", search_path),
                ("synchronous_commit", "on".to_string()),
                (
                    "statement_timeout",
                    format!("{}", stmt_timeout_ms.min(2_000)),
                ),
                ("lock_timeout", format!("{acquire_lock_ms}")),
                (
                    "idle_in_transaction_session_timeout",
                    format!("{idle_tx_ms}"),
                ),
            ]);

        let pool_key = format!(
            "{}|{}|{}",
            config.url,
            config.read_url.as_deref().unwrap_or(&config.url),
            config.schema
        );
        let shared_pools = {
            let mut cache = pool_cache().lock().await;
            if let Some(existing) = cache.get(&pool_key).and_then(Weak::upgrade) {
                existing
            } else {
                let read_conns = config.max_connections.saturating_sub(2).max(1);
                let read_pool = PgPoolOptions::new()
                    .max_connections(read_conns)
                    .acquire_timeout(Duration::from_secs(5))
                    .connect_with(read_options)
                    .await
                    .context("connect PostgreSQL read pool")?;

                let tx_timeout_sql = format!("SET transaction_timeout = '{stmt_timeout_ms}ms'");
                let write_pool = PgPoolOptions::new()
                    .max_connections(1)
                    .acquire_timeout(Duration::from_millis(stmt_timeout_ms))
                    .after_connect(move |conn, _meta| {
                        let sql = tx_timeout_sql.clone();
                        Box::pin(async move {
                            reject_read_only_standby(conn).await?;
                            let _ = sqlx::query(&sql).execute(conn).await;
                            Ok(())
                        })
                    })
                    .connect_with(write_options)
                    .await
                    .context("connect PostgreSQL write pool")?;
                let lease_acquire_ms = (lease_ms / 5).clamp(150, 1_000);
                let lease_pool = PgPoolOptions::new()
                    .max_connections(1)
                    .acquire_timeout(Duration::from_millis(lease_acquire_ms))
                    .after_connect(|conn, _meta| Box::pin(reject_read_only_standby(conn)))
                    .connect_with(lease_options)
                    .await
                    .context("connect PostgreSQL lease pool")?;
                let shared = Arc::new(SharedPools {
                    read: read_pool,
                    write: write_pool,
                    lease: lease_pool,
                });
                cache.insert(pool_key.clone(), Arc::downgrade(&shared));
                shared
            }
        };
        let read_pool = shared_pools.read.clone();
        let write_pool = shared_pools.write.clone();
        let lease_pool = shared_pools.lease.clone();
        let existing_schema_version = read_schema_version(&write_pool).await?;
        let uses_v6 =
            config.shard_count > 1 || existing_schema_version == Some(SHARDED_SCHEMA_VERSION);
        if uses_v6 {
            ensure_schema_v6(&write_pool, &config.schema, config.shard_count).await?;
        } else {
            ensure_schema_v5(&write_pool, &config.schema).await?;
        }

        let (tx, rx) = mpsc::channel(journal.queue_capacity.max(1));
        let pending = Arc::new(AtomicUsize::new(0));
        let stats = Arc::new(Mutex::new(JournalStats::default()));
        let active_lost_tx = Arc::new(Mutex::new(None));
        let leader_endpoint_cache = Arc::new(Mutex::new(None));
        #[cfg(test)]
        let pause_renewal = Arc::new(std::sync::atomic::AtomicBool::new(false));

        tokio::spawn(writer_loop(
            write_pool.clone(),
            read_pool.clone(),
            holder_id.clone(),
            uses_v6.then_some(config.shard_id),
            rx,
            journal.max_batch.max(1),
            Arc::clone(&pending),
            Arc::clone(&stats),
            Arc::clone(&active_lost_tx),
        ));

        Ok(Arc::new(Self {
            _pools: shared_pools,
            read_pool,
            write_pool: write_pool.clone(),
            lease_pool,
            config: config.clone(),
            terminal_recovery,
            holder_id,
            tx,
            pending,
            stats,
            active_lost_tx,
            leader_endpoint_cache,
            shard_id: uses_v6.then_some(config.shard_id),
            #[cfg(test)]
            pause_renewal,
        }))
    }

    #[cfg(test)]
    pub(crate) fn set_pause_renewal(&self, paused: bool) {
        self.pause_renewal.store(paused, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) async fn abort_without_relinquish(&self) {
        self.pause_renewal.store(true, Ordering::SeqCst);
    }
}

impl JournalBackend for PgJournal {
    fn try_acquire_leadership(&self) -> BoxFuture<'_, Result<Option<Leadership>>> {
        Box::pin(async move {
            let lease_ms = self.config.lease_duration.as_millis() as i64;
            let mut conn = match self.lease_pool.acquire().await {
                Ok(conn) => conn,
                Err(err) => {
                    tracing::debug!(%err, "scheduler_lease acquire pool busy or unreachable");
                    return Ok(None);
                }
            };
            let started = Instant::now();
            let acquired = match self.shard_id {
                Some(shard_id) => {
                    acquire_sharded_lease_row(
                        &mut conn,
                        shard_id,
                        &self.holder_id,
                        lease_ms,
                        self.config.advertise_endpoint.as_deref(),
                    )
                    .await
                }
                None => {
                    acquire_lease_row(
                        &mut conn,
                        &self.holder_id,
                        lease_ms,
                        self.config.advertise_endpoint.as_deref(),
                    )
                    .await
                }
            };
            let term = match acquired {
                Ok(Some(term)) => term,
                Ok(None) => return Ok(None),
                Err(err) => {
                    if is_read_only_pg_error(&err) {
                        let _ = conn.close().await;
                    }
                    tracing::debug!(%err, "scheduler_lease acquire contended or timed out");
                    return Ok(None);
                }
            };
            drop(conn);

            // Start renewal BEFORE load_recovery so large queues cannot cause
            // lease expiry livelock during recovery, and wrap the lease handle
            // immediately so any recovery failure relinquishes cleanly.
            let (lost_tx, lost_rx) = watch::channel(false);
            *self
                .active_lost_tx
                .lock()
                .expect("active lost sender poisoned") = Some((term, lost_tx.clone()));

            let safety_margin = lease_safety_margin(self.config.lease_duration);
            let effective_lease = self.config.lease_duration.saturating_sub(safety_margin);
            let local_valid_until = started + effective_lease;
            let lease_deadline = Arc::new(LeaseDeadline::new(local_valid_until));
            let (stop_renew_tx, stop_renew_rx) = watch::channel(false);
            tokio::spawn(renew_lease_loop(
                self.lease_pool.clone(),
                self.holder_id.clone(),
                term,
                self.shard_id,
                self.config.lease_duration,
                local_valid_until,
                Arc::clone(&lease_deadline),
                lost_tx,
                stop_renew_rx,
                #[cfg(test)]
                Arc::clone(&self.pause_renewal),
            ));

            let lease_pool = self.lease_pool.clone();
            let holder_id = self.holder_id.clone();
            let shard_id = self.shard_id;
            let stop_on_drop = stop_renew_tx.clone();
            let lease = LeaseHandle::with_deadline(
                lost_rx.clone(),
                Arc::clone(&lease_deadline),
                stop_on_drop,
                move || {
                    Box::pin(async move {
                        stop_renew_tx.send_replace(true);
                        let _ = tokio::time::timeout(
                            Duration::from_secs(2),
                            relinquish_lease(&lease_pool, shard_id, &holder_id, term),
                        )
                        .await;
                    })
                },
            );

            let recovery =
                match load_recovery(&self.read_pool, term, self.terminal_recovery, self.shard_id)
                    .await
                {
                    Ok(recovery) => recovery,
                    Err(err) => {
                        lease.relinquish().await;
                        return Err(err);
                    }
                };

            // Confirm lease is still held (both locally and in database time)
            // after loading the recovery snapshot.
            if *lost_rx.borrow() || lease_deadline.is_expired() {
                lease.relinquish().await;
                return Ok(None);
            }
            let still_valid: Option<i32> = match lease_is_valid(
                &self.lease_pool,
                self.shard_id,
                &self.holder_id,
                term,
            )
            .await
            {
                Ok(valid) => valid,
                Err(err) => {
                    lease.relinquish().await;
                    return Err(err.into());
                }
            };
            if still_valid.is_none() || *lost_rx.borrow() || lease_deadline.is_expired() {
                lease.relinquish().await;
                return Ok(None);
            }

            Ok(Some(Leadership {
                term,
                recovery,
                lease,
            }))
        })
    }

    fn standby_poll_interval(&self) -> Duration {
        self.config.poll_interval
    }

    fn enqueue(
        &self,
        term: u64,
        op: JournalOp,
    ) -> Result<oneshot::Receiver<CommitOutcome>, RuntimeError> {
        let (reply, receiver) = oneshot::channel();
        self.pending.fetch_add(1, Ordering::Relaxed);
        match self.tx.try_send(WriteRequest::Op { term, op, reply }) {
            Ok(()) => Ok(receiver),
            Err(err) => {
                self.pending.fetch_sub(1, Ordering::Relaxed);
                Err(match err {
                    mpsc::error::TrySendError::Full(_) => {
                        RuntimeError::exhausted("PostgreSQL journal commit queue is full")
                    }
                    mpsc::error::TrySendError::Closed(_) => {
                        RuntimeError::unavailable("PostgreSQL journal is closed")
                    }
                })
            }
        }
    }

    fn spec_hash<'a>(&'a self, job_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move {
            match self.shard_id {
                Some(shard_id) => sqlx::query_scalar(
                    "SELECT spec_hash FROM jobs WHERE job_id = $1 AND shard_id = $2",
                )
                .bind(job_id)
                .bind(shard_id as i32)
                .fetch_optional(&self.read_pool)
                .await
                .context("look up PostgreSQL job spec_hash"),
                None => sqlx::query_scalar("SELECT spec_hash FROM jobs WHERE job_id = $1")
                    .bind(job_id)
                    .fetch_optional(&self.read_pool)
                    .await
                    .context("look up PostgreSQL job spec_hash"),
            }
        })
    }

    fn receipt<'a>(&'a self, lease_id: &'a str) -> BoxFuture<'a, Result<Option<(String, String)>>> {
        Box::pin(async move {
            let mut query = sqlx::query(
                "SELECT job_id, result_digest FROM jobs
                 WHERE winning_lease_id = $1 AND result_digest IS NOT NULL",
            )
            .bind(lease_id);
            if let Some(shard_id) = self.shard_id {
                query = sqlx::query(
                    "SELECT job_id, result_digest FROM jobs
                     WHERE winning_lease_id = $1 AND result_digest IS NOT NULL AND shard_id = $2",
                )
                .bind(lease_id)
                .bind(shard_id as i32);
            }
            let row = query
                .fetch_optional(&self.read_pool)
                .await
                .context("look up PostgreSQL completion receipt")?;
            row.map(|r| Ok((r.try_get("job_id")?, r.try_get("result_digest")?)))
                .transpose()
        })
    }

    fn load_job<'a>(
        &'a self,
        job_id: &'a str,
        include_outputs: bool,
        result_budget: Arc<ByteBudget>,
    ) -> BoxFuture<'a, Result<Option<StoredJob>>> {
        Box::pin(async move {
            if !include_outputs {
                let mut query = sqlx::query(JOB_BY_ID_SQL).bind(job_id);
                if let Some(shard_id) = self.shard_id {
                    query = sqlx::query(
                        "SELECT job_id, state, spec_hash, spec_json, attempt_count,
                         max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
                         result_digest, last_attempt_id, last_worker_id FROM jobs
                         WHERE job_id = $1 AND shard_id = $2",
                    )
                    .bind(job_id)
                    .bind(shard_id as i32);
                }
                let row = query
                    .fetch_optional(&self.read_pool)
                    .await
                    .context("load PostgreSQL job metadata")?;
                return row.as_ref().map(job_from_row).transpose();
            }
            let mut tx = self
                .read_pool
                .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .await
                .context("begin PostgreSQL job read")?;
            let mut query = sqlx::query(
                "SELECT job_id, state, spec_hash, spec_json, attempt_count,
                        max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
                        result_digest, last_attempt_id, last_worker_id,
                        (SELECT COALESCE(SUM(octet_length(content)), 0)::bigint
                         FROM objects WHERE objects.job_id = jobs.job_id AND role = 'output' AND uri IS NULL) AS result_bytes
                 FROM jobs
                 WHERE job_id = $1",
            )
            .bind(job_id);
            if let Some(shard_id) = self.shard_id {
                query = sqlx::query(
                    "SELECT job_id, state, spec_hash, spec_json, attempt_count,
                            max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
                            result_digest, last_attempt_id, last_worker_id,
                            (SELECT COALESCE(SUM(octet_length(content)), 0)::bigint
                             FROM objects WHERE objects.job_id = jobs.job_id AND role = 'output' AND uri IS NULL) AS result_bytes
                     FROM jobs
                     WHERE job_id = $1 AND shard_id = $2",
                )
                .bind(job_id)
                .bind(shard_id as i32);
            }
            let Some(row) = query.fetch_optional(&mut *tx).await? else {
                return Ok(None);
            };
            let mut job = job_from_row(&row)?;
            if job.state == JobState::Succeeded {
                let bytes: i64 = row.try_get("result_bytes")?;
                let mut permit = Permit::new(result_budget);
                if !permit.grow(usize::try_from(bytes).context("PostgreSQL result size")?) {
                    return Err(RuntimeError::exhausted(
                        "result budget is exhausted; retry the read later",
                    )
                    .into());
                }
                let mut rows = sqlx::query(
                    "SELECT uri, content, metadata_json FROM objects
                     WHERE job_id = $1 AND role = 'output' ORDER BY idx",
                )
                .bind(job_id)
                .fetch(&mut *tx);
                while let Some(obj_row) = rows.try_next().await? {
                    let mut object = object_from_row(&obj_row)?;
                    if let Object::Inline { data, .. } = &mut object {
                        let reserved = permit.split(data.len());
                        *data = budgeted_bytes(std::mem::take(data), reserved);
                    }
                    job.outputs.push(object);
                }
            }
            tx.commit().await?;
            Ok(Some(job))
        })
    }

    fn load_job_preview<'a>(
        &'a self,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredJobPreview>>> {
        Box::pin(async move {
            let mut tx = self
                .read_pool
                .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .await
                .context("begin PostgreSQL preview read")?;
            let mut query = sqlx::query(JOB_BY_ID_SQL).bind(job_id);
            if let Some(shard_id) = self.shard_id {
                query = sqlx::query(
                    "SELECT job_id, state, spec_hash, spec_json, attempt_count,
                     max_attempts, created_at_ms, updated_at_ms, error_json, winning_lease_id,
                     result_digest, last_attempt_id, last_worker_id FROM jobs
                     WHERE job_id = $1 AND shard_id = $2",
                )
                .bind(job_id)
                .bind(shard_id as i32);
            }
            let Some(row) = query.fetch_optional(&mut *tx).await? else {
                return Ok(None);
            };
            let job = job_from_row(&row)?;
            let rows = sqlx::query(
                "SELECT uri, substring(content FROM 1 FOR $2) AS content,
                        octet_length(content)::bigint AS size_bytes, metadata_json
                 FROM objects
                 WHERE job_id = $1 AND role = 'output'
                 ORDER BY idx",
            )
            .bind(job_id)
            .bind(INSPECTION_PREVIEW_BYTES as i32)
            .fetch_all(&mut *tx)
            .await?;
            let mut previews = Vec::with_capacity(rows.len());
            for r in rows {
                let prefix = object_from_row(&r)?;
                let size_bytes = if matches!(prefix, Object::Inline { .. }) {
                    r.try_get::<Option<i64>, _>("size_bytes")?
                        .map(|n| usize::try_from(n).unwrap_or(0))
                } else {
                    None
                };
                previews.push(ObjectPreview { prefix, size_bytes });
            }
            tx.commit().await?;
            Ok(Some((job, previews)))
        })
    }

    fn scan_jobs<'a>(
        &'a self,
        from_ms: u64,
        to_ms: u64,
        before: Option<(u64, String)>,
        namespace: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<StoredJob>>> {
        Box::pin(async move {
            let before = before.map(|(at, id)| match namespace {
                Some(ns) => (at, encode_scoped_id(ns, &id)),
                None => (at, id),
            });
            let mut query = QueryBuilder::<Pg>::new(JOB_COLUMNS);
            query
                .push(" WHERE state IN ('succeeded', 'failed', 'cancelled') AND created_at_ms >= ")
                .push_bind(from_ms.min(i64::MAX as u64) as i64)
                .push(" AND created_at_ms < ")
                .push_bind(to_ms.min(i64::MAX as u64) as i64);
            if let Some(ns) = namespace {
                query.push(" AND namespace = ").push_bind(ns);
            }
            if let Some(shard_id) = self.shard_id {
                query.push(" AND shard_id = ").push_bind(shard_id as i32);
            }
            if let Some((at, id)) = before {
                query
                    .push(" AND (created_at_ms, job_id) < (")
                    .push_bind(at.min(i64::MAX as u64) as i64)
                    .push(", ")
                    .push_bind(id)
                    .push(")");
            }
            query
                .push(" ORDER BY created_at_ms DESC, job_id DESC LIMIT ")
                .push_bind(limit.clamp(1, 251) as i64);
            query
                .build()
                .fetch_all(&self.read_pool)
                .await?
                .iter()
                .map(job_from_row)
                .collect()
        })
    }

    fn purge<'a>(&'a self, term: u64, before_ms: u64) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let mut total = 0usize;
            loop {
                let mut query = sqlx::query(match self.shard_id {
                    Some(_) => PURGE_BATCH_SHARDED_SQL,
                    None => PURGE_BATCH_SQL,
                })
                .bind(&self.holder_id)
                .bind(term as i64)
                .bind(before_ms.min(i64::MAX as u64) as i64)
                .bind(PURGE_BATCH);
                if let Some(shard_id) = self.shard_id {
                    query = query.bind(shard_id as i32);
                }
                let row = query.fetch_one(&self.write_pool).await?;
                let lease_ok: bool = row.try_get("lease_ok")?;
                if !lease_ok {
                    signal_term_lost(&self.active_lost_tx, term);
                    bail!("PostgreSQL scheduler lease lost during purge");
                }
                let removed = row.try_get::<i64, _>("removed")? as usize;
                total += removed;
                if (removed as i64) < PURGE_BATCH {
                    return Ok(total);
                }
            }
        })
    }

    fn stats(&self) -> JournalStats {
        let mut stats = self
            .stats
            .lock()
            .expect("PG journal stats poisoned")
            .clone();
        stats.pending_ops = self.pending.load(Ordering::Relaxed);
        stats
    }

    fn supports_cluster_settings(&self) -> bool {
        true
    }

    fn save_cluster_settings<'a>(
        &'a self,
        term: u64,
        settings_json: Option<&'a str>,
    ) -> BoxFuture<'a, Result<CommitOutcome>> {
        Box::pin(async move {
            let now = crate::now_ms().min(i64::MAX as u64) as i64;
            let lease_ok: bool = match settings_json {
                Some(json) => match self.shard_id {
                    Some(shard_id) => sqlx::query_scalar(SAVE_CLUSTER_SETTINGS_SHARDED_SQL)
                        .bind(&self.holder_id)
                        .bind(term as i64)
                        .bind(json)
                        .bind(now)
                        .bind(shard_id as i32)
                        .fetch_one(&self.write_pool)
                        .await
                        .context("persist PostgreSQL cluster_settings")?,
                    None => sqlx::query_scalar(SAVE_CLUSTER_SETTINGS_SQL)
                        .bind(&self.holder_id)
                        .bind(term as i64)
                        .bind(json)
                        .bind(now)
                        .fetch_one(&self.write_pool)
                        .await
                        .context("persist PostgreSQL cluster_settings")?,
                },
                None => match self.shard_id {
                    Some(shard_id) => sqlx::query_scalar(CLEAR_CLUSTER_SETTINGS_SHARDED_SQL)
                        .bind(&self.holder_id)
                        .bind(term as i64)
                        .bind(shard_id as i32)
                        .bind(now)
                        .fetch_one(&self.write_pool)
                        .await
                        .context("clear PostgreSQL cluster_settings")?,
                    None => sqlx::query_scalar(DELETE_CLUSTER_SETTINGS_SQL)
                        .bind(&self.holder_id)
                        .bind(term as i64)
                        .fetch_one(&self.write_pool)
                        .await
                        .context("delete PostgreSQL cluster_settings")?,
                },
            };
            if !lease_ok {
                signal_term_lost(&self.active_lost_tx, term);
                return Ok(CommitOutcome::Fenced(
                    "PostgreSQL scheduler lease expired or superseded".into(),
                ));
            }
            Ok(CommitOutcome::Committed)
        })
    }

    fn save_cluster_settings_if_version<'a>(
        &'a self,
        term: u64,
        settings_json: Option<&'a str>,
        expected_version: Option<u64>,
    ) -> BoxFuture<'a, Result<CommitOutcome>> {
        if expected_version.is_none() {
            return self.save_cluster_settings(term, settings_json);
        }
        Box::pin(async move {
            let Some(shard_id) = self.shard_id else {
                return Ok(CommitOutcome::RolledBack(
                    "settings version CAS requires PostgreSQL schema v6".into(),
                ));
            };
            let now = crate::now_ms().min(i64::MAX as u64) as i64;
            let row = match settings_json {
                Some(json) => sqlx::query(SAVE_CLUSTER_SETTINGS_CAS_SQL)
                    .bind(&self.holder_id)
                    .bind(term as i64)
                    .bind(json)
                    .bind(now)
                    .bind(shard_id as i32)
                    .bind(expected_version.map(|value| value as i64))
                    .fetch_one(&self.write_pool)
                    .await
                    .context("persist PostgreSQL cluster_settings with version")?,
                None => sqlx::query(CLEAR_CLUSTER_SETTINGS_CAS_SQL)
                    .bind(&self.holder_id)
                    .bind(term as i64)
                    .bind(shard_id as i32)
                    .bind(now)
                    .bind(expected_version.map(|value| value as i64))
                    .fetch_one(&self.write_pool)
                    .await
                    .context("clear PostgreSQL cluster_settings with version")?,
            };
            let lease_ok: bool = row.try_get("lease_ok")?;
            let version: Option<i64> = row.try_get("version")?;
            if !lease_ok {
                signal_term_lost(&self.active_lost_tx, term);
                return Ok(CommitOutcome::Fenced(
                    "PostgreSQL scheduler lease expired or superseded".into(),
                ));
            }
            if version.is_none() {
                return Ok(CommitOutcome::RolledBack(
                    "cluster settings version conflict".into(),
                ));
            }
            Ok(CommitOutcome::Committed)
        })
    }

    fn cluster_settings_version(&self) -> BoxFuture<'_, Result<Option<u64>>> {
        Box::pin(async move {
            if self.shard_id.is_none() {
                return Ok(None);
            }
            let version: Option<i64> =
                sqlx::query_scalar("SELECT version FROM cluster_settings WHERE id = 1")
                    .fetch_optional(&self.read_pool)
                    .await?;
            version
                .map(|value| u64::try_from(value).context("cluster settings version"))
                .transpose()
        })
    }

    fn load_cluster_settings(&self) -> BoxFuture<'_, Result<Option<String>>> {
        Box::pin(async move {
            let value = sqlx::query_scalar::<_, Option<String>>(
                "SELECT settings_json FROM cluster_settings WHERE id = 1",
            )
            .fetch_optional(&self.read_pool)
            .await?
            .flatten();
            Ok(value)
        })
    }

    fn handoff<'a>(&'a self, term: u64, target: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let Some(shard_id) = self.shard_id else {
                return Ok(false);
            };
            let updated = sqlx::query(
                "UPDATE scheduler_lease
                 SET expires_at = clock_timestamp() - interval '1 millisecond',
                     handoff_target = $1,
                     handoff_until = clock_timestamp() + interval '4 seconds'
                 WHERE shard_id = $2 AND holder_id = $3 AND generation = $4",
            )
            .bind(target)
            .bind(shard_id as i32)
            .bind(&self.holder_id)
            .bind(term as i64)
            .execute(&self.write_pool)
            .await?;
            Ok(updated.rows_affected() == 1)
        })
    }

    fn leader_endpoint(&self) -> BoxFuture<'_, Option<String>> {
        Box::pin(async move {
            {
                let cache = self
                    .leader_endpoint_cache
                    .lock()
                    .expect("leader endpoint cache poisoned");
                if let Some((fetched_at, endpoint)) = cache.as_ref()
                    && fetched_at.elapsed() < LEADER_ENDPOINT_CACHE_TTL
                {
                    return endpoint.clone();
                }
            }
            let fetched = tokio::time::timeout(
                Duration::from_millis(500),
                match self.shard_id {
                    Some(shard_id) => sqlx::query_scalar::<_, Option<String>>(
                        "SELECT advertise_endpoint FROM scheduler_lease
                         WHERE shard_id = $1 AND expires_at > clock_timestamp()",
                    )
                    .bind(shard_id as i32)
                    .fetch_optional(&self.read_pool),
                    None => sqlx::query_scalar::<_, Option<String>>(
                        "SELECT advertise_endpoint FROM scheduler_lease
                         WHERE id = 1 AND expires_at > clock_timestamp()",
                    )
                    .fetch_optional(&self.read_pool),
                },
            )
            .await
            .ok()
            .and_then(|res| res.ok())
            .flatten()
            .flatten()
            .filter(|s| !s.trim().is_empty());
            *self
                .leader_endpoint_cache
                .lock()
                .expect("leader endpoint cache poisoned") = Some((Instant::now(), fetched.clone()));
            fetched
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let (reply, receiver) = oneshot::channel();
            if tokio::time::timeout(
                Duration::from_secs(1),
                self.tx.send(WriteRequest::Close { reply }),
            )
            .await
            .is_ok_and(|res| res.is_ok())
            {
                let _ = tokio::time::timeout(Duration::from_secs(3), receiver).await;
            }
            // Pools are shared by all shard journals in this process. They are
            // closed when the last shared pool owner is dropped.
        })
    }
}

async fn acquire_lease_row(
    conn: &mut PgConnection,
    holder_id: &str,
    lease_ms: i64,
    advertise_endpoint: Option<&str>,
) -> std::result::Result<Option<u64>, sqlx::Error> {
    let mut tx = conn.begin().await?;
    if let Some(term_i64) = sqlx::query_scalar::<_, i64>(
        "INSERT INTO scheduler_lease (id, holder_id, generation, expires_at, advertise_endpoint)
         VALUES (1, $1, 1, clock_timestamp() + $2 * interval '1 millisecond', $3)
         ON CONFLICT (id) DO NOTHING
         RETURNING generation",
    )
    .bind(holder_id)
    .bind(lease_ms)
    .bind(advertise_endpoint)
    .fetch_optional(&mut *tx)
    .await?
    {
        tx.commit().await?;
        return Ok(Some(term_i64 as u64));
    }

    let expired: Option<bool> = sqlx::query_scalar(
        "SELECT (expires_at <= clock_timestamp()) FROM scheduler_lease WHERE id = 1 FOR UPDATE",
    )
    .fetch_optional(&mut *tx)
    .await?;
    if expired != Some(true) {
        tx.rollback().await?;
        return Ok(None);
    }

    let term_i64: i64 = sqlx::query_scalar(
        "UPDATE scheduler_lease
         SET holder_id = $1,
             generation = generation + 1,
             expires_at = clock_timestamp() + $2 * interval '1 millisecond',
             advertise_endpoint = $3
         WHERE id = 1
         RETURNING generation",
    )
    .bind(holder_id)
    .bind(lease_ms)
    .bind(advertise_endpoint)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(term_i64 as u64))
}

async fn acquire_sharded_lease_row(
    conn: &mut PgConnection,
    shard_id: u32,
    holder_id: &str,
    lease_ms: i64,
    advertise_endpoint: Option<&str>,
) -> std::result::Result<Option<u64>, sqlx::Error> {
    let mut tx = conn.begin().await?;
    if let Some(term_i64) = sqlx::query_scalar::<_, i64>(
        "INSERT INTO scheduler_lease (shard_id, holder_id, generation, expires_at, advertise_endpoint, acquired_at)
         VALUES ($1, $2, 1, clock_timestamp() + $3 * interval '1 millisecond', $4, clock_timestamp())
         ON CONFLICT (shard_id) DO NOTHING
         RETURNING generation",
    )
    .bind(shard_id as i32)
    .bind(holder_id)
    .bind(lease_ms)
    .bind(advertise_endpoint)
    .fetch_optional(&mut *tx)
    .await?
    {
        tx.commit().await?;
        return Ok(Some(term_i64 as u64));
    }

    let row: Option<(bool, bool, Option<String>)> = sqlx::query_as(
        "SELECT expires_at <= clock_timestamp(),
                    (handoff_target IS NOT NULL AND handoff_until > clock_timestamp()),
                    handoff_target
             FROM scheduler_lease WHERE shard_id = $1 FOR UPDATE",
    )
    .bind(shard_id as i32)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((expired, handoff_active, handoff_target)) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    let candidate_id = advertise_endpoint.unwrap_or(holder_id);
    if !expired
        || (handoff_active
            && handoff_target
                .as_deref()
                .is_some_and(|target| target != candidate_id))
    {
        tx.rollback().await?;
        return Ok(None);
    }

    let term_i64: i64 = sqlx::query_scalar(
        "UPDATE scheduler_lease
         SET holder_id = $1,
             generation = generation + 1,
             expires_at = clock_timestamp() + $2 * interval '1 millisecond',
             advertise_endpoint = $3,
             acquired_at = clock_timestamp(),
             handoff_target = NULL,
             handoff_until = NULL
         WHERE shard_id = $4
         RETURNING generation",
    )
    .bind(holder_id)
    .bind(lease_ms)
    .bind(advertise_endpoint)
    .bind(shard_id as i32)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(term_i64 as u64))
}

async fn relinquish_lease(
    lease_pool: &PgPool,
    shard_id: Option<u32>,
    holder_id: &str,
    term: u64,
) -> std::result::Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    match shard_id {
        Some(shard_id) => {
            sqlx::query(
                "UPDATE scheduler_lease
             SET expires_at = clock_timestamp() - interval '1 millisecond'
             WHERE shard_id = $1 AND holder_id = $2 AND generation = $3",
            )
            .bind(shard_id as i32)
            .bind(holder_id)
            .bind(term as i64)
            .execute(lease_pool)
            .await
        }
        None => {
            sqlx::query(
                "UPDATE scheduler_lease
             SET expires_at = clock_timestamp()
             WHERE id = 1 AND holder_id = $1 AND generation = $2",
            )
            .bind(holder_id)
            .bind(term as i64)
            .execute(lease_pool)
            .await
        }
    }
}

async fn lease_is_valid(
    lease_pool: &PgPool,
    shard_id: Option<u32>,
    holder_id: &str,
    term: u64,
) -> std::result::Result<Option<i32>, sqlx::Error> {
    match shard_id {
        Some(shard_id) => sqlx::query_scalar(
            "SELECT 1 FROM scheduler_lease
             WHERE shard_id = $1 AND holder_id = $2 AND generation = $3 AND expires_at > clock_timestamp()",
        )
        .bind(shard_id as i32)
        .bind(holder_id)
        .bind(term as i64)
        .fetch_optional(lease_pool)
        .await,
        None => sqlx::query_scalar(
            "SELECT 1 FROM scheduler_lease
             WHERE id = 1 AND holder_id = $1 AND generation = $2 AND expires_at > clock_timestamp()",
        )
        .bind(holder_id)
        .bind(term as i64)
        .fetch_optional(lease_pool)
        .await,
    }
}

fn signal_term_lost(slot: &ActiveTermSender, term: u64) {
    if let Some((active_term, tx)) = slot.lock().expect("lost slot poisoned").as_ref()
        && *active_term == term
    {
        tx.send_replace(true);
    }
}

#[allow(clippy::too_many_arguments)]
async fn renew_lease_loop(
    lease_pool: PgPool,
    holder_id: String,
    term: u64,
    shard_id: Option<u32>,
    lease_duration: Duration,
    mut confirmed_until: Instant,
    lease_deadline: Arc<LeaseDeadline>,
    lost_tx: watch::Sender<bool>,
    mut stop: watch::Receiver<bool>,
    #[cfg(test)] pause_renewal: Arc<std::sync::atomic::AtomicBool>,
) {
    let safety_margin = lease_safety_margin(lease_duration);
    let effective_lease = lease_duration.saturating_sub(safety_margin);
    let renew_every = Duration::from_millis((lease_duration.as_millis() as u64 * 3 / 10).max(100));
    let lease_ms = lease_duration.as_millis() as i64;
    loop {
        #[cfg(test)]
        if pause_renewal.load(Ordering::Acquire) {
            tokio::select! {
                res = stop.changed() => {
                    if res.is_err() || *stop.borrow() {
                        return;
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(25)) => {}
            }
            continue;
        }
        let sleep_until = confirmed_until.min(Instant::now() + renew_every);
        tokio::select! {
            res = stop.changed() => {
                if res.is_err() || *stop.borrow() {
                    return;
                }
            }
            _ = tokio::time::sleep_until(sleep_until.into()) => {}
        }
        if *stop.borrow() {
            return;
        }
        if lease_deadline.is_expired() || Instant::now() >= confirmed_until {
            lease_deadline.expire_now();
            lost_tx.send_replace(true);
            return;
        }
        loop {
            if *stop.borrow() {
                return;
            }
            if lease_deadline.is_expired() || Instant::now() >= confirmed_until {
                lease_deadline.expire_now();
                lost_tx.send_replace(true);
                return;
            }
            let started = Instant::now();
            let deadline =
                confirmed_until.min(started + renew_every.max(Duration::from_millis(250)));
            let started_ns = lease_clock_nanos();
            let res = tokio::time::timeout_at(deadline.into(), async {
                let mut conn = lease_pool.acquire().await?;
                let query = match shard_id {
                    Some(shard_id) => sqlx::query(
                        "UPDATE scheduler_lease
                         SET expires_at = clock_timestamp() + $3 * interval '1 millisecond'
                         WHERE shard_id = $1
                           AND holder_id = $2
                           AND generation = $4
                           AND expires_at > clock_timestamp()",
                    )
                    .bind(shard_id as i32)
                    .bind(&holder_id)
                    .bind(lease_ms)
                    .bind(term as i64),
                    None => sqlx::query(
                        "UPDATE scheduler_lease
                         SET expires_at = clock_timestamp() + $3 * interval '1 millisecond'
                         WHERE id = 1
                           AND holder_id = $1
                           AND generation = $2
                           AND expires_at > clock_timestamp()",
                    )
                    .bind(&holder_id)
                    .bind(term as i64)
                    .bind(lease_ms),
                };
                let exec = query.execute(&mut *conn).await;
                if let Err(ref err) = exec
                    && is_read_only_pg_error(err)
                {
                    let _ = conn.close().await;
                }
                exec
            })
            .await;

            match res {
                Ok(Ok(done))
                    if done.rows_affected() == 1
                        && !lease_deadline.is_expired()
                        && lease_clock_nanos()
                            < started_ns.saturating_add(
                                u64::try_from(effective_lease.as_nanos()).unwrap_or(u64::MAX),
                            )
                        && Instant::now() < confirmed_until =>
                {
                    confirmed_until = started + effective_lease;
                    lease_deadline.extend_from_nanos(started_ns, effective_lease);
                    break;
                }
                Ok(Ok(done)) => {
                    lease_deadline.expire_now();
                    if done.rows_affected() == 1 {
                        // Reply arrived past our local deadline even though PG extended the lease;
                        // best-effort relinquish so standbys do not wait out a leaked lease.
                        let _ = tokio::time::timeout(
                            Duration::from_millis(500),
                            relinquish_lease(&lease_pool, shard_id, &holder_id, term),
                        )
                        .await;
                    }
                    // Definitely lost or superseded in database time (or past local safety deadline).
                    lost_tx.send_replace(true);
                    return;
                }
                _ => {
                    if lease_deadline.is_expired() || Instant::now() >= confirmed_until {
                        lease_deadline.expire_now();
                        lost_tx.send_replace(true);
                        return;
                    }
                    let retry_at = confirmed_until.min(Instant::now() + Duration::from_millis(80));
                    tokio::time::sleep_until(retry_at.into()).await;
                }
            }
        }
    }
}

async fn ensure_schema_v5(pool: &PgPool, schema: &str) -> Result<()> {
    if let Some(v) = read_schema_version(pool).await? {
        if v == SCHEMA_VERSION || v == SHARDED_SCHEMA_VERSION {
            return Ok(());
        }
        if !matches!(v, 3 | 4) {
            bail!(
                "incompatible PostgreSQL schema version {v} in schema '{schema}'; single-leader Anyserve requires schema v{SCHEMA_VERSION} (drain existing deployment and recreate the schema)"
            );
        }
    }
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 42517))")
        .bind(format!("anyserve-schema:{schema}"))
        .execute(&mut *tx)
        .await?;
    sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""))
        .execute(&mut *tx)
        .await?;
    sqlx::query(&format!("SET LOCAL search_path = \"{schema}\", pg_catalog"))
        .execute(&mut *tx)
        .await?;
    let existing_legacy: Option<String> = sqlx::query_scalar(
        "SELECT COALESCE(to_regclass('nodes')::text, to_regclass('events')::text)",
    )
    .fetch_one(&mut *tx)
    .await?;
    if existing_legacy.is_some() {
        bail!(
            "incompatible legacy tables found in PostgreSQL schema '{schema}'; recreate the schema for v{SCHEMA_VERSION}"
        );
    }
    let exists: Option<String> = sqlx::query_scalar("SELECT to_regclass('cluster_schema')::text")
        .fetch_one(&mut *tx)
        .await?;
    if exists.is_some() {
        let v: Option<i64> = sqlx::query_scalar("SELECT MAX(version) FROM cluster_schema")
            .fetch_one(&mut *tx)
            .await?;
        match v {
            Some(v) if v == SCHEMA_VERSION => {}
            Some(3) => {
                sqlx::raw_sql(MIGRATE_V3_TO_V4_SQL)
                    .execute(&mut *tx)
                    .await
                    .context("migrate PostgreSQL schema from v3 to v4")?;
                sqlx::raw_sql(MIGRATE_V4_TO_V5_SQL)
                    .execute(&mut *tx)
                    .await
                    .context("migrate PostgreSQL schema from v4 to v5")?;
            }
            Some(4) => {
                sqlx::raw_sql(MIGRATE_V4_TO_V5_SQL)
                    .execute(&mut *tx)
                    .await
                    .context("migrate PostgreSQL schema from v4 to v5")?;
            }
            Some(v) => {
                bail!(
                    "incompatible PostgreSQL schema version {v} in schema '{schema}'; recreate the schema for v{SCHEMA_VERSION}"
                );
            }
            None => {
                sqlx::raw_sql(include_str!("schema.sql"))
                    .execute(&mut *tx)
                    .await?;
            }
        }
    } else {
        sqlx::raw_sql(include_str!("schema.sql"))
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn ensure_schema_v6(pool: &PgPool, schema: &str, shard_count: u32) -> Result<()> {
    anyhow::ensure!(
        (1..=crate::sharding::MAX_SHARD_COUNT).contains(&shard_count),
        "PostgreSQL shard_count must be between 1 and {}",
        crate::sharding::MAX_SHARD_COUNT
    );

    match read_schema_version(pool).await? {
        Some(version) if version == SHARDED_SCHEMA_VERSION => {}
        Some(version) if version == SCHEMA_VERSION => {
            if shard_count > 1 {
                let active: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM scheduler_lease WHERE expires_at > clock_timestamp())",
                )
                .fetch_one(pool)
                .await?;
                anyhow::ensure!(
                    !active,
                    "cannot migrate an active v5 PostgreSQL cluster to virtual shards while a scheduler lease is live; stop all control-plane writers and retry"
                );
            }
            migrate_v5_to_v6(pool, schema, shard_count).await?;
        }
        Some(3 | 4) => {
            ensure_schema_v5(pool, schema).await?;
            migrate_v5_to_v6(pool, schema, shard_count).await?;
        }
        Some(version) if version > SHARDED_SCHEMA_VERSION => {
            bail!(
                "incompatible PostgreSQL schema version {version} in schema '{schema}'; sharded Anyserve supports schema v{SHARDED_SCHEMA_VERSION}"
            );
        }
        Some(version) => {
            bail!(
                "incompatible PostgreSQL schema version {version} in schema '{schema}'; expected schema v{SCHEMA_VERSION} or v{SHARDED_SCHEMA_VERSION}"
            );
        }
        None => {
            ensure_schema_v5(pool, schema).await?;
            migrate_v5_to_v6(pool, schema, shard_count).await?;
        }
    }

    let (current, state): (i32, String) =
        sqlx::query_as("SELECT shard_count, resharding_state FROM cluster_config WHERE id = 1")
            .fetch_one(pool)
            .await?;
    anyhow::ensure!(
        state == "ready",
        "PostgreSQL cluster is in resharding state '{state}' and cannot serve traffic"
    );
    anyhow::ensure!(
        current == shard_count as i32,
        "PostgreSQL cluster_config shard_count={current} does not match configured shard_count={shard_count}; run the offline reshard command first"
    );
    Ok(())
}

async fn migrate_v5_to_v6(pool: &PgPool, schema: &str, shard_count: u32) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 42517))")
        .bind(format!("anyserve-schema:{schema}"))
        .execute(&mut *tx)
        .await?;
    sqlx::query(&format!("SET LOCAL search_path = \"{schema}\", pg_catalog"))
        .execute(&mut *tx)
        .await?;
    let current_version: Option<i64> =
        sqlx::query_scalar("SELECT MAX(version) FROM cluster_schema")
            .fetch_one(&mut *tx)
            .await?;
    if current_version == Some(SHARDED_SCHEMA_VERSION) {
        tx.commit().await?;
        return Ok(());
    }
    anyhow::ensure!(
        current_version == Some(SCHEMA_VERSION),
        "cannot migrate PostgreSQL schema '{schema}' to v6 from version {current_version:?}"
    );
    if shard_count > 1 {
        let active: bool = sqlx::query_scalar(
            "SELECT COALESCE(BOOL_OR(expires_at > clock_timestamp()), FALSE)
             FROM (SELECT expires_at FROM scheduler_lease FOR UPDATE) leases",
        )
        .fetch_one(&mut *tx)
        .await?;
        anyhow::ensure!(
            !active,
            "cannot migrate an active v5 PostgreSQL cluster to virtual shards while a scheduler lease is live"
        );
    }
    sqlx::raw_sql(MIGRATE_V5_TO_V6_SQL)
        .execute(&mut *tx)
        .await
        .context("migrate PostgreSQL schema from v5 to v6")?;
    if shard_count > 1 {
        let namespaces: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT namespace FROM jobs ORDER BY namespace")
                .fetch_all(&mut *tx)
                .await?;
        let mut jobs_by_shard = vec![Vec::<String>::new(); shard_count as usize];
        for namespace in namespaces {
            let shard_id = crate::sharding::shard_of(&namespace, shard_count) as usize;
            jobs_by_shard[shard_id].push(namespace);
        }
        for (shard_id, namespaces) in jobs_by_shard.into_iter().enumerate() {
            if namespaces.is_empty() {
                continue;
            }
            sqlx::query("UPDATE jobs SET shard_id = $1 WHERE namespace = ANY($2)")
                .bind(shard_id as i32)
                .bind(&namespaces)
                .execute(&mut *tx)
                .await?;
        }
        let worker_namespaces: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT namespace FROM workers ORDER BY namespace")
                .fetch_all(&mut *tx)
                .await?;
        let mut workers_by_shard = vec![Vec::<String>::new(); shard_count as usize];
        for namespace in worker_namespaces {
            let shard_id = crate::sharding::shard_of(&namespace, shard_count) as usize;
            workers_by_shard[shard_id].push(namespace);
        }
        for (shard_id, namespaces) in workers_by_shard.into_iter().enumerate() {
            if namespaces.is_empty() {
                continue;
            }
            sqlx::query("UPDATE workers SET shard_id = $1 WHERE namespace = ANY($2)")
                .bind(shard_id as i32)
                .bind(&namespaces)
                .execute(&mut *tx)
                .await?;
        }
    }
    sqlx::query(
        "INSERT INTO cluster_config (id, shard_count, hash_algorithm, resharding_state, updated_at_ms)
         VALUES (1, $1, 'xxhash3_64', 'ready', $2)
         ON CONFLICT (id) DO UPDATE SET shard_count = cluster_config.shard_count",
    )
    .bind(shard_count as i32)
    .bind(crate::now_ms().min(i64::MAX as u64) as i64)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO scheduler_lease (shard_id, holder_id, generation, expires_at, acquired_at)
         WITH next_generation AS (
             SELECT COALESCE(MAX(generation), 1) AS generation FROM scheduler_lease
         )
         SELECT shard, '__init__', next_generation.generation,
                clock_timestamp() - interval '1 millisecond', clock_timestamp()
         FROM generate_series(0, $1::int - 1) AS shard, next_generation
         ON CONFLICT (shard_id) DO NOTHING",
    )
    .bind(shard_count as i32)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn read_schema_version(pool: &PgPool) -> Result<Option<i64>> {
    let exists: Option<String> = sqlx::query_scalar("SELECT to_regclass('cluster_schema')::text")
        .fetch_one(pool)
        .await?;
    if exists.is_none() {
        return Ok(None);
    }
    Ok(
        sqlx::query_scalar::<_, Option<i64>>("SELECT MAX(version) FROM cluster_schema")
            .fetch_one(pool)
            .await?,
    )
}

async fn load_recovery(
    pool: &PgPool,
    generation: u64,
    terminal_recovery: TerminalRecovery,
    shard_id: Option<u32>,
) -> Result<Recovery> {
    // Load active jobs, objects, terminal history, worker registry, and cluster
    // settings from a single consistent PostgreSQL snapshot.
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;

    let mut active = Vec::new();
    let mut cursor: Option<(i64, String)> = None;
    loop {
        let rows = match &cursor {
            None => match shard_id {
                Some(shard_id) => {
                    sqlx::query(RECOVERY_FIRST_SHARDED_SQL)
                        .bind(shard_id as i32)
                        .bind(RECOVERY_BATCH)
                        .fetch_all(&mut *tx)
                        .await?
                }
                None => {
                    sqlx::query(RECOVERY_FIRST_SQL)
                        .bind(RECOVERY_BATCH)
                        .fetch_all(&mut *tx)
                        .await?
                }
            },
            Some((created, id)) => match shard_id {
                Some(shard_id) => {
                    sqlx::query(RECOVERY_NEXT_SHARDED_SQL)
                        .bind(shard_id as i32)
                        .bind(*created)
                        .bind(id)
                        .bind(RECOVERY_BATCH)
                        .fetch_all(&mut *tx)
                        .await?
                }
                None => {
                    sqlx::query(RECOVERY_NEXT_SQL)
                        .bind(*created)
                        .bind(id)
                        .bind(RECOVERY_BATCH)
                        .fetch_all(&mut *tx)
                        .await?
                }
            },
        };
        if rows.is_empty() {
            break;
        }
        let mut batch: Vec<StoredJob> = rows.iter().map(job_from_row).collect::<Result<_>>()?;
        let positions: std::collections::HashMap<String, usize> = batch
            .iter()
            .enumerate()
            .map(|(i, j)| (j.job_id.clone(), i))
            .collect();
        let ids: Vec<String> = batch.iter().map(|j| j.job_id.clone()).collect();
        let mut obj_rows = sqlx::query(
            "SELECT job_id, role, idx, uri, content, metadata_json
             FROM objects
             WHERE job_id = ANY($1) AND role IN ('input', 'params')
             ORDER BY job_id, role, idx",
        )
        .bind(&ids)
        .fetch(&mut *tx);
        while let Some(r) = obj_rows.try_next().await? {
            let id: &str = r.try_get("job_id")?;
            let job = &mut batch[positions[id]];
            let object = object_from_row(&r)?;
            match r.try_get::<&str, _>("role")? {
                "input" => job.spec.inputs.push(object),
                "params" if r.try_get::<i64, _>("idx")? == 0 => {
                    if let Object::Inline { data, .. } = object {
                        job.spec.params = data;
                    }
                }
                _ => {}
            }
        }
        drop(obj_rows);
        let last = batch.last().expect("non-empty batch");
        cursor = Some((last.created_at_ms as i64, last.job_id.clone()));
        let done = (batch.len() as i64) < RECOVERY_BATCH;
        active.extend(batch);
        if done {
            break;
        }
    }
    let mut terminal = Vec::new();
    if terminal_recovery.limit > 0 && !terminal_recovery.retention.is_zero() {
        let retention_ms =
            u64::try_from(terminal_recovery.retention.as_millis()).unwrap_or(u64::MAX);
        let cutoff_ms = crate::now_ms().saturating_sub(retention_ms);
        let limit = i64::try_from(terminal_recovery.limit).unwrap_or(i64::MAX);
        let rows = match shard_id {
            Some(shard_id) => {
                sqlx::query(RECOVERY_TERMINAL_SHARDED_SQL)
                    .bind(shard_id as i32)
                    .bind(cutoff_ms as i64)
                    .bind(limit)
                    .fetch_all(&mut *tx)
                    .await?
            }
            None => {
                sqlx::query(RECOVERY_TERMINAL_SQL)
                    .bind(cutoff_ms as i64)
                    .bind(limit)
                    .fetch_all(&mut *tx)
                    .await?
            }
        };
        terminal = rows.iter().map(job_from_row).collect::<Result<_>>()?;
        terminal.reverse();
    }
    let worker_rows: Vec<String> = match shard_id {
        Some(shard_id) => {
            sqlx::query_scalar(
                "SELECT record_json FROM workers
             WHERE shard_id = $1 ORDER BY updated_at_ms DESC LIMIT $2",
            )
            .bind(shard_id as i32)
            .bind(MAX_RECOVERED_WORKERS)
            .fetch_all(&mut *tx)
            .await?
        }
        None => {
            sqlx::query_scalar(
                "SELECT record_json FROM workers ORDER BY updated_at_ms DESC LIMIT $1",
            )
            .bind(MAX_RECOVERED_WORKERS)
            .fetch_all(&mut *tx)
            .await?
        }
    };
    let live_settings_json: Option<String> = sqlx::query_scalar::<_, Option<String>>(
        "SELECT settings_json FROM cluster_settings WHERE id = 1",
    )
    .fetch_optional(&mut *tx)
    .await?
    .flatten();
    tx.commit().await?;
    Ok(Recovery {
        generation,
        active,
        terminal,
        workers: decode_worker_records(worker_rows),
        live_settings_json,
    })
}

fn op_batch_key(op: &JournalOp) -> Option<String> {
    match op {
        JournalOp::Accept(r) => Some(format!("j:{}", r.job_id)),
        JournalOp::AttemptStart(r) => Some(format!("j:{}", r.job_id)),
        JournalOp::Terminal(r) => Some(format!("j:{}", r.job_id)),
        JournalOp::WorkerUpsert(r) => Some(format!("w:{}\0{}", r.namespace, r.worker_id)),
        JournalOp::WorkerForget {
            namespace,
            worker_id,
        } => Some(format!("w:{namespace}\0{worker_id}")),
        JournalOp::Probe => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn writer_loop(
    write_pool: PgPool,
    read_pool: PgPool,
    holder_id: String,
    shard_id: Option<u32>,
    mut rx: mpsc::Receiver<WriteRequest>,
    max_batch: usize,
    pending: Arc<AtomicUsize>,
    stats: Arc<Mutex<JournalStats>>,
    active_lost_tx: Arc<ActiveTermSender>,
) {
    let mut deferred: Option<WriteRequest> = None;
    loop {
        let first = match deferred.take() {
            Some(req) => req,
            None => match rx.recv().await {
                Some(req) => req,
                None => break,
            },
        };
        match first {
            WriteRequest::Close { reply } => {
                rx.close();
                let mut queued = std::collections::VecDeque::new();
                while let Ok(req) = rx.try_recv() {
                    if let WriteRequest::Op { term, op, reply } = req {
                        queued.push_back((term, op, reply));
                    }
                }
                while let Some((term, first_op, first_reply)) = queued.pop_front() {
                    let mut batch_ops_replies = vec![(first_op, first_reply)];
                    let mut seen_ids = HashSet::new();
                    if let Some(k) = op_batch_key(&batch_ops_replies[0].0) {
                        seen_ids.insert(k);
                    }
                    while batch_ops_replies.len() < max_batch {
                        let Some((next_term, next_op, _)) = queued.front() else {
                            break;
                        };
                        if *next_term != term {
                            break;
                        }
                        let next_key = op_batch_key(next_op);
                        if next_key.as_ref().is_some_and(|k| seen_ids.contains(k)) {
                            break;
                        }
                        if let Some(k) = next_key {
                            seen_ids.insert(k);
                        }
                        let (_, op, reply) = queued.pop_front().expect("checked front");
                        batch_ops_replies.push((op, reply));
                    }
                    let ops: Vec<&JournalOp> = batch_ops_replies.iter().map(|(op, _)| op).collect();
                    let outcomes = commit_batch(
                        &write_pool,
                        &read_pool,
                        &holder_id,
                        term,
                        &ops,
                        &active_lost_tx,
                        shard_id,
                    )
                    .await;
                    pending.fetch_sub(batch_ops_replies.len(), Ordering::Relaxed);
                    match outcomes {
                        None => {
                            for (_, reply) in batch_ops_replies {
                                let _ = reply.send(CommitOutcome::Committed);
                            }
                        }
                        Some(outcomes) => {
                            for ((_, reply), outcome) in batch_ops_replies.into_iter().zip(outcomes)
                            {
                                let _ = reply.send(outcome);
                            }
                        }
                    }
                }
                let _ = reply.send(());
                return;
            }
            WriteRequest::Op { term, op, reply } => {
                let mut batch = vec![(op, reply)];
                let mut seen_ids: Option<HashSet<String>> = None;
                while batch.len() < max_batch {
                    match rx.try_recv() {
                        Ok(WriteRequest::Op {
                            term: next_term,
                            op: next_op,
                            reply: next_reply,
                        }) => {
                            let seen = seen_ids.get_or_insert_with(|| {
                                op_batch_key(&batch[0].0).into_iter().collect()
                            });
                            let next_key = op_batch_key(&next_op);
                            let duplicate = next_key.as_ref().is_some_and(|k| seen.contains(k));
                            if next_term != term || duplicate {
                                deferred = Some(WriteRequest::Op {
                                    term: next_term,
                                    op: next_op,
                                    reply: next_reply,
                                });
                                break;
                            }
                            if let Some(key) = next_key {
                                seen.insert(key);
                            }
                            batch.push((next_op, next_reply));
                        }
                        Ok(other) => {
                            deferred = Some(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                let started = Instant::now();
                let ops: Vec<&JournalOp> = batch.iter().map(|(op, _)| op).collect();
                let outcomes = commit_batch(
                    &write_pool,
                    &read_pool,
                    &holder_id,
                    term,
                    &ops,
                    &active_lost_tx,
                    shard_id,
                )
                .await;
                let elapsed = started.elapsed();
                let batch_len = batch.len();
                let committed = match &outcomes {
                    None => batch_len as u64,
                    Some(v) => v.iter().filter(|o| **o == CommitOutcome::Committed).count() as u64,
                };
                {
                    let mut st = stats.lock().expect("PG stats poisoned");
                    st.committed_batches += 1;
                    st.committed_ops += committed;
                    st.last_batch_size = batch_len;
                    st.last_commit_micros = elapsed.as_micros() as u64;
                }
                pending.fetch_sub(batch_len, Ordering::Relaxed);
                match outcomes {
                    None => {
                        for (_, reply) in batch {
                            let _ = reply.send(CommitOutcome::Committed);
                        }
                    }
                    Some(outcomes) => {
                        for ((_, reply), outcome) in batch.into_iter().zip(outcomes) {
                            let _ = reply.send(outcome);
                        }
                    }
                }
            }
        }
    }
}

enum SingleStmtError {
    /// Logical/constraint SQL failure where per-op batch splitting isolates
    /// the offending operation.
    Sql(String),
    /// Transport drop, timeout, lock contention, or primary failover/read-only
    /// transition where splitting 256x would only amplify the outage.
    Transient(String),
}

fn is_read_only_pg_error(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .and_then(|db| db.code())
        .is_some_and(|code| code.as_ref() == "25006")
}

fn is_transient_pg_error(err: &sqlx::Error) -> bool {
    let Some(db) = err.as_database_error() else {
        return true;
    };
    match db.code().as_deref() {
        Some(code) => {
            code.starts_with("08")
                || matches!(
                    code,
                    "25006" // read_only_sql_transaction (PG primary demotion)
                        | "40001" // serialization_failure
                        | "55P03" // lock_not_available
                        | "57014" // query_canceled / statement_timeout
                        | "57P01" // admin_shutdown
                        | "57P02" // crash_shutdown
                        | "57P03" // cannot_connect_now
                )
        }
        None => true,
    }
}

async fn execute_single_statement(
    write_pool: &PgPool,
    holder_id: &str,
    term: u64,
    ops: &[&JournalOp],
    shard_id: Option<u32>,
) -> std::result::Result<(bool, HashSet<String>, HashSet<String>, HashSet<String>), SingleStmtError>
{
    let mut acc_job_id: Vec<&str> = Vec::new();
    let mut acc_ns: Vec<&str> = Vec::new();
    let mut acc_hash: Vec<&str> = Vec::new();
    let mut acc_spec: Vec<String> = Vec::new();
    let mut acc_max_att: Vec<i64> = Vec::new();
    let mut acc_at: Vec<i64> = Vec::new();

    let mut st_job_id: Vec<&str> = Vec::new();
    let mut st_at: Vec<i64> = Vec::new();
    let mut st_attempt_id: Vec<Option<&str>> = Vec::new();
    let mut st_worker_id: Vec<Option<&str>> = Vec::new();

    let mut tm_job_id: Vec<&str> = Vec::new();
    let mut tm_state: Vec<&str> = Vec::new();
    let mut tm_at: Vec<i64> = Vec::new();
    let mut tm_err: Vec<Option<String>> = Vec::new();
    let mut tm_lease: Vec<Option<&str>> = Vec::new();
    let mut tm_digest: Vec<Option<&str>> = Vec::new();
    let mut tm_attempt_id: Vec<Option<&str>> = Vec::new();
    let mut tm_worker_id: Vec<Option<&str>> = Vec::new();

    let mut objs = PgObjects::default();

    let mut wk_up_ns: Vec<&str> = Vec::new();
    let mut wk_up_id: Vec<&str> = Vec::new();
    let mut wk_up_json: Vec<String> = Vec::new();
    let mut wk_up_at: Vec<i64> = Vec::new();

    let mut wk_del_ns: Vec<&str> = Vec::new();
    let mut wk_del_id: Vec<&str> = Vec::new();

    for op in ops {
        match op {
            JournalOp::Accept(r) => {
                let (ns, _) = decode_scoped_id(&r.job_id);
                let stored = StoredSpecRef {
                    demand: &r.spec.demand,
                    policy: &r.spec.policy,
                    metadata: &r.spec.metadata,
                };
                let spec_json = serde_json::to_string(&stored)
                    .map_err(|e| SingleStmtError::Sql(e.to_string()))?;
                acc_job_id.push(r.job_id.as_str());
                acc_ns.push(ns);
                acc_hash.push(r.spec_hash.as_str());
                acc_spec.push(spec_json);
                acc_max_att.push(i64::from(r.max_attempts));
                acc_at.push(r.created_at_ms.min(i64::MAX as u64) as i64);
                objs.push_slice(&r.job_id, "input", &r.spec.inputs)?;
                if !r.spec.params.is_empty() {
                    objs.push_row(
                        &r.job_id,
                        "params",
                        0,
                        None,
                        Some(&r.spec.params),
                        "{}".into(),
                    );
                }
            }
            JournalOp::AttemptStart(r) => {
                st_job_id.push(r.job_id.as_str());
                st_at.push(r.at_ms.min(i64::MAX as u64) as i64);
                st_attempt_id.push(r.attempt_id.as_deref());
                st_worker_id.push(r.worker_id.as_deref());
            }
            JournalOp::Terminal(r) => {
                let err_json = r
                    .error
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|e| SingleStmtError::Sql(e.to_string()))?;
                tm_job_id.push(r.job_id.as_str());
                tm_state.push(state_text(r.state));
                tm_at.push(r.at_ms.min(i64::MAX as u64) as i64);
                tm_err.push(err_json);
                tm_lease.push(r.winning_lease_id.as_deref());
                tm_digest.push(r.outcome_digest.as_deref());
                tm_attempt_id.push(r.attempt_id.as_deref());
                tm_worker_id.push(r.worker_id.as_deref());
                objs.push_slice(&r.job_id, "output", &r.outputs)?;
            }
            JournalOp::Probe => {}
            JournalOp::WorkerUpsert(r) => {
                let record_json = serde_json::to_string(r.as_ref())
                    .map_err(|e| SingleStmtError::Sql(e.to_string()))?;
                wk_up_ns.push(r.namespace.as_str());
                wk_up_id.push(r.worker_id.as_str());
                wk_up_json.push(record_json);
                wk_up_at.push(r.updated_at_ms().min(i64::MAX as u64) as i64);
            }
            JournalOp::WorkerForget {
                namespace,
                worker_id,
            } => {
                wk_del_ns.push(namespace.as_str());
                wk_del_id.push(worker_id.as_str());
            }
        }
    }

    let mut conn = write_pool
        .acquire()
        .await
        .map_err(|err| SingleStmtError::Transient(err.to_string()))?;
    let mut query = sqlx::query(match shard_id {
        Some(_) => BATCH_WRITE_SHARDED_SQL,
        None => BATCH_WRITE_SQL,
    })
    .bind(holder_id)
    .bind(term as i64)
    .bind(&acc_job_id)
    .bind(&acc_ns)
    .bind(&acc_hash)
    .bind(&acc_spec)
    .bind(&acc_max_att)
    .bind(&acc_at)
    .bind(&st_job_id)
    .bind(&st_at)
    .bind(&st_attempt_id)
    .bind(&st_worker_id)
    .bind(&tm_job_id)
    .bind(&tm_state)
    .bind(&tm_at)
    .bind(&tm_err)
    .bind(&tm_lease)
    .bind(&tm_digest)
    .bind(&tm_attempt_id)
    .bind(&tm_worker_id)
    .bind(&objs.job_id)
    .bind(&objs.role)
    .bind(&objs.idx)
    .bind(&objs.uri)
    .bind(&objs.content)
    .bind(&objs.meta)
    .bind(&wk_up_ns)
    .bind(&wk_up_id)
    .bind(&wk_up_json)
    .bind(&wk_up_at)
    .bind(&wk_del_ns)
    .bind(&wk_del_id);
    if let Some(shard_id) = shard_id {
        query = query.bind(shard_id as i32);
    }
    let row = query.fetch_one(&mut *conn).await;
    let row = match row {
        Ok(row) => row,
        Err(err) => {
            let transient = is_transient_pg_error(&err);
            let read_only = is_read_only_pg_error(&err);
            if read_only {
                let _ = conn.close().await;
            }
            return Err(if transient {
                SingleStmtError::Transient(err.to_string())
            } else {
                SingleStmtError::Sql(err.to_string())
            });
        }
    };

    let lease_ok: bool = row
        .try_get("lease_ok")
        .map_err(|e| SingleStmtError::Sql(e.to_string()))?;
    let accepted: Vec<String> = row
        .try_get("accepted_ids")
        .map_err(|e| SingleStmtError::Sql(e.to_string()))?;
    let started: Vec<String> = row
        .try_get("started_ids")
        .map_err(|e| SingleStmtError::Sql(e.to_string()))?;
    let terminal: Vec<String> = row
        .try_get("terminal_ids")
        .map_err(|e| SingleStmtError::Sql(e.to_string()))?;
    Ok((
        lease_ok,
        accepted.into_iter().collect(),
        started.into_iter().collect(),
        terminal.into_iter().collect(),
    ))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VerifyOutcome {
    Committed,
    NotCommitted,
    Fenced,
}

async fn verify_op(
    pool: &PgPool,
    holder_id: &str,
    term: u64,
    op: &JournalOp,
    shard_id: Option<u32>,
) -> Result<VerifyOutcome> {
    let still_leader: Option<i32> = match shard_id {
        Some(shard_id) => {
            sqlx::query_scalar(
                "SELECT 1 FROM scheduler_lease
             WHERE shard_id = $1 AND holder_id = $2 AND generation = $3
               AND expires_at > clock_timestamp()",
            )
            .bind(shard_id as i32)
            .bind(holder_id)
            .bind(term as i64)
            .fetch_optional(pool)
            .await?
        }
        None => {
            sqlx::query_scalar(
                "SELECT 1 FROM scheduler_lease
             WHERE id = 1 AND holder_id = $1 AND generation = $2
               AND expires_at > clock_timestamp()",
            )
            .bind(holder_id)
            .bind(term as i64)
            .fetch_optional(pool)
            .await?
        }
    };
    if still_leader.is_none() {
        return Ok(VerifyOutcome::Fenced);
    }

    let matched = match op {
        JournalOp::Accept(r) => {
            let mut query =
                sqlx::query_scalar::<_, String>("SELECT spec_hash FROM jobs WHERE job_id = $1")
                    .bind(&r.job_id);
            if let Some(shard_id) = shard_id {
                query = sqlx::query_scalar(
                    "SELECT spec_hash FROM jobs WHERE job_id = $1 AND shard_id = $2",
                )
                .bind(&r.job_id)
                .bind(shard_id as i32);
            }
            query
                .fetch_optional(pool)
                .await?
                .is_some_and(|h| h == r.spec_hash)
        }
        JournalOp::AttemptStart(r) => {
            let mut query =
                sqlx::query_as("SELECT attempt_count, last_attempt_id FROM jobs WHERE job_id = $1")
                    .bind(&r.job_id);
            if let Some(shard_id) = shard_id {
                query = sqlx::query_as(
                    "SELECT attempt_count, last_attempt_id FROM jobs
                     WHERE job_id = $1 AND shard_id = $2",
                )
                .bind(&r.job_id)
                .bind(shard_id as i32);
            }
            let row: Option<(i64, Option<String>)> = query.fetch_optional(pool).await?;
            row.is_some_and(|(c, last_attempt)| {
                c >= i64::from(r.attempt_number)
                    && match &r.attempt_id {
                        Some(expected) => last_attempt.as_deref() == Some(expected.as_str()),
                        None => true,
                    }
            })
        }
        JournalOp::Terminal(r) => {
            let mut query = sqlx::query_as(
                "SELECT state, winning_lease_id, result_digest FROM jobs WHERE job_id = $1",
            )
            .bind(&r.job_id);
            if let Some(shard_id) = shard_id {
                query = sqlx::query_as(
                    "SELECT state, winning_lease_id, result_digest FROM jobs
                     WHERE job_id = $1 AND shard_id = $2",
                )
                .bind(&r.job_id)
                .bind(shard_id as i32);
            }
            let row: Option<(String, Option<String>, Option<String>)> =
                query.fetch_optional(pool).await?;
            row.is_some_and(|(s, lease, digest)| {
                s == state_text(r.state)
                    && lease == r.winning_lease_id
                    && digest == r.outcome_digest
            })
        }
        JournalOp::Probe => true,
        JournalOp::WorkerUpsert(r) => {
            let expected = serde_json::to_string(r.as_ref())?;
            let mut query = sqlx::query_scalar::<_, String>(
                "SELECT record_json FROM workers WHERE namespace = $1 AND worker_id = $2",
            )
            .bind(&r.namespace)
            .bind(&r.worker_id);
            if let Some(shard_id) = shard_id {
                query = sqlx::query_scalar(
                    "SELECT record_json FROM workers
                     WHERE namespace = $1 AND worker_id = $2 AND shard_id = $3",
                )
                .bind(&r.namespace)
                .bind(&r.worker_id)
                .bind(shard_id as i32);
            }
            query
                .fetch_optional(pool)
                .await?
                .is_some_and(|stored| stored == expected)
        }
        JournalOp::WorkerForget {
            namespace,
            worker_id,
        } => {
            let mut query = sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM workers WHERE namespace = $1 AND worker_id = $2",
            )
            .bind(namespace)
            .bind(worker_id);
            if let Some(shard_id) = shard_id {
                query = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM workers
                     WHERE namespace = $1 AND worker_id = $2 AND shard_id = $3",
                )
                .bind(namespace)
                .bind(worker_id)
                .bind(shard_id as i32);
            }
            query.fetch_one(pool).await? == 0
        }
    };
    Ok(if matched {
        VerifyOutcome::Committed
    } else {
        VerifyOutcome::NotCommitted
    })
}

async fn verify_op_with_retry(
    pool: &PgPool,
    holder_id: &str,
    term: u64,
    op: &JournalOp,
    shard_id: Option<u32>,
) -> Result<VerifyOutcome> {
    let delays = [
        Duration::ZERO,
        Duration::from_millis(100),
        Duration::from_millis(250),
    ];
    let mut last_err = None;
    for delay in delays {
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        match verify_op(pool, holder_id, term, op, shard_id).await {
            Ok(outcome) => return Ok(outcome),
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err.expect("at least one verify attempt"))
}

#[derive(Default)]
struct PgObjects<'a> {
    job_id: Vec<&'a str>,
    role: Vec<&'static str>,
    idx: Vec<i64>,
    uri: Vec<Option<&'a str>>,
    content: Vec<Option<&'a [u8]>>,
    meta: Vec<String>,
}

impl<'a> PgObjects<'a> {
    fn push_row(
        &mut self,
        job_id: &'a str,
        role: &'static str,
        idx: i64,
        uri: Option<&'a str>,
        content: Option<&'a [u8]>,
        meta: String,
    ) {
        self.job_id.push(job_id);
        self.role.push(role);
        self.idx.push(idx);
        self.uri.push(uri);
        self.content.push(content);
        self.meta.push(meta);
    }

    fn push_slice(
        &mut self,
        job_id: &'a str,
        role: &'static str,
        objects: &'a [Object],
    ) -> std::result::Result<(), SingleStmtError> {
        for (idx, obj) in objects.iter().enumerate() {
            let (uri, content, meta) = match obj {
                Object::Inline { data, metadata } => (None, Some(data.as_ref()), metadata),
                Object::Uri { uri, metadata } => (Some(uri.as_str()), None, metadata),
            };
            let meta_json = metadata_to_json(meta)
                .map_err(|e| SingleStmtError::Sql(e.to_string()))?
                .into_owned();
            self.push_row(job_id, role, idx as i64, uri, content, meta_json);
        }
        Ok(())
    }
}

fn op_committed(
    op: &JournalOp,
    accepted: &HashSet<String>,
    started: &HashSet<String>,
    terminal: &HashSet<String>,
) -> bool {
    match op {
        JournalOp::Accept(r) => accepted.contains(&r.job_id),
        JournalOp::AttemptStart(r) => started.contains(&r.job_id),
        JournalOp::Terminal(r) => terminal.contains(&r.job_id),
        JournalOp::Probe | JournalOp::WorkerUpsert(_) | JournalOp::WorkerForget { .. } => true,
    }
}

async fn commit_batch(
    write_pool: &PgPool,
    read_pool: &PgPool,
    holder_id: &str,
    term: u64,
    ops: &[&JournalOp],
    active_lost_tx: &ActiveTermSender,
    shard_id: Option<u32>,
) -> Option<Vec<CommitOutcome>> {
    commit_batch_inner(
        write_pool,
        read_pool,
        holder_id,
        term,
        ops,
        active_lost_tx,
        shard_id,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn commit_batch_inner(
    write_pool: &PgPool,
    read_pool: &PgPool,
    holder_id: &str,
    term: u64,
    ops: &[&JournalOp],
    active_lost_tx: &ActiveTermSender,
    shard_id: Option<u32>,
    allow_split: bool,
) -> Option<Vec<CommitOutcome>> {
    match execute_single_statement(write_pool, holder_id, term, ops, shard_id).await {
        Ok((false, _, _, _)) => {
            signal_term_lost(active_lost_tx, term);
            Some(vec![
                CommitOutcome::Fenced(
                    "PostgreSQL scheduler lease expired or superseded".into()
                );
                ops.len()
            ])
        }
        Ok((true, accepted, started, terminal)) => {
            if ops
                .iter()
                .all(|op| op_committed(op, &accepted, &started, &terminal))
            {
                return None;
            }
            let mut out = Vec::with_capacity(ops.len());
            let mut fenced = false;
            for op in ops {
                if op_committed(op, &accepted, &started, &terminal) {
                    out.push(CommitOutcome::Committed);
                    continue;
                }
                // A retried Terminal op may find the row already finalized with
                // our exact outcome (e.g., an earlier timed-out commit succeeded
                // in PostgreSQL right after client disconnect). Treating that as
                // Committed prevents an infinite RetryTerminal degradation loop.
                if matches!(op, JournalOp::Terminal(_)) {
                    match verify_op(read_pool, holder_id, term, op, shard_id).await {
                        Ok(VerifyOutcome::Committed) => {
                            out.push(CommitOutcome::Committed);
                            continue;
                        }
                        Ok(VerifyOutcome::Fenced) => {
                            fenced = true;
                            out.push(CommitOutcome::Fenced(
                                "PostgreSQL scheduler lease expired or superseded".into(),
                            ));
                            continue;
                        }
                        _ => {}
                    }
                }
                out.push(CommitOutcome::RolledBack(
                    "job is not open in PostgreSQL journal".into(),
                ));
            }
            if fenced {
                signal_term_lost(active_lost_tx, term);
            }
            Some(out)
        }
        Err(SingleStmtError::Sql(err)) if !allow_split || ops.len() == 1 => {
            Some(vec![CommitOutcome::RolledBack(err); ops.len()])
        }
        Err(SingleStmtError::Sql(_)) => {
            let mut out = Vec::with_capacity(ops.len());
            for op in ops {
                let outcome = Box::pin(commit_batch_inner(
                    write_pool,
                    read_pool,
                    holder_id,
                    term,
                    &[op],
                    active_lost_tx,
                    shard_id,
                    false,
                ))
                .await
                .and_then(|mut v| v.pop())
                .unwrap_or(CommitOutcome::Committed);
                out.push(outcome);
            }
            Some(out)
        }
        Err(SingleStmtError::Transient(err)) => {
            let mut out = Vec::with_capacity(ops.len());
            let mut must_fence = false;
            for op in ops {
                match verify_op_with_retry(read_pool, holder_id, term, op, shard_id).await {
                    Ok(VerifyOutcome::Committed) => out.push(CommitOutcome::Committed),
                    Ok(VerifyOutcome::NotCommitted) => {
                        out.push(CommitOutcome::RolledBack(err.clone()))
                    }
                    Ok(VerifyOutcome::Fenced) => {
                        must_fence = true;
                        out.push(CommitOutcome::Fenced(
                            "PostgreSQL scheduler lease expired or superseded".into(),
                        ));
                    }
                    Err(verify_err) => {
                        must_fence = true;
                        out.push(CommitOutcome::Unknown(format!(
                            "PostgreSQL write failed ({err}) and could not be verified: {verify_err:#}"
                        )));
                    }
                }
            }
            if must_fence {
                // Lease lost or database connectivity unrecoverable; exit so standby takes over cleanly.
                signal_term_lost(active_lost_tx, term);
            }
            Some(out)
        }
    }
}

#[cfg(test)]
mod tests;
