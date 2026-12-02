use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use clap::{Args, Subcommand};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use anyserve_core::sharding::{MAX_SHARD_COUNT, shard_of};

#[derive(Subcommand, Debug)]
pub(crate) enum DbCommands {
    /// Reassign namespaces to a new fixed virtual-shard count during a stop-write window.
    Reshard(ReshardArgs),
}

#[derive(Args, Debug)]
pub(crate) struct ReshardArgs {
    /// Target virtual-shard count.
    #[arg(long, value_name = "COUNT")]
    pub(crate) shards: u32,
    /// PostgreSQL schema containing the Anyserve journal.
    #[arg(long, default_value = "anyserve")]
    pub(crate) schema: String,
    /// PostgreSQL URL. Defaults to ANYSERVE_DATABASE_URL.
    #[arg(long)]
    pub(crate) url: Option<String>,
    /// Fence any still-visible lease instead of refusing the migration.
    #[arg(long)]
    pub(crate) force_fence: bool,
}

fn validate_schema(schema: &str) -> Result<()> {
    ensure!(
        !schema.is_empty()
            && schema.len() <= 63
            && schema.bytes().enumerate().all(|index_byte| {
                let (index, byte) = index_byte;
                byte == b'_' || byte.is_ascii_alphabetic() || (index > 0 && byte.is_ascii_digit())
            })
            && !schema.starts_with("pg_"),
        "PostgreSQL schema must be a non-reserved SQL identifier of 1..63 bytes"
    );
    Ok(())
}

async fn open_pool(url: &str, schema: &str) -> Result<PgPool> {
    let options: PgConnectOptions = url
        .parse::<PgConnectOptions>()
        .map_err(|_| anyhow::anyhow!("invalid PostgreSQL connection URL"))?
        .options([
            ("search_path", format!("\"{schema}\",pg_catalog")),
            ("statement_timeout", "600000".to_string()),
            ("lock_timeout", "30000".to_string()),
            ("synchronous_commit", "on".to_string()),
        ]);
    PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(30))
        .connect_with(options)
        .await
        .context("connect PostgreSQL for reshard")
}

async fn update_namespaces(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    shards: u32,
) -> Result<()> {
    let namespaces: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT namespace FROM jobs ORDER BY namespace")
            .fetch_all(&mut **tx)
            .await?;
    let mut jobs_by_shard = vec![Vec::<String>::new(); shards as usize];
    for namespace in namespaces {
        jobs_by_shard[shard_of(&namespace, shards) as usize].push(namespace);
    }
    for (shard_id, namespaces) in jobs_by_shard.into_iter().enumerate() {
        if namespaces.is_empty() {
            continue;
        }
        sqlx::query("UPDATE jobs SET shard_id = $1 WHERE namespace = ANY($2)")
            .bind(shard_id as i32)
            .bind(&namespaces)
            .execute(&mut **tx)
            .await?;
    }

    let namespaces: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT namespace FROM workers ORDER BY namespace")
            .fetch_all(&mut **tx)
            .await?;
    let mut workers_by_shard = vec![Vec::<String>::new(); shards as usize];
    for namespace in namespaces {
        workers_by_shard[shard_of(&namespace, shards) as usize].push(namespace);
    }
    for (shard_id, namespaces) in workers_by_shard.into_iter().enumerate() {
        if namespaces.is_empty() {
            continue;
        }
        sqlx::query("UPDATE workers SET shard_id = $1 WHERE namespace = ANY($2)")
            .bind(shard_id as i32)
            .bind(&namespaces)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

pub(crate) async fn run_db_command(command: DbCommands) -> Result<()> {
    match command {
        DbCommands::Reshard(args) => run_reshard(args).await,
    }
}

async fn run_reshard(args: ReshardArgs) -> Result<()> {
    ensure!(
        (1..=MAX_SHARD_COUNT).contains(&args.shards),
        "--shards must be between 1 and {MAX_SHARD_COUNT}"
    );
    validate_schema(&args.schema)?;
    let url = args
        .url
        .or_else(|| std::env::var("ANYSERVE_DATABASE_URL").ok())
        .filter(|value| !value.trim().is_empty())
        .context("PostgreSQL URL requires --url or ANYSERVE_DATABASE_URL")?;
    let pool = open_pool(&url, &args.schema).await?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 42517))")
        .bind(format!("anyserve-reshard:{}", args.schema))
        .execute(&mut *tx)
        .await?;

    let version: Option<i64> = sqlx::query_scalar("SELECT MAX(version) FROM cluster_schema")
        .fetch_one(&mut *tx)
        .await?;
    ensure!(version == Some(6), "reshard requires PostgreSQL schema v6");
    let (current_shards, state): (i32, String) =
        sqlx::query_as("SELECT shard_count, resharding_state FROM cluster_config WHERE id = 1")
            .fetch_one(&mut *tx)
            .await?;
    ensure!(
        state == "ready",
        "cluster is already in resharding state '{state}'"
    );
    if current_shards == args.shards as i32 {
        tx.commit().await?;
        println!("cluster already uses {} shards", args.shards);
        return Ok(());
    }

    let active: bool = sqlx::query_scalar(
        "SELECT COALESCE(BOOL_OR(expires_at > clock_timestamp()), FALSE)
         FROM (SELECT expires_at FROM scheduler_lease FOR UPDATE) leases",
    )
    .fetch_one(&mut *tx)
    .await?;
    if active && !args.force_fence {
        bail!("an active scheduler lease exists; stop all control planes or pass --force-fence");
    }
    sqlx::query(
        "UPDATE cluster_config SET resharding_state = 'resharding', updated_at_ms = $1 WHERE id = 1",
    )
    .bind(anyserve_core::now_ms().min(i64::MAX as u64) as i64)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE scheduler_lease
         SET holder_id = '__resharding__', generation = generation + 1,
             expires_at = clock_timestamp() + interval '1 hour',
             handoff_target = NULL, handoff_until = NULL",
    )
    .execute(&mut *tx)
    .await?;

    update_namespaces(&mut tx, args.shards).await?;
    let max_generation: i64 =
        sqlx::query_scalar("SELECT COALESCE(MAX(generation), 1) FROM scheduler_lease")
            .fetch_one(&mut *tx)
            .await?;
    sqlx::query("DELETE FROM scheduler_lease")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO scheduler_lease (shard_id, holder_id, generation, expires_at, acquired_at)
         SELECT shard, '__init__', $1, clock_timestamp() - interval '1 millisecond', clock_timestamp()
         FROM generate_series(0, $2::int - 1) AS shard",
    )
    .bind(max_generation + 1)
    .bind(args.shards as i32)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM cluster_nodes")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE cluster_config
         SET shard_count = $1, resharding_state = 'ready', updated_at_ms = $2
         WHERE id = 1",
    )
    .bind(args.shards as i32)
    .bind(anyserve_core::now_ms().min(i64::MAX as u64) as i64)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    pool.close().await;
    println!(
        "resharded PostgreSQL cluster to {} virtual shards",
        args.shards
    );
    Ok(())
}
