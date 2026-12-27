use std::fmt;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use serde::ser::{SerializeMap as _, Serializer as _};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;

mod db_commands;
mod extra_commands;
mod gateway_runtime;
mod job_commands;
mod p2p_commands;
#[cfg(feature = "direct")]
mod p2p_relay;
mod serve_auth;
mod serve_config;
mod serve_console;
mod serve_runtime;
#[cfg(test)]
mod test_support;

use db_commands::{DbCommands, run_db_command};
use extra_commands::{
    DoctorArgs, InvokeArgs, TokenCommands, run_doctor_command, run_invoke_command,
    run_token_command,
};
use gateway_runtime::{GatewayArgs, run as run_gateway};
use job_commands::{JobArgs, run_job_command};
use p2p_commands::{P2pCommands, run_p2p_command};
use serve_runtime::{ServeArgs, run as run_serve};

const DEFAULT_ENDPOINT: &str = "http://127.0.0.1:50052";
const ENDPOINT_ENV: &str = "ANYSERVE_ENDPOINT";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
enum LogFormat {
    #[default]
    Text,
    Json,
}

#[derive(Parser, Debug)]
#[command(
    name = "anyserve",
    version,
    about = "Backend-independent execution and scheduling with outbound workers."
)]
struct Cli {
    #[arg(short, long, global = true)]
    verbose: bool,
    #[arg(long, default_value = "info", global = true)]
    log_level: String,
    #[arg(long, value_enum, default_value = "text", global = true)]
    log_format: LogFormat,
    #[arg(long, global = true)]
    endpoint: Option<String>,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    Serve(ServeArgs),
    Job(JobArgs),
    Token {
        #[command(subcommand)]
        command: TokenCommands,
    },
    Invoke(InvokeArgs),
    Doctor(DoctorArgs),
    P2p {
        #[command(subcommand)]
        command: P2pCommands,
    },
    Db {
        #[command(subcommand)]
        command: DbCommands,
    },
    Gateway(GatewayArgs),
}

/// The trimmed flag value, else the trimmed `var` from `env`; blank values count as unset.
pub(crate) fn arg_or_env(
    arg: Option<String>,
    var: &str,
    env: impl FnOnce(&str) -> Option<String>,
) -> Option<String> {
    serve_config::nonempty_trimmed(arg).or_else(|| serve_config::nonempty_trimmed(env(var)))
}

pub(crate) fn process_env(var: &str) -> Option<String> {
    std::env::var(var).ok()
}

/// Normalizes `ws(s)://` / `http(s)://` endpoints into an HTTP(S) base URL without fragment or trailing slash.
pub(crate) fn normalize_http_base(raw: &str) -> String {
    let trimmed = raw.trim();
    let base = trimmed
        .split('#')
        .next()
        .unwrap_or(trimmed)
        .trim()
        .trim_end_matches('/');
    if let Some((scheme, rest)) = base.split_once("://")
        && !rest.is_empty()
    {
        if scheme.eq_ignore_ascii_case("wss") || scheme.eq_ignore_ascii_case("https") {
            return format!("https://{rest}");
        }
        if scheme.eq_ignore_ascii_case("ws") || scheme.eq_ignore_ascii_case("http") {
            return format!("http://{rest}");
        }
    }
    base.to_owned()
}

fn resolve_endpoint(cli: Option<String>, env: impl FnOnce(&str) -> Option<String>) -> String {
    arg_or_env(cli, ENDPOINT_ENV, env).unwrap_or_else(|| DEFAULT_ENDPOINT.to_owned())
}

#[tokio::main]
async fn main() -> Result<()> {
    let Cli {
        verbose,
        log_level,
        log_format,
        endpoint,
        command,
    } = Cli::parse();
    init_tracing(
        verbose,
        &log_level,
        log_format,
        matches!(command, Commands::Serve(_)),
    )?;
    let endpoint = resolve_endpoint(endpoint, process_env);
    match command {
        Commands::Serve(args) => run_serve(args, log_format == LogFormat::Json).await,
        Commands::Job(args) => run_job_command(&endpoint, args).await,
        Commands::Token { command } => run_token_command(command),
        Commands::Invoke(args) => run_invoke_command(&endpoint, args).await,
        Commands::Doctor(args) => run_doctor_command(&endpoint, args).await,
        Commands::P2p { command } => run_p2p_command(command).await,
        Commands::Db { command } => run_db_command(command).await,
        Commands::Gateway(args) => run_gateway(args).await,
    }
}

struct DebugStr<'a>(&'a dyn fmt::Debug);
impl serde::Serialize for DebugStr<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.collect_str(&format_args!("{:?}", self.0))
    }
}

struct JsonFieldVisitor<M: serde::ser::SerializeMap> {
    map: M,
    err: Option<M::Error>,
    seen: u8,
}

impl<M: serde::ser::SerializeMap> JsonFieldVisitor<M> {
    fn entry<T: serde::Serialize + ?Sized>(&mut self, name: &str, value: &T) {
        if self.err.is_some() {
            return;
        }
        self.seen |= match name {
            "timestamp" => 1,
            "level" => 2,
            "target" => 4,
            _ => 0,
        };
        if let Err(err) = self.map.serialize_entry(name, value) {
            self.err = Some(err);
        }
    }
}

impl<M: serde::ser::SerializeMap> Visit for JsonFieldVisitor<M> {
    fn record_str(&mut self, f: &Field, v: &str) {
        self.entry(f.name(), v);
    }
    fn record_bool(&mut self, f: &Field, v: bool) {
        self.entry(f.name(), &v);
    }
    fn record_i64(&mut self, f: &Field, v: i64) {
        self.entry(f.name(), &v);
    }
    fn record_u64(&mut self, f: &Field, v: u64) {
        self.entry(f.name(), &v);
    }
    fn record_f64(&mut self, f: &Field, v: f64) {
        if v.is_finite() {
            self.entry(f.name(), &v);
        }
    }
    fn record_debug(&mut self, f: &Field, v: &dyn fmt::Debug) {
        self.entry(f.name(), &DebugStr(v));
    }
}

struct JsonEventFormatter;
impl<S, N> FormatEvent<S, N> for JsonEventFormatter
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let meta = event.metadata();
        let mut buf = Vec::with_capacity(256);
        let mut ser = serde_json::Serializer::new(&mut buf);
        let mut visitor = JsonFieldVisitor {
            map: ser.serialize_map(None).map_err(|_| fmt::Error)?,
            err: None,
            seen: 0,
        };
        event.record(&mut visitor);
        if visitor.seen & 1 == 0 {
            visitor.entry("timestamp", &anyserve_core::now_ms());
        }
        if visitor.seen & 2 == 0 {
            visitor.entry("level", meta.level().as_str());
        }
        if visitor.seen & 4 == 0 {
            visitor.entry("target", meta.target());
        }
        if visitor.err.is_some() {
            return Err(fmt::Error);
        }
        visitor.map.end().map_err(|_| fmt::Error)?;
        writeln!(
            writer,
            "{}",
            std::str::from_utf8(&buf).map_err(|_| fmt::Error)?
        )
    }
}

fn init_tracing(verbose: bool, log_level: &str, format: LogFormat, to_stdout: bool) -> Result<()> {
    fn init<W>(filter: EnvFilter, format: LogFormat, writer: W) -> Result<()>
    where
        W: for<'a> tracing_subscriber::fmt::MakeWriter<'a> + Send + Sync + 'static,
    {
        let b = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(writer);
        let res = match format {
            LogFormat::Text => b.with_target(false).compact().try_init(),
            LogFormat::Json => b.event_format(JsonEventFormatter).try_init(),
        };
        res.map_err(|e| anyhow::anyhow!("initialize tracing: {e}"))
    }
    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(if verbose { "debug" } else { log_level }))
        .context("build log filter")?;
    if to_stdout {
        init(filter, format, std::io::stdout)
    } else {
        init(filter, format, std::io::stderr)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn endpoint_resolution_and_global_job_flags() {
        assert_eq!(
            resolve_endpoint(Some("http://cli:1".into()), |_| Some("http://env:2".into())),
            "http://cli:1"
        );
        assert_eq!(
            resolve_endpoint(None, |k| (k == ENDPOINT_ENV)
                .then(|| "https://env:443".into())),
            "https://env:443"
        );
        assert_eq!(
            resolve_endpoint(None, |_| Some("  ".into())),
            DEFAULT_ENDPOINT
        );

        for argv in [
            ["anyserve", "job", "--token", "t", "--namespace", "ns", "ls"],
            ["anyserve", "job", "ls", "--token", "t", "--namespace", "ns"],
        ] {
            let Commands::Job(job) = Cli::try_parse_from(argv).unwrap().command else {
                panic!("expected Job");
            };
            assert_eq!(
                (job.token.as_deref(), job.namespace.as_deref()),
                (Some("t"), Some("ns"))
            );
        }
    }

    #[test]
    fn json_event_formatter_emits_valid_single_line() {
        use std::io::{self, Write};
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct Buf(Arc<Mutex<Vec<u8>>>);
        impl Write for Buf {
            fn write(&mut self, b: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Buf {
            type Writer = Buf;
            fn make_writer(&'a self) -> Self::Writer {
                self.clone()
            }
        }

        let buf = Buf::default();
        let sub = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .event_format(JsonEventFormatter)
            .finish();
        tracing::subscriber::with_default(sub, || {
            tracing::info!(job_id = "j-1", count = 3u64, "ok")
        });
        let line = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert_eq!(line.lines().count(), 1);
        let parsed: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(
            (
                &parsed["level"],
                &parsed["message"],
                &parsed["job_id"],
                &parsed["count"]
            ),
            (
                &serde_json::json!("INFO"),
                &serde_json::json!("ok"),
                &serde_json::json!("j-1"),
                &serde_json::json!(3)
            )
        );
    }
}
