use std::io::{self, BufRead, IsTerminal};

use anyhow::{Context, Result, bail};
use anyserve_client::execution::{ExecutionClient, v2};
use anyserve_client::{NAMESPACE_ENV, TOKEN_ENV};
use clap::{Args, Subcommand, ValueEnum};
use serde_json::{Value, json};

use crate::{arg_or_env, process_env};

#[derive(Args, Debug)]
pub(crate) struct JobArgs {
    #[arg(long, global = true)]
    pub(crate) token: Option<String>,
    #[arg(long, global = true)]
    pub(crate) namespace: Option<String>,
    #[command(subcommand)]
    pub(crate) command: JobCommands,
}

#[derive(Subcommand, Debug)]
pub(crate) enum JobCommands {
    #[command(alias = "list")]
    Ls {
        #[arg(long = "state", value_enum)]
        states: Vec<JobStateFilter>,
        #[arg(long, default_value_t = 100)]
        limit: u32,
        #[arg(long)]
        page_token: Option<String>,
        #[arg(short = 'o', long = "output", value_enum, default_value = "text")]
        output: OutputFormat,
    },
    Inspect {
        job_id: String,
        #[arg(short = 'o', long = "output", value_enum, default_value = "text")]
        output: OutputFormat,
    },
    Cancel {
        #[arg(
            value_name = "JOB_ID",
            num_args = 1..,
            required_unless_present = "stdin",
            conflicts_with = "stdin"
        )]
        job_ids: Vec<String>,
        #[arg(long, conflicts_with = "job_ids")]
        stdin: bool,
        #[arg(short = 'o', long = "output", value_enum, default_value = "text")]
        output: OutputFormat,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub(crate) enum OutputFormat {
    Text,
    Json,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub(crate) enum JobStateFilter {
    #[value(alias = "pending")]
    Queued,
    #[value(alias = "leased")]
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl JobStateFilter {
    fn protocol(self) -> i32 {
        (match self {
            Self::Queued => v2::JobState::Queued,
            Self::Running => v2::JobState::Running,
            Self::Succeeded => v2::JobState::Succeeded,
            Self::Failed => v2::JobState::Failed,
            Self::Cancelled => v2::JobState::Cancelled,
        }) as i32
    }
}

pub(crate) async fn run_job_command(endpoint: &str, args: JobArgs) -> Result<()> {
    let token = arg_or_env(args.token, TOKEN_ENV, process_env);
    let namespace = arg_or_env(args.namespace, NAMESPACE_ENV, process_env);
    let mut client =
        ExecutionClient::connect_with_options(endpoint, token.as_deref(), namespace.as_deref())
            .await?;
    match args.command {
        JobCommands::Ls {
            states,
            limit,
            page_token,
            output,
        } => {
            let page = client
                .list(v2::ListJobsRequest {
                    states: states.into_iter().map(JobStateFilter::protocol).collect(),
                    limit,
                    page_token: page_token.unwrap_or_default(),
                })
                .await?;
            if output == OutputFormat::Json {
                println!(
                    "{}",
                    json!({ "jobs": page.jobs.iter().map(job_json).collect::<Vec<_>>(), "next_page_token": page.next_page_token })
                );
            } else {
                println!(
                    "{:<38} {:<11} {:<24} {:<8} WORKER",
                    "JOB", "STATE", "INTERFACE", "ATTEMPTS"
                );
                for j in &page.jobs {
                    println!(
                        "{:<38} {:<11} {:<24} {:<8} {}",
                        j.job_id,
                        state_name(j.state),
                        j.interface,
                        j.attempt_count,
                        j.current_worker_id
                    );
                }
                if !page.next_page_token.is_empty() {
                    eprintln!("Next page: --page-token {}", page.next_page_token);
                }
            }
        }
        JobCommands::Inspect { job_id, output } => {
            let val = job_json(&client.get(job_id, true).await?);
            if output == OutputFormat::Json {
                println!("{val}");
            } else {
                println!("{}", serde_json::to_string_pretty(&val)?);
            }
        }
        JobCommands::Cancel {
            job_ids,
            stdin,
            output,
        } => {
            let ids = if stdin {
                let s = io::stdin();
                if s.is_terminal() {
                    bail!("--stdin requires piped input");
                }
                read_job_ids(s.lock())?
            } else {
                job_ids
            };
            let mut failures = 0;
            for id in ids {
                match client.cancel(id.clone(), "cancelled from CLI").await {
                    Ok(job) if output == OutputFormat::Json => println!("{}", job_json(&job)),
                    Ok(job) => println!("{} {}", job.job_id, state_name(job.state)),
                    Err(e) => {
                        failures += 1;
                        println!("{}", json!({ "job_id": id, "error": e.message() }));
                    }
                }
            }
            if failures > 0 {
                bail!("failed to cancel {failures} job(s)");
            }
        }
    }
    Ok(())
}

fn job_json(job: &v2::Job) -> Value {
    json!({
        "job_id": job.job_id, "namespace": job.namespace, "state": state_name(job.state),
        "durability": if job.durability == v2::Durability::Durable as i32 { "durable" } else { "ephemeral" },
        "interface": job.interface, "attempt_count": job.attempt_count,
        "current_attempt_id": job.current_attempt_id, "current_worker_id": job.current_worker_id,
        "created_at_ms": job.created_at_ms, "updated_at_ms": job.updated_at_ms,
        "error": job.error.as_ref().map(|e| json!({ "code": e.code, "message": e.message, "retryable": e.retryable })),
        "metadata": job.metadata, "spec_hash": job.spec_hash,
        "outputs": job.outputs.iter().map(|o| match &o.body {
            Some(v2::object::Body::Inline(b)) => json!({"inline_bytes": b.len(), "metadata": o.metadata}),
            Some(v2::object::Body::Uri(u)) => json!({"uri": u, "metadata": o.metadata}),
            None => Value::Null,
        }).collect::<Vec<_>>()
    })
}

fn state_name(state: i32) -> &'static str {
    match v2::JobState::try_from(state) {
        Ok(v2::JobState::Queued) => "queued",
        Ok(v2::JobState::Running) => "running",
        Ok(v2::JobState::Succeeded) => "succeeded",
        Ok(v2::JobState::Failed) => "failed",
        Ok(v2::JobState::Cancelled) => "cancelled",
        _ => "unspecified",
    }
}

fn read_job_ids(reader: impl BufRead) -> Result<Vec<String>> {
    let mut ids = Vec::new();
    for line in reader.lines() {
        let line = line.context("read stdin line")?;
        let trimmed = line.trim();
        if !trimmed.is_empty() {
            ids.push(if trimmed.len() == line.len() {
                line
            } else {
                trimmed.to_owned()
            });
        }
    }
    anyhow::ensure!(!ids.is_empty(), "no job ids provided");
    Ok(ids)
}

#[cfg(test)]
mod tests {
    #[test]
    fn stdin_job_ids_skip_blanks_and_reject_empty() {
        assert_eq!(
            super::read_job_ids(std::io::Cursor::new("job-1\n\n  job-2 \n")).unwrap(),
            vec!["job-1", "job-2"]
        );
        assert!(super::read_job_ids(std::io::Cursor::new("\n   \n")).is_err());
    }
}
