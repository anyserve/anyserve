use std::collections::HashMap;
use std::time::Duration;

use anyserve_client::execution::{Attempt, AttemptClient, ExecutionClient, v2};
use anyserve_core::auth::AuthPolicy;
use anyserve_core::runtime::api::{JournalConfig, RuntimeConfig};

use crate::test_support::{Server, Worker, temporary_path};

fn spec(interface: &str, body: Vec<u8>, durable: bool) -> v2::JobSpec {
    v2::JobSpec {
        demand: Some(v2::Demand {
            interface: interface.to_owned(),
            ..Default::default()
        }),
        inputs: vec![v2::Object {
            body: Some(v2::object::Body::Inline(body.into())),
            metadata: HashMap::new(),
        }],
        policy: Some(v2::ExecutionPolicy {
            durability: (if durable {
                v2::Durability::Durable
            } else {
                v2::Durability::Ephemeral
            }) as i32,
            ..Default::default()
        }),
        ..Default::default()
    }
}
async fn client(server: &Server) -> ExecutionClient {
    ExecutionClient::connect_with_token(&server.endpoint, None)
        .await
        .unwrap()
}

#[tokio::test]
async fn large_input_and_result_use_the_attempt_data_connection() {
    let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
    let mut client = client(&server).await;
    let mut worker = Worker::connect(&server, "large", vec!["test.large".into()], 1).await;
    let payload = vec![42; 5 * 1024 * 1024];
    let job = client
        .submit(None, spec("test.large", payload.clone(), false))
        .await
        .unwrap()
        .job
        .unwrap();
    let assignment = worker.assignment().await;
    assert!(assignment.inputs_via_attempt);
    assert!(assignment.inline_inputs.is_empty());
    let mut attempt = Attempt::open(
        &mut worker.session.data,
        &assignment,
        &worker.limits,
        worker.heartbeat_timeout,
    )
    .await
    .unwrap();
    assert_eq!(
        attempt.inputs[0].body,
        Some(v2::object::Body::Inline(payload.clone().into()))
    );
    let output = v2::Object {
        body: Some(v2::object::Body::Inline(payload.into())),
        metadata: HashMap::new(),
    };
    attempt
        .commit(
            &mut worker.session.data,
            &assignment,
            &worker.limits,
            std::slice::from_ref(&output),
            v2::finish::Outcome::Succeeded(v2::Succeeded {}),
        )
        .await
        .unwrap();
    assert_eq!(
        client.get(job.job_id, true).await.unwrap().outputs,
        vec![output]
    );
    server.stop().await;
}

#[tokio::test]
async fn durable_acceptance_and_completion_receipt_survive_restart() {
    let path = temporary_path("journal.sqlite");
    let config = RuntimeConfig {
        journal: Some(JournalConfig::new(&path)),
        ..Default::default()
    };
    let server = Server::start(config.clone(), AuthPolicy::default()).await;
    let mut first = client(&server).await;
    let request = spec("test.durable", b"input".to_vec(), true);
    let accepted = first
        .submit(Some("stable-id".into()), request.clone())
        .await
        .unwrap();
    assert!(accepted.created);
    let duplicate = first
        .submit(Some("stable-id".into()), request.clone())
        .await
        .unwrap();
    assert!(!duplicate.created);
    assert_eq!(
        first
            .submit(
                Some("stable-id".into()),
                spec("test.durable", b"different".to_vec(), true)
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
    server.stop().await;

    let server = Server::start(config.clone(), AuthPolicy::default()).await;
    let mut current = client(&server).await;
    assert_eq!(
        current.get("stable-id", true).await.unwrap().state(),
        v2::JobState::Queued
    );
    let mut worker = Worker::connect(&server, "durable", vec!["test.durable".into()], 1).await;
    let assignment = worker.assignment().await;
    let output = v2::Object {
        body: Some(v2::object::Body::Inline(b"result".to_vec().into())),
        metadata: HashMap::new(),
    };
    let mut attempt = Attempt::open(
        &mut worker.session.data,
        &assignment,
        &worker.limits,
        worker.heartbeat_timeout,
    )
    .await
    .unwrap();
    attempt
        .finish(
            std::slice::from_ref(&output),
            v2::finish::Outcome::Succeeded(v2::Succeeded {}),
        )
        .await
        .unwrap();
    assert_eq!(
        current.get("stable-id", true).await.unwrap().state(),
        v2::JobState::Succeeded
    );
    drop(worker);
    server.stop().await;

    let server = Server::start(config, AuthPolicy::default()).await;
    let mut data = AttemptClient::connect(&server.endpoint, None)
        .await
        .unwrap();
    // Simulate the worker missing the original completion acknowledgement, then
    // reconnecting after the control plane has changed generation.
    let limits = v2::Limits {
        max_control_message_bytes: 256 * 1024,
        max_chunk_bytes: 64 * 1024,
        attempt_window_bytes: 4 * 1024 * 1024,
        assign_inline_limit: 64 * 1024,
    };
    let mut replay = Attempt::open(&mut data, &assignment, &limits, Duration::from_secs(15))
        .await
        .unwrap();
    replay
        .finish(
            std::slice::from_ref(&output),
            v2::finish::Outcome::Succeeded(v2::Succeeded {}),
        )
        .await
        .unwrap();
    let mut conflicting = Attempt::open(&mut data, &assignment, &limits, Duration::from_secs(15))
        .await
        .unwrap();
    let changed = v2::Object {
        body: Some(v2::object::Body::Inline(
            b"conflicting result".to_vec().into(),
        )),
        metadata: HashMap::new(),
    };
    let error = conflicting
        .finish(&[changed], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.code(),
            tonic::Code::AlreadyExists | tonic::Code::Aborted
        ),
        "unexpected conflict status: {error}"
    );
    let mut current = client(&server).await;
    assert!(
        !current
            .submit(Some("stable-id".into()), request)
            .await
            .unwrap()
            .created
    );
    server.stop().await;
    for suffix in ["", "-wal", "-shm", ".lock"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
}

#[tokio::test]
async fn invoke_stream_input_has_an_explicit_input_end_and_terminal_event() {
    let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
    let mut client = client(&server).await;
    let mut worker = Worker::connect(&server, "stream", vec!["test.stream".into()], 1).await;
    let mut request = spec("test.stream", Vec::new(), false);
    request.inputs.clear();
    let invocation = client.invoke_stream(request).await.unwrap();
    let assignment = worker.assignment().await;
    invocation.send(b"first".to_vec()).await.unwrap();
    invocation.send(b"second".to_vec()).await.unwrap();
    invocation.finish_input().await.unwrap();
    let mut attempt = Attempt::open(
        &mut worker.session.data,
        &assignment,
        &worker.limits,
        worker.heartbeat_timeout,
    )
    .await
    .unwrap();
    let bytes = attempt
        .inputs
        .iter()
        .flat_map(|object| match &object.body {
            Some(v2::object::Body::Inline(bytes)) => bytes.to_vec(),
            _ => Vec::new(),
        })
        .collect::<Vec<_>>();
    assert_eq!(bytes, b"firstsecond");
    attempt
        .frame(b"answer".to_vec().into(), HashMap::new(), false)
        .await
        .unwrap();
    attempt
        .finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
        .await
        .unwrap();
    let mut events = invocation.events;
    let mut output = Vec::new();
    let mut terminal = false;
    while let Some(event) = events.message().await.unwrap() {
        match event.event.unwrap() {
            v2::execution_event::Event::Output(frame) => output.extend_from_slice(&frame.data),
            v2::execution_event::Event::Finished(finish) => {
                terminal = true;
                assert_eq!(finish.state, v2::JobState::Succeeded as i32);
            }
            _ => {}
        }
    }
    assert!(terminal);
    assert_eq!(output, b"answer");
    server.stop().await;
}

#[tokio::test]
async fn new_services_enforce_token_roles_over_real_connections() {
    let auth = AuthPolicy::new(["client".to_owned()], ["worker".to_owned()]);
    let server = Server::start(RuntimeConfig::default(), auth).await;
    let mut unauthenticated = ExecutionClient::connect_with_token(&server.endpoint, None)
        .await
        .unwrap();
    assert_eq!(
        unauthenticated
            .get("absent", false)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    let mut worker_client = ExecutionClient::connect_with_token(&server.endpoint, Some("worker"))
        .await
        .unwrap();
    assert_eq!(
        worker_client
            .submit(None, spec("test.auth", Vec::new(), false))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let denied = anyserve_client::execution::WorkerSession::connect(
        &server.endpoint,
        Some("client"),
        v2::Hello {
            worker_id: "forged".into(),
            max_concurrency: 1,
            interfaces: vec!["test.auth".into()],
            ..Default::default()
        },
    )
    .await;
    let error = denied.err().unwrap();
    assert_eq!(
        error.downcast_ref::<tonic::Status>().unwrap().code(),
        tonic::Code::PermissionDenied
    );
    let mut allowed = ExecutionClient::connect_with_token(&server.endpoint, Some("client"))
        .await
        .unwrap();
    assert_eq!(
        allowed.get("absent", false).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
    server.stop().await;
}

#[tokio::test]
async fn queued_constraints_cannot_starve_a_compatible_job_beyond_the_scan_batch() {
    let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
    let mut client = client(&server).await;
    for _ in 0..300 {
        let mut request = spec("test.fair", Vec::new(), false);
        request
            .demand
            .as_mut()
            .unwrap()
            .required_attributes
            .insert("accelerator".into(), "unavailable".into());
        request.policy.as_mut().unwrap().priority = 3;
        client.submit(None, request).await.unwrap();
    }
    let expected = client
        .submit(None, spec("test.fair", b"eligible".to_vec(), false))
        .await
        .unwrap()
        .job
        .unwrap();
    let mut worker = Worker::connect(&server, "fair", vec!["test.fair".into()], 1).await;
    assert_eq!(worker.assignment().await.job_id, expected.job_id);
    server.stop().await;
}

#[tokio::test]
async fn durable_acceptance_in_flight_consumes_queue_capacity() {
    let path = temporary_path("admission.sqlite");
    let server = Server::start(
        RuntimeConfig {
            default_max_queue: 1,
            journal: Some(JournalConfig::new(&path)),
            ..Default::default()
        },
        AuthPolicy::default(),
    )
    .await;
    let client = client(&server).await;
    let futures = (0..20).map(|_| {
        let mut client = client.clone();
        async move {
            client
                .submit(None, spec("test.admission", Vec::new(), true))
                .await
        }
    });
    let outcomes = futures::future::join_all(futures).await;
    assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
    for error in outcomes.into_iter().filter_map(Result::err) {
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    }
    server.stop().await;
    for suffix in ["", "-wal", "-shm", ".lock"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
}

#[tokio::test]
async fn a_retired_attempts_buffered_output_cannot_be_spliced_into_a_retry() {
    use anyserve_core::runtime::api::{EventKind, InvokeRequest, JobState};
    use futures::StreamExt;
    let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
    let mut worker = Worker::connect(&server, "exposure", vec!["test.exposure".into()], 1).await;
    // Intentionally leave the Execution unpolled until after Frame and Fail.
    // This reproduces the exposure/publication race without relying on timing.
    let mut execution = server
        .runtime
        .invoke(InvokeRequest {
            spec: anyserve_core::client_service::spec_from_proto(spec(
                "test.exposure",
                Vec::new(),
                false,
            ))
            .unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let assignment = worker.assignment().await;
    let mut attempt = Attempt::open(
        &mut worker.session.data,
        &assignment,
        &worker.limits,
        worker.heartbeat_timeout,
    )
    .await
    .unwrap();
    attempt
        .frame(b"partial".to_vec().into(), HashMap::new(), false)
        .await
        .unwrap();
    attempt
        .finish(
            &[],
            v2::finish::Outcome::Failed(v2::ErrorInfo {
                code: "worker_lost".into(),
                message: "lost after output".into(),
                retryable: true,
            }),
        )
        .await
        .unwrap();
    let mut output = Vec::new();
    let state = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while let Some(event) = execution.next().await {
            match event.unwrap().kind {
                EventKind::Output {
                    data,
                    progress: false,
                    ..
                } => output.extend_from_slice(&data),
                EventKind::AttemptRestarted { .. } => {
                    assert!(
                        output.is_empty(),
                        "output from a retired attempt was exposed before retry"
                    );
                    worker.credit(1).await;
                    let assignment = worker.assignment().await;
                    let mut attempt = Attempt::open(
                        &mut worker.session.data,
                        &assignment,
                        &worker.limits,
                        worker.heartbeat_timeout,
                    )
                    .await
                    .unwrap();
                    attempt
                        .frame(b"answer".to_vec().into(), HashMap::new(), false)
                        .await
                        .unwrap();
                    attempt
                        .finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
                        .await
                        .unwrap();
                }
                EventKind::Finished { state, .. } => return state,
                _ => {}
            }
        }
        panic!("missing terminal event")
    })
    .await
    .unwrap();
    match state {
        JobState::Succeeded => assert_eq!(output, b"answer"),
        JobState::Failed => assert!(output.is_empty() || output == b"partial"),
        _ => panic!("unexpected terminal state"),
    }
    server.stop().await;
}

#[tokio::test]
async fn reopening_an_attempt_continues_after_the_last_acknowledged_frame() {
    use anyserve_core::runtime::api::EventKind;
    use futures::StreamExt;
    let server = Server::start(RuntimeConfig::default(), AuthPolicy::default()).await;
    let mut worker = Worker::connect(&server, "resume-frames", vec!["test.resume".into()], 1).await;
    let mut client = client(&server).await;
    let job = client
        .submit(None, spec("test.resume", b"input".to_vec(), false))
        .await
        .unwrap()
        .job
        .unwrap();
    let assignment = worker.assignment().await;
    let mut attempt = Attempt::open(
        &mut worker.session.data,
        &assignment,
        &worker.limits,
        worker.heartbeat_timeout,
    )
    .await
    .unwrap();
    let mut events = server.runtime.watch(&job.job_id, 0).unwrap();
    attempt
        .frame(b"first".as_slice().into(), HashMap::new(), false)
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(event) = events.next().await {
            if let EventKind::Output { data, .. } = event.unwrap().kind {
                return data;
            }
        }
        panic!("missing first frame")
    })
    .await
    .unwrap();
    drop(attempt);
    let mut reopened = Attempt::open(
        &mut worker.session.data,
        &assignment,
        &worker.limits,
        worker.heartbeat_timeout,
    )
    .await
    .unwrap();
    reopened
        .frame(b"second".as_slice().into(), HashMap::new(), false)
        .await
        .unwrap();
    reopened
        .finish(&[], v2::finish::Outcome::Succeeded(v2::Succeeded {}))
        .await
        .unwrap();
    let mut frames = vec![first];
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(event) = events.next().await {
            match event.unwrap().kind {
                EventKind::Output { data, .. } => frames.push(data),
                EventKind::Finished { state, .. } => {
                    assert_eq!(state, anyserve_core::runtime::api::JobState::Succeeded);
                    return;
                }
                _ => {}
            }
        }
        panic!("missing terminal event")
    })
    .await
    .unwrap();
    assert_eq!(frames, [b"first".as_slice(), b"second".as_slice()]);
    server.stop().await;
}

mod grpc_toggle_tests {
    use std::path::PathBuf;

    use super::super::*;
    use crate::serve_config::ServeConsoleConfig;
    use crate::test_support::Server as TestServer;
    use anyserve_client::execution::{WorkerSession, v2};
    use anyserve_core::auth::{SignedTokenClaims, internal_revocation_bearer, sign_token};
    use anyserve_core::runtime::api::RuntimeConfig;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use axum::{Json, Router};
    use clap::Parser;
    use std::sync::Mutex;

    #[derive(Parser)]
    struct TestServeCli {
        #[command(flatten)]
        serve: ServeArgs,
    }

    #[test]
    fn disabling_grpc_requires_console_server() {
        let mut cfg = ResolvedServeConfig::load(ServeOverrides::default()).unwrap();
        assert!(validate_listeners(&cfg).is_ok());

        cfg.grpc.enabled = false;
        cfg.console = None;
        assert!(validate_listeners(&cfg).is_err());

        cfg.console = Some(ServeConsoleConfig {
            listen: "127.0.0.1:3001".into(),
            allowed_origins: Vec::new(),
            public_endpoint: Some("wss://anyserve.example.com".into()),
            auth_portal_url: None,
        });
        assert!(validate_listeners(&cfg).is_ok());
    }

    #[test]
    fn no_grpc_override_requires_console_listener() {
        let without_console = ResolvedServeConfig::load_with_env(
            ServeOverrides {
                no_grpc: true,
                ..Default::default()
            },
            |_| None,
        )
        .unwrap();
        assert!(!without_console.grpc.enabled);
        assert!(validate_listeners(&without_console).is_err());

        let with_console = ResolvedServeConfig::load_with_env(
            ServeOverrides {
                no_grpc: true,
                console_listen: Some("127.0.0.1:3001".into()),
                ..Default::default()
            },
            |_| None,
        )
        .unwrap();
        assert!(!with_console.grpc.enabled);
        assert!(validate_listeners(&with_console).is_ok());
    }

    #[test]
    fn serve_args_parse_zero_config_flags() {
        let parsed = TestServeCli::try_parse_from([
            "serve",
            "--client-token",
            "tok-c1",
            "--client-token",
            "tok-c2,tok-c3",
            "--worker-token",
            "tok-w1,tok-w2",
            "--worker-token",
            "tok-w3",
            "--public-endpoint",
            "https://relay.example.com",
            "--no-grpc",
            "--auto-token",
            "--shards",
            "3",
            "--console-listen",
            "0.0.0.0:3001",
        ])
        .unwrap();
        assert_eq!(
            parsed.serve.overrides.client_tokens,
            vec!["tok-c1", "tok-c2,tok-c3"]
        );
        assert_eq!(
            parsed.serve.overrides.worker_tokens,
            vec!["tok-w1,tok-w2", "tok-w3"]
        );
        assert_eq!(
            parsed.serve.overrides.public_endpoint.as_deref(),
            Some("https://relay.example.com")
        );
        assert!(parsed.serve.overrides.no_grpc);
        assert!(parsed.serve.overrides.auto_token);
        assert_eq!(parsed.serve.shards, Some(3));
        assert_eq!(
            parsed.serve.overrides.console_listen.as_deref(),
            Some("0.0.0.0:3001")
        );
    }

    #[test]
    fn startup_summary_formats_anonymous_static_auth_and_auto_token_modes() {
        let render = |grpc: Option<&str>,
                      tls: bool,
                      console: Option<&str>,
                      ui: bool,
                      public: Option<&str>,
                      auth: bool,
                      auto: Option<&AutoTokens>| {
            format_startup_summary(&StartupSummary {
                grpc_addr: grpc.map(|s| s.parse().unwrap()),
                grpc_tls_enabled: tls,
                console_addr: console.map(|s| s.parse().unwrap()),
                embedded_console_ui: ui,
                public_endpoint: public,
                auth_enabled: auth,
                auto_tokens: auto,
            })
        };

        let anonymous = render(
            Some("127.0.0.1:50052"),
            false,
            None,
            false,
            None,
            false,
            None,
        );
        for needle in [
            "gRPC:     http://127.0.0.1:50052",
            "Console:  disabled",
            "Auth:     disabled (anonymous)",
            "export ANYSERVE_ENDPOINT=http://127.0.0.1:50052",
            "export ANYSERVE_TOKEN=\"\"",
        ] {
            assert!(anonymous.contains(needle), "{anonymous}");
        }
        assert!(!anonymous.contains("Public:"));

        let static_auth = render(
            Some("0.0.0.0:50052"),
            true,
            Some("0.0.0.0:3001"),
            true,
            Some("https://relay.example.com"),
            true,
            None,
        );
        for needle in [
            "gRPC:     https://0.0.0.0:50052",
            "Console:  http://0.0.0.0:3001 (embedded UI enabled)",
            "Public:   https://relay.example.com",
            "Auth:     enabled\n",
            "export ANYSERVE_ENDPOINT=https://relay.example.com",
            "export ANYSERVE_TOKEN=<client-or-worker-token>",
        ] {
            assert!(static_auth.contains(needle), "{static_auth}");
        }
        assert!(!static_auth.contains("Client token:"));
        assert!(!static_auth.contains("Worker token:"));

        let saved = AutoTokens {
            client_token: "as_c_0123456789abcdef0123456789abcdef".into(),
            worker_token: "as_w_fedcba9876543210fedcba9876543210".into(),
            persisted_path: Some(PathBuf::from(".anyserve/tokens.env")),
            reused_existing: false,
        };
        let auto_saved = render(
            None,
            false,
            Some("0.0.0.0:3001"),
            false,
            None,
            true,
            Some(&saved),
        );
        for needle in [
            "gRPC:     disabled",
            "Console:  http://0.0.0.0:3001\n",
            "Auth:     enabled (auto-generated, saved to .anyserve/tokens.env)",
            "Client token: as_c_0123456789abcdef0123456789abcdef",
            "Worker token: as_w_fedcba9876543210fedcba9876543210",
            "export ANYSERVE_ENDPOINT=ws://127.0.0.1:3001",
            "export ANYSERVE_TOKEN=as_c_0123456789abcdef0123456789abcdef",
        ] {
            assert!(auto_saved.contains(needle), "{auto_saved}");
        }
        assert!(!auto_saved.contains("(embedded UI enabled)"));

        let reloaded = AutoTokens {
            reused_existing: true,
            ..saved.clone()
        };
        let reloaded_banner = render(
            Some("0.0.0.0:50052"),
            false,
            None,
            false,
            None,
            true,
            Some(&reloaded),
        );
        assert!(
            reloaded_banner
                .contains("Auth:     enabled (auto-token loaded from .anyserve/tokens.env)")
        );
        assert!(reloaded_banner.contains("export ANYSERVE_ENDPOINT=http://127.0.0.1:50052"));

        let ephemeral = AutoTokens {
            persisted_path: None,
            reused_existing: false,
            ..saved
        };
        let ephemeral_banner = render(
            Some("127.0.0.1:50052"),
            false,
            None,
            false,
            None,
            true,
            Some(&ephemeral),
        );
        assert!(ephemeral_banner.contains("Auth:     enabled (auto-generated, ephemeral)"));
        assert!(!anonymous.contains("Console login:"));
        assert!(!static_auth.contains("Console login:"));
        assert!(!reloaded_banner.contains("Console login:"));
        assert!(!ephemeral_banner.contains("Console login:"));
        assert!(auto_saved.contains(
            "Console login: http://127.0.0.1:3001/#token=as_c_0123456789abcdef0123456789abcdef"
        ));
    }

    #[test]
    fn startup_summary_formats_console_login_url_variants_and_encodes_token() {
        let auto = AutoTokens {
            client_token: "as_c_a+b/c=d&e#f%g h".into(),
            worker_token: "as_w_secret".into(),
            persisted_path: None,
            reused_existing: false,
        };

        let ipv6_wildcard = format_startup_summary(&StartupSummary {
            grpc_addr: None,
            grpc_tls_enabled: false,
            console_addr: Some("[::]:3001".parse().unwrap()),
            embedded_console_ui: true,
            public_endpoint: None,
            auth_enabled: true,
            auto_tokens: Some(&auto),
        });
        assert!(
            ipv6_wildcard.contains(
                "Console login: http://[::1]:3001/#token=as_c_a%2Bb%2Fc%3Dd%26e%23f%25g%20h"
            ),
            "{ipv6_wildcard}"
        );

        let wss_public = format_startup_summary(&StartupSummary {
            grpc_addr: None,
            grpc_tls_enabled: false,
            console_addr: Some("127.0.0.1:3001".parse().unwrap()),
            embedded_console_ui: true,
            public_endpoint: Some("wss://demo.trycloudflare.com/"),
            auth_enabled: true,
            auto_tokens: Some(&auto),
        });
        assert!(
            wss_public.contains(
                "Console login: https://demo.trycloudflare.com/#token=as_c_a%2Bb%2Fc%3Dd%26e%23f%25g%20h"
            ),
            "{wss_public}"
        );

        let http_public = format_startup_summary(&StartupSummary {
            grpc_addr: Some("127.0.0.1:50052".parse().unwrap()),
            grpc_tls_enabled: false,
            console_addr: Some("0.0.0.0:3001".parse().unwrap()),
            embedded_console_ui: true,
            public_endpoint: Some("http://relay.local:8080/console/"),
            auth_enabled: true,
            auto_tokens: Some(&auto),
        });
        assert!(
            http_public.contains(
                "Console login: http://relay.local:8080/console/#token=as_c_a%2Bb%2Fc%3Dd%26e%23f%25g%20h"
            ),
            "{http_public}"
        );
    }

    #[test]
    fn startup_json_log_never_leaks_auto_tokens_or_login_url() {
        #[derive(Clone, Default)]
        struct SharedBuf(Arc<Mutex<Vec<u8>>>);

        impl std::io::Write for SharedBuf {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let buf = SharedBuf::default();
        let writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();

        let auto = AutoTokens {
            client_token: "as_c_supersecretclient+token".into(),
            worker_token: "as_w_supersecretworker+token".into(),
            persisted_path: Some(PathBuf::from(".anyserve/tokens.env")),
            reused_existing: false,
        };
        let summary = StartupSummary {
            grpc_addr: None,
            grpc_tls_enabled: false,
            console_addr: Some("0.0.0.0:3001".parse().unwrap()),
            embedded_console_ui: true,
            public_endpoint: Some("wss://demo.example.com"),
            auth_enabled: true,
            auto_tokens: Some(&auto),
        };

        tracing::subscriber::with_default(subscriber, || {
            emit_startup_ready(&summary, true);
        });

        let logged = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(logged.contains("anyserve relay ready"), "{logged}");
        assert!(logged.contains("auth_enabled=true"), "{logged}");
        assert!(
            logged.contains("auto_token_source=\"persisted\""),
            "{logged}"
        );
        assert!(
            logged.contains("public_endpoint=\"wss://demo.example.com\""),
            "{logged}"
        );
        for secret in [
            "as_c_supersecretclient+token",
            "as_c_supersecretclient%2Btoken",
            "as_w_supersecretworker+token",
            "#token=",
        ] {
            assert!(!logged.contains(secret), "leaked {secret} in {logged}");
        }
    }

    #[test]
    fn revocation_backoff_doubles_and_caps_at_30s() {
        let base = Duration::from_secs(2);
        assert_eq!(next_revocation_delay(base, 0), Duration::from_secs(2));
        assert_eq!(next_revocation_delay(base, 1), Duration::from_secs(4));
        assert_eq!(next_revocation_delay(base, 2), Duration::from_secs(8));
        assert_eq!(next_revocation_delay(base, 3), Duration::from_secs(16));
        assert_eq!(next_revocation_delay(base, 4), Duration::from_secs(30));
        assert_eq!(next_revocation_delay(base, 20), Duration::from_secs(30));
    }

    #[tokio::test]
    async fn poll_revocations_once_handles_200_304_401_key_rotation_and_error_disconnects() {
        #[derive(Clone)]
        enum MockMode {
            Snapshot {
                expected_bearer: String,
                version: u64,
                jtis: Vec<String>,
            },
            NotModified {
                expected_bearer: String,
            },
            ServerError,
        }

        let mode = Arc::new(Mutex::new(MockMode::ServerError));
        let mode_route = Arc::clone(&mode);
        let app = Router::new().route(
            "/internal/revocations",
            get(move |headers: HeaderMap| {
                let mode = mode_route.lock().unwrap().clone();
                async move {
                    let bearer = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.strip_prefix("Bearer "));
                    match mode {
                        MockMode::Snapshot {
                            expected_bearer,
                            version,
                            jtis,
                        } => {
                            if bearer != Some(expected_bearer.as_str()) {
                                return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({})));
                            }
                            (
                                StatusCode::OK,
                                Json(serde_json::json!({
                                    "version": version,
                                    "revoked_jtis": jtis,
                                })),
                            )
                        }
                        MockMode::NotModified { expected_bearer } => {
                            if bearer != Some(expected_bearer.as_str()) {
                                return (StatusCode::UNAUTHORIZED, Json(serde_json::json!({})));
                            }
                            (StatusCode::NOT_MODIFIED, Json(serde_json::json!({})))
                        }
                        MockMode::ServerError => (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({"error": "db down"})),
                        ),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let new_key = b"new-signing-key-0123456789abcdef".to_vec();
        let old_key = b"old-signing-key-0123456789abcdef".to_vec();
        let new_bearer = internal_revocation_bearer(&new_key);
        let old_bearer = internal_revocation_bearer(&old_key);

        let auth = AuthPolicy::default().with_signing_keys([new_key.clone(), old_key.clone()]);
        let cfg = AuthRevocationConfig {
            url: format!("http://{addr}/internal/revocations"),
            bearer_token: new_bearer.clone(),
            poll_interval: Duration::from_secs(1),
        };
        let client = build_revocation_http_client().unwrap();
        let grpc_server = TestServer::start(RuntimeConfig::default(), auth.clone()).await;
        let runtime = grpc_server.runtime.clone();
        let router = anyserve_core::router::RuntimeRouter::single(runtime.clone());
        let sync_ok = AtomicBool::new(false);

        let connect_signed_worker = |endpoint: String, token: String, worker_id: &'static str| async move {
            let mut ws = WorkerSession::connect(
                &endpoint,
                Some(&token),
                v2::Hello {
                    worker_id: worker_id.into(),
                    interfaces: vec!["demo.v1".into()],
                    max_concurrency: 1,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let welcome = ws.messages.message().await.unwrap().unwrap().msg;
            assert!(matches!(welcome, Some(v2::server_message::Msg::Welcome(_))));
            ws
        };

        // Connect a worker backed by signed jti-revoked.
        let tok_rev = sign_token(
            &new_key,
            &SignedTokenClaims {
                jti: "jti-revoked".into(),
                ns: "team-a".into(),
                role: "worker".into(),
                sub: "w1".into(),
                iat: 1_700_000_000,
                exp: None,
                fp: None,
            },
        )
        .unwrap();
        let _w_rev = connect_signed_worker(grpc_server.endpoint.clone(), tok_rev, "w-rev").await;
        assert_eq!(runtime.list_workers().len(), 1);

        // 1. 200 OK applies revocation, sets sync_ok=true, and disconnects revoked session.
        *mode.lock().unwrap() = MockMode::Snapshot {
            expected_bearer: new_bearer.clone(),
            version: 1,
            jtis: vec!["jti-revoked".into()],
        };
        poll_revocations_once_all(&client, &cfg, &auth, &router, &sync_ok)
            .await
            .unwrap();
        assert!(sync_ok.load(Ordering::Relaxed));
        assert!(auth.is_jti_revoked("jti-revoked"));
        assert_eq!(runtime.snapshot().workers.total, 0);
        assert!(
            runtime
                .list_workers()
                .iter()
                .all(|w| !w.connected && w.offline_since_ms.is_some())
        );

        // 2. 304 Not Modified keeps sync_ok=true and updates last_sync.
        *mode.lock().unwrap() = MockMode::NotModified {
            expected_bearer: new_bearer,
        };
        poll_revocations_once_all(&client, &cfg, &auth, &router, &sync_ok)
            .await
            .unwrap();
        assert!(sync_ok.load(Ordering::Relaxed));
        assert!(auth.revocation_last_sync_at_ms().is_some());

        // 3. 401 on primary bearer falls back to secondary key during signing-key rotation.
        *mode.lock().unwrap() = MockMode::Snapshot {
            expected_bearer: old_bearer,
            version: 2,
            jtis: vec!["jti-revoked".into(), "jti-rotated".into()],
        };
        poll_revocations_once_all(&client, &cfg, &auth, &router, &sync_ok)
            .await
            .unwrap();
        assert!(sync_ok.load(Ordering::Relaxed));
        assert!(auth.is_jti_revoked("jti-rotated"));
        assert_eq!(auth.revocation_version(), 2);

        // 4. HTTP 500 sets sync_ok=false while STILL disconnecting expired sessions across ALL shards.
        let shard1_server = TestServer::start(RuntimeConfig::default(), auth.clone()).await;
        let multi_router = anyserve_core::router::RuntimeRouter::new(
            vec![runtime.clone(), shard1_server.runtime.clone()],
            2,
        )
        .unwrap();
        let now_secs = anyserve_core::now_ms() / 1000;
        let tok_exp = sign_token(
            &new_key,
            &SignedTokenClaims {
                jti: "jti-exp".into(),
                ns: "team-a".into(),
                role: "worker".into(),
                sub: "w-exp".into(),
                iat: now_secs,
                exp: Some(now_secs + 1),
                fp: None,
            },
        )
        .unwrap();
        let _w_exp_0 =
            connect_signed_worker(grpc_server.endpoint.clone(), tok_exp.clone(), "w-exp-0").await;
        let _w_exp_1 =
            connect_signed_worker(shard1_server.endpoint.clone(), tok_exp, "w-exp-1").await;
        assert_eq!(runtime.snapshot().workers.total, 1);
        assert_eq!(shard1_server.runtime.snapshot().workers.total, 1);
        tokio::time::sleep(Duration::from_millis(1200)).await;

        *mode.lock().unwrap() = MockMode::ServerError;
        let err = poll_revocations_once_all(&client, &cfg, &auth, &multi_router, &sync_ok)
            .await
            .unwrap_err();
        assert!(err.contains("500"), "{err}");
        assert!(!sync_ok.load(Ordering::Relaxed));
        assert_eq!(
            runtime.snapshot().workers.total,
            0,
            "shard 0 expired session must still be disconnected when HTTP poll fails"
        );
        assert_eq!(
            shard1_server.runtime.snapshot().workers.total,
            0,
            "shard 1 expired session must still be disconnected when HTTP poll fails"
        );

        shard1_server.stop().await;
        grpc_server.stop().await;
        server_task.abort();
    }
}
