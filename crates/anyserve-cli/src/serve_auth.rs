//! Client-role authentication for the management HTTP API.

use std::sync::Arc;

use anyserve_core::auth::{AuthPolicy, Principal, Role};
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode, header::AUTHORIZATION};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

pub(crate) const PUBLIC_DEMO_SUBJECT_PREFIX: &str = "public-demo:";

#[derive(Clone)]
pub(crate) struct ConsoleAuthState {
    pub(crate) policy: Arc<AuthPolicy>,
    pub(crate) public_demo_namespace: Option<Arc<str>>,
}

pub(crate) async fn require_client_token(
    State(auth): State<ConsoleAuthState>,
    mut request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    if matches!(path, "/healthz" | "/readyz" | "/api/info") {
        return next.run(request).await;
    }
    if matches!(path, "/metrics" | "/api/settings" | "/api/settings/reset") {
        return match auth.policy.authorize_operator_headers(request.headers()) {
            Ok(()) => next.run(request).await,
            Err(status) => auth_error_response(status),
        };
    }
    let has_auth_header = request.headers().contains_key(AUTHORIZATION);
    if !has_auth_header
        && request.method() == Method::GET
        && let Some(demo_ns) = auth.public_demo_namespace.as_deref()
        && is_public_demo_read_path(path)
    {
        request.extensions_mut().insert(Principal {
            role: Role::Client,
            namespace: demo_ns.to_owned(),
            subject: format!("{PUBLIC_DEMO_SUBJECT_PREFIX}{demo_ns}"),
            is_operator: false,
            forced_pool: None,
            jti: None,
            exp: None,
        });
        return next.run(request).await;
    }
    match auth.policy.authorize_console_headers(request.headers()) {
        Ok(principal) => {
            request.extensions_mut().insert(principal);
            next.run(request).await
        }
        Err(status) => auth_error_response(status),
    }
}

fn is_public_demo_read_path(path: &str) -> bool {
    matches!(
        path,
        "/api/overview" | "/api/jobs" | "/api/workers" | "/api/analytics/jobs"
    ) || (path.starts_with("/api/jobs/") && !path.ends_with("/cancel"))
}

fn auth_error_response(status: tonic::Status) -> Response {
    let code = if status.code() == tonic::Code::PermissionDenied {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::UNAUTHORIZED
    };
    (
        code,
        axum::Json(serde_json::json!({ "error": status.message() })),
    )
        .into_response()
}
