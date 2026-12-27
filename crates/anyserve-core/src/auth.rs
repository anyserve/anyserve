//! Bearer-token authentication for the control plane.

use std::borrow::Cow;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};
use std::time::Duration;

use ahash::AHashSet;
use anyhow::Context as _;
use arc_swap::ArcSwap;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tonic::Status;
use tonic::body::BoxBody;
use tonic::metadata::{AsciiMetadataKey, MetadataMap};
use tower::{Layer, Service};

pub const DEFAULT_NAMESPACE: &str = "default";
pub use anyserve_proto::wire::NAMESPACE_HEADER;
pub const SIGNED_TOKEN_PREFIX: &str = "asv1.";
pub const SIGNING_KEYS_ENV: &str = "ANYSERVE_TOKEN_SIGNING_KEY";
pub const WS_SUBPROTOCOL_V2: &str = "anyserve.v2";
pub const WS_BEARER_SUBPROTOCOL_PREFIX: &str = "anyserve.bearer.";

pub(crate) const INVALIDATED_TOKEN_MESSAGE: &str = "bearer token has been revoked or expired";

static NAMESPACE_GRPC_KEY: LazyLock<AsciiMetadataKey> =
    LazyLock::new(|| AsciiMetadataKey::from_static(NAMESPACE_HEADER));

#[allow(clippy::result_large_err)]
pub(crate) fn namespace_from_grpc_metadata(metadata: &MetadataMap) -> Result<Cow<'_, str>, Status> {
    match metadata
        .get(&*NAMESPACE_GRPC_KEY)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        Some(ns) => validate_namespace(ns).map(Cow::Borrowed),
        None => Ok(Cow::Borrowed(DEFAULT_NAMESPACE)),
    }
}

/// Splits a comma-separated signing-key list, dropping blank entries; the first key signs.
pub fn parse_signing_keys(raw: &str) -> Vec<Vec<u8>> {
    raw.split(',')
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(|k| k.as_bytes().to_vec())
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedTokenClaims {
    pub jti: String,
    pub ns: String,
    pub role: String,
    pub sub: String,
    pub iat: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exp: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fp: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevocationSnapshot {
    pub version: u64,
    #[serde(default)]
    pub revoked_jtis: Vec<String>,
}

fn now_secs() -> u64 {
    crate::now_ms() / 1000
}

fn hmac_sha256_parts(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    const BLOCK_LEN: usize = 64;
    let mut k0 = [0u8; BLOCK_LEN];
    if key.len() > BLOCK_LEN {
        k0[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k0[..key.len()].copy_from_slice(key);
    }
    let (mut ipad, mut opad) = ([0x36u8; BLOCK_LEN], [0x5cu8; BLOCK_LEN]);
    for i in 0..BLOCK_LEN {
        ipad[i] ^= k0[i];
        opad[i] ^= k0[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    for part in parts {
        inner.update(part);
    }
    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner.finalize());
    outer.finalize().into()
}

pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    hmac_sha256_parts(key, &[data])
}

fn parse_role(raw: &str) -> Option<Role> {
    match raw {
        "client" => Some(Role::Client),
        "worker" => Some(Role::Worker),
        _ => None,
    }
}

/// Signs claims into a stateless `asv1.<b64url-json>.<b64url-hmac>` bearer token.
pub fn sign_token(key: &[u8], claims: &SignedTokenClaims) -> anyhow::Result<String> {
    anyhow::ensure!(!key.is_empty(), "signing key must not be empty");
    anyhow::ensure!(!claims.jti.trim().is_empty(), "token jti must not be empty");
    validate_namespace(&claims.ns)
        .map_err(|s| anyhow::anyhow!("invalid token namespace: {}", s.message()))?;
    anyhow::ensure!(
        parse_role(&claims.role).is_some(),
        "token role must be 'client' or 'worker'"
    );
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).context("serialize claims")?);
    let mac = hmac_sha256_parts(key, &[SIGNED_TOKEN_PREFIX.as_bytes(), payload.as_bytes()]);
    let sig = URL_SAFE_NO_PAD.encode(mac);
    Ok(format!("{SIGNED_TOKEN_PREFIX}{payload}.{sig}"))
}

/// Verifies an `asv1.` signed token against all configured keys in constant time.
pub fn verify_signed_token(
    token: &str,
    keys: &[Vec<u8>],
    now_secs: u64,
) -> Option<SignedTokenClaims> {
    if keys.is_empty() {
        return None;
    }
    let (payload_b64, sig_b64) = split_signed_token(token)?;
    let sig = URL_SAFE_NO_PAD.decode(sig_b64).ok()?;
    if !signature_matches(keys, payload_b64, &sig) {
        return None;
    }
    let claims: SignedTokenClaims =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload_b64).ok()?).ok()?;
    if claims.jti.trim().is_empty()
        || validate_namespace(&claims.ns).is_err()
        || parse_role(&claims.role).is_none()
        || claims.exp.is_some_and(|exp| now_secs >= exp)
    {
        return None;
    }
    Some(claims)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectedToken {
    pub claims: SignedTokenClaims,
    pub signature_valid: Option<bool>,
}

fn split_signed_token(token: &str) -> Option<(&str, &str)> {
    let (payload_b64, sig_b64) = token.strip_prefix(SIGNED_TOKEN_PREFIX)?.split_once('.')?;
    (!sig_b64.contains('.')).then_some((payload_b64, sig_b64))
}

fn signature_matches(keys: &[Vec<u8>], payload_b64: &str, sig: &[u8]) -> bool {
    if sig.len() != 32 {
        return false;
    }
    let parts = [SIGNED_TOKEN_PREFIX.as_bytes(), payload_b64.as_bytes()];
    keys.iter()
        .filter(|key| !key.is_empty())
        .fold(false, |ok, key| {
            ok | constant_time_bytes_eq(&hmac_sha256_parts(key, &parts), sig)
        })
}

pub fn inspect_signed_token(token: &str, keys: &[Vec<u8>]) -> anyhow::Result<InspectedToken> {
    let (payload_b64, sig_b64) = split_signed_token(token).with_context(|| {
        format!("token must have the form '{SIGNED_TOKEN_PREFIX}<payload>.<signature>'")
    })?;
    let raw_claims = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .context("decode token payload")?;
    let claims: SignedTokenClaims =
        serde_json::from_slice(&raw_claims).context("parse token claims JSON")?;
    let signature_valid = if keys.is_empty() {
        None
    } else {
        let sig = URL_SAFE_NO_PAD
            .decode(sig_b64)
            .context("decode token signature")?;
        Some(signature_matches(keys, payload_b64, &sig))
    };
    Ok(InspectedToken {
        claims,
        signature_valid,
    })
}

pub fn internal_revocation_bearer(signing_key: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"anyserve-internal-revocations:");
    hasher.update(signing_key);
    crate::runtime::identity::hex(&hasher.finalize())
}

pub fn constant_time_eq(left: &str, right: &str) -> bool {
    constant_time_bytes_eq(left.as_bytes(), right.as_bytes())
}

fn constant_time_bytes_eq(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .fold(0u8, |diff, (a, b)| diff | (a ^ b))
            == 0
}

const V2_CLIENT_PREFIX: &str = "/anyserve.v2.Client/";
const V2_WORKER_PREFIX: &str = "/anyserve.v2.Worker/";
const HEALTH_PREFIX: &str = "/grpc.health.v1.Health/";
const REFLECTION_PREFIX: &str = "/grpc.reflection.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Client,
    Worker,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub namespace: String,
    pub role: Role,
    pub subject: String,
    pub forced_pool: Option<String>,
    pub is_operator: bool,
    pub jti: Option<String>,
    pub exp: Option<u64>,
}

impl Default for Principal {
    fn default() -> Self {
        Self {
            namespace: DEFAULT_NAMESPACE.to_string(),
            role: Role::Client,
            subject: "anonymous".to_string(),
            forced_pool: None,
            is_operator: true,
            jti: None,
            exp: None,
        }
    }
}

/// Validates a tenant namespace identifier (`1..=64` ASCII `[a-zA-Z0-9._-]`).
#[allow(clippy::result_large_err)]
pub fn validate_namespace(namespace: &str) -> Result<&str, Status> {
    if namespace.is_empty()
        || namespace.len() > 64
        || !namespace
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(Status::invalid_argument(
            "namespace must be 1..=64 ASCII characters in [a-zA-Z0-9._-]",
        ));
    }
    Ok(namespace)
}

pub fn generate_token(prefix: &str) -> String {
    format!("{prefix}{}", uuid::Uuid::new_v4().simple())
}

#[derive(Clone, PartialEq, Eq)]
pub struct ScopedToken {
    pub token: String,
    pub role: Role,
    pub namespace: String,
    pub subject: String,
    pub forced_pool: Option<String>,
}

impl std::fmt::Debug for ScopedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedToken")
            .field("token", &"[redacted]")
            .field("role", &self.role)
            .field("namespace", &self.namespace)
            .field("subject", &self.subject)
            .field("forced_pool", &self.forced_pool)
            .finish()
    }
}

#[derive(Clone)]
pub struct AuthPolicy {
    client_tokens: Vec<String>,
    worker_tokens: Vec<String>,
    scoped_tokens: Vec<ScopedToken>,
    signing_keys: Vec<Vec<u8>>,
    revoked_jtis: Arc<ArcSwap<AHashSet<String>>>,
    revocation_version: Arc<AtomicU64>,
    revocation_last_sync_at_ms: Arc<AtomicU64>,
    revocation_tx: Arc<tokio::sync::watch::Sender<u64>>,
    auth_rejections_total: Arc<AtomicU64>,
}

impl Default for AuthPolicy {
    fn default() -> Self {
        Self::new(std::iter::empty(), std::iter::empty())
    }
}

impl std::fmt::Debug for AuthPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthPolicy")
            .field("client_token_count", &self.client_tokens.len())
            .field("worker_token_count", &self.worker_tokens.len())
            .field("scoped_tokens", &self.scoped_tokens)
            .field("signing_key_count", &self.signing_keys.len())
            .field("revocation_version", &self.revocation_version())
            .finish()
    }
}

#[allow(clippy::result_large_err)]
impl AuthPolicy {
    pub fn new(
        client_tokens: impl IntoIterator<Item = String>,
        worker_tokens: impl IntoIterator<Item = String>,
    ) -> Self {
        let clean = |iter: &mut dyn Iterator<Item = String>| -> Vec<String> {
            let mut out: Vec<String> = iter
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect();
            out.sort();
            out.dedup();
            out
        };
        let (revocation_tx, _) = tokio::sync::watch::channel(0u64);
        Self {
            client_tokens: clean(&mut client_tokens.into_iter()),
            worker_tokens: clean(&mut worker_tokens.into_iter()),
            scoped_tokens: Vec::new(),
            signing_keys: Vec::new(),
            revoked_jtis: Arc::new(ArcSwap::from_pointee(AHashSet::new())),
            revocation_version: Arc::new(AtomicU64::new(0)),
            revocation_last_sync_at_ms: Arc::new(AtomicU64::new(0)),
            revocation_tx: Arc::new(revocation_tx),
            auth_rejections_total: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn with_scoped_tokens(mut self, tokens: impl IntoIterator<Item = ScopedToken>) -> Self {
        self.scoped_tokens = tokens
            .into_iter()
            .filter_map(|mut entry| {
                entry.token = entry.token.trim().to_string();
                (!entry.token.is_empty()).then_some(entry)
            })
            .collect();
        self
    }

    pub fn with_signing_keys(mut self, keys: impl IntoIterator<Item = Vec<u8>>) -> Self {
        self.signing_keys = keys.into_iter().filter(|k| !k.is_empty()).collect();
        self
    }

    pub fn revocation_version(&self) -> u64 {
        self.revocation_version.load(Ordering::Acquire)
    }

    pub fn revocation_last_sync_at_ms(&self) -> Option<u64> {
        let ts = self.revocation_last_sync_at_ms.load(Ordering::Acquire);
        (ts > 0).then_some(ts)
    }

    pub fn mark_revocation_synced(&self) {
        self.revocation_last_sync_at_ms
            .store(crate::now_ms().max(1), Ordering::Release);
    }

    pub fn apply_revocations(&self, snapshot: RevocationSnapshot) {
        self.revoked_jtis
            .store(Arc::new(snapshot.revoked_jtis.into_iter().collect()));
        self.revocation_version
            .store(snapshot.version, Ordering::Release);
        self.mark_revocation_synced();
        self.revocation_tx
            .send_modify(|seq| *seq = seq.wrapping_add(1));
    }

    pub fn subscribe_revocations(&self) -> tokio::sync::watch::Receiver<u64> {
        self.revocation_tx.subscribe()
    }

    pub fn signing_key_count(&self) -> usize {
        self.signing_keys.len()
    }

    pub fn revocation_bearers(&self) -> Vec<String> {
        self.signing_keys
            .iter()
            .map(|k| internal_revocation_bearer(k))
            .collect()
    }

    pub fn is_jti_revoked(&self, jti: &str) -> bool {
        self.revoked_jtis.load().contains(jti)
    }

    pub(crate) fn is_principal_invalidated(&self, principal: &Principal, now_secs: u64) -> bool {
        principal.exp.is_some_and(|exp| exp <= now_secs)
            || principal
                .jti
                .as_deref()
                .is_some_and(|jti| self.is_jti_revoked(jti))
    }

    pub(crate) fn check_principal(&self, principal: &Principal) -> Result<(), Status> {
        if self.is_principal_invalidated(principal, now_secs()) {
            return self.reject(Status::unauthenticated(INVALIDATED_TOKEN_MESSAGE));
        }
        Ok(())
    }

    pub fn auth_rejections_total(&self) -> u64 {
        self.auth_rejections_total.load(Ordering::Relaxed)
    }

    pub fn record_rejection(&self) {
        self.auth_rejections_total.fetch_add(1, Ordering::Relaxed);
    }

    fn reject<T>(&self, status: Status) -> Result<T, Status> {
        self.record_rejection();
        Err(status)
    }

    pub fn is_enabled(&self) -> bool {
        !self.client_tokens.is_empty()
            || !self.worker_tokens.is_empty()
            || !self.scoped_tokens.is_empty()
            || !self.signing_keys.is_empty()
    }

    pub fn role_for_token(&self, token: &str) -> Option<Role> {
        self.principal_for_token(token).map(|p| p.role)
    }

    pub fn principal_for_token(&self, candidate: &str) -> Option<Principal> {
        let mut matched: Option<Principal> = None;
        for entry in &self.scoped_tokens {
            if constant_time_eq(&entry.token, candidate) && matched.is_none() {
                matched = Some(Principal {
                    namespace: entry.namespace.clone(),
                    role: entry.role,
                    subject: entry.subject.clone(),
                    forced_pool: entry.forced_pool.clone(),
                    is_operator: false,
                    jti: None,
                    exp: None,
                });
            }
        }
        if contains_token(&self.worker_tokens, candidate) && matched.is_none() {
            matched = Some(Principal {
                role: Role::Worker,
                subject: "worker-token".to_string(),
                is_operator: false,
                ..Principal::default()
            });
        }
        if contains_token(&self.client_tokens, candidate) && matched.is_none() {
            matched = Some(Principal {
                subject: "client-token".to_string(),
                ..Principal::default()
            });
        }
        if matched.is_none()
            && !self.signing_keys.is_empty()
            && let Some(claims) = verify_signed_token(candidate, &self.signing_keys, now_secs())
            && !self.is_jti_revoked(&claims.jti)
            && let Some(role) = parse_role(&claims.role)
        {
            matched = Some(Principal {
                namespace: claims.ns,
                role,
                subject: claims.sub,
                forced_pool: claims.fp,
                is_operator: false,
                jti: Some(claims.jti),
                exp: claims.exp,
            });
        }
        matched
    }

    pub fn authorize_operator_headers(&self, headers: &HeaderMap) -> Result<(), Status> {
        if !self.is_enabled() {
            return Ok(());
        }
        self.authenticate_token(
            bearer_token(headers),
            |p| p.role == Role::Client && p.is_operator,
            "management API requires an operator client token",
        )
        .map(|_| ())
    }

    pub fn authorize_console_headers(&self, headers: &HeaderMap) -> Result<Principal, Status> {
        self.authenticate_headers(
            headers,
            Role::Client,
            |p| p.role == Role::Client,
            "worker token cannot access console API",
        )
    }

    pub fn authorize(&self, path: &str, headers: &HeaderMap) -> Result<(), Status> {
        self.verify(path, headers).map(|_| ())
    }

    fn unauthenticated_principal(role: Role, headers: &HeaderMap) -> Result<Principal, Status> {
        let namespace = match headers
            .get(NAMESPACE_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            Some(ns) => validate_namespace(ns)?.to_string(),
            None => DEFAULT_NAMESPACE.to_string(),
        };
        Ok(Principal {
            namespace,
            role,
            is_operator: role == Role::Client,
            ..Principal::default()
        })
    }

    pub fn verify(&self, path: &str, headers: &HeaderMap) -> Result<Option<Principal>, Status> {
        if path.starts_with(HEALTH_PREFIX) || path.starts_with(REFLECTION_PREFIX) {
            return Ok(None);
        }
        let default_role = if path.starts_with(V2_WORKER_PREFIX) {
            Role::Worker
        } else {
            Role::Client
        };
        self.authenticate_headers(
            headers,
            default_role,
            |p| {
                !((p.role == Role::Client && path.starts_with(V2_WORKER_PREFIX))
                    || (p.role == Role::Worker && path.starts_with(V2_CLIENT_PREFIX)))
            },
            "token role cannot call this execution service",
        )
        .map(Some)
    }

    pub fn verify_client_headers(&self, headers: &HeaderMap) -> Result<Principal, Status> {
        self.verify_role_headers(headers, Role::Client)
    }

    pub fn verify_worker_headers(&self, headers: &HeaderMap) -> Result<Principal, Status> {
        self.verify_role_headers(headers, Role::Worker)
    }

    pub fn verify_ws_client_headers(&self, headers: &HeaderMap) -> Result<WsAuthResult, Status> {
        self.verify_ws_role_headers(headers, Role::Client)
    }

    pub fn verify_ws_worker_headers(&self, headers: &HeaderMap) -> Result<WsAuthResult, Status> {
        self.verify_ws_role_headers(headers, Role::Worker)
    }

    fn verify_ws_role_headers(
        &self,
        headers: &HeaderMap,
        expected: Role,
    ) -> Result<WsAuthResult, Status> {
        let (selected_protocol, subprotocol_token) = match parse_ws_subprotocols(headers) {
            Ok(parsed) => parsed,
            Err(status) => return self.reject(status),
        };
        let principal = if !self.is_enabled() {
            Self::unauthenticated_principal(expected, headers)?
        } else {
            let token = subprotocol_token
                .as_deref()
                .or_else(|| bearer_token(headers));
            self.authenticate_token(token, |p| p.role == expected, role_denied_message(expected))?
        };
        Ok(WsAuthResult {
            principal,
            selected_protocol,
        })
    }

    fn verify_role_headers(
        &self,
        headers: &HeaderMap,
        expected: Role,
    ) -> Result<Principal, Status> {
        self.authenticate_headers(
            headers,
            expected,
            |p| p.role == expected,
            role_denied_message(expected),
        )
    }

    fn authenticate_headers(
        &self,
        headers: &HeaderMap,
        default_role: Role,
        allow: impl FnOnce(&Principal) -> bool,
        denied_message: &'static str,
    ) -> Result<Principal, Status> {
        if !self.is_enabled() {
            return Self::unauthenticated_principal(default_role, headers);
        }
        self.authenticate_token(bearer_token(headers), allow, denied_message)
    }

    fn authenticate_token(
        &self,
        token: Option<&str>,
        allow: impl FnOnce(&Principal) -> bool,
        denied_message: &'static str,
    ) -> Result<Principal, Status> {
        match token.and_then(|t| self.principal_for_token(t)) {
            Some(principal) if allow(&principal) => Ok(principal),
            Some(_) => self.reject(Status::permission_denied(denied_message)),
            None => self.reject(Status::unauthenticated("missing or invalid bearer token")),
        }
    }
}

fn role_denied_message(expected: Role) -> &'static str {
    match expected {
        Role::Client => "worker token cannot be used for client requests",
        Role::Worker => "client token cannot be used for worker requests",
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WsAuthResult {
    pub principal: Principal,
    pub selected_protocol: Option<&'static str>,
}

#[allow(clippy::result_large_err)]
fn parse_ws_subprotocols(
    headers: &HeaderMap,
) -> Result<(Option<&'static str>, Option<String>), Status> {
    let mut has_v2 = false;
    let mut bearer_encoded: Option<&str> = None;
    for raw in headers.get_all(http::header::SEC_WEBSOCKET_PROTOCOL) {
        let value = raw
            .to_str()
            .map_err(|_| Status::invalid_argument("invalid Sec-WebSocket-Protocol header"))?;
        for proto in value.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            if proto == WS_SUBPROTOCOL_V2 {
                has_v2 = true;
            } else if let Some(encoded) = proto.strip_prefix(WS_BEARER_SUBPROTOCOL_PREFIX) {
                if bearer_encoded.is_some() {
                    return Err(Status::invalid_argument(
                        "duplicate WebSocket bearer subprotocol",
                    ));
                }
                bearer_encoded = Some(encoded);
            }
        }
    }
    let decoded_token = match bearer_encoded {
        Some(encoded) => {
            if headers.contains_key(http::header::AUTHORIZATION) {
                return Err(Status::invalid_argument(
                    "cannot supply both Authorization header and WebSocket bearer subprotocol",
                ));
            }
            if !has_v2 {
                return Err(Status::invalid_argument(
                    "WebSocket bearer subprotocol requires 'anyserve.v2' subprotocol",
                ));
            }
            let invalid = || Status::invalid_argument("invalid WebSocket bearer subprotocol");
            let bytes = (!encoded.is_empty())
                .then(|| URL_SAFE_NO_PAD.decode(encoded).ok())
                .flatten()
                .ok_or_else(invalid)?;
            let decoded = String::from_utf8(bytes).map_err(|_| invalid())?;
            let trimmed = decoded.trim();
            if trimmed.is_empty() {
                return Err(invalid());
            }
            Some(trimmed.to_owned())
        }
        None => None,
    };
    Ok((has_v2.then_some(WS_SUBPROTOCOL_V2), decoded_token))
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("Bearer ")
                .or_else(|| v.strip_prefix("bearer "))
        })
        .map(str::trim)
}

fn contains_token(tokens: &[String], candidate: &str) -> bool {
    tokens.iter().fold(false, |found, token| {
        found | constant_time_eq(token, candidate)
    })
}

const MAX_EXPIRY_SLEEP: Duration = Duration::from_secs(86_400);

async fn wait_for_expiry(exp: Option<u64>) {
    let Some(exp) = exp else {
        return std::future::pending().await;
    };
    let exp_ms = exp.saturating_mul(1000);
    loop {
        let now_ms = crate::now_ms();
        if now_ms >= exp_ms {
            return;
        }
        tokio::time::sleep(Duration::from_millis(exp_ms - now_ms).min(MAX_EXPIRY_SLEEP)).await;
    }
}

pub(crate) async fn wait_credential_invalidated(auth: &AuthPolicy, principal: &Principal) {
    if principal.jti.is_none() && principal.exp.is_none() {
        return std::future::pending().await;
    }
    let mut rev_rx = auth.subscribe_revocations();
    let _ = rev_rx.borrow_and_update();
    if auth.is_principal_invalidated(principal, now_secs()) {
        return;
    }
    let wait_revocation = async {
        let Some(jti) = principal.jti.as_deref() else {
            return std::future::pending().await;
        };
        while rev_rx.changed().await.is_ok() {
            if auth.is_jti_revoked(jti) {
                return;
            }
        }
        std::future::pending().await
    };
    tokio::select! {
        _ = wait_for_expiry(principal.exp) => {}
        _ = wait_revocation => {}
    }
}

pub(crate) async fn wait_optional_credential_invalidated(
    auth: Option<&AuthPolicy>,
    principal: Option<&Principal>,
) {
    match (auth, principal) {
        (Some(auth), Some(principal)) => wait_credential_invalidated(auth, principal).await,
        _ => std::future::pending().await,
    }
}

#[derive(Clone)]
pub struct AuthLayer {
    policy: Option<Arc<AuthPolicy>>,
}

impl AuthLayer {
    pub fn new(policy: AuthPolicy) -> Self {
        Self {
            policy: policy.is_enabled().then(|| Arc::new(policy)),
        }
    }
}

impl<S> Layer<S> for AuthLayer {
    type Service = AuthService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        AuthService {
            inner,
            policy: self.policy.clone(),
        }
    }
}

#[derive(Clone)]
pub struct AuthService<S> {
    inner: S,
    policy: Option<Arc<AuthPolicy>>,
}

pin_project_lite::pin_project! {
    #[project = AuthFutureProj]
    pub enum AuthFuture<F> {
        Inner { #[pin] fut: F },
        Reject { response: Option<http::Response<BoxBody>> },
    }
}

impl<F, E> Future for AuthFuture<F>
where
    F: Future<Output = Result<http::Response<BoxBody>, E>>,
{
    type Output = Result<http::Response<BoxBody>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project() {
            AuthFutureProj::Inner { fut } => fut.poll(cx),
            AuthFutureProj::Reject { response } => {
                Poll::Ready(Ok(response.take().expect("polled after completion")))
            }
        }
    }
}

impl<S, B> Service<http::Request<B>> for AuthService<S>
where
    S: Service<http::Request<B>, Response = http::Response<BoxBody>>,
    S::Future: Send + 'static,
{
    type Response = http::Response<BoxBody>;
    type Error = S::Error;
    type Future = AuthFuture<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        let Some(policy) = &self.policy else {
            return AuthFuture::Inner {
                fut: self.inner.call(request),
            };
        };
        match policy.verify(request.uri().path(), request.headers()) {
            Ok(principal) => {
                if let Some(principal) = principal {
                    request.extensions_mut().insert(principal);
                    request.extensions_mut().insert(Arc::clone(policy));
                }
                AuthFuture::Inner {
                    fut: self.inner.call(request),
                }
            }
            Err(status) => AuthFuture::Reject {
                response: Some(status.into_http()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(token: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            http::header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        h
    }

    #[test]
    fn static_scoped_role_operator_and_redaction_invariants() {
        let scoped = ScopedToken {
            token: "tok-robot".into(),
            role: Role::Worker,
            namespace: "factory-a".into(),
            subject: "jetson-1".into(),
            forced_pool: Some("jetson-local".into()),
        };
        let policy = AuthPolicy::new(["op-client".into()], ["op-worker".into()])
            .with_scoped_tokens([scoped]);

        assert!(
            policy
                .authorize("/grpc.health.v1.Health/Check", &HeaderMap::new())
                .is_ok()
        );
        assert!(
            policy
                .authorize("/anyserve.v2.Client/Submit", &headers("op-client"))
                .is_ok()
        );
        assert_eq!(
            policy
                .authorize("/anyserve.v2.Client/Submit", &headers("op-worker"))
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            policy
                .authorize("/anyserve.v2.Worker/Session", &headers("op-client"))
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            policy
                .authorize("/anyserve.v2.Client/GetJob", &HeaderMap::new())
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        assert!(
            policy
                .authorize_operator_headers(&headers("op-client"))
                .is_ok()
        );
        assert_eq!(
            policy
                .authorize_operator_headers(&headers("op-worker"))
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );

        let mut spoofed = headers("tok-robot");
        spoofed.insert(NAMESPACE_HEADER, "spoofed".parse().unwrap());
        let p = policy.verify_worker_headers(&spoofed).unwrap();
        assert_eq!(p.namespace, "factory-a");
        assert_eq!(p.forced_pool.as_deref(), Some("jetson-local"));

        let dbg = format!("{policy:?}");
        assert!(
            !dbg.contains("op-client") && !dbg.contains("tok-robot") && dbg.contains("[redacted]")
        );
    }

    #[test]
    fn signed_tokens_hmac_rotation_expiry_and_revocation() {
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            crate::runtime::identity::hex(&mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );

        let key1 = b"primary-signing-secret-32-bytes!!".to_vec();
        let key2 = b"rotated-signing-secret-32-bytes!!".to_vec();
        let claims = SignedTokenClaims {
            jti: "jti-1".into(),
            ns: "gh-42".into(),
            role: "client".into(),
            sub: "gh:octocat".into(),
            iat: 1_700_000_000,
            exp: Some(now_secs() + 3600),
            fp: Some("gpu-a".into()),
        };
        let token = sign_token(&key1, &claims).unwrap();
        let policy = AuthPolicy::default().with_signing_keys([key2.clone(), key1.clone()]);
        let p = policy.authorize_console_headers(&headers(&token)).unwrap();
        assert_eq!((p.namespace.as_str(), p.is_operator), ("gh-42", false));
        assert_eq!(
            policy
                .authorize_operator_headers(&headers(&token))
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );

        let expired = sign_token(
            &key1,
            &SignedTokenClaims {
                exp: Some(now_secs().saturating_sub(1)),
                ..claims.clone()
            },
        )
        .unwrap();
        assert!(policy.principal_for_token(&expired).is_none());

        policy.apply_revocations(RevocationSnapshot {
            version: 7,
            revoked_jtis: vec!["jti-1".into()],
        });
        assert_eq!(policy.revocation_version(), 7);
        assert!(policy.principal_for_token(&token).is_none());
    }
}
