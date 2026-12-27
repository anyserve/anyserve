//! Native clients and outbound worker sessions for the execution protocol.
#[cfg(feature = "direct")]
pub mod direct;
pub mod execution;
pub(crate) mod ws_transport;
pub use anyserve_proto::v2;
pub use execution::ExecutionClient;

use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use tonic::metadata::AsciiMetadataValue;
use tonic::service::Interceptor;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Status};

pub const DIRECT_URI_SCHEME: &str = "anyserve+iroh";
pub const DIRECT_CAPABILITY_KEY: &str = "anyserve.direct";
pub const DIRECT_CAPABILITY_VALUE: &str = "1";
pub const DIRECT_STREAM_CAPABILITY_KEY: &str = "anyserve.direct_stream";
pub const DIRECT_STREAM_URI_METADATA_KEY: &str = "anyserve.direct_stream_uri";
pub const DIRECT_STREAM_RECEIPT_METADATA_KEY: &str = "anyserve.direct_stream_receipt";
pub const OBJECT_SHA256_METADATA_KEY: &str = "anyserve.sha256";
pub const OBJECT_SIZE_METADATA_KEY: &str = "anyserve.size_bytes";
pub const DIRECT_PATH_METADATA_KEY: &str = "anyserve.direct_path";
pub const DIRECT_BYTES_METADATA_KEY: &str = "anyserve.direct_bytes";
pub const ERROR_CODE_DIRECT_UNSUPPORTED: &str = "direct_unsupported";
pub const ERROR_CODE_DIRECT_PUBLIC_RELAY_THROTTLED: &str = "direct_public_relay_throttled";
pub const ERROR_CODE_OUTPUT_INTERRUPTED: &str = "output_interrupted";
pub const TOKEN_ENV: &str = "ANYSERVE_TOKEN";
pub const NAMESPACE_ENV: &str = "ANYSERVE_NAMESPACE";

pub fn is_direct_uri(uri: &str) -> bool {
    uri.starts_with("anyserve+iroh://")
}

/// Redacts the capability token path segment and `addr=` IP query values of an
/// `anyserve+iroh://` URI while preserving endpoint ID and `relay=` URLs.
pub fn redact_direct_uri(uri: &str) -> String {
    let Some(rest) = uri.strip_prefix("anyserve+iroh://") else {
        return uri.to_owned();
    };
    let (without_frag, frag) = rest
        .split_once('#')
        .map_or((rest, None), |(a, b)| (a, Some(b)));
    let (auth_path, query) = without_frag
        .split_once('?')
        .map_or((without_frag, None), |(a, q)| (a, Some(q)));

    let mut out = String::with_capacity(uri.len() + 16);
    out.push_str("anyserve+iroh://");
    match auth_path.split_once('/') {
        Some((authority, path)) if !path.is_empty() => {
            out.push_str(authority);
            out.push_str("/[redacted]");
        }
        _ => out.push_str(auth_path),
    }
    if let Some(q) = query.filter(|q| !q.is_empty()) {
        out.push('?');
        for (idx, pair) in q.split('&').enumerate() {
            if idx > 0 {
                out.push('&');
            }
            out.push_str(if pair.starts_with("addr=") {
                "addr=[redacted]"
            } else {
                pair
            });
        }
    }
    if let Some(frag) = frag {
        out.push('#');
        out.push_str(frag);
    }
    out
}

/// Attaches `authorization: Bearer <token>` and optional `x-anyserve-namespace`.
#[derive(Clone, Default)]
pub struct BearerAuth {
    header: Option<AsciiMetadataValue>,
    namespace: Option<AsciiMetadataValue>,
}

impl std::fmt::Debug for BearerAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BearerAuth")
            .field("header", &self.header.as_ref().map(|_| "[redacted]"))
            .field("namespace", &self.namespace_header())
            .finish()
    }
}

impl BearerAuth {
    pub fn new(token: Option<&str>) -> Result<Self> {
        Self::with_namespace(token, None)
    }

    pub fn with_namespace(token: Option<&str>, namespace: Option<&str>) -> Result<Self> {
        let header = token
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(|t| {
                format!("Bearer {t}")
                    .parse::<AsciiMetadataValue>()
                    .map_err(|_| anyhow!("anyserve token contains invalid characters"))
            })
            .transpose()?;
        let namespace = namespace
            .map(str::trim)
            .filter(|ns| !ns.is_empty())
            .map(|ns| {
                ns.parse::<AsciiMetadataValue>()
                    .map_err(|_| anyhow!("anyserve namespace contains invalid characters"))
            })
            .transpose()?;
        Ok(Self { header, namespace })
    }

    pub fn authorization_header(&self) -> Option<&str> {
        self.header.as_ref().and_then(|v| v.to_str().ok())
    }

    pub fn namespace_header(&self) -> Option<&str> {
        self.namespace.as_ref().and_then(|v| v.to_str().ok())
    }
}

impl Interceptor for BearerAuth {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(header) = &self.header {
            request
                .metadata_mut()
                .insert("authorization", header.clone());
        }
        if let Some(ns) = &self.namespace {
            request
                .metadata_mut()
                .insert(anyserve_proto::wire::NAMESPACE_HEADER, ns.clone());
        }
        Ok(request)
    }
}

pub(crate) fn is_ws_endpoint(endpoint: &str) -> bool {
    endpoint
        .get(..5)
        .is_some_and(|p| p.eq_ignore_ascii_case("ws://"))
        || endpoint
            .get(..6)
            .is_some_and(|p| p.eq_ignore_ascii_case("wss://"))
}

pub(crate) fn parse_endpoints(raw: &str) -> Result<Vec<String>> {
    let endpoints: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    if endpoints.is_empty() {
        return Err(anyhow!("anyserve endpoint must not be empty"));
    }
    for ep in &endpoints {
        let uri: http::Uri = ep
            .parse()
            .with_context(|| format!("parse anyserve endpoint '{ep}'"))?;
        let scheme = uri
            .scheme_str()
            .ok_or_else(|| anyhow!("anyserve endpoint '{ep}' is missing a scheme"))?;
        let authority = uri
            .authority()
            .ok_or_else(|| anyhow!("anyserve endpoint '{ep}' is missing an authority"))?;
        if authority.host().is_empty() {
            return Err(anyhow!("anyserve endpoint '{ep}' has an empty host"));
        }
        if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
            Endpoint::from_shared(ep.clone())
                .with_context(|| format!("parse anyserve gRPC endpoint '{ep}'"))?;
        } else if !scheme.eq_ignore_ascii_case("ws") && !scheme.eq_ignore_ascii_case("wss") {
            return Err(anyhow!(
                "unsupported anyserve endpoint scheme '{scheme}' in '{ep}'"
            ));
        }
    }
    Ok(endpoints)
}

pub(crate) async fn connect_channel(endpoint: &str) -> Result<Channel> {
    let mut transport = Endpoint::from_shared(endpoint.to_owned())
        .context("parse anyserve gRPC endpoint")?
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(5))
        .initial_stream_window_size(4 * 1024 * 1024)
        .initial_connection_window_size(32 * 1024 * 1024)
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_while_idle(true);
    if endpoint
        .get(..8)
        .is_some_and(|s| s.eq_ignore_ascii_case("https://"))
    {
        transport = transport
            .tls_config(ClientTlsConfig::new().with_enabled_roots())
            .context("configure anyserve gRPC TLS")?;
    }
    transport
        .connect()
        .await
        .context("connect anyserve gRPC endpoint")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_bearer_token_while_keeping_namespace() {
        let auth = BearerAuth::with_namespace(Some("client-secret-123"), Some("tenant-x")).unwrap();
        let dbg = format!("{auth:?}");
        assert!(!dbg.contains("client-secret-123") && !dbg.contains("Bearer "));
        assert!(dbg.contains("[redacted]") && dbg.contains("tenant-x"));

        let anon_dbg = format!(
            "{:?}",
            BearerAuth::with_namespace(None, Some("tenant-y")).unwrap()
        );
        assert!(anon_dbg.contains("header: None") && anon_dbg.contains("tenant-y"));
    }
}
