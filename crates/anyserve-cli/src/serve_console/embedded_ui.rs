use axum::body::Body;
#[cfg(feature = "embed-console")]
use axum::http::Request;
use axum::http::header::{
    ALLOW, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS,
};
use axum::http::{HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};

pub(crate) struct EmbeddedAsset {
    pub(crate) path: &'static str,
    pub(crate) content_type: &'static str,
    pub(crate) immutable: bool,
    pub(crate) bytes: &'static [u8],
}

#[cfg(feature = "embed-console")]
include!(concat!(env!("OUT_DIR"), "/embedded_console_assets.rs"));

#[cfg(feature = "embed-console")]
pub(crate) async fn fallback_handler(request: Request<Body>) -> Response {
    serve_embedded_asset(
        EMBEDDED_CONSOLE_ASSETS,
        request.method(),
        request.uri().path(),
    )
}

fn is_control_plane_path(path: &str) -> bool {
    [
        "/healthz", "/readyz", "/leaderz", "/metrics", "/api", "/rpc", "/ws", "/p2p",
    ]
    .into_iter()
    .any(|p| path == p || path.strip_prefix(p).is_some_and(|r| r.starts_with('/')))
}

fn asset_response(asset: &EmbeddedAsset, head_only: bool) -> Response {
    let cache = if asset.immutable {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    (
        StatusCode::OK,
        [
            (CONTENT_TYPE, HeaderValue::from_static(asset.content_type)),
            (CACHE_CONTROL, HeaderValue::from_static(cache)),
            (X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff")),
            (CONTENT_LENGTH, HeaderValue::from(asset.bytes.len())),
        ],
        if head_only {
            Body::empty()
        } else {
            Body::from(asset.bytes)
        },
    )
        .into_response()
}

pub(crate) fn serve_embedded_asset(
    assets: &[EmbeddedAsset],
    method: &Method,
    raw_path: &str,
) -> Response {
    let path = raw_path.split('?').next().unwrap_or(raw_path);
    if is_control_plane_path(path) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if !matches!(*method, Method::GET | Method::HEAD) {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            [(ALLOW, HeaderValue::from_static("GET, HEAD"))],
        )
            .into_response();
    }
    let lookup = if path == "/" { "/index.html" } else { path };
    if lookup.split('/').any(|seg| seg == "..") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let find = |p: &str| {
        assets
            .binary_search_by_key(&p, |a| a.path)
            .ok()
            .map(|i| &assets[i])
    };
    if let Some(asset) = find(lookup) {
        return asset_response(asset, *method == Method::HEAD);
    }
    if lookup.rsplit('/').next().is_some_and(|s| s.contains('.')) {
        return StatusCode::NOT_FOUND.into_response();
    }
    find("/index.html")
        .map(|idx| asset_response(idx, *method == Method::HEAD))
        .unwrap_or_else(|| StatusCode::NOT_FOUND.into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::CONTENT_ENCODING;

    const ASSETS: &[EmbeddedAsset] = &[
        EmbeddedAsset {
            path: "/assets/app.js",
            content_type: "application/javascript; charset=utf-8",
            immutable: true,
            bytes: b"console.log(1);",
        },
        EmbeddedAsset {
            path: "/assets/db.wasm.bin",
            content_type: "application/octet-stream",
            immutable: true,
            bytes: b"\x1f\x8btest",
        },
        EmbeddedAsset {
            path: "/index.html",
            content_type: "text/html; charset=utf-8",
            immutable: false,
            bytes: b"<html>ok</html>",
        },
    ];

    #[test]
    fn serves_assets_spa_fallback_and_guards_reserved_paths() {
        for path in ["/", "/jobs", "/explore"] {
            let page = serve_embedded_asset(ASSETS, &Method::GET, path);
            assert_eq!(page.status(), StatusCode::OK, "{path}");
            assert_eq!(page.headers()[CONTENT_TYPE], "text/html; charset=utf-8");
            assert_eq!(page.headers()[CACHE_CONTROL], "no-cache");
            assert_eq!(page.headers()[X_CONTENT_TYPE_OPTIONS], "nosniff");
        }
        let js = serve_embedded_asset(ASSETS, &Method::HEAD, "/assets/app.js");
        assert_eq!(js.status(), StatusCode::OK);
        assert_eq!(js.headers()[CONTENT_LENGTH], "15");
        assert_eq!(
            js.headers()[CACHE_CONTROL],
            "public, max-age=31536000, immutable"
        );
        // .wasm.bin must NOT carry Content-Encoding: gzip (Explore decompresses via DecompressionStream).
        let wasm = serve_embedded_asset(ASSETS, &Method::GET, "/assets/db.wasm.bin");
        assert_eq!(wasm.status(), StatusCode::OK);
        assert_eq!(wasm.headers()[CONTENT_TYPE], "application/octet-stream");
        assert_eq!(
            wasm.headers()[CACHE_CONTROL],
            "public, max-age=31536000, immutable"
        );
        assert!(wasm.headers().get(CONTENT_ENCODING).is_none());

        for p in [
            "/api",
            "/api/x",
            "/rpc/v2",
            "/ws/v2",
            "/healthz/",
            "/readyz",
            "/leaderz",
            "/metrics/",
            "/p2p",
            "/p2p/ping",
            "/p2p/relay",
            "/assets/missing.js",
            "/assets/../index.html",
        ] {
            assert_eq!(
                serve_embedded_asset(ASSETS, &Method::GET, p).status(),
                StatusCode::NOT_FOUND,
                "{p}"
            );
        }
        assert_eq!(
            serve_embedded_asset(ASSETS, &Method::POST, "/").status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
    }
}
