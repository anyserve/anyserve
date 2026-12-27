//! W3C Trace Context parsing and transport-header propagation.

use std::collections::HashMap;
use std::sync::LazyLock;

use tonic::metadata::{AsciiMetadataKey, MetadataMap};

use crate::runtime::api::IDENTITY_EXCLUDED_METADATA_KEYS;

const _: () = assert!(IDENTITY_EXCLUDED_METADATA_KEYS.len() == 4);

static GRPC_TRACE_HEADER_KEYS: LazyLock<[(&'static str, AsciiMetadataKey); 4]> =
    LazyLock::new(|| {
        std::array::from_fn(|i| {
            let key = IDENTITY_EXCLUDED_METADATA_KEYS[i];
            (key, AsciiMetadataKey::from_static(key))
        })
    });

/// Maximum UTF-8 byte length accepted for a propagated trace/request header.
pub const MAX_TRACE_HEADER_BYTES: usize = 512;

/// Zero-allocation parsed W3C `traceparent` (`version-trace_id-parent_id-trace_flags`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct W3cTraceContext<'a> {
    pub version: &'a str,
    pub trace_id: &'a str,
    pub parent_id: &'a str,
    pub trace_flags: &'a str,
    pub sampled: bool,
    pub traceparent: &'a str,
}

fn is_lower_hex(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

/// Parses a W3C Trace Context `traceparent` value (`00-<32hex>-<16hex>-<2hex>`).
pub fn parse_traceparent(raw: &str) -> Option<W3cTraceContext<'_>> {
    let trimmed = raw.trim();
    let mut parts = trimmed.split('-');
    let (version, trace_id, parent_id, trace_flags) =
        (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some()
        || version.len() != 2
        || trace_id.len() != 32
        || parent_id.len() != 16
        || trace_flags.len() != 2
        || !is_lower_hex(version)
        || !is_lower_hex(trace_id)
        || !is_lower_hex(parent_id)
        || !is_lower_hex(trace_flags)
        || version == "ff"
        || trace_id.bytes().all(|b| b == b'0')
        || parent_id.bytes().all(|b| b == b'0')
    {
        return None;
    }
    let flags = u8::from_str_radix(trace_flags, 16).ok()?;
    Some(W3cTraceContext {
        version,
        trace_id,
        parent_id,
        trace_flags,
        sampled: (flags & 0x01) != 0,
        traceparent: trimmed,
    })
}

fn insert_if_absent(metadata: &mut HashMap<String, String>, key: &str, raw: Option<&str>) {
    if !metadata.is_empty() && metadata.get(key).is_some_and(|v| !v.trim().is_empty()) {
        return;
    }
    if let Some(trimmed) = raw
        .map(str::trim)
        .filter(|v| !v.is_empty() && v.len() <= MAX_TRACE_HEADER_BYTES)
    {
        metadata.insert(key.to_owned(), trimmed.to_owned());
    }
}

/// Merges trace/request headers into protobuf `JobSpec.metadata`.
pub fn merge_trace_headers_into_proto<'a>(
    metadata: &mut HashMap<String, String>,
    get_header: impl Fn(&str) -> Option<&'a str>,
) {
    for &key in IDENTITY_EXCLUDED_METADATA_KEYS {
        insert_if_absent(metadata, key, get_header(key));
    }
}

pub fn merge_grpc_trace_headers_into_proto(
    metadata: &mut HashMap<String, String>,
    headers: &MetadataMap,
) {
    if headers.is_empty() {
        return;
    }
    for &(key, ref header_key) in GRPC_TRACE_HEADER_KEYS.iter() {
        insert_if_absent(
            metadata,
            key,
            headers.get(header_key).and_then(|v| v.to_str().ok()),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traceparent_parsing_and_header_merging() {
        let tc = parse_traceparent("  00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01 \n")
            .unwrap();
        assert_eq!(tc.trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
        assert!(tc.sampled);
        assert!(
            !parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00")
                .unwrap()
                .sampled
        );
        for bad in [
            "",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        ] {
            assert_eq!(parse_traceparent(bad), None);
        }

        let mut meta = HashMap::from([("traceparent".into(), "keep".into())]);
        let mut headers = MetadataMap::new();
        headers.insert("traceparent", "override".parse().unwrap());
        headers.insert("tracestate", " vendor=1 ".parse().unwrap());
        headers.insert(
            "baggage",
            "x".repeat(MAX_TRACE_HEADER_BYTES + 1).parse().unwrap(),
        );
        headers.insert("x-request-id", "req-99".parse().unwrap());
        merge_grpc_trace_headers_into_proto(&mut meta, &headers);
        assert_eq!(meta.get("traceparent").map(String::as_str), Some("keep"));
        assert_eq!(meta.get("tracestate").map(String::as_str), Some("vendor=1"));
        assert!(!meta.contains_key("baggage"));
        assert_eq!(meta.get("x-request-id").map(String::as_str), Some("req-99"));
    }
}
