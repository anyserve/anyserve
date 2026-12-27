/// Shared transport limit for inline job inputs, outputs, and stream frames.
pub const MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// Wire constants and HTTP/gRPC status mappings shared by HTTP+WS servers and clients.
pub mod wire {
    use tonic::Code;

    pub const GRPC_CODE_HEADER: &str = "x-anyserve-grpc-code";
    pub const NAMESPACE_HEADER: &str = "x-anyserve-namespace";
    pub const ERROR_HEADER: &str = "x-anyserve-error";
    pub const LEADER_HEADER: &str = "x-anyserve-leader";
    pub const FORWARD_HOP_HEADER: &str = "x-anyserve-hop";

    pub const PROTOBUF_CONTENT_TYPE: &str = "application/x-protobuf";
    pub const OCTET_STREAM_CONTENT_TYPE: &str = "application/octet-stream";

    pub const WS_MAX_FRAME_SIZE: usize = 32 * 1024 * 1024;
    pub const WS_MSG_TAG: u8 = 0x00;
    pub const WS_ERR_TAG: u8 = 0x01;

    pub const RPC_CLIENT_SUBMIT_PATH: &str = "/rpc/v2/client/submit";
    pub const RPC_CLIENT_EXECUTE_PATH: &str = "/rpc/v2/client/execute";
    pub const RPC_CLIENT_GET_JOB_PATH: &str = "/rpc/v2/client/get_job";
    pub const RPC_CLIENT_CANCEL_PATH: &str = "/rpc/v2/client/cancel";
    pub const RPC_CLIENT_LIST_JOBS_PATH: &str = "/rpc/v2/client/list_jobs";

    pub const WS_WORKER_SESSION_PATH: &str = "/ws/v2/worker/session";
    pub const WS_WORKER_ATTEMPT_PATH: &str = "/ws/v2/worker/attempt";
    pub const WS_CLIENT_INVOKE_PATH: &str = "/ws/v2/client/invoke";
    pub const WS_CLIENT_WATCH_PATH: &str = "/ws/v2/client/watch";

    /// Maps a numeric gRPC status code (`tonic::Code as i32`) to an HTTP status code.
    pub const fn grpc_code_to_http_status(code: i32) -> u16 {
        match code {
            c if c == Code::InvalidArgument as i32 || c == Code::OutOfRange as i32 => 400,
            c if c == Code::Unauthenticated as i32 => 401,
            c if c == Code::PermissionDenied as i32 => 403,
            c if c == Code::NotFound as i32 => 404,
            c if c == Code::AlreadyExists as i32 || c == Code::Aborted as i32 => 409,
            c if c == Code::FailedPrecondition as i32 => 412,
            c if c == Code::ResourceExhausted as i32 => 429,
            c if c == Code::Unimplemented as i32 => 501,
            c if c == Code::Unavailable as i32 => 503,
            c if c == Code::DeadlineExceeded as i32 => 504,
            _ => 500,
        }
    }

    /// Maps an HTTP status code to a fallback numeric gRPC status code (`tonic::Code as i32`)
    /// when `x-anyserve-grpc-code` is absent.
    pub const fn http_status_to_grpc_code(status: u16) -> i32 {
        match status {
            400 => Code::InvalidArgument as i32,
            401 => Code::Unauthenticated as i32,
            403 => Code::PermissionDenied as i32,
            404 => Code::NotFound as i32,
            409 => Code::AlreadyExists as i32,
            412 => Code::FailedPrecondition as i32,
            413 | 429 => Code::ResourceExhausted as i32,
            501 => Code::Unimplemented as i32,
            502 | 503 => Code::Unavailable as i32,
            504 => Code::DeadlineExceeded as i32,
            _ => Code::Internal as i32,
        }
    }
}

#[allow(
    clippy::large_enum_variant,
    clippy::result_large_err,
    clippy::double_must_use,
    reason = "prost and tonic generate protocol layouts and async service signatures"
)]
mod generated {
    pub mod anyserve {
        pub mod v2 {
            tonic::include_proto!("anyserve.v2");
        }
    }
}

/// Execution protocol: a client API and separate worker control/data streams.
pub use generated::anyserve::v2;
pub use prost;

#[cfg(test)]
mod tests {
    use super::wire::{grpc_code_to_http_status, http_status_to_grpc_code};
    use tonic::Code;

    #[test]
    fn grpc_and_http_status_mappings_match_tonic_codes() {
        for (code, http) in [
            (Code::InvalidArgument, 400),
            (Code::OutOfRange, 400),
            (Code::Unauthenticated, 401),
            (Code::PermissionDenied, 403),
            (Code::NotFound, 404),
            (Code::AlreadyExists, 409),
            (Code::Aborted, 409),
            (Code::FailedPrecondition, 412),
            (Code::ResourceExhausted, 429),
            (Code::Unimplemented, 501),
            (Code::Unavailable, 503),
            (Code::DeadlineExceeded, 504),
            (Code::Internal, 500),
            (Code::Cancelled, 500),
        ] {
            assert_eq!(grpc_code_to_http_status(code as i32), http);
        }
        for (http, code) in [
            (400, Code::InvalidArgument),
            (401, Code::Unauthenticated),
            (403, Code::PermissionDenied),
            (404, Code::NotFound),
            (409, Code::AlreadyExists),
            (412, Code::FailedPrecondition),
            (413, Code::ResourceExhausted),
            (429, Code::ResourceExhausted),
            (501, Code::Unimplemented),
            (502, Code::Unavailable),
            (503, Code::Unavailable),
            (504, Code::DeadlineExceeded),
            (500, Code::Internal),
            (418, Code::Internal),
        ] {
            assert_eq!(Code::from_i32(http_status_to_grpc_code(http)), code);
        }
    }
}
