/// Shared transport limit for inline job inputs, outputs, and stream frames.
pub const MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// Wire constants and HTTP/gRPC status mappings shared by HTTP+WS servers and clients.
pub mod wire {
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

    mod grpc_code {
        use tonic::Code;

        pub const INVALID_ARGUMENT: i32 = Code::InvalidArgument as i32;
        pub const DEADLINE_EXCEEDED: i32 = Code::DeadlineExceeded as i32;
        pub const NOT_FOUND: i32 = Code::NotFound as i32;
        pub const ALREADY_EXISTS: i32 = Code::AlreadyExists as i32;
        pub const PERMISSION_DENIED: i32 = Code::PermissionDenied as i32;
        pub const RESOURCE_EXHAUSTED: i32 = Code::ResourceExhausted as i32;
        pub const FAILED_PRECONDITION: i32 = Code::FailedPrecondition as i32;
        pub const ABORTED: i32 = Code::Aborted as i32;
        pub const OUT_OF_RANGE: i32 = Code::OutOfRange as i32;
        pub const UNIMPLEMENTED: i32 = Code::Unimplemented as i32;
        pub const INTERNAL: i32 = Code::Internal as i32;
        pub const UNAVAILABLE: i32 = Code::Unavailable as i32;
        pub const UNAUTHENTICATED: i32 = Code::Unauthenticated as i32;
    }

    /// Maps a numeric gRPC status code (`tonic::Code as i32`) to an HTTP status code.
    pub const fn grpc_code_to_http_status(code: i32) -> u16 {
        match code {
            grpc_code::INVALID_ARGUMENT | grpc_code::OUT_OF_RANGE => 400,
            grpc_code::UNAUTHENTICATED => 401,
            grpc_code::PERMISSION_DENIED => 403,
            grpc_code::NOT_FOUND => 404,
            grpc_code::ALREADY_EXISTS | grpc_code::ABORTED => 409,
            grpc_code::FAILED_PRECONDITION => 412,
            grpc_code::RESOURCE_EXHAUSTED => 429,
            grpc_code::UNIMPLEMENTED => 501,
            grpc_code::UNAVAILABLE => 503,
            grpc_code::DEADLINE_EXCEEDED => 504,
            _ => 500,
        }
    }

    /// Maps an HTTP status code to a fallback numeric gRPC status code (`tonic::Code as i32`)
    /// when `x-anyserve-grpc-code` is absent.
    pub const fn http_status_to_grpc_code(status: u16) -> i32 {
        match status {
            400 => grpc_code::INVALID_ARGUMENT,
            401 => grpc_code::UNAUTHENTICATED,
            403 => grpc_code::PERMISSION_DENIED,
            404 => grpc_code::NOT_FOUND,
            409 => grpc_code::ALREADY_EXISTS,
            412 => grpc_code::FAILED_PRECONDITION,
            413 | 429 => grpc_code::RESOURCE_EXHAUSTED,
            501 => grpc_code::UNIMPLEMENTED,
            502 | 503 => grpc_code::UNAVAILABLE,
            504 => grpc_code::DEADLINE_EXCEEDED,
            _ => grpc_code::INTERNAL,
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
        let grpc_cases = [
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
            (Code::Unknown, 500),
            (Code::Cancelled, 500),
            (Code::DataLoss, 500),
        ];
        for (code, expected_http) in grpc_cases {
            assert_eq!(grpc_code_to_http_status(code as i32), expected_http);
        }

        let http_cases = [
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
        ];
        for (status, expected_code) in http_cases {
            assert_eq!(
                Code::from_i32(http_status_to_grpc_code(status)),
                expected_code
            );
        }
    }
}
