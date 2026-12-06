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

    /// Maps a numeric gRPC status code (`tonic::Code as i32`) to an HTTP status code.
    pub const fn grpc_code_to_http_status(code: i32) -> u16 {
        match code {
            3 | 11 => 400, // InvalidArgument | OutOfRange
            16 => 401,     // Unauthenticated
            7 => 403,      // PermissionDenied
            5 => 404,      // NotFound
            6 | 10 => 409, // AlreadyExists | Aborted
            9 => 412,      // FailedPrecondition
            8 => 429,      // ResourceExhausted
            12 => 501,     // Unimplemented
            14 => 503,     // Unavailable
            4 => 504,      // DeadlineExceeded
            _ => 500,      // Internal / other
        }
    }

    /// Maps an HTTP status code to a fallback numeric gRPC status code (`tonic::Code as i32`)
    /// when `x-anyserve-grpc-code` is absent.
    pub const fn http_status_to_grpc_code(status: u16) -> i32 {
        match status {
            400 => 3,        // InvalidArgument
            401 => 16,       // Unauthenticated
            403 => 7,        // PermissionDenied
            404 => 5,        // NotFound
            409 => 6,        // AlreadyExists
            412 => 9,        // FailedPrecondition
            413 | 429 => 8,  // ResourceExhausted
            501 => 12,       // Unimplemented
            502 | 503 => 14, // Unavailable
            504 => 4,        // DeadlineExceeded
            _ => 13,         // Internal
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
