use std::time::Duration;

/// Errors returned by the SDK.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("invalid configuration: {0}")]
    Config(String),
    #[error("request signing failed: {0}")]
    Signing(String),
    #[error("HTTP transport failed: {0}")]
    Transport(String),
    #[error("HTTP request failed with status {status}")]
    Http { status: u16 },
    #[error("failed to decode {context}: {message}")]
    Decode {
        context: &'static str,
        message: String,
    },
    #[error("OKX rejected the request: code={code} message={message}")]
    Api { code: String, message: String },
    #[error("OKX rate limit reached: code={code} message={message}")]
    RateLimited {
        code: String,
        message: String,
        retry_after: Option<Duration>,
    },
    #[error("invalid numeric field {field}: {value}")]
    InvalidNumber { field: &'static str, value: String },
    #[error("OKX protocol error: {0}")]
    Protocol(String),
    #[error("WebSocket transport failed: {0}")]
    WebSocket(String),
    #[error("WebSocket login rejected: code={code} message={message}")]
    WsAuthentication { code: String, message: String },
    #[error("WebSocket subscription rejected: code={code} message={message}")]
    WsSubscription { code: String, message: String },
    #[error("WebSocket protocol error: {0}")]
    WsProtocol(String),
    #[error(
        "order-book sequence gap for {instrument}: expected prevSeqId={expected}, got {actual}"
    )]
    SequenceGap {
        instrument: String,
        expected: i64,
        actual: i64,
    },
    #[error("WebSocket event receiver lagged by {skipped} messages")]
    ConsumerLagged { skipped: u64 },
}

impl Error {
    #[cfg(feature = "ws")]
    pub(crate) fn reconnectable(&self) -> bool {
        !matches!(
            self,
            Self::Config(_)
                | Self::Signing(_)
                | Self::WsAuthentication { .. }
                | Self::WsSubscription { .. }
        )
    }
}

/// SDK result type.
pub type Result<T> = std::result::Result<T, Error>;
