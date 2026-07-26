//! Typed OKX V5 WebSocket clients.

pub mod private;
pub mod public;
pub mod sequence;

/// Lifecycle events emitted alongside public and private data.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectionStatus {
    Connecting,
    Connected,
    Reconnected,
    Disconnected {
        reason: String,
    },
    Subscribed {
        channel: String,
    },
    SequenceGap {
        instrument: String,
        expected: i64,
        actual: i64,
    },
    Notice {
        code: String,
        message: String,
    },
}
