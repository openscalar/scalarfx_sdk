//! Error types for [`crate::Client`].

use thiserror::Error;

/// What went wrong with an SDK call.
#[derive(Debug, Error)]
pub enum SdkError {
    /// The server answered with a non-2xx status. `message` is the server's
    /// `{"error": ...}` text when present, else the raw body.
    #[error("scalarfx HTTP {status}: {message}")]
    Http { status: u16, message: String },
    /// The request never got a response (DNS, connect, timeout, ...).
    #[error("scalarfx transport: {0}")]
    Transport(#[from] reqwest::Error),
    /// A response body did not match the expected DTO shape.
    #[error("scalarfx serialization: {0}")]
    Serde(#[from] serde_json::Error),
    /// The WebSocket handshake or stream failed.
    #[error("scalarfx websocket: {0}")]
    Websocket(#[from] tokio_tungstenite::tungstenite::Error),
    /// The client was built without a required setting.
    #[error("scalarfx config: {0}")]
    Config(String),
}

impl SdkError {
    /// Build the [`SdkError::Http`] variant from a status + raw body,
    /// extracting the server's `{"error": ...}` message when possible.
    pub(crate) fn http(status: reqwest::StatusCode, body: &str) -> Self {
        let message = serde_json::from_str::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(String::from))
            .unwrap_or_else(|| {
                let trimmed = body.trim();
                if trimmed.is_empty() {
                    status.to_string()
                } else {
                    trimmed.to_string()
                }
            });
        Self::Http {
            status: status.as_u16(),
            message,
        }
    }

    /// The HTTP status of an [`SdkError::Http`], if any.
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Http { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// True when the server rejected the API key (HTTP 401).
    pub fn is_unauthorized(&self) -> bool {
        self.status() == Some(401)
    }

    /// True when the requested resource does not exist (HTTP 404).
    pub fn is_not_found(&self) -> bool {
        self.status() == Some(404)
    }

    /// True when the failure is transient and a read-only retry may succeed:
    /// transport errors (DNS, connect, timeout) and server-side 5xx. Client
    /// errors (4xx) are never transient — retrying them cannot help.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Transport(_) => true,
            Self::Http { status, .. } => *status >= 500,
            _ => false,
        }
    }
}
