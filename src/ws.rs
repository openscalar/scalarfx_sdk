//! Live market-data streams over WebSocket.
//!
//! The scalarfx server exposes `GET /ws/ticks` and `GET /ws/book`, each
//! streaming JSON arrays of batches (ticks every ~100 ms, book snapshots on
//! broker push). [`crate::Client::tick_stream`] and
//! [`crate::Client::book_stream`] perform
//! the authenticated upgrade (bearer key + optional `X-Broker-Slot` header,
//! same as the REST routes) and hand back a [`WsStream`] whose
//! [`WsStream::next_batch`] deserialises one batch at a time.
//!
//! ```no_run
//! # async fn demo() -> Result<(), scalarfx_sdk::SdkError> {
//! use scalarfx_sdk::Client;
//!
//! let client = Client::new("http://127.0.0.1:1337", "your-api-key")?
//!     .with_slot(3);
//! let mut ticks = client.tick_stream(&["BTCUSD"]).await?;
//! while let Some(batch) = ticks.next_batch().await? {
//!     for q in batch {
//!         println!("{} bid {} ask {}", q.symbol, q.bid, q.ask);
//!     }
//! }
//! # Ok(())
//! # }
//! ```

use std::marker::PhantomData;

use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use scalarfx_api::dto::{BookDto, QuoteDto};
use serde::de::DeserializeOwned;
use tokio::net::TcpStream;
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, HeaderValue};

use crate::error::SdkError;

/// An open WebSocket stream of `Vec<T>` batches.
///
/// Produced by [`crate::Client::tick_stream`] (T = `QuoteDto`) and
/// [`crate::Client::book_stream`] (T = `BookDto`). The server paces batches
/// (~100 ms) and answers pings itself; a clean end-of-stream or a close
/// frame surfaces as [`WsStream::next_batch`] returning `Ok(None)`.
pub struct WsStream<T> {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
    phantom: PhantomData<T>,
}

impl<T: DeserializeOwned> WsStream<T> {
    /// The next batch, or `Ok(None)` when the stream ended (server closed or
    /// socket EOF). Control frames (ping/pong/close) are handled internally;
    /// a read error surfaces as [`SdkError::Websocket`].
    pub async fn next_batch(&mut self) -> Result<Option<Vec<T>>, SdkError> {
        loop {
            let message = match self.stream.next().await {
                None => return Ok(None),
                Some(Ok(m)) => m,
                Some(Err(e)) => return Err(SdkError::Websocket(e)),
            };
            match message {
                Message::Text(text) => {
                    let batch: Vec<T> = serde_json::from_str(&text).map_err(SdkError::Serde)?;
                    return Ok(Some(batch));
                }
                Message::Close(_) => return Ok(None),
                // Ping is answered automatically by tungstenite's stream
                // machinery; binary/pong frames are not produced by the
                // server, so skip anything else.
                _ => continue,
            }
        }
    }

    /// Send a close frame and finish. Best effort: a dead socket is ignored.
    pub async fn close(mut self) {
        let _ = self.stream.send(Message::Close(None)).await;
    }
}

/// Client-side stream entry points.
impl crate::Client {
    /// `GET /ws/ticks?symbols=...` — live tick batches for the symbols.
    pub async fn tick_stream(&self, symbols: &[&str]) -> Result<WsStream<QuoteDto>, SdkError> {
        self.open_stream("/ws/ticks", symbols).await
    }

    /// `GET /ws/book?symbols=...` — live market-depth (DOM) snapshots.
    pub async fn book_stream(&self, symbols: &[&str]) -> Result<WsStream<BookDto>, SdkError> {
        self.open_stream("/ws/book", symbols).await
    }

    /// Perform the authenticated WebSocket upgrade for `path` with the given
    /// symbols, carrying the same bearer key and slot pin as REST calls.
    async fn open_stream<T>(&self, path: &str, symbols: &[&str]) -> Result<WsStream<T>, SdkError> {
        if symbols.is_empty() {
            return Err(SdkError::Config(
                "at least one symbol is required for a stream".into(),
            ));
        }
        let mut url = self
            .base_url()
            .parse::<Url>()
            .map_err(|e| SdkError::Config(format!("invalid base url: {e}")))?;
        url.set_scheme(if url.scheme() == "https" { "wss" } else { "ws" })
            .map_err(|_| SdkError::Config("cannot switch scheme to ws/wss".into()))?;
        url.set_path(path);
        url.query_pairs_mut()
            .append_pair("symbols", &symbols.join(","));

        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(SdkError::Websocket)?;
        request.headers_mut().insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", self.api_key()))
                .map_err(|e| SdkError::Config(format!("invalid authorization header: {e}")))?,
        );
        if let Some(slot) = self.slot() {
            request.headers_mut().insert(
                "x-broker-slot",
                HeaderValue::from_str(&slot.to_string())
                    .map_err(|e| SdkError::Config(format!("invalid slot header: {e}")))?,
            );
        }

        let (stream, _response) = tokio_tungstenite::connect_async(request)
            .await
            .map_err(SdkError::Websocket)?;
        Ok(WsStream {
            stream,
            phantom: PhantomData,
        })
    }
}
