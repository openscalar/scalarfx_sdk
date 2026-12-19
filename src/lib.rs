//! # scalarfx_sdk
//!
//! A typed REST client for the scalarfx MetaTrader 5 core-node API. One
//! method per HTTP route, request and response types shared verbatim with
//! the server (`scalarfx_api::dto`), broker-slot pinning via the
//! `X-Broker-Slot` header, and a small error type that keeps the HTTP
//! status and the server's error message.
//!
//! ```no_run
//! # async fn demo() -> Result<(), scalarfx_sdk::SdkError> {
//! use scalarfx_sdk::{BookFilter, Client};
//!
//! // One client per API key; clone + pin a slot per broker account.
//! let client = Client::new("http://127.0.0.1:1337", "your-api-key")?;
//! let deriv = client.clone().with_slot(3);
//!
//! let positions = deriv.positions(&BookFilter::default()).await?;
//! for p in positions {
//!     println!("{} {} {} @ {}", p.ticket, p.symbol, p.side, p.price_open);
//! }
//!
//! // Live streaming over WebSocket (ticks / market depth):
//! let mut ticks = deriv.tick_stream(&["BTCUSD"]).await?;
//! while let Some(batch) = ticks.next_batch().await? {
//!     for q in batch {
//!         println!("{} bid {}", q.symbol, q.bid);
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! The DTO namespace is re-exported at the crate root, so
//! `scalarfx_sdk::MarketOrderRequest` works without depending on
//! `scalarfx_api` directly.

pub mod client;
pub mod error;
pub mod ws;

pub use client::{BookFilter, Client, DEFAULT_TICK_COUNT};
pub use error::SdkError;
pub use ws::WsStream;
// Re-export every DTO at the crate root: `scalarfx_sdk::MarketOrderRequest`
// works without depending on `scalarfx_api` directly.
pub use scalarfx_api::dto::*;
