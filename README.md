# scalarfx_sdk

Typed REST + WebSocket client for the **scalarfx** MetaTrader 5 core-node API.

One method per HTTP route, request/response types shared verbatim with the
server (`scalarfx_api::dto`), broker-slot pinning via the `X-Broker-Slot`
header, and a small error type that keeps the HTTP status alongside the
server's own error message.

```
scalarfxd (core node)  ←— REST / WebSocket / UDP / gRPC —→  brokers (MT5)
        ↑
  scalarfx_sdk — this crate: typed client for the REST + WebSocket surface
```

## Table of contents

- [Features](#features)
- [Requirements & installation](#requirements--installation)
- [Quick start](#quick-start)
- [First broker account (bootstrap)](#first-broker-account-bootstrap)
- [Broker slots & multi-broker fan-out](#broker-slots--multi-broker-fan-out)
- [API reference](#api-reference)
  - [Client](#client)
  - [Infrastructure & account](#infrastructure--account)
  - [Market data](#market-data)
  - [Positions, orders & history](#positions-orders--history)
  - [Checks & calculations](#checks--calculations)
  - [Trading](#trading)
  - [Broker account management](#broker-account-management)
  - [Streaming](#streaming)
- [Request & response types](#request--response-types)
- [Errors & retry policy](#errors--retry-policy)
- [Trade return codes](#trade-return-codes)
- [Example: sdk_tour](#example-sdk_tour)
- [Development](#development)
- [License](#license)

## Features

- **Full REST surface** — every `scalarfxd` HTTP route has a matching method,
  including account management (`add_broker` / `edit_broker` / `delete_broker`).
- **Live streaming** — `tick_stream` / `book_stream` over WebSocket with
  batched quotes, auth and slot carried on the upgrade request.
- **Multi-broker fan-out** — one client per API key, cloned and pinned per
  broker slot; calls are independent and cheap to parallelize.
- **Typed everything** — DTOs re-exported at the crate root; no JSON wrangling.
- **Sane retry policy** — transient read-only failures retried twice with
  backoff; mutations are *never* retried (they are not idempotent).

## Requirements & installation

Requires Rust 1.88+ (edition 2024). Published on [crates.io](https://crates.io/crates/scalarfx_sdk):

```sh
cargo add scalarfx_sdk
```

or in `Cargo.toml`:

```toml
[dependencies]
scalarfx_sdk = "0.1.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Internal dependencies: `reqwest` 0.12 (rustls), `tokio-tungstenite` 0.28,
`serde` / `serde_json`, `thiserror`, `futures-util`. TLS uses
`webpki-roots` — no system certificate store required.

## Quick start

```rust
use scalarfx_sdk::{BookFilter, Client, MarketOrderRequest};

#[tokio::main]
async fn main() -> Result<(), scalarfx_sdk::SdkError> {
    // One client per API key.
    let client = Client::new("http://127.0.0.1:1337", "your-api-key")?;

    let acct = client.account().await?;
    println!("balance {:.2} {} (demo: {})", acct.balance, acct.currency, acct.is_demo);

    // Open 0.01 lots of BTCUSD at market...
    let receipt = client
        .open_market(&MarketOrderRequest {
            symbol: "BTCUSD".into(),
            side: "buy".into(),
            volume: 0.01,
            sl: 0.0,
            tp: 0.0,
            comment: "sdk demo".into(),
        })
        .await?;
    println!("ticket {:?} retcode {}", receipt.ticket, receipt.retcode);

    // ...and close everything again.
    let sweep = client.close_all().await?;
    println!("closed {} failed {}", sweep.closed.len(), sweep.failed.len());

    Ok(())
}
```

## First broker account (bootstrap)

A freshly issued API key has **no broker account yet**. Two call groups behave
differently in that state:

- **Management** (`my_broker_accounts`, `add_broker`, `edit_broker`,
  `delete_broker`) authenticate by API key alone — they work with zero broker
  accounts, so you can register the first one (and keep managing after
  deleting the last).
- **Everything else** (account, quotes, trading, …) resolves the key to a
  broker connection and fails until one exists:
  - no slot pin → `401 invalid API key` (the key is valid but resolves to no
    broker — check with `my_broker_accounts` first);
  - pinned slot → `404 no broker account at slot N for this user`.

Bootstrap flow:

```rust
use scalarfx_sdk::{AddBrokerRequest, Client};

let client = Client::new("http://127.0.0.1:1337", "your-api-key")?;

// Works even with zero broker accounts registered.
let mine = client.my_broker_accounts().await?;
println!("quota {} — {} slot(s) in use", mine.broker_account_amount, mine.used);

// Register the first account: credentials are validated against the live
// broker before anything is stored, and the slot is assigned within quota.
let acct = client
    .add_broker(&AddBrokerRequest {
        server: "YourBroker-Demo".into(),
        account: 12345678,
        password: "your-broker-password".into(),
    })
    .await?;
println!("registered on slot {}", acct.slot);

// From here on, every other call works (default slot = lowest in use).
let equity = client.account().await?;
```

A rejected login (wrong password, dead account) surfaces as
`SdkError::Http { status: 422, .. }` carrying the broker's error, and nothing
is stored.

## Broker slots & multi-broker fan-out

A scalarfx user can register several broker accounts, each occupying a **slot**.
Every call may target one slot:

- no pin → the server default (lowest slot in use);
- `client.with_slot(2)` → sends `X-Broker-Slot: 2` on every request;
- unknown slot → `SdkError::Http { status: 404, .. }`;
- invalid slot value → `400`.

Cloning is cheap (`reqwest::Client` is internally shared), so per-slot fan-out
is the natural pattern — wall-clock ≈ max latency, not sum:

```rust
let client = Client::new(url, key)?;
let brokers: Vec<_> = [1, 2, 3]
    .map(|slot| client.clone().with_slot(slot))
    .collect();

let accounts = futures_util::future::join_all(
    brokers.iter().map(|c| c.account()),
).await;

// Emergency sweep across every broker at once:
let sweeps = futures_util::future::join_all(
    brokers.iter().map(|c| c.close_all()),
).await;
```

## API reference

### Client

```rust
pub struct Client { /* … */ }                              // Clone

impl Client {
    pub fn new(base_url: &str, api_key: &str) -> Result<Self, SdkError>;
    pub fn with_slot(self, slot: i32) -> Self;             // consuming builder
    pub fn timeout(self, timeout: Duration) -> Self;       // consuming builder
    pub fn slot(&self) -> Option<i32>;
}
```

- `new` fails on an empty key or an unparseable base URL; a trailing slash is
  trimmed. Default per-request timeout: 60 s (override with `timeout`).
- Authentication: `Authorization: Bearer <api key>` on every request, WS and
  REST alike.
- All DTO types are re-exported at the crate root
  (`scalarfx_sdk::MarketOrderRequest` works without depending on
  `scalarfx_api`).

### Infrastructure & account

| Method | Route | Returns |
|---|---|---|
| `health()` | `GET /health` | `serde_json::Value` |
| `version()` | `GET /version` | `VersionDto` |
| `account()` | `GET /account` | `AccountDto` |
| `my_broker_accounts()` | `GET /me/broker-accounts` | `MyBrokerAccountsDto` |

`version` reports the scalarfx software version plus the live trade-server
build of every registered broker account (unreachable broker → `build: 0`
with an `error` string, never a failed response).

### Market data

| Method | Route | Returns |
|---|---|---|
| `symbols()` | `GET /symbols` | `Vec<SymbolDto>` |
| `symbol_spec(name: &str)` | `GET /symbols/{name}` | `Vec<SymbolDto>` |
| `quote(symbol: &str)` | `GET /quote/{symbol}` | `QuoteDto` |
| `ticks(symbol: &str, count: usize)` | `GET /ticks/{symbol}?count=` | `Vec<QuoteDto>` |
| `recent_ticks(symbol: &str)` | convenience | `Vec<QuoteDto>` |
| `book(symbol: &str)` | `GET /book/{symbol}` | `BookDto` |
| `candles(symbol, tf, count, from, to, from_pos)` | `GET /candles/{symbol}` | `Vec<CandleDto>` |
| `chart(symbol, tf, range, count)` | `GET /charts/{symbol}/{tf}/{range}` | `Vec<CandleDto>` |

```rust
pub async fn candles(
    &self,
    symbol: &str,
    tf: &str,                  // "M1" | "M5" | "M15" | "M30" | "H1" | "H4" | "D1"
    count: usize,
    from: Option<i64>,         // UTC epoch seconds, inclusive
    to: Option<i64>,           // UTC epoch seconds, exclusive
    from_pos: usize,           // bars to skip counting back from the most recent
) -> Result<Vec<CandleDto>, SdkError>;

pub async fn chart(
    &self,
    symbol: &str,
    tf: &str,
    range: &str,               // "current" | "2026-12-17" | "2026-12-14..2026-12-17"
    count: usize,
) -> Result<Vec<CandleDto>, SdkError>;
```

`recent_ticks` uses `DEFAULT_TICK_COUNT` (100). `book` returns an empty
depth on brokers that do not provide DOM (HTTP 404 with a clear message).

### Positions, orders & history

| Method | Route | Returns |
|---|---|---|
| `positions(filter: &BookFilter)` | `GET /positions` | `Vec<PositionDto>` |
| `all_positions()` | convenience — no filter | `Vec<PositionDto>` |
| `orders(filter: &BookFilter)` | `GET /orders` | `Vec<OrderDto>` |
| `all_orders()` | convenience — no filter | `Vec<OrderDto>` |
| `deals(from: i64, to: i64)` | `GET /deals?from=&to=` | `Vec<DealDto>` |
| `history_orders(from: i64, to: i64)` | `GET /history/orders?from=&to=` | `Vec<OrderDto>` |

```rust
pub struct BookFilter {
    pub symbol: Option<String>,  // exact symbol name
    pub group: Option<String>,   // group mask with * / ? wildcards, "!" to exclude
    pub ticket: Option<i64>,     // exact ticket
}
```

History windows are UTC epoch seconds: `from` inclusive, `to` exclusive.

### Checks & calculations

Pre-flight validation and local calculations — **nothing is executed**.

| Method | Route |
|---|---|
| `order_check(&OrderCheckRequest)` | `POST /orders/check` |
| `calc_profit(&CalcProfitRequest)` | `POST /orders/calc-profit` |
| `calc_margin(&CalcMarginRequest)` | `POST /orders/calc-margin` |

`OrderCheckRequest` mirrors the official MT5 request shape: `action`
(1 deal, 3 market, 5 pending, 6 SLTP, 7 modify, 8 remove, 10 close-by),
`type` (0..=7), filling / expiration policies, tickets for modifications.
For stop-limit types (6/7), `price` is the trigger and `stoplimit` the order
price. The response echoes the normalized request plus projected
balance/equity/margin; `retcode: 0` means the request would be accepted.

### Trading

All destructive. Every mutation returns a `TradeReceiptDto`
(`retcode`, optional `ticket` / `deal` / `price`).

| Method | Route |
|---|---|
| `open_market(&MarketOrderRequest)` | `POST /orders/market` |
| `place_pending(&PendingOrderRequest)` | `POST /orders/pending` |
| `modify_position(ticket, &ModifyPositionRequest)` | `PATCH /positions/{ticket}` |
| `close_position(ticket, &ClosePositionRequest)` | `DELETE /positions/{ticket}` |
| `close_all()` | `POST /positions/close-all` |
| `modify_order(ticket, &ModifyOrderRequest)` | `PATCH /orders/{ticket}` |
| `cancel_order(ticket)` | `DELETE /orders/{ticket}` |

Notes:

- `close_position` with `volume: None` closes the whole position; `Some(v)`
  closes partially.
- `close_all()` is a best-effort sweep returning
  `CloseAllPositionsDto { closed: Vec<TradeReceiptDto>, failed: Vec<CloseFailureDto> }`;
  the server retries the wire snapshot a few passes to catch lagged broker
  state. A failing position never aborts the sweep.
- Broker refusals (closed market, invalid stops, not enough money, …) surface
  as `SdkError::Http { status: 422, .. }` with the broker retcode in the
  message — see [Trade return codes](#trade-return-codes).

### Broker account management

Act on the user's registry, not on a trade slot; the `slot` argument is the
**registry slot**. Work with zero broker accounts registered.

| Method | Route |
|---|---|
| `add_broker(&AddBrokerRequest)` | `POST /me/broker-accounts` |
| `edit_broker(slot: i32, &EditBrokerRequest)` | `PATCH /me/broker-accounts/{slot}` |
| `delete_broker(slot: i32)` | `DELETE /me/broker-accounts/{slot}` |

Credentials are validated against the live broker before they are stored.
`EditBrokerRequest` fields are `Option` — omitted fields stay unchanged; the
merged result is validated. The stored password is never returned in any
response (`BrokerAccountDto` carries only slot / account / server).

### Streaming

```rust
pub async fn tick_stream(&self, symbols: &[&str]) -> Result<WsStream<QuoteDto>, SdkError>;
pub async fn book_stream(&self, symbols: &[&str]) -> Result<WsStream<BookDto>, SdkError>;

impl<T> WsStream<T> {
    pub async fn next_batch(&mut self) -> Result<Option<Vec<T>>, SdkError>;
    pub async fn close(self);
}
```

- Routes: `GET /ws/ticks?symbols=` and `GET /ws/book?symbols=`.
- The upgrade carries the bearer key and the pinned slot; `http`/`https` base
  URLs switch to `ws`/`wss` automatically.
- Batches arrive roughly every 100 ms (ticks) or on broker push (book).
- `next_batch()` returns `Ok(None)` on a clean server-side end.
- An empty symbol list is a `SdkError::Config` error.

## Request & response types

All types live at the crate root (`scalarfx_sdk::X`). Full field lists are in
the rustdoc (`cargo doc --open`); the essentials:

### Requests

| Type | Fields |
|---|---|
| `MarketOrderRequest` | `symbol`, `side` (`"buy"`/`"sell"`), `volume`, `sl?`, `tp?`, `comment?` |
| `PendingOrderRequest` | `symbol`, `kind` (`buy_limit`, `sell_limit`, `buy_stop`, `sell_stop`, `buy_stop_limit`, `sell_stop_limit`), `volume`, `price`, `sl?`, `tp?`, `stoplimit?`, `comment?` |
| `ModifyPositionRequest` | `sl`, `tp` |
| `ModifyOrderRequest` | `price`, `sl?`, `tp?` |
| `ClosePositionRequest` | `volume?: Option<f64>` (None = whole position) |
| `OrderCheckRequest` | `action`, `symbol`, `volume`, `type`, `price`, `stoplimit`, `sl`, `tp`, `type_filling`, `type_time`, `expiration`, `position`, `position_by`, `order`, `deviation`, `comment` |
| `CalcProfitRequest` | `action`, `symbol`, `volume`, `price_open`, `price_close` |
| `CalcMarginRequest` | `action`, `symbol`, `volume`, `price` |
| `AddBrokerRequest` | `server`, `account`, `password` |
| `EditBrokerRequest` | `server?`, `account?`, `password?` (all optional) |

### Responses

| Type | Key fields |
|---|---|
| `AccountDto` | `login`, `balance`, `equity`, `margin`, `margin_free`, `margin_level`, `currency`, `leverage`, `server`, `is_demo`, `trade_allowed`, `server_build`, … |
| `SymbolDto` | `name`, `digits`, `point`, `contract_size`, `min_volume`, `volume_step`, `trade_mode`, `execution_mode`, `stops_level`, `spread`, `description`, `market_open`, … |
| `QuoteDto` | `symbol`, `bid`, `ask`, `last`, `tick_volume`, `time_ms` |
| `CandleDto` | `time`, `open`, `high`, `low`, `close`, `volume` |
| `BookDto` / `BookLevelDto` | `bids` / `asks` (best first), each `price` + `volume` |
| `PositionDto` | `ticket`, `symbol`, `side`, `volume`, `price_open`, `sl`, `tp`, `profit`, `swap`, `time` |
| `OrderDto` | `ticket`, `symbol`, `kind`, `volume`, `price_open`, `price_trigger`, `sl`, `tp`, `expiry` |
| `DealDto` | `ticket` (deal id), `order`, `position`, `symbol`, `kind`, `volume`, `price`, `profit`, `time_ms` |
| `TradeReceiptDto` | `retcode`, `ticket?`, `deal?`, `price?` |
| `CloseAllPositionsDto` | `closed: Vec<TradeReceiptDto>`, `failed: Vec<CloseFailureDto>` |
| `MyBrokerAccountsDto` | `broker_account_amount` (quota), `max_slots`, `used`, `accounts` |
| `BrokerAccountDto` | `slot`, `account`, `server` (never the password) |
| `VersionDto` | `scalarfx`, `brokers: Vec<BrokerVersionDto>` |
| `OrderCheckResponse` | `retcode`, `balance`, `equity`, `margin`, `margin_free`, `request` (normalized) |
| `CalcProfitDto` / `CalcMarginDto` | `retcode`, `profit?` / `margin?`, `comment` |

All timestamps are **UTC**: epoch seconds (`time`) or epoch milliseconds
(`time_ms`).

## Errors & retry policy

```rust
pub enum SdkError {
    Http { status: u16, message: String }, // server's {"error": ...} text
    Transport(reqwest::Error),             // DNS, connect, timeout, ...
    Serde(serde_json::Error),              // body did not match the DTO
    Websocket(tungstenite::Error),         // upgrade or stream failed
    Config(String),                        // client built without a setting
}
```

Helpers: `status() -> Option<u16>`, `is_unauthorized()` (401),
`is_not_found()` (404), `is_transient()`.

**Retry policy** — read-only requests (GET) are retried twice on transient
failures (transport errors and 5xx) with `200 ms × attempt` backoff.
Mutations (POST/PATCH/DELETE) are **never** retried: they are not idempotent,
and re-sending an order could execute it twice. The server itself hardens
ticket races (close-after-open polling, multi-pass close-all sweeps).

Status semantics worth knowing:

| Status | Meaning |
|---|---|
| 401 | invalid API key — or a valid key with no broker account on an unpinned call |
| 404 | unknown slot / missing symbol / no market-depth data |
| 422 | broker refusal (retcode in the message) or credential-validation failure |

## Trade return codes

`TradeReceiptDto.retcode` and broker-refusal messages carry MT5 return
codes. The common ones:

| Code | Meaning |
|---|---|
| 10009 | Request completed (done) — success |
| 10010 | Request partially completed |
| 10006 | Request rejected |
| 10013 | Invalid request |
| 10014 | Invalid volume |
| 10015 | Invalid price |
| 10016 | Invalid stops |
| 10017 | Trade disabled |
| 10018 | Market closed (weekends!) |
| 10019 | Not enough money |
| 10020 | Price changed (requote) |
| 10021 | No quotes for request processing |
| 10032 | Operation allowed only for live accounts |
| 10036 | Position already closed |

The full table (including 10004 requote, 10024 too many requests, …) is in
`scalarfx_api::dto::retcode_description`.

## Example: sdk_tour

`examples/sdk_tour.rs` runs a live tour against a running `scalarfxd` —
account → symbol pick → quote → open → close-all → verify empty → one WS tick
batch — across every slot you name:

```sh
SCALARFX_URL=http://127.0.0.1:1337 \
SCALARFX_API_KEY="$(cat ~/.scalarfx/api-key)" \
SCALARFX_SLOTS=1,2 \
cargo run --example sdk_tour
```

Broker refusals (e.g. a closed weekend market) are reported and skipped, not
fatal. The key is read from the environment — never hardcode it.

## Development

```sh
cargo fmt
cargo clippy --all-targets -- -D warnings
cargo test          # 25 tests: wire shapes, retry policy, WS batching, doctests
cargo doc --open    # full API documentation
```

The wire tests run against a local `axum` echo server — no live broker needed.

## License

[MIT](LICENSE)
