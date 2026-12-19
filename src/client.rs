//! Typed REST client for the scalarfx core-node API.
//!
//! The client mirrors the HTTP surface one method per route, sends the API
//! key as a bearer token and the optional broker-slot pin as the
//! `X-Broker-Slot` header. Response types are the very DTOs the server
//! serialises, so no shape can drift between the two sides.
//!
//! ```no_run
//! # async fn demo() -> Result<(), scalarfx_sdk::SdkError> {
//! use scalarfx_sdk::{Client, MarketOrderRequest};
//!
//! let client = Client::new("http://127.0.0.1:1337", "your-api-key")?
//!     .with_slot(3);
//! let account = client.account().await?;
//! println!("{} balance {} {}", account.server, account.balance, account.currency);
//!
//! let receipt = client
//!     .open_market(&MarketOrderRequest {
//!         symbol: "BTCUSD".into(),
//!         side: "buy".into(),
//!         volume: 0.01,
//!         sl: 0.0,
//!         tp: 0.0,
//!         comment: "sdk demo".into(),
//!     })
//!     .await?;
//! println!("deal {:?} retcode {}", receipt.deal, receipt.retcode);
//! # Ok(())
//! # }
//! ```

use std::time::Duration;

use reqwest::Method;
use scalarfx_api::dto::{
    AccountDto, AddBrokerRequest, BookDto, BrokerAccountDto, CalcMarginDto, CalcMarginRequest,
    CalcProfitDto, CalcProfitRequest, CandleDto, CloseAllPositionsDto, ClosePositionRequest,
    DealDto, EditBrokerRequest, MarketOrderRequest, ModifyOrderRequest, ModifyPositionRequest,
    MyBrokerAccountsDto, OrderCheckRequest, OrderCheckResponse, OrderDto, PendingOrderRequest,
    PositionDto, QuoteDto, SymbolDto, TradeReceiptDto, VersionDto,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::SdkError;

/// Default per-request timeout. Generous enough for a first dial that has to
/// probe gateway latencies and log in; override with [`Client::timeout`].
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

/// Transient read retries: a GET that fails with a transport error or a 5xx
/// is retried this many times with a 200 ms × attempt backoff. Mutations are
/// never retried — re-sending an order open/close could execute it twice,
/// and the server already hardens the ticket-lookup race internally.
const GET_RETRIES: usize = 2;
const GET_RETRY_BASE_DELAY: Duration = Duration::from_millis(200);

/// Server default for [`Client::ticks`] when no count is given; used by
/// [`Client::recent_ticks`].
pub const DEFAULT_TICK_COUNT: usize = 100;

/// A REST client bound to one scalarfx server and one API key.
///
/// Clone is cheap (`reqwest::Client` is internally shared) and each clone can
/// pin a different broker slot via [`Client::with_slot`], which is the
/// natural way to fan out across a user's broker accounts.
#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    base_url: String,
    api_key: String,
    slot: Option<i32>,
}

impl Client {
    /// Build a client for `base_url` authenticated with `api_key`.
    ///
    /// Fails when the key is empty or the base URL does not parse. A trailing
    /// slash on the base URL is trimmed.
    pub fn new(base_url: &str, api_key: &str) -> Result<Self, SdkError> {
        if api_key.is_empty() {
            return Err(SdkError::Config("api key is empty".into()));
        }
        let base_url = base_url.trim_end_matches('/').to_string();
        // Validate the URL eagerly so mistakes surface at construction.
        base_url
            .parse::<reqwest::Url>()
            .map_err(|e| SdkError::Config(format!("invalid base url {base_url:?}: {e}")))?;
        let http = reqwest::Client::builder()
            .timeout(DEFAULT_TIMEOUT)
            .build()
            .map_err(SdkError::Transport)?;
        Ok(Self {
            http,
            base_url,
            api_key: api_key.to_string(),
            slot: None,
        })
    }

    /// Pin this client to a broker slot (`X-Broker-Slot`). Consuming builder
    /// style: `client.with_slot(2)` returns a client on slot 2, leaving
    /// `client` itself usable on the default (lowest) slot.
    pub fn with_slot(mut self, slot: i32) -> Self {
        self.slot = Some(slot);
        self
    }

    /// Override the per-request timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .expect("a timeout override cannot fail to build a reqwest client");
        self.http = http;
        self
    }

    /// The pinned slot, if any.
    pub fn slot(&self) -> Option<i32> {
        self.slot
    }

    /// Crate-internal accessors for the WebSocket upgrade (ws.rs).
    pub(crate) fn base_url(&self) -> &str {
        &self.base_url
    }

    pub(crate) fn api_key(&self) -> &str {
        &self.api_key
    }

    // -- market data --------------------------------------------------------

    /// `GET /health` — liveness probe. Returns the raw `{"status": "ok"}`
    /// document; this route is public (no authentication needed).
    pub async fn health(&self) -> Result<serde_json::Value, SdkError> {
        let resp = self
            .http
            .get(format!("{}/health", self.base_url))
            .send()
            .await
            .map_err(SdkError::Transport)?;
        decode(resp).await
    }

    /// `GET /version` — scalarfx version plus per-broker build info.
    pub async fn version(&self) -> Result<VersionDto, SdkError> {
        self.get_json("/version", &[]).await
    }

    /// `GET /account` — the resolved broker account's state.
    pub async fn account(&self) -> Result<AccountDto, SdkError> {
        self.get_json("/account", &[]).await
    }

    /// `GET /symbols` — every tradable symbol on the resolved broker.
    pub async fn symbols(&self) -> Result<Vec<SymbolDto>, SdkError> {
        self.get_json("/symbols", &[]).await
    }

    /// `GET /symbols/{name}` — the specification of one symbol.
    pub async fn symbol_spec(&self, name: &str) -> Result<Vec<SymbolDto>, SdkError> {
        self.get_json(&format!("/symbols/{}", path_segment(name)), &[])
            .await
    }

    /// `GET /quote/{symbol}` — the latest tick snapshot of one symbol.
    pub async fn quote(&self, symbol: &str) -> Result<QuoteDto, SdkError> {
        self.get_json(&format!("/quote/{}", path_segment(symbol)), &[])
            .await
    }

    /// `GET /ticks/{symbol}?count=N` — the N most recent ticks (server caps
    /// at 10 000 per symbol).
    pub async fn ticks(&self, symbol: &str, count: usize) -> Result<Vec<QuoteDto>, SdkError> {
        self.get_json(
            &format!("/ticks/{}", path_segment(symbol)),
            &[("count".into(), count.to_string())],
        )
        .await
    }

    /// `GET /ticks/{symbol}` with the server default count
    /// ([`DEFAULT_TICK_COUNT`]).
    pub async fn recent_ticks(&self, symbol: &str) -> Result<Vec<QuoteDto>, SdkError> {
        self.ticks(symbol, DEFAULT_TICK_COUNT).await
    }

    /// `GET /book/{symbol}` — the current market-depth snapshot.
    pub async fn book(&self, symbol: &str) -> Result<BookDto, SdkError> {
        self.get_json(&format!("/book/{}", path_segment(symbol)), &[])
            .await
    }

    /// `GET /candles/{symbol}` — OHLCV bars. `tf` is a timeframe name (`M1`,
    /// `M15`, `H1`, `D1`, ...); `from`/`to` are optional UTC epoch-second
    /// window bounds (`to` exclusive); `from_pos` skips bars counting back
    /// from the most recent one.
    pub async fn candles(
        &self,
        symbol: &str,
        tf: &str,
        count: usize,
        from: Option<i64>,
        to: Option<i64>,
        from_pos: usize,
    ) -> Result<Vec<CandleDto>, SdkError> {
        let mut q: Vec<(String, String)> = vec![
            ("tf".into(), tf.into()),
            ("count".into(), count.to_string()),
            ("from_pos".into(), from_pos.to_string()),
        ];
        if let Some(v) = from {
            q.push(("from".into(), v.to_string()));
        }
        if let Some(v) = to {
            q.push(("to".into(), v.to_string()));
        }
        self.get_json(&format!("/candles/{}", path_segment(symbol)), &q)
            .await
    }

    /// `GET /charts/{symbol}/{tf}/{range}` — chart bars. `range` is
    /// `current` or a UTC day / inclusive span (`2026-12-17` or
    /// `2026-12-14..2026-12-17`).
    pub async fn chart(
        &self,
        symbol: &str,
        tf: &str,
        range: &str,
        count: usize,
    ) -> Result<Vec<CandleDto>, SdkError> {
        let path = format!(
            "/charts/{}/{}/{}",
            path_segment(symbol),
            path_segment(tf),
            path_segment(range)
        );
        self.get_json(&path, &[("count".into(), count.to_string())])
            .await
    }

    // -- history -------------------------------------------------------------

    /// `GET /deals?from=&to=` — executed deals in the UTC epoch-second window
    /// (`to` exclusive).
    pub async fn deals(&self, from: i64, to: i64) -> Result<Vec<DealDto>, SdkError> {
        self.get_json(
            "/deals",
            &[
                ("from".into(), from.to_string()),
                ("to".into(), to.to_string()),
            ],
        )
        .await
    }

    /// `GET /history/orders?from=&to=` — orders in the UTC epoch-second
    /// window (`to` exclusive).
    pub async fn history_orders(&self, from: i64, to: i64) -> Result<Vec<OrderDto>, SdkError> {
        self.get_json(
            "/history/orders",
            &[
                ("from".into(), from.to_string()),
                ("to".into(), to.to_string()),
            ],
        )
        .await
    }

    // -- positions & orders --------------------------------------------------

    /// `GET /positions` — open positions on the resolved broker. Optional
    /// filters (`symbol`, `group` mask, exact `ticket`) map to the query
    /// parameters.
    pub async fn positions(&self, filter: &BookFilter) -> Result<Vec<PositionDto>, SdkError> {
        self.get_json("/positions", &filter.query_pairs()).await
    }

    /// `GET /positions` with no filter — every open position.
    pub async fn all_positions(&self) -> Result<Vec<PositionDto>, SdkError> {
        self.positions(&BookFilter::default()).await
    }

    /// `GET /orders` — pending orders on the resolved broker, same filters as
    /// [`Self::positions`].
    pub async fn orders(&self, filter: &BookFilter) -> Result<Vec<OrderDto>, SdkError> {
        self.get_json("/orders", &filter.query_pairs()).await
    }

    /// `GET /orders` with no filter — every pending order.
    pub async fn all_orders(&self) -> Result<Vec<OrderDto>, SdkError> {
        self.orders(&BookFilter::default()).await
    }

    /// `POST /orders/market` — open a position at market execution.
    pub async fn open_market(&self, req: &MarketOrderRequest) -> Result<TradeReceiptDto, SdkError> {
        self.post_json("/orders/market", req).await
    }

    /// `POST /orders/pending` — place a pending order.
    pub async fn place_pending(
        &self,
        req: &PendingOrderRequest,
    ) -> Result<TradeReceiptDto, SdkError> {
        self.post_json("/orders/pending", req).await
    }

    /// `POST /orders/check` — pre-trade validation against the broker.
    pub async fn order_check(
        &self,
        req: &OrderCheckRequest,
    ) -> Result<OrderCheckResponse, SdkError> {
        self.post_json("/orders/check", req).await
    }

    /// `POST /orders/calc-profit` — expected profit of a hypothetical order.
    pub async fn calc_profit(&self, req: &CalcProfitRequest) -> Result<CalcProfitDto, SdkError> {
        self.post_json("/orders/calc-profit", req).await
    }

    /// `POST /orders/calc-margin` — required margin of a hypothetical order.
    pub async fn calc_margin(&self, req: &CalcMarginRequest) -> Result<CalcMarginDto, SdkError> {
        self.post_json("/orders/calc-margin", req).await
    }

    /// `PATCH /orders/{ticket}` — change price, stops or expiration of a
    /// pending order.
    pub async fn modify_order(
        &self,
        ticket: i64,
        req: &ModifyOrderRequest,
    ) -> Result<TradeReceiptDto, SdkError> {
        self.patch_json(&format!("/orders/{}", ticket), req).await
    }

    /// `DELETE /orders/{ticket}` — cancel a pending order.
    pub async fn cancel_order(&self, ticket: i64) -> Result<TradeReceiptDto, SdkError> {
        self.delete_json(&format!("/orders/{}", ticket)).await
    }

    /// `PATCH /positions/{ticket}` — change the stop-loss / take-profit of an
    /// open position.
    pub async fn modify_position(
        &self,
        ticket: i64,
        req: &ModifyPositionRequest,
    ) -> Result<TradeReceiptDto, SdkError> {
        self.patch_json(&format!("/positions/{}", ticket), req)
            .await
    }

    /// `DELETE /positions/{ticket}` — close one position, wholly (`volume`
    /// `None`) or partially. The request body is optional server-side; the
    /// SDK always sends it.
    pub async fn close_position(
        &self,
        ticket: i64,
        req: &ClosePositionRequest,
    ) -> Result<TradeReceiptDto, SdkError> {
        let resp = self
            .request(Method::DELETE, &format!("/positions/{}", ticket))
            .json(req)
            .send()
            .await
            .map_err(SdkError::Transport)?;
        decode(resp).await
    }

    /// `POST /positions/close-all` — emergency sweep: close every open
    /// position on the resolved broker. Best effort — failures are reported
    /// per ticket in the result, never abort the sweep. The route takes no
    /// body.
    pub async fn close_all(&self) -> Result<CloseAllPositionsDto, SdkError> {
        let resp = self
            .request(Method::POST, "/positions/close-all")
            .send()
            .await
            .map_err(SdkError::Transport)?;
        decode(resp).await
    }

    // -- broker-account management -------------------------------------------

    /// `GET /me/broker-accounts` — quota and the slots in use.
    pub async fn my_broker_accounts(&self) -> Result<MyBrokerAccountsDto, SdkError> {
        self.get_json("/me/broker-accounts", &[]).await
    }

    /// `POST /me/broker-accounts` — register a broker account on the next
    /// free slot (subject to the user's quota).
    pub async fn add_broker(&self, req: &AddBrokerRequest) -> Result<BrokerAccountDto, SdkError> {
        self.post_json("/me/broker-accounts", req).await
    }

    /// `PATCH /me/broker-accounts/{slot}` — replace server / account /
    /// password of one slot.
    pub async fn edit_broker(
        &self,
        slot: i32,
        req: &EditBrokerRequest,
    ) -> Result<BrokerAccountDto, SdkError> {
        self.patch_json(&format!("/me/broker-accounts/{}", slot), req)
            .await
    }

    /// `DELETE /me/broker-accounts/{slot}` — remove one broker account.
    /// The server answers `204 No Content`.
    pub async fn delete_broker(&self, slot: i32) -> Result<(), SdkError> {
        let resp = self
            .request(Method::DELETE, &format!("/me/broker-accounts/{}", slot))
            .send()
            .await
            .map_err(SdkError::Transport)?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(SdkError::http(status, &text));
        }
        Ok(())
    }
}

/// Optional filters for the positions / orders listings.
#[derive(Debug, Default, Clone)]
pub struct BookFilter {
    /// Exact symbol name.
    pub symbol: Option<String>,
    /// Comma-separated group mask (`*`/`?` wildcards, `!` to exclude).
    pub group: Option<String>,
    /// Exact ticket.
    pub ticket: Option<i64>,
}

impl BookFilter {
    fn query_pairs(&self) -> Vec<(String, String)> {
        let mut q = Vec::new();
        if let Some(s) = &self.symbol {
            q.push(("symbol".into(), s.clone()));
        }
        if let Some(g) = &self.group {
            q.push(("group".into(), g.clone()));
        }
        if let Some(t) = self.ticket {
            q.push(("ticket".into(), t.to_string()));
        }
        q
    }
}

/// Percent-encode a URL path segment (RFC 3986 unreserved set kept as-is).
/// Symbol names are broker-controlled and can contain dots, slashes or
/// spaces; encoding keeps them a single path segment.
fn path_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char);
            }
            _ => {
                out.push('%');
                out.push_str(&format!("{b:02X}"));
            }
        }
    }
    out
}

impl Client {
    /// Build an authenticated request for `path` (a pre-formatted path like
    /// `/quote/BTCUSD`), attaching the bearer key and the pinned slot.
    fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        let mut rb = self
            .http
            .request(method, format!("{}{}", self.base_url, path))
            .bearer_auth(&self.api_key);
        if let Some(slot) = self.slot {
            rb = rb.header("X-Broker-Slot", slot.to_string());
        }
        rb
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(String, String)],
    ) -> Result<T, SdkError> {
        let mut attempt = 0usize;
        loop {
            match self.get_json_once(path, query).await {
                Ok(value) => return Ok(value),
                // Only reads are retried: a mutation re-send could execute
                // twice (see GET_RETRIES). Transient = transport error/5xx.
                Err(e) if attempt < GET_RETRIES && e.is_transient() => {
                    attempt += 1;
                    tokio::time::sleep(GET_RETRY_BASE_DELAY * attempt as u32).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn get_json_once<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(String, String)],
    ) -> Result<T, SdkError> {
        let mut rb = self.request(Method::GET, path);
        if !query.is_empty() {
            rb = rb.query(query);
        }
        let resp = rb.send().await.map_err(SdkError::Transport)?;
        decode(resp).await
    }

    async fn post_json<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, SdkError> {
        let resp = self
            .request(Method::POST, path)
            .json(body)
            .send()
            .await
            .map_err(SdkError::Transport)?;
        decode(resp).await
    }

    async fn patch_json<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, SdkError> {
        let resp = self
            .request(Method::PATCH, path)
            .json(body)
            .send()
            .await
            .map_err(SdkError::Transport)?;
        decode(resp).await
    }

    async fn delete_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, SdkError> {
        let resp = self
            .request(Method::DELETE, path)
            .send()
            .await
            .map_err(SdkError::Transport)?;
        decode(resp).await
    }
}

/// Turn a response into the expected DTO: non-2xx becomes [`SdkError::Http`]
/// with the server's error message extracted, success is deserialised.
async fn decode<T: DeserializeOwned>(resp: reqwest::Response) -> Result<T, SdkError> {
    let status = resp.status();
    if !status.is_success() {
        let text = resp.text().await.unwrap_or_default();
        return Err(SdkError::http(status, &text));
    }
    let bytes = resp.bytes().await.map_err(SdkError::Transport)?;
    serde_json::from_slice(&bytes).map_err(SdkError::Serde)
}
