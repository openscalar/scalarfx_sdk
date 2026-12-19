//! Wire-shape tests against a mock axum server: they assert exactly what the
//! SDK puts on the wire (method, path, query, headers, body) and how the
//! server's answers map back into results and [`SdkError`]s.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::Request;
use axum::http::StatusCode;
use scalarfx_sdk::{
    AddBrokerRequest, BookFilter, CalcMarginRequest, CalcProfitRequest, Client,
    ClosePositionRequest, EditBrokerRequest, MarketOrderRequest, ModifyOrderRequest,
    ModifyPositionRequest, OrderCheckRequest, PendingOrderRequest, SdkError,
};

type Captured = Arc<Mutex<Vec<String>>>;

/// Spawn `app` on an ephemeral loopback port; returns its base URL.
async fn spawn(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

/// A catch-all handler that records `METHOD path?query | auth | slot | body`
/// and replies with a fixed status + body.
fn echo_router(captured: Captured, status: StatusCode, body: String) -> Router {
    Router::new().fallback(move |req: Request| {
        let captured = captured.clone();
        let body = body.clone();
        async move {
            let (parts, stream) = req.into_parts();
            let bytes = axum::body::to_bytes(stream, usize::MAX).await.unwrap();
            let header = |name: &str| {
                parts
                    .headers
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("-")
                    .to_string()
            };
            let record = format!(
                "{} {} | auth={} | slot={} | body={}",
                parts.method,
                parts
                    .uri
                    .path_and_query()
                    .map(|q| q.as_str())
                    .unwrap_or("-"),
                header("authorization"),
                header("x-broker-slot"),
                String::from_utf8_lossy(&bytes),
            );
            captured.lock().unwrap().push(record);
            (status, body)
        }
    })
}

fn client_for(app_url: &str) -> Client {
    Client::new(app_url, "test-key").unwrap()
}

#[test]
fn new_validates_key_and_url() {
    assert!(matches!(
        Client::new("http://127.0.0.1:1337", ""),
        Err(SdkError::Config(_))
    ));
    assert!(matches!(
        Client::new("not a url", "k"),
        Err(SdkError::Config(_))
    ));
    // Trailing slash trimmed; no slot pinned by default.
    let c = Client::new("http://127.0.0.1:1337/", "k").unwrap();
    assert_eq!(c.slot(), None);
    assert_eq!(c.with_slot(2).slot(), Some(2));
}

#[tokio::test]
async fn close_all_sends_auth_slot_headers_and_no_body() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"closed":[{"retcode":10009,"ticket":1,"deal":2,"price":3.5}],"failed":[]}"#.to_string(),
    ))
    .await;

    let res = client_for(&url).with_slot(3).close_all().await.unwrap();

    assert_eq!(res.closed.len(), 1);
    assert_eq!(res.closed[0].ticket, Some(1));
    assert_eq!(res.closed[0].deal, Some(2));
    assert!(res.failed.is_empty());

    let rec = cap.lock().unwrap().remove(0);
    assert!(rec.starts_with("POST /positions/close-all"), "{rec}");
    assert!(rec.contains("auth=Bearer test-key"), "{rec}");
    assert!(rec.contains("slot=3"), "{rec}");
    assert!(rec.ends_with("body="), "{rec}"); // empty body
}

#[tokio::test]
async fn positions_encodes_path_and_query() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(cap.clone(), StatusCode::OK, "[]".to_string())).await;

    let filter = BookFilter {
        symbol: Some("EUR USD".to_string()), // space must be encoded
        group: None,
        ticket: Some(7),
    };
    let _: Vec<scalarfx_sdk::PositionDto> = client_for(&url).positions(&filter).await.unwrap();

    let rec = cap.lock().unwrap().remove(0);
    assert!(rec.starts_with("GET /positions?"), "{rec}");
    // reqwest form-encodes query values: space becomes '+', which the
    // server's query extractor decodes back to a space.
    assert!(rec.contains("symbol=EUR+USD"), "{rec}");
    assert!(rec.contains("ticket=7"), "{rec}");
    assert!(rec.contains("auth=Bearer test-key"), "{rec}");
    assert!(rec.contains("slot=-"), "{rec}"); // no slot pinned
}

#[tokio::test]
async fn quote_percent_encodes_special_symbols() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"symbol":"X","bid":1.0,"ask":2.0,"last":1.5,"tick_volume":0,"has_quote":true,"has_trade":true,"time_ms":0}"#
            .to_string(),
    ))
    .await;

    let q = client_for(&url).quote("EUR/USD test").await.unwrap();
    assert_eq!(q.symbol, "X");

    let rec = cap.lock().unwrap().remove(0);
    // '/' -> %2F, ' ' -> %20: the symbol stays one path segment.
    assert!(rec.starts_with("GET /quote/EUR%2FUSD%20test"), "{rec}");
}

#[tokio::test]
async fn open_market_roundtrips_body_and_receipt() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"retcode":10009,"ticket":42,"deal":43,"price":46991.0}"#.to_string(),
    ))
    .await;

    let req = scalarfx_sdk::MarketOrderRequest {
        symbol: "BTCUSD".into(),
        side: "buy".into(),
        volume: 0.01,
        sl: 0.0,
        tp: 0.0,
        comment: "sdk".into(),
    };
    let receipt = client_for(&url)
        .with_slot(1)
        .open_market(&req)
        .await
        .unwrap();
    assert_eq!(receipt.retcode, 10009);
    assert_eq!(receipt.ticket, Some(42));

    let rec = cap.lock().unwrap().remove(0);
    assert!(rec.starts_with("POST /orders/market"), "{rec}");
    assert!(rec.contains("slot=1"), "{rec}");
    // The serialized body must carry the request fields.
    assert!(rec.contains(r#""symbol":"BTCUSD""#), "{rec}");
    assert!(rec.contains(r#""volume":0.01"#), "{rec}");
}

#[tokio::test]
async fn close_position_sends_delete_with_body() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"retcode":10009,"ticket":9,"deal":10,"price":1.0}"#.to_string(),
    ))
    .await;

    let receipt = client_for(&url)
        .close_position(9, &ClosePositionRequest { volume: None })
        .await
        .unwrap();
    assert_eq!(receipt.ticket, Some(9));

    let rec = cap.lock().unwrap().remove(0);
    assert!(rec.starts_with("DELETE /positions/9"), "{rec}");
    assert!(rec.contains(r#""volume":null"#), "{rec}");
}

#[tokio::test]
async fn error_mapping_extracts_server_message() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::UNAUTHORIZED,
        r#"{"error":"invalid API key"}"#.to_string(),
    ))
    .await;

    let err = client_for(&url).account().await.unwrap_err();
    assert!(err.is_unauthorized());
    assert_eq!(err.status(), Some(401));
    assert!(err.to_string().contains("invalid API key"), "{err}");
    // 4xx is never transient: exactly one request, no retry.
    assert_eq!(cap.lock().unwrap().len(), 1);

    // A 404 with a plain-text body keeps the raw text as the message.
    let cap2: Captured = Default::default();
    let url2 = spawn(echo_router(cap2, StatusCode::NOT_FOUND, "nope".to_string())).await;
    let err = client_for(&url2).account().await.unwrap_err();
    assert!(err.is_not_found());
    assert!(err.to_string().contains("nope"), "{err}");
}

#[tokio::test]
async fn delete_broker_accepts_204() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::NO_CONTENT,
        String::new(),
    ))
    .await;

    client_for(&url).delete_broker(2).await.unwrap();
    let rec = cap.lock().unwrap().remove(0);
    assert!(rec.starts_with("DELETE /me/broker-accounts/2"), "{rec}");
}

#[tokio::test]
async fn health_is_public_and_deserialises() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"status":"ok"}"#.to_string(),
    ))
    .await;

    let v = client_for(&url).health().await.unwrap();
    assert_eq!(v["status"], "ok");

    let rec = cap.lock().unwrap().remove(0);
    assert!(rec.starts_with("GET /health"), "{rec}");
    assert!(rec.contains("auth=-"), "{rec}"); // no bearer on the public route
}

fn market_req() -> MarketOrderRequest {
    MarketOrderRequest {
        symbol: "BTCUSD".into(),
        side: "buy".into(),
        volume: 0.01,
        sl: 0.0,
        tp: 0.0,
        comment: "sdk".into(),
    }
}

const RECEIPT_JSON: &str = r#"{"retcode":10009,"ticket":42,"deal":43,"price":46991.0}"#;

#[tokio::test]
async fn version_and_broker_management_roundtrip() {
    let cap: Captured = Default::default();

    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"scalarfx":"1.0.0","brokers":[{"server":"Demo-Broker","build":0,"error":""}]}"#
            .to_string(),
    ))
    .await;
    let v = client_for(&url).version().await.unwrap();
    assert_eq!(v.scalarfx, "1.0.0");
    assert_eq!(v.brokers.len(), 1);
    assert_eq!(v.brokers[0].server, "Demo-Broker");

    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"broker_account_amount":3,"max_slots":5,"used":1,"accounts":[{"slot":1,"account":42,"server":"S"}]}"#
            .to_string(),
    ))
    .await;
    let mba = client_for(&url).my_broker_accounts().await.unwrap();
    assert_eq!(mba.broker_account_amount, 3);
    assert_eq!(mba.accounts.len(), 1);

    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"slot":2,"account":43,"server":"S2"}"#.to_string(),
    ))
    .await;
    let added = client_for(&url)
        .add_broker(&AddBrokerRequest {
            server: "S2".into(),
            account: 43,
            password: "pw".into(),
        })
        .await
        .unwrap();
    assert_eq!(added.slot, 2);
    assert_eq!(added.account, 43);

    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"slot":2,"account":44,"server":"S2"}"#.to_string(),
    ))
    .await;
    let edited = client_for(&url)
        .edit_broker(
            2,
            &EditBrokerRequest {
                server: Some("S2".into()),
                account: Some(44),
                password: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(edited.account, 44);

    let recs = cap.lock().unwrap().clone();
    assert!(recs[0].starts_with("GET /version"), "{}", recs[0]);
    assert!(
        recs[1].starts_with("GET /me/broker-accounts"),
        "{}",
        recs[1]
    );
    assert!(
        recs[2].starts_with("POST /me/broker-accounts"),
        "{}",
        recs[2]
    );
    assert!(recs[2].contains(r#""server":"S2""#), "{}", recs[2]);
    assert!(
        recs[3].starts_with("PATCH /me/broker-accounts/2"),
        "{}",
        recs[3]
    );
    assert!(recs[3].contains(r#""account":44"#), "{}", recs[3]);
}

#[tokio::test]
async fn market_data_endpoints_carry_queries() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(cap.clone(), StatusCode::OK, "[]".to_string())).await;
    let c = client_for(&url);

    assert!(c.symbols().await.unwrap().is_empty());
    assert!(c.symbol_spec("BTCUSDm").await.unwrap().is_empty());
    assert!(c.ticks("BTCUSDm", 50).await.unwrap().is_empty());
    assert!(c.recent_ticks("BTCUSDm").await.unwrap().is_empty());
    assert!(
        c.candles("BTCUSDm", "M1", 10, Some(100), Some(200), 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        c.chart("BTCUSDm", "M1", "current", 500)
            .await
            .unwrap()
            .is_empty()
    );

    let recs = cap.lock().unwrap().clone();
    assert!(recs.iter().any(|r| r.starts_with("GET /symbols")));
    assert!(
        recs.iter().any(|r| r.starts_with("GET /symbols/BTCUSDm")),
        "{}",
        recs[1]
    );
    assert!(
        recs.iter()
            .any(|r| r.contains("GET /ticks/BTCUSDm?count=50")),
    );
    // recent_ticks uses the documented server default.
    assert!(
        recs.iter()
            .any(|r| r.contains("GET /ticks/BTCUSDm?count=100")),
    );
    assert!(recs.iter().any(|r| {
        r.starts_with("GET /candles/BTCUSDm?")
            && r.contains("tf=M1")
            && r.contains("count=10")
            && r.contains("from=100")
            && r.contains("to=200")
            && r.contains("from_pos=0")
    }),);
    assert!(
        recs.iter()
            .any(|r| r.starts_with("GET /charts/BTCUSDm/M1/current?count=500")),
    );
}

#[tokio::test]
async fn book_deserialises_levels() {
    let url = spawn(echo_router(
        Default::default(),
        StatusCode::OK,
        r#"{"symbol":"BTCUSD","symbol_id":1,"bids":[{"price":46990.0,"volume":2}],"asks":[{"price":46992.0,"volume":3}],"flags":0}"#
            .to_string(),
    ))
    .await;
    let b = client_for(&url).book("BTCUSD").await.unwrap();
    assert_eq!(b.bids.len(), 1);
    assert_eq!(b.bids[0].price, 46990.0);
    assert_eq!(b.asks[0].volume, 3);
}

#[tokio::test]
async fn history_and_unfiltered_listings() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(cap.clone(), StatusCode::OK, "[]".to_string())).await;
    let c = client_for(&url);

    assert!(c.deals(0, 100).await.unwrap().is_empty());
    assert!(c.history_orders(0, 100).await.unwrap().is_empty());
    assert!(c.all_positions().await.unwrap().is_empty());
    assert!(c.all_orders().await.unwrap().is_empty());
    assert!(
        c.orders(&BookFilter {
            ticket: Some(5),
            ..Default::default()
        })
        .await
        .unwrap()
        .is_empty()
    );

    let recs = cap.lock().unwrap().clone();
    assert!(
        recs.iter()
            .any(|r| r.starts_with("GET /deals?from=0&to=100")),
    );
    assert!(
        recs.iter()
            .any(|r| r.starts_with("GET /history/orders?from=0&to=100")),
    );
    // Unfiltered listings send no query at all.
    assert!(recs.iter().any(|r| r.starts_with("GET /positions")));
    assert!(recs.iter().any(|r| r.contains("GET /orders?ticket=5")),);
}

#[tokio::test]
async fn pending_check_and_calcs_serialize_bodies() {
    let cap: Captured = Default::default();

    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        RECEIPT_JSON.to_string(),
    ))
    .await;
    let receipt = client_for(&url)
        .place_pending(&PendingOrderRequest {
            symbol: "BTCUSD".into(),
            kind: "buy_stop".into(),
            volume: 0.01,
            price: 47000.0,
            sl: 0.0,
            tp: 0.0,
            stoplimit: 0.0,
            comment: "sdk".into(),
        })
        .await
        .unwrap();
    assert_eq!(receipt.retcode, 10009);

    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"retcode":10009,"balance":1.0,"equity":2.0,"profit":3.0,"margin":4.0,"margin_free":5.0,"margin_level":6.0,"comment":"ok","request":{"action":3,"symbol":"BTCUSD","volume":0.01,"type":0,"price":1.0,"price_order":0.0,"price_trigger":0.0,"sl":0.0,"tp":0.0,"type_filling":0,"type_time":0,"expiration":0,"position":0,"position_by":0,"order":0,"deviation":0,"comment":""}}"#
            .to_string(),
    ))
    .await;
    let check = client_for(&url)
        .order_check(&OrderCheckRequest {
            action: 3,
            symbol: "BTCUSD".into(),
            volume: 0.01,
            r#type: 0,
            price: 47000.0,
            stoplimit: 0.0,
            sl: 0.0,
            tp: 0.0,
            type_filling: 0,
            type_time: 0,
            expiration: 0,
            position: 0,
            position_by: 0,
            order: 0,
            deviation: 0,
            comment: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(check.retcode, 10009);
    assert_eq!(check.request.symbol, "BTCUSD");

    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"retcode":10009,"profit":1.5,"comment":"ok"}"#.to_string(),
    ))
    .await;
    let profit = client_for(&url)
        .calc_profit(&CalcProfitRequest {
            action: 3,
            symbol: "BTCUSD".into(),
            volume: 0.01,
            price_open: 46991.0,
            price_close: 47000.0,
        })
        .await
        .unwrap();
    assert_eq!(profit.profit, Some(1.5));

    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        r#"{"retcode":10009,"margin":2.5,"comment":"ok"}"#.to_string(),
    ))
    .await;
    let margin = client_for(&url)
        .calc_margin(&CalcMarginRequest {
            action: 3,
            symbol: "BTCUSD".into(),
            volume: 0.01,
            price: 46991.0,
        })
        .await
        .unwrap();
    assert_eq!(margin.margin, Some(2.5));

    let recs = cap.lock().unwrap().clone();
    assert!(
        recs.iter()
            .any(|r| r.starts_with("POST /orders/pending") && r.contains(r#""kind":"buy_stop""#)),
    );
    assert!(
        recs.iter()
            .any(|r| r.starts_with("POST /orders/check") && r.contains(r#""action":3"#)),
    );
    assert!(recs.iter().any(
        |r| r.starts_with("POST /orders/calc-profit") && r.contains(r#""price_close":47000.0"#)
    ),);
    assert!(
        recs.iter()
            .any(|r| r.starts_with("POST /orders/calc-margin") && r.contains(r#""price":46991.0"#)),
    );
}

#[tokio::test]
async fn modify_and_cancel_carry_bodies() {
    let cap: Captured = Default::default();

    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::OK,
        RECEIPT_JSON.to_string(),
    ))
    .await;
    client_for(&url)
        .modify_order(
            9,
            &ModifyOrderRequest {
                price: 47000.0,
                sl: 46500.0,
                tp: 47500.0,
            },
        )
        .await
        .unwrap();
    client_for(&url).cancel_order(9).await.unwrap();
    client_for(&url)
        .modify_position(
            11,
            &ModifyPositionRequest {
                sl: 46500.0,
                tp: 0.0,
            },
        )
        .await
        .unwrap();

    let recs = cap.lock().unwrap().clone();
    assert!(
        recs.iter()
            .any(|r| r.starts_with("PATCH /orders/9") && r.contains(r#""price":47000.0"#)),
    );
    assert!(recs.iter().any(|r| r.starts_with("DELETE /orders/9")));
    assert!(
        recs.iter()
            .any(|r| r.starts_with("PATCH /positions/11") && r.contains(r#""sl":46500.0"#)),
    );
}

#[tokio::test]
async fn transient_get_is_retried() {
    let counter = Arc::new(AtomicUsize::new(0));
    let counter2 = counter.clone();
    let app = Router::new().fallback(move |_req: Request| {
        let counter = counter2.clone();
        async move {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                (StatusCode::SERVICE_UNAVAILABLE, r#"{"error":"busy"}"#)
            } else {
                (StatusCode::OK, "[]")
            }
        }
    });
    let url = spawn(app).await;

    let positions: Vec<scalarfx_sdk::PositionDto> = client_for(&url).all_positions().await.unwrap();
    assert!(positions.is_empty());
    // One 503 then one 200: the transient read was retried exactly once.
    assert_eq!(counter.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn mutations_are_never_retried() {
    let cap: Captured = Default::default();
    let url = spawn(echo_router(
        cap.clone(),
        StatusCode::SERVICE_UNAVAILABLE,
        r#"{"error":"busy"}"#.to_string(),
    ))
    .await;

    let err = client_for(&url)
        .open_market(&market_req())
        .await
        .unwrap_err();
    assert_eq!(err.status(), Some(503));
    assert!(err.is_transient());
    // A mutation re-send could execute the order twice: exactly one request.
    assert_eq!(cap.lock().unwrap().len(), 1);
}
