//! WebSocket stream tests: batch parsing against a mock tungstenite server,
//! and the raw upgrade request (auth / slot / query) read straight off the
//! socket.

use futures_util::SinkExt;
use scalarfx_sdk::{Client, SdkError};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

const TICK_JSON: &str = r#"[{"symbol":"BTCUSD","bid":46991.0,"ask":46992.0,"last":46991.5,"tick_volume":0,"has_quote":true,"has_trade":true,"time_ms":123}]"#;
const BOOK_JSON: &str = r#"[{"symbol":"BTCUSD","symbol_id":1,"bids":[{"price":46990.0,"volume":2}],"asks":[{"price":46992.0,"volume":3}],"flags":0}]"#;

/// Accept one connection, send the given text frames, then close.
async fn serve_frames(listener: TcpListener, frames: Vec<String>) {
    let (stream, _peer) = listener.accept().await.unwrap();
    let mut ws = accept_async(stream).await.unwrap();
    for frame in frames {
        ws.send(Message::Text(frame.into())).await.unwrap();
    }
    ws.close(None).await.ok();
}

#[tokio::test]
async fn tick_stream_parses_batches_and_ends_cleanly() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(serve_frames(
        listener,
        vec![TICK_JSON.to_string(), "[]".to_string()],
    ));

    let client = Client::new(&format!("http://{addr}"), "test-key").unwrap();
    let mut ticks = client.tick_stream(&["BTCUSD"]).await.unwrap();

    let first = ticks.next_batch().await.unwrap().unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].symbol, "BTCUSD");
    assert_eq!(first[0].bid, 46991.0);

    let second = ticks.next_batch().await.unwrap().unwrap();
    assert!(second.is_empty());

    // The server's close frame ends the stream with Ok(None).
    assert!(ticks.next_batch().await.unwrap().is_none());
    ticks.close().await; // must not panic on an already-ended socket
    srv.await.unwrap();
}

#[tokio::test]
async fn book_stream_parses_batches() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(serve_frames(listener, vec![BOOK_JSON.to_string()]));

    let client = Client::new(&format!("http://{addr}"), "test-key")
        .unwrap()
        .with_slot(1);
    let mut book = client.book_stream(&["BTCUSD"]).await.unwrap();

    let batch = book.next_batch().await.unwrap().unwrap();
    assert_eq!(batch[0].bids[0].price, 46990.0);
    assert_eq!(batch[0].asks[0].volume, 3);
    book.close().await;
    srv.await.unwrap();
}

#[tokio::test]
async fn upgrade_request_carries_auth_slot_and_query() {
    // Read the raw HTTP upgrade request off the socket: the SDK must send the
    // bearer key, the slot pin and the comma-joined symbol list, exactly as
    // the REST routes do.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let client = Client::new(&format!("http://{addr}"), "test-key")
        .unwrap()
        .with_slot(2);
    let _task = tokio::spawn(async move { client.tick_stream(&["BTCUSD", "ETHUSD"]).await });

    let (mut stream, _peer) = listener.accept().await.unwrap();
    // Read until the end of the header block: one `read` may return only the
    // first TCP segment, and the auth headers follow the request line.
    let mut raw_bytes: Vec<u8> = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = stream.read(&mut buf).await.unwrap();
        if n == 0 {
            break;
        }
        raw_bytes.extend_from_slice(&buf[..n]);
        if raw_bytes.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let raw = String::from_utf8_lossy(&raw_bytes).to_lowercase();

    assert!(raw.starts_with("get /ws/ticks?"), "{raw}");
    assert!(raw.contains("authorization: bearer test-key"), "{raw}");
    assert!(raw.contains("x-broker-slot: 2"), "{raw}");
    assert!(raw.contains("symbols=btcusd"), "{raw}");
    assert!(raw.contains("ethusd"), "{raw}");
    assert!(raw.contains("upgrade: websocket"), "{raw}");
    // Dropping the stream fails the client's handshake; the spawned task
    // ends with an error and is intentionally not awaited.
    drop(stream);
}

#[tokio::test]
async fn streams_require_at_least_one_symbol() {
    // The symbol check happens before any connection attempt.
    let c = Client::new("http://127.0.0.1:9", "test-key").unwrap();
    assert!(matches!(c.tick_stream(&[]).await, Err(SdkError::Config(_))));
    assert!(matches!(c.book_stream(&[]).await, Err(SdkError::Config(_))));
}

#[tokio::test]
async fn bad_json_batch_surfaces_as_serde_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(serve_frames(listener, vec!["not json".to_string()]));

    let client = Client::new(&format!("http://{addr}"), "test-key").unwrap();
    let mut ticks = client.tick_stream(&["BTCUSD"]).await.unwrap();
    let err = ticks.next_batch().await.unwrap_err();
    assert!(matches!(err, SdkError::Serde(_)), "{err}");
    ticks.close().await;
    srv.await.unwrap();
}
