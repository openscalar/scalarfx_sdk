//! Live SDK tour: exercise the full client against a running scalarfxd.
//!
//! Environment:
//!   SCALARFX_URL       base URL (default http://127.0.0.1:1337)
//!   SCALARFX_API_KEY   API key of the user to tour (required)
//!   SCALARFX_SLOTS     comma-separated broker slots (default "1,2,3")
//!
//! For each slot it prints the account, picks a BTC symbol, opens one tiny
//! market position, sweeps it with `close_all`, verifies the book is empty,
//! and reads one live tick batch over WebSocket. Broker refusals (e.g. a
//! closed weekend market) are reported and skipped, never fatal.
//!
//! Usage: `SCALARFX_API_KEY=... cargo run --example sdk_tour`

use scalarfx_sdk::{Client, MarketOrderRequest, SdkError};

/// Poll `positions` until empty (wire snapshots can lag a just-executed
/// close by a beat), bounded like the server-side ticket retries.
async fn wait_until_empty(client: &Client) -> Result<usize, SdkError> {
    for _ in 0..6 {
        let n = client.all_positions().await?.len();
        if n == 0 {
            return Ok(0);
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    Ok(client.all_positions().await?.len())
}

#[tokio::main]
async fn main() -> Result<(), SdkError> {
    let url = std::env::var("SCALARFX_URL").unwrap_or_else(|_| "http://127.0.0.1:1337".to_string());
    let api_key = std::env::var("SCALARFX_API_KEY")
        .map_err(|_| SdkError::Config("SCALARFX_API_KEY is required".into()))?;
    let slots: Vec<i32> = std::env::var("SCALARFX_SLOTS")
        .unwrap_or_else(|_| "1,2,3".to_string())
        .split(',')
        .filter_map(|s| s.trim().parse::<i32>().ok())
        .collect();

    let client = Client::new(&url, &api_key)?;
    println!("health: {}", client.health().await?);

    let mba = client.my_broker_accounts().await?;
    println!(
        "quota: {} broker accounts, {} slot(s) in use",
        mba.broker_account_amount, mba.used
    );

    for slot in slots {
        let c = client.clone().with_slot(slot);
        println!("\n== slot {slot} ==");

        let acct = match c.account().await {
            Ok(a) => a,
            Err(e) => {
                println!("  account: unavailable ({e}) — skipping slot");
                continue;
            }
        };
        println!(
            "  account: {} login={} balance={:.2} equity={:.2} {} trade_allowed={}",
            acct.server, acct.login, acct.balance, acct.equity, acct.currency, acct.trade_allowed
        );

        // Pick a USD-denominated BTC symbol. Brokers name these differently
        // (some suffix the symbol, some don't) and cross pairs may carry
        // contract specs the account refuses. Fall back to any BTC, then to
        // the first symbol of the list.
        let symbols = c.symbols().await?;
        let symbol = symbols
            .iter()
            .find(|s| s.name == "BTCUSDm" || s.name == "BTCUSD")
            .or_else(|| symbols.iter().find(|s| s.name.contains("BTCUSD")))
            .or_else(|| symbols.iter().find(|s| s.name.contains("BTC")))
            .or_else(|| symbols.first())
            .map(|s| s.name.clone());
        let Some(symbol) = symbol else {
            println!("  symbols: broker list empty — skipping slot");
            continue;
        };
        println!("  symbols: {} total, using {symbol}", symbols.len());

        match c.quote(&symbol).await {
            Ok(q) => println!(
                "  quote: {} bid={} ask={} last={}",
                q.symbol, q.bid, q.ask, q.last
            ),
            Err(e) => println!("  quote: unavailable ({e})"),
        }

        // One tiny market position, then the emergency sweep.
        if acct.trade_allowed {
            let req = MarketOrderRequest {
                symbol: symbol.clone(),
                side: "buy".into(),
                volume: 0.01,
                sl: 0.0,
                tp: 0.0,
                comment: "sdk tour".into(),
            };
            match c.open_market(&req).await {
                Ok(r) => println!(
                    "  open: ticket={:?} deal={:?} retcode={}",
                    r.ticket, r.deal, r.retcode
                ),
                Err(e) => println!("  open: refused ({e}) — nothing to close"),
            }
            match c.close_all().await {
                Ok(sweep) => println!(
                    "  close_all: closed={} failed={}",
                    sweep.closed.len(),
                    sweep.failed.len()
                ),
                Err(e) => println!("  close_all: failed ({e})"),
            }
            match wait_until_empty(&c).await {
                Ok(0) => println!("  positions: empty (verified)"),
                Ok(n) => println!("  positions: {n} STILL OPEN — check manually"),
                Err(e) => println!("  positions: verify failed ({e})"),
            }
        } else {
            println!("  trading disabled on this account — skipping open/close");
        }

        // One live tick batch over WebSocket (best effort).
        match c.tick_stream(&[symbol.as_str()]).await {
            Ok(mut stream) => match stream.next_batch().await {
                Ok(Some(batch)) => {
                    if let Some(q) = batch.first() {
                        println!("  ws tick: {} bid={} ask={}", q.symbol, q.bid, q.ask);
                    } else {
                        println!("  ws tick: stream open, batch empty (no quote cached yet)");
                    }
                }
                Ok(None) => println!("  ws tick: stream ended before a batch"),
                Err(e) => println!("  ws tick: read error ({e})"),
            },
            Err(e) => println!("  ws tick: stream unavailable ({e})"),
        }
    }

    println!("\ntour complete");
    Ok(())
}
