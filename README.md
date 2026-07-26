# z-okx-rs

Typed asynchronous Rust client for the OKX V5 REST and WebSocket APIs.

This project is community-maintained and is not an official OKX SDK.

The initial API covers market data, account queries, order operations, and
authenticated order updates. Numeric exchange values use
`rust_decimal::Decimal`; malformed numbers are errors and are never silently
replaced with zero.

See the [OKX V5 API documentation](https://www.okx.com/docs-v5/en/) for exchange
behavior, permissions, limits and regional endpoints.

## Installation

```toml
[dependencies]
z-okx-rs = { git = "https://github.com/ZenithInc/z-okx-rs.git", tag = "v0.1.0" }
```

The minimum supported Rust version is 1.96. A crates.io dependency will be
documented after the first package is published.

## Quick start

```rust,no_run
use z_okx_rs::rest::RestClient;
use z_okx_rs::types::InstrumentId;
use z_okx_rs::{ClientConfig, Environment};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = RestClient::public(ClientConfig::new(Environment::Production))?;
    let ticker = client.ticker(&InstrumentId::new("BTC-USDT")?).await?;
    println!("last={}", ticker.last);
    Ok(())
}
```

Demo trading uses `Environment::Demo`, which selects the paper WebSocket host
and adds `x-simulated-trading: 1` to REST requests. Use custom `EndpointSet`
values when your OKX account belongs to a regional API environment.

## API coverage

- Public REST ticker.
- Account configuration, all/scoped positions, all/scoped currency balances,
  and trade fee queries.
- Single and batch place, amend, and cancel operations.
- Spot instrument rules, authoritative order details, regular/algo pending
  orders, and regular/algo cancellation.
- Fill history plus paginated regular and algo order-history pages.
- Paginated pending-order queries and bounded batch cancellation.
- `bbo-tbt`, `books`, `books5`, and `trades` public WebSocket channels.
- Authenticated private `orders` WebSocket subscriptions.

The WebSocket clients wait for every login/subscription acknowledgement before
emitting `Connected` or `Reconnected`. Incremental order books validate
`seqId`/`prevSeqId`, invalidate state on a gap, and require a new snapshot.
One-sided BBO messages remain one-sided instead of inventing a zero quote.

The private orders stream returns every account-scoped order state. Filtering
by client-order prefix, assigning an application account ID, reconciling
positions, and deciding how to treat fills are downstream responsibilities.
Per-fill `fillFee` and cumulative `fee` remain separate fields.

## Features

| Feature | Default | Contents |
| --- | --- | --- |
| `rest` | yes | Async REST client |
| `ws` | yes | Public/private WebSocket clients |
| `rustls-tls` | yes | Rustls with native root certificates |

Feature combinations are tested independently. Disable defaults when only one
transport is needed.

## Retry behavior

POST requests are never retried automatically. `RetryPolicy::IdempotentGet`
enables bounded exponential backoff for GET requests rejected by HTTP 429 or
OKX rate-limit code `50011`; `Retry-After` takes precedence when present.
Batch acknowledgements can contain partial failures, so callers must inspect
each item's `sCode` through `OrderResult::is_success`.

## Safety

- Never commit API credentials or put them in command-line arguments.
- Grant read/trade permissions only when required; do not grant withdrawals.
- Use a dedicated account when an application cancels all pending orders.
- Treat reconnect and order-book sequence-gap events as a requirement to
  reconcile local state before trading.
- No POST request is retried automatically.

## License

Licensed under either Apache-2.0 or MIT, at your option.
