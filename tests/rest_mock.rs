#![cfg(feature = "rest")]

use std::collections::HashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use z_okx_rs::auth::sign;
use z_okx_rs::rest::RestClient;
use z_okx_rs::types::{BillId, InstrumentId};
use z_okx_rs::{ClientConfig, Credentials, EndpointSet, Environment};

async fn spawn_http_server(
    body: &'static str,
) -> (
    String,
    oneshot::Receiver<String>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock HTTP server");
    let address = listener.local_addr().expect("mock address");
    let (request_sender, request_receiver) = oneshot::channel();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept HTTP request");
        let mut request = Vec::new();
        let mut buffer = [0_u8; 4096];
        loop {
            let read = stream.read(&mut buffer).await.expect("read HTTP request");
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
            if request.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        request_sender
            .send(String::from_utf8(request).expect("UTF-8 HTTP request"))
            .expect("request receiver");
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream
            .write_all(response.as_bytes())
            .await
            .expect("write HTTP response");
    });
    (format!("http://{address}"), request_receiver, task)
}

fn config(rest: String, environment: Environment) -> ClientConfig {
    ClientConfig::new(environment).with_endpoints(EndpointSet {
        rest,
        public_ws: "ws://127.0.0.1:1/public".to_owned(),
        private_ws: "ws://127.0.0.1:1/private".to_owned(),
        business_ws: "ws://127.0.0.1:1/business".to_owned(),
    })
}

fn headers(request: &str) -> HashMap<String, String> {
    request
        .lines()
        .skip(1)
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
        .collect()
}

fn authenticated_client(rest: String) -> RestClient {
    let credentials = Credentials::new("synthetic-key", "synthetic-secret", "synthetic-passphrase")
        .expect("credentials");
    RestClient::authenticated(config(rest, Environment::Demo), credentials)
        .expect("authenticated client")
}

#[tokio::test]
async fn public_get_encodes_query_and_parses_decimal() {
    let body = r#"{"code":"0","msg":"","data":[{"instId":"BTC/USDT TEST","last":"8446.25","ts":"1597026383085"}]}"#;
    let (base_url, request, server) = spawn_http_server(body).await;
    let client =
        RestClient::public(config(base_url, Environment::Production)).expect("public client");

    let ticker = client
        .ticker(&InstrumentId::new("BTC/USDT TEST").expect("instrument"))
        .await
        .expect("ticker");
    assert_eq!(ticker.last.to_string(), "8446.25");

    let request = request.await.expect("captured request");
    assert!(
        request.starts_with("GET /api/v5/market/ticker?instId=BTC%2FUSDT+TEST HTTP/1.1\r\n"),
        "unexpected request line: {}",
        request.lines().next().unwrap_or_default()
    );
    server.await.expect("mock server");
}

#[tokio::test]
async fn private_get_signs_exact_path_and_sets_demo_header() {
    let body = r#"{"code":"0","msg":"","data":[{"acctLv":"1","posMode":"net_mode","enableSpotBorrow":true,"autoLoan":false,"spotBorrowAutoRepay":true}]}"#;
    let (base_url, request, server) = spawn_http_server(body).await;
    let credentials = Credentials::new("synthetic-key", "synthetic-secret", "synthetic-passphrase")
        .expect("credentials");
    let client = RestClient::authenticated(config(base_url, Environment::Demo), credentials)
        .expect("authenticated client");

    let account = client.account_config().await.expect("account config");
    assert_eq!(account.account_level, "1");
    assert!(account.enable_spot_borrow);
    assert!(account.spot_borrow_auto_repay);

    let request = request.await.expect("captured request");
    let headers = headers(&request);
    let timestamp = headers
        .get("ok-access-timestamp")
        .expect("timestamp header");
    let expected_signature = sign(
        "synthetic-secret",
        timestamp,
        "GET",
        "/api/v5/account/config",
        "",
    )
    .expect("signature");
    assert_eq!(
        headers.get("ok-access-sign"),
        Some(&expected_signature),
        "signature must cover the exact path"
    );
    assert_eq!(
        headers.get("ok-access-key").map(String::as_str),
        Some("synthetic-key")
    );
    assert_eq!(
        headers.get("ok-access-passphrase").map(String::as_str),
        Some("synthetic-passphrase")
    );
    assert_eq!(
        headers.get("x-simulated-trading").map(String::as_str),
        Some("1")
    );
    assert!(!request.contains("synthetic-secret"));
    server.await.expect("mock server");
}

#[tokio::test]
async fn fill_history_clamps_limit_encodes_cursor_and_uses_fill_time() {
    let body = r#"{"code":"0","msg":"","data":[{
        "tradeId":"trade-1",
        "billId":"bill-10",
        "ordId":"order-1",
        "clOrdId":"client-1",
        "instId":"BTC-USDT",
        "side":"buy",
        "fillPx":"50000.25",
        "fillSz":"0.001",
        "fillTime":"1700000000123",
        "ts":"1700000000456",
        "tag":"example",
        "fee":"-0.000001",
        "feeCcy":"BTC"
    }]}"#;
    let (base_url, request, server) = spawn_http_server(body).await;
    let client = authenticated_client(base_url);

    let fills = client
        .fill_history_page(
            &InstrumentId::new("BTC-USDT").expect("instrument"),
            500,
            Some(&BillId::new("bill/9").expect("bill ID")),
        )
        .await
        .expect("fill history");
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].timestamp.as_millis(), 1_700_000_000_123);
    assert_eq!(fills[0].fill_price.to_string(), "50000.25");

    let request = request.await.expect("captured request");
    assert!(
        request.starts_with(
            "GET /api/v5/trade/fills-history?instType=SPOT&instId=BTC-USDT&limit=100&after=bill%2F9 HTTP/1.1\r\n"
        ),
        "unexpected request line: {}",
        request.lines().next().unwrap_or_default()
    );
    server.await.expect("mock server");
}

#[tokio::test]
async fn all_balances_preserve_authoritative_available_amounts() {
    let body = r#"{"code":"0","msg":"","data":[{"details":[
        {
            "ccy":"BTC",
            "cashBal":"1",
            "availBal":"0.8",
            "frozenBal":"0.2",
            "liab":"0",
            "accAvgPx":"50000"
        },
        {
            "ccy":"USDT",
            "cashBal":"100",
            "availBal":"75",
            "frozenBal":"25",
            "liab":"5",
            "accAvgPx":""
        }
    ]}]}"#;
    let (base_url, request, server) = spawn_http_server(body).await;
    let client = authenticated_client(base_url);

    let balances = client.all_currency_balances().await.expect("all balances");
    assert_eq!(balances.len(), 2);
    assert_eq!(balances[0].currency, "BTC");
    assert_eq!(balances[0].available_balance.to_string(), "0.8");
    assert_eq!(balances[1].liability.to_string(), "5");

    let request = request.await.expect("captured request");
    assert!(
        request.starts_with("GET /api/v5/account/balance HTTP/1.1\r\n"),
        "unexpected request line: {}",
        request.lines().next().unwrap_or_default()
    );
    server.await.expect("mock server");
}
