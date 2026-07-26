#![cfg(feature = "ws")]

use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use z_okx_rs::auth::ws_login_signature;
use z_okx_rs::types::{InstrumentId, InstrumentType};
use z_okx_rs::ws::ConnectionStatus;
use z_okx_rs::ws::private::{PrivateEvent, PrivateSubscription, PrivateWsClient};
use z_okx_rs::ws::public::{PublicEvent, PublicSubscription, PublicWsClient};
use z_okx_rs::{ClientConfig, Credentials, EndpointSet, Environment};

fn config(public_ws: String, private_ws: String) -> ClientConfig {
    let mut config = ClientConfig::new(Environment::Production).with_endpoints(EndpointSet {
        rest: "http://127.0.0.1:1".to_owned(),
        public_ws,
        private_ws,
        business_ws: "ws://127.0.0.1:1/business".to_owned(),
    });
    config.connect_timeout = Duration::from_millis(500);
    config.subscription_timeout = Duration::from_secs(1);
    config.reconnect_backoff = Duration::from_millis(10);
    config.heartbeat_interval = Duration::from_secs(1);
    config.idle_timeout = Duration::from_secs(3);
    config
}

#[tokio::test]
async fn public_client_emits_data_and_reconnected_only_after_a_completed_subscription() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind public WS");
    let address = listener.local_addr().expect("public WS address");
    let server = tokio::spawn(async move {
        for connection_index in 0..2 {
            let (stream, _) = listener.accept().await.expect("accept public WS");
            let mut websocket = accept_async(stream).await.expect("public handshake");
            let subscribe = websocket
                .next()
                .await
                .expect("subscribe message")
                .expect("valid subscribe message");
            let Message::Text(subscribe) = subscribe else {
                panic!("expected text subscription")
            };
            let subscribe: serde_json::Value =
                serde_json::from_str(&subscribe).expect("subscription JSON");
            assert_eq!(subscribe["op"], "subscribe");
            assert_eq!(subscribe["args"][0]["channel"], "bbo-tbt");
            assert_eq!(subscribe["args"][0]["instId"], "BTC-USDT");

            websocket
                .send(Message::Text(
                    r#"{"event":"subscribe","arg":{"channel":"bbo-tbt","instId":"BTC-USDT"}}"#
                        .into(),
                ))
                .await
                .expect("subscription acknowledgement");
            if connection_index == 0 {
                websocket
                    .send(Message::Text(
                        include_str!("fixtures/public_bbo.json").into(),
                    ))
                    .await
                    .expect("BBO fixture");
                tokio::time::sleep(Duration::from_millis(20)).await;
                websocket
                    .send(Message::Close(None))
                    .await
                    .expect("close first connection");
            } else {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    });

    let endpoint = format!("ws://{address}/public");
    let (client, mut events) = PublicWsClient::new(
        config(endpoint.clone(), endpoint),
        vec![PublicSubscription::BboTbt {
            instrument: InstrumentId::new("BTC-USDT").expect("instrument"),
        }],
    )
    .expect("public client");
    let cancel = CancellationToken::new();
    let run_cancel = cancel.clone();
    let task = tokio::spawn(async move { client.run(run_cancel).await });

    let mut connected = false;
    let mut bbo = false;
    let mut disconnected = false;
    let mut reconnected = false;
    while !reconnected {
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("public event timeout")
            .expect("public event");
        match event {
            PublicEvent::Status(ConnectionStatus::Connected) => {
                assert!(!connected);
                connected = true;
            }
            PublicEvent::Status(ConnectionStatus::Disconnected { .. }) => {
                assert!(connected);
                disconnected = true;
            }
            PublicEvent::Status(ConnectionStatus::Reconnected) => {
                assert!(connected);
                assert!(disconnected);
                reconnected = true;
            }
            PublicEvent::Bbo {
                instrument,
                bid,
                ask,
                ..
            } => {
                assert_eq!(instrument.as_str(), "BTC-USDT");
                assert_eq!(bid.expect("bid").price, Decimal::from(8446));
                assert_eq!(
                    ask.expect("ask").price,
                    "8506.96".parse::<Decimal>().expect("ask price")
                );
                bbo = true;
            }
            _ => {}
        }
    }
    assert!(bbo);

    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("public task shutdown")
        .expect("public join")
        .expect("public run");
    server.await.expect("public mock server");
}

#[tokio::test]
async fn private_client_waits_for_login_and_subscription_before_forwarding_orders() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind private WS");
    let address = listener.local_addr().expect("private WS address");
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept private WS");
        let mut websocket = accept_async(stream).await.expect("private handshake");

        let login = websocket
            .next()
            .await
            .expect("login message")
            .expect("valid login");
        let Message::Text(login) = login else {
            panic!("expected text login")
        };
        let login: serde_json::Value = serde_json::from_str(&login).expect("login JSON");
        let timestamp = login["args"][0]["timestamp"]
            .as_str()
            .expect("login timestamp");
        let expected = ws_login_signature(
            &Credentials::new("key", "secret", "pass").expect("credentials"),
            timestamp,
        )
        .expect("login signature");
        assert_eq!(login["args"][0]["sign"], expected);
        websocket
            .send(Message::Text(
                r#"{"event":"login","code":"0","msg":""}"#.into(),
            ))
            .await
            .expect("login acknowledgement");

        let subscribe = websocket
            .next()
            .await
            .expect("private subscription")
            .expect("valid private subscription");
        let Message::Text(subscribe) = subscribe else {
            panic!("expected text subscription")
        };
        let subscribe: serde_json::Value =
            serde_json::from_str(&subscribe).expect("subscription JSON");
        assert_eq!(subscribe["args"][0]["channel"], "orders");
        assert_eq!(subscribe["args"][0]["instType"], "SPOT");
        websocket
            .send(Message::Text(
                r#"{"event":"subscribe","arg":{"channel":"orders","instType":"SPOT"}}"#.into(),
            ))
            .await
            .expect("private subscription acknowledgement");
        websocket
            .send(Message::Text(
                include_str!("fixtures/private_order.json").into(),
            ))
            .await
            .expect("private order fixture");
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let endpoint = format!("ws://{address}/private");
    let credentials = Credentials::new("key", "secret", "pass").expect("credentials");
    let (client, mut events) = PrivateWsClient::new(
        config(endpoint.clone(), endpoint),
        credentials,
        vec![PrivateSubscription::Orders {
            instrument_type: InstrumentType::Spot,
            instrument: None,
        }],
    )
    .expect("private client");
    let cancel = CancellationToken::new();
    let run_cancel = cancel.clone();
    let task = tokio::spawn(async move { client.run(run_cancel).await });

    let mut connected = false;
    loop {
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("private event timeout")
            .expect("private event");
        match event {
            PrivateEvent::Status(ConnectionStatus::Connected) => connected = true,
            PrivateEvent::Order(update) => {
                assert!(
                    connected,
                    "orders must follow the subscription acknowledgement"
                );
                assert_eq!(
                    update.client_order_id.expect("client order ID").as_str(),
                    "another-application-1",
                    "the SDK must not apply a service-specific order prefix"
                );
                assert_eq!(
                    update.fill_fee,
                    Some("-0.000008446".parse().expect("fill fee"))
                );
                assert_eq!(
                    update.cumulative_fee,
                    Some("-0.000016892".parse().expect("cumulative fee"))
                );
                break;
            }
            _ => {}
        }
    }

    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("private task shutdown")
        .expect("private join")
        .expect("private run");
    server.await.expect("private mock server");
}
