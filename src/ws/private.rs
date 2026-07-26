use super::ConnectionStatus;
use crate::auth::ws_login_signature;
use crate::config::{ClientConfig, Credentials};
use crate::types::{
    ClientOrderId, InstrumentId, InstrumentType, OrderId, OrderState, Side, Timestamp, decimal,
};
use crate::{Error, Result};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::Instant;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

/// Supported private-channel subscription.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PrivateSubscription {
    Orders {
        instrument_type: InstrumentType,
        instrument: Option<InstrumentId>,
    },
}

impl PrivateSubscription {
    fn key(&self) -> String {
        match self {
            Self::Orders {
                instrument_type,
                instrument,
            } => format!(
                "orders:{}:{}",
                instrument_type,
                instrument.as_ref().map_or("*", InstrumentId::as_str)
            ),
        }
    }
}

/// One update from the private orders channel.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderUpdate {
    pub instrument: InstrumentId,
    pub client_order_id: Option<ClientOrderId>,
    pub order_id: OrderId,
    pub side: Side,
    pub state: OrderState,
    pub fill_price: Option<Decimal>,
    pub fill_size: Option<Decimal>,
    pub accumulated_fill_size: Option<Decimal>,
    pub average_price: Option<Decimal>,
    pub order_size: Option<Decimal>,
    pub fill_fee: Option<Decimal>,
    pub fill_fee_currency: Option<String>,
    pub cumulative_fee: Option<Decimal>,
    pub cumulative_fee_currency: Option<String>,
    pub timestamp: Timestamp,
    pub cancel_source: Option<String>,
    pub cancel_source_reason: Option<String>,
    pub exchange_message: Option<String>,
}

/// Private WebSocket event.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PrivateEvent {
    Order(OrderUpdate),
    Status(ConnectionStatus),
}

/// Auto-reconnecting authenticated WebSocket client.
pub struct PrivateWsClient {
    config: ClientConfig,
    credentials: Credentials,
    subscriptions: Vec<PrivateSubscription>,
    sender: broadcast::Sender<PrivateEvent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChannelArg {
    channel: String,
    #[serde(rename = "instType", default, skip_serializing_if = "String::is_empty")]
    instrument_type: String,
    #[serde(rename = "instId", default, skip_serializing_if = "String::is_empty")]
    instrument: String,
}

#[derive(Debug, Deserialize)]
struct WsMessage {
    #[serde(default)]
    event: Option<String>,
    #[serde(default)]
    arg: Option<ChannelArg>,
    #[serde(default)]
    data: Option<Vec<serde_json::Value>>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    msg: Option<String>,
}

impl PrivateWsClient {
    pub fn new(
        config: ClientConfig,
        credentials: Credentials,
        subscriptions: Vec<PrivateSubscription>,
    ) -> Result<(Self, broadcast::Receiver<PrivateEvent>)> {
        config.validate()?;
        if subscriptions.is_empty() {
            return Err(Error::Config(
                "at least one private WebSocket subscription is required".to_owned(),
            ));
        }
        let unique = subscriptions
            .iter()
            .map(PrivateSubscription::key)
            .collect::<HashSet<_>>();
        if unique.len() != subscriptions.len() {
            return Err(Error::Config(
                "duplicate private WebSocket subscription".to_owned(),
            ));
        }
        let (sender, receiver) = broadcast::channel(config.event_buffer_capacity);
        Ok((
            Self {
                config,
                credentials,
                subscriptions,
                sender,
            },
            receiver,
        ))
    }

    pub fn subscribe(&self) -> broadcast::Receiver<PrivateEvent> {
        self.sender.subscribe()
    }

    pub async fn run(&self, cancel: CancellationToken) -> Result<()> {
        let mut connected_once = false;
        loop {
            if cancel.is_cancelled() {
                return Ok(());
            }
            let _ = self
                .sender
                .send(PrivateEvent::Status(ConnectionStatus::Connecting));
            match self.connect_and_run(&cancel, &mut connected_once).await {
                Ok(()) => return Ok(()),
                Err(error) if error.reconnectable() => {
                    let _ =
                        self.sender
                            .send(PrivateEvent::Status(ConnectionStatus::Disconnected {
                                reason: error.to_string(),
                            }));
                    tokio::select! {
                        () = tokio::time::sleep(self.config.reconnect_backoff) => {}
                        () = cancel.cancelled() => return Ok(()),
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn connect_and_run(
        &self,
        cancel: &CancellationToken,
        connected_once: &mut bool,
    ) -> Result<()> {
        let (stream, _) = tokio::time::timeout(
            self.config.connect_timeout,
            tokio_tungstenite::connect_async(&self.config.endpoints.private_ws),
        )
        .await
        .map_err(|_| Error::WebSocket("private WebSocket connection timed out".to_owned()))?
        .map_err(|error| Error::WebSocket(error.to_string()))?;
        let (mut write, mut read) = stream.split();

        let timestamp = Utc::now().timestamp().to_string();
        let signature = ws_login_signature(&self.credentials, &timestamp)?;
        let login = serde_json::json!({
            "op": "login",
            "args": [{
                "apiKey": self.credentials.api_key(),
                "passphrase": self.credentials.passphrase(),
                "timestamp": timestamp,
                "sign": signature
            }]
        });
        write
            .send(Message::Text(login.to_string().into()))
            .await
            .map_err(|error| Error::WebSocket(error.to_string()))?;
        wait_for_login(
            &mut write,
            &mut read,
            cancel,
            self.config.subscription_timeout,
        )
        .await?;
        if cancel.is_cancelled() {
            return Ok(());
        }

        let args = self
            .subscriptions
            .iter()
            .map(|subscription| match subscription {
                PrivateSubscription::Orders {
                    instrument_type,
                    instrument,
                } => ChannelArg {
                    channel: "orders".to_owned(),
                    instrument_type: instrument_type.to_string(),
                    instrument: instrument
                        .as_ref()
                        .map_or_else(String::new, ToString::to_string),
                },
            })
            .collect::<Vec<_>>();
        let subscribe = serde_json::json!({"op": "subscribe", "args": args});
        write
            .send(Message::Text(subscribe.to_string().into()))
            .await
            .map_err(|error| Error::WebSocket(error.to_string()))?;

        let mut waiting = self
            .subscriptions
            .iter()
            .map(PrivateSubscription::key)
            .collect::<HashSet<_>>();
        let deadline = tokio::time::sleep(self.config.subscription_timeout);
        tokio::pin!(deadline);
        while !waiting.is_empty() {
            tokio::select! {
                () = &mut deadline => {
                    return Err(Error::WsSubscription {
                        code: "timeout".to_owned(),
                        message: format!("{} private subscriptions were not acknowledged", waiting.len()),
                    });
                }
                () = cancel.cancelled() => return Ok(()),
                message = read.next() => {
                    let message = websocket_message(message)?;
                    match message {
                        Message::Text(text) if text == "pong" => {}
                        Message::Text(text) => {
                            let parsed = parse_envelope(&text)?;
                            if let Some(event) = parsed.event.as_deref() {
                                handle_subscription_control(&self.sender, &parsed, event, &mut waiting)?;
                            } else {
                                self.handle_data(&parsed)?;
                            }
                        }
                        Message::Ping(payload) => {
                            write.send(Message::Pong(payload)).await
                                .map_err(|error| Error::WebSocket(error.to_string()))?;
                        }
                        Message::Close(_) => return Err(Error::WebSocket("server closed during private subscription".to_owned())),
                        _ => {}
                    }
                }
            }
        }

        let status = if *connected_once {
            ConnectionStatus::Reconnected
        } else {
            ConnectionStatus::Connected
        };
        *connected_once = true;
        let _ = self.sender.send(PrivateEvent::Status(status));
        let mut heartbeat = tokio::time::interval(self.config.heartbeat_interval);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_received = Instant::now();
        loop {
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                _ = heartbeat.tick() => {
                    if last_received.elapsed() >= self.config.idle_timeout {
                        return Err(Error::WebSocket("private WebSocket idle timeout".to_owned()));
                    }
                    write.send(Message::Text("ping".into())).await
                        .map_err(|error| Error::WebSocket(error.to_string()))?;
                }
                message = read.next() => {
                    let message = websocket_message(message)?;
                    last_received = Instant::now();
                    match message {
                        Message::Text(text) if text == "pong" => {}
                        Message::Text(text) => {
                            let parsed = parse_envelope(&text)?;
                            if let Some(event) = parsed.event.as_deref() {
                                let mut ignored = HashSet::new();
                                handle_subscription_control(&self.sender, &parsed, event, &mut ignored)?;
                            } else {
                                self.handle_data(&parsed)?;
                            }
                        }
                        Message::Ping(payload) => {
                            write.send(Message::Pong(payload)).await
                                .map_err(|error| Error::WebSocket(error.to_string()))?;
                        }
                        Message::Close(_) => return Err(Error::WebSocket("server closed private WebSocket".to_owned())),
                        _ => {}
                    }
                }
            }
        }
    }

    fn handle_data(&self, message: &WsMessage) -> Result<()> {
        let arg = message
            .arg
            .as_ref()
            .ok_or_else(|| Error::WsProtocol("private data is missing arg".to_owned()))?;
        if arg.channel != "orders" {
            return Err(Error::WsProtocol(format!(
                "unsupported private channel: {}",
                arg.channel
            )));
        }
        let data = message
            .data
            .as_deref()
            .ok_or_else(|| Error::WsProtocol("private data is missing data".to_owned()))?;
        for value in data {
            let update = parse_order_update(value)?;
            let _ = self.sender.send(PrivateEvent::Order(update));
        }
        Ok(())
    }
}

async fn wait_for_login<S, R>(
    write: &mut S,
    read: &mut R,
    cancel: &CancellationToken,
    timeout: std::time::Duration,
) -> Result<()>
where
    S: futures_util::Sink<Message> + Unpin,
    S::Error: fmt::Display,
    R: futures_util::Stream<
            Item = std::result::Result<Message, tokio_tungstenite::tungstenite::Error>,
        > + Unpin,
{
    let deadline = tokio::time::sleep(timeout);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            () = &mut deadline => {
                return Err(Error::WsAuthentication {
                    code: "timeout".to_owned(),
                    message: "login was not acknowledged".to_owned(),
                });
            }
            () = cancel.cancelled() => return Ok(()),
            message = read.next() => {
                match websocket_message(message)? {
                    Message::Text(text) if text == "pong" => {}
                    Message::Text(text) => {
                        let parsed = parse_envelope(&text)?;
                        match parsed.event.as_deref() {
                            Some("login") => {
                                let code = parsed.code.unwrap_or_default();
                                if code == "0" {
                                    return Ok(());
                                }
                                return Err(Error::WsAuthentication {
                                    code,
                                    message: parsed.msg.unwrap_or_default(),
                                });
                            }
                            Some("error") => {
                                return Err(Error::WsAuthentication {
                                    code: parsed.code.unwrap_or_default(),
                                    message: parsed.msg.unwrap_or_default(),
                                });
                            }
                            Some("notice") => {
                                return Err(Error::WebSocket(format!(
                                    "server notice during login: code={} message={}",
                                    parsed.code.unwrap_or_default(),
                                    parsed.msg.unwrap_or_default()
                                )));
                            }
                            Some(event) => {
                                return Err(Error::WsProtocol(format!(
                                    "unexpected private WebSocket event during login: {event}"
                                )));
                            }
                            None => {
                                return Err(Error::WsProtocol(
                                    "private data arrived before login acknowledgement".to_owned(),
                                ));
                            }
                        }
                    }
                    Message::Ping(payload) => {
                        write.send(Message::Pong(payload)).await
                            .map_err(|error| Error::WebSocket(error.to_string()))?;
                    }
                    Message::Close(_) => return Err(Error::WebSocket("server closed during login".to_owned())),
                    _ => {}
                }
            }
        }
    }
}

use std::fmt;

fn parse_envelope(text: &str) -> Result<WsMessage> {
    serde_json::from_str(text).map_err(|error| Error::Decode {
        context: "private WebSocket message",
        message: error.to_string(),
    })
}

fn handle_subscription_control(
    sender: &broadcast::Sender<PrivateEvent>,
    message: &WsMessage,
    event: &str,
    waiting: &mut HashSet<String>,
) -> Result<()> {
    match event {
        "subscribe" => {
            let arg = message.arg.as_ref().ok_or_else(|| {
                Error::WsProtocol("private subscribe acknowledgement is missing arg".to_owned())
            })?;
            let key = format!(
                "{}:{}:{}",
                arg.channel,
                arg.instrument_type,
                if arg.instrument.is_empty() {
                    "*"
                } else {
                    &arg.instrument
                }
            );
            waiting.remove(&key);
            let _ = sender.send(PrivateEvent::Status(ConnectionStatus::Subscribed {
                channel: key,
            }));
            Ok(())
        }
        "error" => Err(Error::WsSubscription {
            code: message.code.clone().unwrap_or_default(),
            message: message.msg.clone().unwrap_or_default(),
        }),
        "notice" => {
            let code = message.code.clone().unwrap_or_default();
            let message = message.msg.clone().unwrap_or_default();
            let _ = sender.send(PrivateEvent::Status(ConnectionStatus::Notice {
                code: code.clone(),
                message: message.clone(),
            }));
            Err(Error::WebSocket(format!(
                "server notice requires reconnect: code={code}"
            )))
        }
        "login" => Ok(()),
        other => Err(Error::WsProtocol(format!(
            "unexpected private WebSocket event: {other}"
        ))),
    }
}

fn websocket_message(
    value: Option<std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>,
) -> Result<Message> {
    match value {
        Some(Ok(message)) => Ok(message),
        Some(Err(error)) => Err(Error::WebSocket(error.to_string())),
        None => Err(Error::WebSocket("WebSocket stream ended".to_owned())),
    }
}

fn parse_order_update(value: &serde_json::Value) -> Result<OrderUpdate> {
    let side = required_string(value, "side")?
        .parse::<Side>()
        .expect("side parsing is infallible");
    if matches!(side, Side::Unknown(_)) {
        return Err(Error::WsProtocol(format!("unsupported order side: {side}")));
    }
    let update = OrderUpdate {
        instrument: InstrumentId::new(required_string(value, "instId")?)?,
        client_order_id: optional_string(value, "clOrdId")
            .map(ClientOrderId::new)
            .transpose()?,
        order_id: OrderId::new(required_string(value, "ordId")?)?,
        side,
        state: required_string(value, "state")?
            .parse::<OrderState>()
            .expect("state parsing is infallible"),
        fill_price: optional_decimal(value, "fillPx")?,
        fill_size: optional_decimal(value, "fillSz")?,
        accumulated_fill_size: optional_decimal(value, "accFillSz")?,
        average_price: optional_decimal(value, "avgPx")?,
        order_size: optional_decimal(value, "sz")?,
        fill_fee: optional_decimal(value, "fillFee")?,
        fill_fee_currency: optional_string(value, "fillFeeCcy"),
        cumulative_fee: optional_decimal(value, "fee")?,
        cumulative_fee_currency: optional_string(value, "feeCcy"),
        timestamp: Timestamp::new(required_i64(value, "uTime")?)?,
        cancel_source: optional_string(value, "cancelSource"),
        cancel_source_reason: optional_string(value, "cancelSourceReason"),
        exchange_message: optional_string(value, "msg"),
    };
    for (field, number) in [
        ("fillPx", update.fill_price),
        ("fillSz", update.fill_size),
        ("accFillSz", update.accumulated_fill_size),
        ("avgPx", update.average_price),
        ("sz", update.order_size),
    ] {
        if number.is_some_and(|number| number < Decimal::ZERO) {
            return Err(Error::InvalidNumber {
                field,
                value: number.expect("checked as Some").to_string(),
            });
        }
    }
    Ok(update)
}

fn required_string(value: &serde_json::Value, key: &'static str) -> Result<String> {
    optional_string(value, key)
        .ok_or_else(|| Error::WsProtocol(format!("order update is missing {key}")))
}

fn optional_string(value: &serde_json::Value, key: &'static str) -> Option<String> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn optional_decimal(value: &serde_json::Value, key: &'static str) -> Result<Option<Decimal>> {
    let Some(raw) = optional_string(value, key) else {
        return Ok(None);
    };
    decimal::parse(&raw)
        .map(Some)
        .map_err(|_| Error::InvalidNumber {
            field: key,
            value: raw,
        })
}

fn required_i64(value: &serde_json::Value, key: &'static str) -> Result<i64> {
    let raw = value
        .get(key)
        .ok_or_else(|| Error::WsProtocol(format!("order update is missing {key}")))?;
    if let Some(number) = raw.as_i64() {
        return Ok(number);
    }
    let text = raw.as_str().ok_or_else(|| Error::InvalidNumber {
        field: key,
        value: raw.to_string(),
    })?;
    text.parse::<i64>().map_err(|_| Error::InvalidNumber {
        field: key,
        value: text.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_all_states_without_client_prefix_filtering() {
        for state in ["live", "partially_filled", "filled", "canceled"] {
            let update = parse_order_update(&json!({
                "instId": "BTC-USDT",
                "clOrdId": "some-other-client",
                "ordId": "42",
                "side": "buy",
                "state": state,
                "sz": "0.01",
                "uTime": "1700000000000"
            }))
            .expect("order update");
            assert_eq!(update.state.as_str(), state);
            assert_eq!(
                update.client_order_id.expect("client ID").as_str(),
                "some-other-client"
            );
        }
    }

    #[test]
    fn keeps_per_fill_and_cumulative_fee_separate() {
        let update = parse_order_update(&json!({
            "instId": "BTC-USDT",
            "clOrdId": "client-1",
            "ordId": "42",
            "side": "buy",
            "state": "partially_filled",
            "fillFee": "-0.00025906",
            "fillFeeCcy": "USDT",
            "fee": "-0.16223742",
            "feeCcy": "USDT",
            "uTime": "1700000000000"
        }))
        .expect("order update");
        assert_eq!(
            update.fill_fee,
            Some("-0.00025906".parse::<Decimal>().expect("fill fee"))
        );
        assert_eq!(
            update.cumulative_fee,
            Some("-0.16223742".parse::<Decimal>().expect("total fee"))
        );
    }

    #[test]
    fn invalid_numeric_value_is_not_silently_zeroed() {
        let error = parse_order_update(&json!({
            "instId": "BTC-USDT",
            "ordId": "42",
            "side": "buy",
            "state": "filled",
            "fillPx": "invalid",
            "uTime": "1700000000000"
        }))
        .expect_err("invalid price");
        assert!(matches!(
            error,
            Error::InvalidNumber {
                field: "fillPx",
                ..
            }
        ));
    }

    #[test]
    fn negative_fill_sizes_are_rejected() {
        let error = parse_order_update(&json!({
            "instId": "BTC-USDT",
            "ordId": "42",
            "side": "buy",
            "state": "filled",
            "fillSz": "-0.1",
            "uTime": "1700000000000"
        }))
        .expect_err("negative fill size");
        assert!(matches!(
            error,
            Error::InvalidNumber {
                field: "fillSz",
                ..
            }
        ));
    }
}
