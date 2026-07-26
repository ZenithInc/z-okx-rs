use super::ConnectionStatus;
use super::sequence::{SequenceCheck, SequenceTracker};
use crate::config::ClientConfig;
use crate::types::{BookAction, BookLevel, InstrumentId, Timestamp, TradeSide, decimal};
use crate::{Error, Result};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::Instant;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

/// Supported public-channel subscription.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PublicSubscription {
    BboTbt { instrument: InstrumentId },
    Books { instrument: InstrumentId },
    Books5 { instrument: InstrumentId },
    Trades { instrument: InstrumentId },
}

impl PublicSubscription {
    fn channel(&self) -> &'static str {
        match self {
            Self::BboTbt { .. } => "bbo-tbt",
            Self::Books { .. } => "books",
            Self::Books5 { .. } => "books5",
            Self::Trades { .. } => "trades",
        }
    }

    fn instrument(&self) -> &InstrumentId {
        match self {
            Self::BboTbt { instrument }
            | Self::Books { instrument }
            | Self::Books5 { instrument }
            | Self::Trades { instrument } => instrument,
        }
    }

    fn key(&self) -> String {
        format!("{}:{}", self.channel(), self.instrument())
    }
}

/// Public market-data event.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PublicEvent {
    Bbo {
        instrument: InstrumentId,
        bid: Option<BookLevel>,
        ask: Option<BookLevel>,
        timestamp: Timestamp,
        sequence_id: Option<i64>,
    },
    OrderBook {
        instrument: InstrumentId,
        bids: Vec<BookLevel>,
        asks: Vec<BookLevel>,
        timestamp: Timestamp,
        action: BookAction,
        sequence_id: i64,
        previous_sequence_id: i64,
    },
    Trade {
        instrument: InstrumentId,
        price: Decimal,
        size: Decimal,
        side: TradeSide,
        timestamp: Timestamp,
    },
    Status(ConnectionStatus),
}

/// Auto-reconnecting public WebSocket client.
pub struct PublicWsClient {
    config: ClientConfig,
    subscriptions: Vec<PublicSubscription>,
    sender: broadcast::Sender<PublicEvent>,
}

#[derive(Debug, Serialize)]
struct SubscribeRequest {
    op: &'static str,
    args: Vec<ChannelArg>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChannelArg {
    channel: String,
    #[serde(rename = "instId", default)]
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
    action: Option<String>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    msg: Option<String>,
}

impl PublicWsClient {
    pub fn new(
        config: ClientConfig,
        subscriptions: Vec<PublicSubscription>,
    ) -> Result<(Self, broadcast::Receiver<PublicEvent>)> {
        config.validate()?;
        if subscriptions.is_empty() {
            return Err(Error::Config(
                "at least one public WebSocket subscription is required".to_owned(),
            ));
        }
        let unique = subscriptions
            .iter()
            .map(PublicSubscription::key)
            .collect::<HashSet<_>>();
        if unique.len() != subscriptions.len() {
            return Err(Error::Config(
                "duplicate public WebSocket subscription".to_owned(),
            ));
        }
        let (sender, receiver) = broadcast::channel(config.event_buffer_capacity);
        Ok((
            Self {
                config,
                subscriptions,
                sender,
            },
            receiver,
        ))
    }

    pub fn subscribe(&self) -> broadcast::Receiver<PublicEvent> {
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
                .send(PublicEvent::Status(ConnectionStatus::Connecting));
            match self.connect_and_run(&cancel, &mut connected_once).await {
                Ok(()) => return Ok(()),
                Err(error) if error.reconnectable() => {
                    let _ = self
                        .sender
                        .send(PublicEvent::Status(ConnectionStatus::Disconnected {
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
            tokio_tungstenite::connect_async(&self.config.endpoints.public_ws),
        )
        .await
        .map_err(|_| Error::WebSocket("public WebSocket connection timed out".to_owned()))?
        .map_err(|error| Error::WebSocket(error.to_string()))?;
        let (mut write, mut read) = stream.split();
        let request = SubscribeRequest {
            op: "subscribe",
            args: self
                .subscriptions
                .iter()
                .map(|subscription| ChannelArg {
                    channel: subscription.channel().to_owned(),
                    instrument: subscription.instrument().to_string(),
                })
                .collect(),
        };
        let request = serde_json::to_string(&request).map_err(|error| Error::Decode {
            context: "public WebSocket subscription",
            message: error.to_string(),
        })?;
        write
            .send(Message::Text(request.into()))
            .await
            .map_err(|error| Error::WebSocket(error.to_string()))?;

        let mut waiting = self
            .subscriptions
            .iter()
            .map(PublicSubscription::key)
            .collect::<HashSet<_>>();
        let mut tracker = SequenceTracker::default();
        let deadline = tokio::time::sleep(self.config.subscription_timeout);
        tokio::pin!(deadline);
        while !waiting.is_empty() {
            tokio::select! {
                () = &mut deadline => {
                    return Err(Error::WsSubscription {
                        code: "timeout".to_owned(),
                        message: format!("{} public subscriptions were not acknowledged", waiting.len()),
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
                                handle_control_event(&self.sender, &parsed, event, &mut waiting)?;
                            } else {
                                self.handle_data(&parsed, &mut tracker)?;
                            }
                        }
                        Message::Ping(payload) => {
                            write.send(Message::Pong(payload)).await
                                .map_err(|error| Error::WebSocket(error.to_string()))?;
                        }
                        Message::Close(_) => return Err(Error::WebSocket("server closed during subscription".to_owned())),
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
        let _ = self.sender.send(PublicEvent::Status(status));
        let mut heartbeat = tokio::time::interval(self.config.heartbeat_interval);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_received = Instant::now();
        loop {
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                _ = heartbeat.tick() => {
                    if last_received.elapsed() >= self.config.idle_timeout {
                        return Err(Error::WebSocket("public WebSocket idle timeout".to_owned()));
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
                                handle_control_event(&self.sender, &parsed, event, &mut ignored)?;
                            } else {
                                self.handle_data(&parsed, &mut tracker)?;
                            }
                        }
                        Message::Ping(payload) => {
                            write.send(Message::Pong(payload)).await
                                .map_err(|error| Error::WebSocket(error.to_string()))?;
                        }
                        Message::Close(_) => return Err(Error::WebSocket("server closed public WebSocket".to_owned())),
                        _ => {}
                    }
                }
            }
        }
    }

    fn handle_data(&self, message: &WsMessage, tracker: &mut SequenceTracker) -> Result<()> {
        let arg = message
            .arg
            .as_ref()
            .ok_or_else(|| Error::WsProtocol("data message is missing arg".to_owned()))?;
        let instrument = InstrumentId::new(arg.instrument.clone())?;
        let data = message
            .data
            .as_ref()
            .ok_or_else(|| Error::WsProtocol("data message is missing data".to_owned()))?;
        match arg.channel.as_str() {
            "bbo-tbt" => {
                for value in data {
                    self.send(parse_bbo(instrument.clone(), value)?);
                }
            }
            "books" | "books5" => {
                let action = message
                    .action
                    .as_deref()
                    .unwrap_or("snapshot")
                    .parse::<BookAction>()
                    .expect("book action parsing is infallible");
                if matches!(action, BookAction::Unknown(_)) {
                    return Err(Error::WsProtocol(format!(
                        "unsupported order-book action: {action}"
                    )));
                }
                for value in data {
                    let event = parse_book(instrument.clone(), action.clone(), value)?;
                    let PublicEvent::OrderBook {
                        sequence_id,
                        previous_sequence_id,
                        ..
                    } = &event
                    else {
                        unreachable!("parse_book always returns an order-book event")
                    };
                    match tracker.observe(&instrument, &action, *sequence_id, *previous_sequence_id)
                    {
                        SequenceCheck::Accepted => self.send(event),
                        SequenceCheck::AwaitingSnapshot => {
                            return Err(Error::SequenceGap {
                                instrument: instrument.to_string(),
                                expected: -1,
                                actual: *previous_sequence_id,
                            });
                        }
                        SequenceCheck::Gap { expected, actual } => {
                            self.send(PublicEvent::Status(ConnectionStatus::SequenceGap {
                                instrument: instrument.to_string(),
                                expected,
                                actual,
                            }));
                            return Err(Error::SequenceGap {
                                instrument: instrument.to_string(),
                                expected,
                                actual,
                            });
                        }
                    }
                }
            }
            "trades" => {
                for value in data {
                    self.send(parse_trade(instrument.clone(), value)?);
                }
            }
            channel => {
                return Err(Error::WsProtocol(format!(
                    "unsupported public channel: {channel}"
                )));
            }
        }
        Ok(())
    }

    fn send(&self, event: PublicEvent) {
        let _ = self.sender.send(event);
    }
}

fn parse_envelope(text: &str) -> Result<WsMessage> {
    serde_json::from_str(text).map_err(|error| Error::Decode {
        context: "public WebSocket message",
        message: error.to_string(),
    })
}

fn handle_control_event(
    sender: &broadcast::Sender<PublicEvent>,
    message: &WsMessage,
    event: &str,
    waiting: &mut HashSet<String>,
) -> Result<()> {
    match event {
        "subscribe" => {
            let arg = message.arg.as_ref().ok_or_else(|| {
                Error::WsProtocol("subscribe acknowledgement is missing arg".to_owned())
            })?;
            let key = format!("{}:{}", arg.channel, arg.instrument);
            waiting.remove(&key);
            let _ = sender.send(PublicEvent::Status(ConnectionStatus::Subscribed {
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
            let _ = sender.send(PublicEvent::Status(ConnectionStatus::Notice {
                code: code.clone(),
                message: message.clone(),
            }));
            Err(Error::WebSocket(format!(
                "server notice requires reconnect: code={code}"
            )))
        }
        other => Err(Error::WsProtocol(format!(
            "unexpected public WebSocket event: {other}"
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

fn parse_bbo(instrument: InstrumentId, value: &serde_json::Value) -> Result<PublicEvent> {
    let bids = parse_levels(value, "bids")?;
    let asks = parse_levels(value, "asks")?;
    let bid = bids.first().copied();
    let ask = asks.first().copied();
    if bid.is_some_and(|level| level.size <= Decimal::ZERO)
        || ask.is_some_and(|level| level.size <= Decimal::ZERO)
    {
        return Err(Error::InvalidNumber {
            field: "BBO size",
            value: format!("{bid:?} / {ask:?}"),
        });
    }
    if let (Some(bid), Some(ask)) = (bid, ask)
        && bid.price >= ask.price
    {
        return Err(Error::WsProtocol(format!(
            "crossed BBO: bid={} ask={}",
            bid.price, ask.price
        )));
    }
    Ok(PublicEvent::Bbo {
        instrument,
        bid,
        ask,
        timestamp: parse_timestamp(value, "ts")?,
        sequence_id: parse_optional_i64(value, "seqId")?,
    })
}

fn parse_book(
    instrument: InstrumentId,
    action: BookAction,
    value: &serde_json::Value,
) -> Result<PublicEvent> {
    Ok(PublicEvent::OrderBook {
        instrument,
        bids: parse_levels(value, "bids")?,
        asks: parse_levels(value, "asks")?,
        timestamp: parse_timestamp(value, "ts")?,
        action,
        sequence_id: parse_required_i64(value, "seqId")?,
        previous_sequence_id: parse_required_i64(value, "prevSeqId")?,
    })
}

fn parse_trade(instrument: InstrumentId, value: &serde_json::Value) -> Result<PublicEvent> {
    let price = parse_decimal_field(value, "px")?;
    let size = parse_decimal_field(value, "sz")?;
    if price <= Decimal::ZERO || size <= Decimal::ZERO {
        return Err(Error::InvalidNumber {
            field: "trade price or size",
            value: format!("{price} / {size}"),
        });
    }
    let trade_side = value
        .get("side")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| Error::WsProtocol("trade is missing side".to_owned()))?
        .parse::<TradeSide>()
        .expect("trade side parsing is infallible");
    if matches!(trade_side, TradeSide::Unknown(_)) {
        return Err(Error::WsProtocol(format!(
            "unsupported trade side: {trade_side}"
        )));
    }
    Ok(PublicEvent::Trade {
        instrument,
        price,
        size,
        side: trade_side,
        timestamp: parse_timestamp(value, "ts")?,
    })
}

fn parse_levels(value: &serde_json::Value, key: &'static str) -> Result<Vec<BookLevel>> {
    let values = value
        .get(key)
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| Error::WsProtocol(format!("book message is missing {key}")))?;
    values
        .iter()
        .map(|level| {
            let parts = level
                .as_array()
                .ok_or_else(|| Error::WsProtocol(format!("{key} level must be an array")))?;
            let price = parts
                .first()
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| Error::WsProtocol(format!("{key} level is missing price")))?;
            let size = parts
                .get(1)
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| Error::WsProtocol(format!("{key} level is missing size")))?;
            let price = decimal::parse(price).map_err(|_| Error::InvalidNumber {
                field: "book price",
                value: price.to_owned(),
            })?;
            let size = decimal::parse(size).map_err(|_| Error::InvalidNumber {
                field: "book size",
                value: size.to_owned(),
            })?;
            if price <= Decimal::ZERO || size < Decimal::ZERO {
                return Err(Error::InvalidNumber {
                    field: "book price or size",
                    value: format!("{price} / {size}"),
                });
            }
            Ok(BookLevel { price, size })
        })
        .collect()
}

fn parse_decimal_field(value: &serde_json::Value, key: &'static str) -> Result<Decimal> {
    let raw = value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| Error::WsProtocol(format!("message is missing {key}")))?;
    decimal::parse(raw).map_err(|_| Error::InvalidNumber {
        field: key,
        value: raw.to_owned(),
    })
}

fn parse_timestamp(value: &serde_json::Value, key: &'static str) -> Result<Timestamp> {
    Timestamp::new(parse_required_i64(value, key)?)
}

fn parse_required_i64(value: &serde_json::Value, key: &'static str) -> Result<i64> {
    parse_optional_i64(value, key)?.ok_or_else(|| {
        Error::WsProtocol(format!("message is missing required integer field {key}"))
    })
}

fn parse_optional_i64(value: &serde_json::Value, key: &'static str) -> Result<Option<i64>> {
    let Some(raw) = value.get(key) else {
        return Ok(None);
    };
    if let Some(number) = raw.as_i64() {
        return Ok(Some(number));
    }
    let Some(text) = raw.as_str() else {
        return Err(Error::InvalidNumber {
            field: key,
            value: raw.to_string(),
        });
    };
    text.parse::<i64>()
        .map(Some)
        .map_err(|_| Error::InvalidNumber {
            field: key,
            value: text.to_owned(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn instrument() -> InstrumentId {
        InstrumentId::new("BTC-USDT").expect("instrument")
    }

    #[test]
    fn parses_array_bbo_and_keeps_one_sided_books() {
        let both = parse_bbo(
            instrument(),
            &json!({
                "bids": [["8446", "95", "0", "3"]],
                "asks": [["8506.96", "100", "0", "2"]],
                "ts": "1597026383085",
                "seqId": 123
            }),
        )
        .expect("BBO");
        let PublicEvent::Bbo { bid, ask, .. } = both else {
            panic!("expected BBO")
        };
        assert_eq!(bid.expect("bid").price, Decimal::from(8446));
        assert_eq!(
            ask.expect("ask").price,
            "8506.96".parse::<Decimal>().expect("price")
        );

        let one_sided = parse_bbo(
            instrument(),
            &json!({
                "bids": [["8446", "95", "0", "3"]],
                "asks": [],
                "ts": "1597026383085"
            }),
        )
        .expect("one-sided BBO");
        let PublicEvent::Bbo { bid, ask, .. } = one_sided else {
            panic!("expected BBO")
        };
        assert!(bid.is_some());
        assert!(ask.is_none());
    }

    #[test]
    fn invalid_trade_number_is_an_error() {
        let error = parse_trade(
            instrument(),
            &json!({"px":"invalid","sz":"1","side":"buy","ts":"1"}),
        )
        .expect_err("invalid number");
        assert!(matches!(error, Error::InvalidNumber { field: "px", .. }));
    }

    #[test]
    fn nonpositive_market_values_are_rejected() {
        let trade = parse_trade(
            instrument(),
            &json!({"px":"0","sz":"1","side":"buy","ts":"1"}),
        )
        .expect_err("zero trade price");
        assert!(matches!(
            trade,
            Error::InvalidNumber {
                field: "trade price or size",
                ..
            }
        ));

        let book = parse_bbo(
            instrument(),
            &json!({"bids":[["1","-1"]],"asks":[],"ts":"1"}),
        )
        .expect_err("negative book size");
        assert!(matches!(
            book,
            Error::InvalidNumber {
                field: "book price or size",
                ..
            }
        ));
    }
}
