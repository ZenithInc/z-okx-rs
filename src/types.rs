use crate::{Error, Result};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::ops::Deref;
use std::str::FromStr;

macro_rules! string_enum {
    (
        $(#[$meta:meta])*
        pub enum $name:ident {
            $($variant:ident => $wire:literal),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum $name {
            $($variant,)+
            Unknown(String),
        }

        impl $name {
            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::Unknown(value) => value,
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = std::convert::Infallible;

            fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
                Ok(match value {
                    $($wire => Self::$variant,)+
                    other => Self::Unknown(other.to_owned()),
                })
            }
        }

        impl Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = String::deserialize(deserializer)?;
                Ok(value.parse().expect("string enums are infallible"))
            }
        }
    };
}

string_enum! {
    /// Order side.
    pub enum Side {
        Buy => "buy",
        Sell => "sell",
    }
}

string_enum! {
    /// Trade direction in public market data.
    pub enum TradeSide {
        Buy => "buy",
        Sell => "sell",
    }
}

string_enum! {
    /// OKX trade mode.
    pub enum TradeMode {
        Cash => "cash",
        Cross => "cross",
        Isolated => "isolated",
    }
}

string_enum! {
    /// Position side.
    pub enum PositionSide {
        Net => "net",
        Long => "long",
        Short => "short",
    }
}

string_enum! {
    /// Order type supported by the extracted API surface.
    pub enum OrderType {
        Market => "market",
        Limit => "limit",
        PostOnly => "post_only",
        Fok => "fok",
        Ioc => "ioc",
    }
}

string_enum! {
    /// Instrument type used by private subscriptions and account endpoints.
    pub enum InstrumentType {
        Spot => "SPOT",
        Margin => "MARGIN",
        Swap => "SWAP",
        Futures => "FUTURES",
        Option => "OPTION",
        Any => "ANY",
    }
}

string_enum! {
    /// Order state returned by OKX.
    pub enum OrderState {
        Live => "live",
        PartiallyFilled => "partially_filled",
        Filled => "filled",
        Canceled => "canceled",
        MmpCanceled => "mmp_canceled",
    }
}

string_enum! {
    /// Order-book message action.
    pub enum BookAction {
        Snapshot => "snapshot",
        Update => "update",
    }
}

macro_rules! string_id {
    ($(#[$meta:meta])* $name:ident, $label:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self> {
                let value = value.into();
                if value.trim().is_empty() {
                    return Err(Error::Config(concat!($label, " must not be empty").to_owned()));
                }
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }

            pub fn into_inner(self) -> String {
                self.0
            }
        }

        impl Deref for $name {
            type Target = str;

            fn deref(&self) -> &Self::Target {
                self.as_str()
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(self.as_str())
            }
        }

        impl Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                serializer.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = String::deserialize(deserializer)?;
                Self::new(value).map_err(serde::de::Error::custom)
            }
        }
    };
}

string_id!(/// OKX instrument identifier.
    InstrumentId, "instrument ID");
string_id!(/// Exchange-assigned order identifier.
    OrderId, "order ID");
string_id!(/// Client-assigned order identifier.
    ClientOrderId, "client order ID");
string_id!(/// Exchange-assigned algo order identifier.
    AlgoOrderId, "algo order ID");
string_id!(/// Client-assigned algo order identifier.
    AlgoClientOrderId, "algo client order ID");
string_id!(/// Exchange-assigned trade identifier.
    TradeId, "trade ID");
string_id!(/// Exchange bill identifier used as a fill-history cursor.
    BillId, "bill ID");

/// Unix timestamp in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub struct Timestamp(pub i64);

impl Timestamp {
    pub fn new(value: i64) -> Result<Self> {
        if value <= 0 {
            return Err(Error::InvalidNumber {
                field: "timestamp",
                value: value.to_string(),
            });
        }
        Ok(Self(value))
    }

    pub const fn as_millis(self) -> i64 {
        self.0
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        let parsed = value.parse::<i64>().map_err(serde::de::Error::custom)?;
        Self::new(parsed).map_err(serde::de::Error::custom)
    }
}

pub(crate) mod decimal {
    use super::{Decimal, Deserialize, Deserializer, FromStr, Serializer};

    pub fn serialize<S>(value: &Decimal, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&value.normalize().to_string())
    }

    pub fn serialize_option<S>(
        value: &Option<Decimal>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(value) => serializer.serialize_some(&value.normalize().to_string()),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> std::result::Result<Decimal, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        parse(&value).map_err(serde::de::Error::custom)
    }

    pub fn deserialize_option<'de, D>(
        deserializer: D,
    ) -> std::result::Result<Option<Decimal>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Option::<String>::deserialize(deserializer)?;
        value
            .filter(|value| !value.trim().is_empty())
            .map(|value| parse(&value).map_err(serde::de::Error::custom))
            .transpose()
    }

    pub fn parse(value: &str) -> std::result::Result<Decimal, String> {
        Decimal::from_scientific(value)
            .or_else(|_| Decimal::from_str(value))
            .map_err(|error| error.to_string())
    }
}

/// Request for one order.
#[derive(Debug, Clone, Serialize)]
pub struct OrderRequest {
    #[serde(rename = "instId")]
    pub instrument: InstrumentId,
    #[serde(rename = "tdMode")]
    pub trade_mode: TradeMode,
    pub side: Side,
    #[serde(rename = "posSide", skip_serializing_if = "Option::is_none")]
    pub position_side: Option<PositionSide>,
    #[serde(rename = "ordType")]
    pub order_type: OrderType,
    #[serde(rename = "sz", with = "decimal")]
    pub size: Decimal,
    #[serde(
        rename = "px",
        skip_serializing_if = "Option::is_none",
        serialize_with = "decimal::serialize_option"
    )]
    pub price: Option<Decimal>,
    #[serde(rename = "clOrdId", skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<ClientOrderId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
}

#[cfg(feature = "rest")]
impl OrderRequest {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.size <= Decimal::ZERO {
            return Err(Error::InvalidNumber {
                field: "order size",
                value: self.size.to_string(),
            });
        }
        if matches!(self.order_type, OrderType::Limit | OrderType::PostOnly)
            && self.price.is_none_or(|price| price <= Decimal::ZERO)
        {
            return Err(Error::InvalidNumber {
                field: "order price",
                value: self
                    .price
                    .map_or_else(|| "<missing>".to_owned(), |price| price.to_string()),
            });
        }
        Ok(())
    }
}

/// Request to amend an order.
#[derive(Debug, Clone, Serialize)]
pub struct AmendOrderRequest {
    #[serde(rename = "instId")]
    pub instrument: InstrumentId,
    #[serde(rename = "ordId", skip_serializing_if = "Option::is_none")]
    pub order_id: Option<OrderId>,
    #[serde(rename = "clOrdId", skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<ClientOrderId>,
    #[serde(
        rename = "newSz",
        skip_serializing_if = "Option::is_none",
        serialize_with = "decimal::serialize_option"
    )]
    pub new_size: Option<Decimal>,
    #[serde(
        rename = "newPx",
        skip_serializing_if = "Option::is_none",
        serialize_with = "decimal::serialize_option"
    )]
    pub new_price: Option<Decimal>,
}

#[cfg(feature = "rest")]
impl AmendOrderRequest {
    pub(crate) fn validate(&self) -> Result<()> {
        validate_order_selector(self.order_id.as_ref(), self.client_order_id.as_ref())?;
        if self.new_size.is_none() && self.new_price.is_none() {
            return Err(Error::Config(
                "amend request must specify new_size or new_price".to_owned(),
            ));
        }
        for (field, value) in [
            ("amend size", self.new_size),
            ("amend price", self.new_price),
        ] {
            if value.is_some_and(|value| value <= Decimal::ZERO) {
                return Err(Error::InvalidNumber {
                    field,
                    value: value.expect("checked as Some").to_string(),
                });
            }
        }
        Ok(())
    }
}

/// Request to cancel an order.
#[derive(Debug, Clone, Serialize)]
pub struct CancelOrderRequest {
    #[serde(rename = "instId")]
    pub instrument: InstrumentId,
    #[serde(rename = "ordId", skip_serializing_if = "Option::is_none")]
    pub order_id: Option<OrderId>,
    #[serde(rename = "clOrdId", skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<ClientOrderId>,
}

#[cfg(feature = "rest")]
impl CancelOrderRequest {
    pub(crate) fn validate(&self) -> Result<()> {
        validate_order_selector(self.order_id.as_ref(), self.client_order_id.as_ref())
    }
}

#[cfg(feature = "rest")]
fn validate_order_selector(
    order_id: Option<&OrderId>,
    client_order_id: Option<&ClientOrderId>,
) -> Result<()> {
    if order_id.is_none() && client_order_id.is_none() {
        return Err(Error::Config(
            "order_id or client_order_id is required".to_owned(),
        ));
    }
    Ok(())
}

/// Per-order result returned by place/amend/cancel endpoints.
#[derive(Debug, Clone, Deserialize)]
pub struct OrderResult {
    #[serde(
        rename = "ordId",
        default,
        deserialize_with = "deserialize_optional_order_id"
    )]
    pub order_id: Option<OrderId>,
    #[serde(
        rename = "clOrdId",
        default,
        deserialize_with = "deserialize_optional_client_order_id"
    )]
    pub client_order_id: Option<ClientOrderId>,
    #[serde(rename = "sCode")]
    pub code: String,
    #[serde(rename = "sMsg")]
    pub message: String,
}

impl OrderResult {
    pub fn is_success(&self) -> bool {
        self.code == "0"
    }
}

fn deserialize_optional_order_id<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<OrderId>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_optional_id(deserializer, OrderId::new)
}

fn deserialize_optional_client_order_id<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<ClientOrderId>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_optional_id(deserializer, ClientOrderId::new)
}

fn deserialize_optional_id<'de, D, T>(
    deserializer: D,
    constructor: impl FnOnce(String) -> Result<T>,
) -> std::result::Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    value
        .filter(|value| !value.trim().is_empty())
        .map(|value| constructor(value).map_err(serde::de::Error::custom))
        .transpose()
}

/// Result of an OKX batch endpoint, including partial failures.
#[derive(Debug, Clone)]
pub struct BatchOutcome<T> {
    pub code: String,
    pub message: String,
    pub items: Vec<T>,
}

impl<T> BatchOutcome<T> {
    pub fn all_succeeded(&self) -> bool
    where
        T: BatchItem,
    {
        !self.items.is_empty() && self.items.iter().all(BatchItem::is_success)
    }
}

pub trait BatchItem {
    fn is_success(&self) -> bool;
}

impl BatchItem for OrderResult {
    fn is_success(&self) -> bool {
        self.is_success()
    }
}

/// Account mode flags returned by `/api/v5/account/config`.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct AccountConfig {
    #[serde(rename = "acctLv", default)]
    pub account_level: String,
    #[serde(rename = "posMode", default)]
    pub position_mode: String,
    #[serde(rename = "enableSpotBorrow", default)]
    pub enable_spot_borrow: bool,
    #[serde(rename = "autoLoan", default)]
    pub auto_loan: bool,
    #[serde(rename = "spotBorrowAutoRepay", default)]
    pub spot_borrow_auto_repay: bool,
}

/// One account position.
#[derive(Debug, Clone, Deserialize)]
pub struct Position {
    #[serde(rename = "instId")]
    pub instrument: InstrumentId,
    #[serde(rename = "posSide")]
    pub position_side: PositionSide,
    #[serde(rename = "pos", deserialize_with = "decimal::deserialize")]
    pub size: Decimal,
    #[serde(
        rename = "avgPx",
        default,
        deserialize_with = "decimal::deserialize_option"
    )]
    pub average_price: Option<Decimal>,
}

/// Maker and taker fee rates.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TradeFeeRates {
    pub maker_fee_rate: Decimal,
    pub taker_fee_rate: Decimal,
}

/// Balance fields for one currency.
#[derive(Debug, Clone, PartialEq)]
pub struct CurrencyBalance {
    pub currency: String,
    pub cash_balance: Decimal,
    pub available_balance: Decimal,
    pub frozen_balance: Decimal,
    pub liability: Decimal,
    pub average_entry_price: Decimal,
}

/// One currently pending order.
#[derive(Debug, Clone, Deserialize)]
pub struct PendingOrder {
    #[serde(rename = "instId")]
    pub instrument: InstrumentId,
    #[serde(rename = "ordId")]
    pub order_id: OrderId,
    #[serde(rename = "clOrdId", default)]
    pub client_order_id: Option<ClientOrderId>,
    pub side: Side,
    #[serde(rename = "px", deserialize_with = "decimal::deserialize")]
    pub price: Decimal,
    #[serde(rename = "sz", deserialize_with = "decimal::deserialize")]
    pub size: Decimal,
    #[serde(default)]
    pub tag: String,
    #[serde(rename = "uTime")]
    pub update_time: Timestamp,
}

/// Last traded price for one instrument.
#[derive(Debug, Clone, PartialEq)]
pub struct Ticker {
    pub instrument: InstrumentId,
    pub last: Decimal,
    pub timestamp: Option<Timestamp>,
}

/// One price level from an order-book channel.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookLevel {
    pub price: Decimal,
    pub size: Decimal,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unknown_enum_values_round_trip() {
        let state: OrderState = serde_json::from_value(json!("future_state")).expect("state");
        assert_eq!(state, OrderState::Unknown("future_state".to_owned()));
        assert_eq!(
            serde_json::to_value(state).expect("serialize"),
            json!("future_state")
        );
    }

    #[test]
    fn serializes_decimal_order_fields_as_strings() {
        let request = OrderRequest {
            instrument: InstrumentId::new("BTC-USDT").expect("instrument"),
            trade_mode: TradeMode::Cash,
            side: Side::Buy,
            position_side: None,
            order_type: OrderType::PostOnly,
            size: Decimal::from_str("0.001").expect("size"),
            price: Some(Decimal::from_str("50000.10").expect("price")),
            client_order_id: Some(ClientOrderId::new("client-1").expect("client ID")),
            tag: Some("example".to_owned()),
        };
        let value = serde_json::to_value(request).expect("serialize");
        assert_eq!(value["sz"], "0.001");
        assert_eq!(value["px"], "50000.1");
        assert_eq!(value["ordType"], "post_only");
    }

    #[test]
    fn parses_scientific_decimal_without_falling_back_to_zero() {
        #[derive(Deserialize)]
        struct Value {
            #[serde(deserialize_with = "decimal::deserialize")]
            number: Decimal,
        }
        let parsed: Value =
            serde_json::from_value(json!({"number": "-2.5906E-4"})).expect("decimal");
        assert_eq!(
            parsed.number,
            Decimal::from_str("-0.00025906").expect("expected")
        );
        assert!(serde_json::from_value::<Value>(json!({"number": "invalid"})).is_err());
    }

    #[test]
    fn order_result_accepts_empty_ids_on_rejection() {
        let result: OrderResult = serde_json::from_value(json!({
            "ordId": "",
            "clOrdId": "",
            "sCode": "51000",
            "sMsg": "Parameter error"
        }))
        .expect("rejected order result");
        assert!(result.order_id.is_none());
        assert!(result.client_order_id.is_none());
        assert!(!result.is_success());
    }
}
