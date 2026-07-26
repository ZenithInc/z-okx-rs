use super::{ApiEnvelope, RestClient, encode_query, first};
use crate::types::{
    AlgoClientOrderId, AlgoOrderId, BatchItem, BatchOutcome, BillId, ClientOrderId, InstrumentId,
    OrderId, OrderState, Side, Timestamp, TradeId, decimal,
};
use crate::{Error, Result};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::Duration;

/// Trading rules and lifecycle state for one spot instrument.
#[derive(Debug, Clone, PartialEq)]
pub struct SpotInstrument {
    pub instrument: InstrumentId,
    pub tick_size: Decimal,
    pub lot_size: Decimal,
    pub minimum_order_size: Decimal,
    pub state: String,
}

/// Authoritative state for one regular order.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderDetails {
    pub order_id: OrderId,
    pub client_order_id: Option<ClientOrderId>,
    pub state: OrderState,
    pub average_price: Option<Decimal>,
    pub accumulated_fill_size: Decimal,
    pub fee: Option<Decimal>,
    pub fee_currency: Option<String>,
    pub update_time: Timestamp,
}

/// One currently pending exchange-native algo order.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingAlgoOrder {
    pub instrument: InstrumentId,
    pub algo_order_id: AlgoOrderId,
    pub algo_client_order_id: Option<AlgoClientOrderId>,
    pub order_type: String,
    pub side: Side,
    pub size: Decimal,
    pub stop_trigger_price: Option<Decimal>,
    pub tag: String,
    pub update_time: Timestamp,
}

/// Per-item result from an algo-order endpoint.
#[derive(Debug, Clone, Deserialize)]
pub struct AlgoOrderResult {
    #[serde(
        rename = "algoId",
        default,
        deserialize_with = "deserialize_optional_algo_order_id"
    )]
    pub algo_order_id: Option<AlgoOrderId>,
    #[serde(
        rename = "algoClOrdId",
        default,
        deserialize_with = "deserialize_optional_algo_client_order_id"
    )]
    pub algo_client_order_id: Option<AlgoClientOrderId>,
    #[serde(rename = "sCode", default)]
    pub code: String,
    #[serde(rename = "sMsg", default)]
    pub message: String,
}

impl AlgoOrderResult {
    pub fn is_success(&self) -> bool {
        self.code == "0"
    }
}

impl BatchItem for AlgoOrderResult {
    fn is_success(&self) -> bool {
        self.is_success()
    }
}

/// One trade-level fill from the authenticated fill history.
#[derive(Debug, Clone, PartialEq)]
pub struct FillHistory {
    pub trade_id: TradeId,
    pub bill_id: BillId,
    pub order_id: OrderId,
    pub client_order_id: Option<ClientOrderId>,
    pub instrument: InstrumentId,
    pub side: Side,
    pub fill_price: Decimal,
    pub fill_size: Decimal,
    pub timestamp: Timestamp,
    pub tag: String,
    pub fee: Option<Decimal>,
    pub fee_currency: Option<String>,
}

/// One completed regular order from the three-month archive.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderHistory {
    pub order_id: OrderId,
    pub client_order_id: Option<ClientOrderId>,
    pub algo_order_id: Option<AlgoOrderId>,
    pub algo_client_order_id: Option<AlgoClientOrderId>,
    pub tag: String,
    pub side: Side,
    pub average_price: Option<Decimal>,
    pub accumulated_fill_size: Decimal,
    pub fill_time: Option<Timestamp>,
}

/// One effective exchange-native algo order from history.
#[derive(Debug, Clone, PartialEq)]
pub struct AlgoOrderHistory {
    pub algo_order_id: AlgoOrderId,
    pub algo_client_order_id: Option<AlgoClientOrderId>,
    pub order_ids: Vec<OrderId>,
    pub tag: String,
    pub state: String,
    pub side: Option<Side>,
    pub actual_price: Option<Decimal>,
    pub actual_size: Option<Decimal>,
    pub trigger_time: Option<Timestamp>,
    pub update_time: Option<Timestamp>,
}

#[derive(Debug, Deserialize)]
struct SpotInstrumentWire {
    #[serde(rename = "instId")]
    instrument: InstrumentId,
    #[serde(rename = "tickSz", deserialize_with = "decimal::deserialize")]
    tick_size: Decimal,
    #[serde(rename = "lotSz", deserialize_with = "decimal::deserialize")]
    lot_size: Decimal,
    #[serde(rename = "minSz", deserialize_with = "decimal::deserialize")]
    minimum_order_size: Decimal,
    #[serde(default)]
    state: String,
}

impl TryFrom<SpotInstrumentWire> for SpotInstrument {
    type Error = Error;

    fn try_from(value: SpotInstrumentWire) -> Result<Self> {
        if value.tick_size <= Decimal::ZERO
            || value.lot_size <= Decimal::ZERO
            || value.minimum_order_size <= Decimal::ZERO
        {
            return Err(Error::InvalidNumber {
                field: "instrument tickSz, lotSz or minSz",
                value: format!(
                    "{} / {} / {}",
                    value.tick_size, value.lot_size, value.minimum_order_size
                ),
            });
        }
        Ok(Self {
            instrument: value.instrument,
            tick_size: value.tick_size,
            lot_size: value.lot_size,
            minimum_order_size: value.minimum_order_size,
            state: value.state,
        })
    }
}

#[derive(Debug, Deserialize)]
struct OrderDetailsWire {
    #[serde(rename = "ordId")]
    order_id: OrderId,
    #[serde(rename = "clOrdId", default)]
    client_order_id: String,
    state: OrderState,
    #[serde(
        rename = "avgPx",
        default,
        deserialize_with = "decimal::deserialize_option"
    )]
    average_price: Option<Decimal>,
    #[serde(
        rename = "accFillSz",
        default,
        deserialize_with = "decimal::deserialize_option"
    )]
    accumulated_fill_size: Option<Decimal>,
    #[serde(default, deserialize_with = "decimal::deserialize_option")]
    fee: Option<Decimal>,
    #[serde(rename = "feeCcy", default)]
    fee_currency: String,
    #[serde(rename = "uTime")]
    update_time: Timestamp,
}

impl TryFrom<OrderDetailsWire> for OrderDetails {
    type Error = Error;

    fn try_from(value: OrderDetailsWire) -> Result<Self> {
        let accumulated_fill_size = value.accumulated_fill_size.unwrap_or_default();
        if value
            .average_price
            .is_some_and(|number| number < Decimal::ZERO)
            || accumulated_fill_size < Decimal::ZERO
        {
            return Err(Error::InvalidNumber {
                field: "order avgPx or accFillSz",
                value: format!("{:?} / {accumulated_fill_size}", value.average_price),
            });
        }
        Ok(Self {
            order_id: value.order_id,
            client_order_id: optional_id(value.client_order_id, ClientOrderId::new)?,
            state: value.state,
            average_price: value.average_price,
            accumulated_fill_size,
            fee: value.fee,
            fee_currency: nonempty(value.fee_currency),
            update_time: value.update_time,
        })
    }
}

#[derive(Debug, Deserialize)]
struct PendingAlgoWire {
    #[serde(rename = "instId")]
    instrument: InstrumentId,
    #[serde(rename = "algoId")]
    algo_order_id: AlgoOrderId,
    #[serde(rename = "algoClOrdId", default)]
    algo_client_order_id: String,
    #[serde(rename = "ordType", default)]
    order_type: String,
    side: Side,
    #[serde(rename = "sz", deserialize_with = "decimal::deserialize")]
    size: Decimal,
    #[serde(
        rename = "slTriggerPx",
        default,
        deserialize_with = "decimal::deserialize_option"
    )]
    stop_trigger_price: Option<Decimal>,
    #[serde(default)]
    tag: String,
    #[serde(rename = "uTime")]
    update_time: Timestamp,
}

impl TryFrom<PendingAlgoWire> for PendingAlgoOrder {
    type Error = Error;

    fn try_from(value: PendingAlgoWire) -> Result<Self> {
        if value.size <= Decimal::ZERO
            || value
                .stop_trigger_price
                .is_some_and(|number| number <= Decimal::ZERO)
        {
            return Err(Error::InvalidNumber {
                field: "pending algo size or stop trigger price",
                value: format!("{} / {:?}", value.size, value.stop_trigger_price),
            });
        }
        if matches!(value.side, Side::Unknown(_)) {
            return Err(Error::Protocol(format!(
                "unsupported pending algo side: {}",
                value.side
            )));
        }
        Ok(Self {
            instrument: value.instrument,
            algo_order_id: value.algo_order_id,
            algo_client_order_id: optional_id(value.algo_client_order_id, AlgoClientOrderId::new)?,
            order_type: value.order_type,
            side: value.side,
            size: value.size,
            stop_trigger_price: value.stop_trigger_price,
            tag: value.tag,
            update_time: value.update_time,
        })
    }
}

#[derive(Debug, Serialize)]
struct AlgoCancelRequest<'a> {
    #[serde(rename = "instId")]
    instrument: &'a InstrumentId,
    #[serde(rename = "algoId")]
    algo_order_id: &'a AlgoOrderId,
}

#[derive(Debug, Deserialize)]
struct FillHistoryWire {
    #[serde(rename = "tradeId")]
    trade_id: TradeId,
    #[serde(rename = "billId")]
    bill_id: BillId,
    #[serde(rename = "ordId")]
    order_id: OrderId,
    #[serde(rename = "clOrdId", default)]
    client_order_id: String,
    #[serde(rename = "instId")]
    instrument: InstrumentId,
    side: Side,
    #[serde(rename = "fillPx", deserialize_with = "decimal::deserialize")]
    fill_price: Decimal,
    #[serde(rename = "fillSz", deserialize_with = "decimal::deserialize")]
    fill_size: Decimal,
    #[serde(
        rename = "fillTime",
        default,
        deserialize_with = "deserialize_optional_timestamp"
    )]
    fill_time: Option<Timestamp>,
    #[serde(
        rename = "ts",
        default,
        deserialize_with = "deserialize_optional_timestamp"
    )]
    timestamp: Option<Timestamp>,
    #[serde(default)]
    tag: String,
    #[serde(default, deserialize_with = "decimal::deserialize_option")]
    fee: Option<Decimal>,
    #[serde(rename = "feeCcy", default)]
    fee_currency: String,
}

impl TryFrom<FillHistoryWire> for FillHistory {
    type Error = Error;

    fn try_from(value: FillHistoryWire) -> Result<Self> {
        if value.fill_price <= Decimal::ZERO || value.fill_size <= Decimal::ZERO {
            return Err(Error::InvalidNumber {
                field: "fill history price or size",
                value: format!("{} / {}", value.fill_price, value.fill_size),
            });
        }
        if matches!(value.side, Side::Unknown(_)) {
            return Err(Error::Protocol(format!(
                "unsupported fill history side: {}",
                value.side
            )));
        }
        let timestamp = value
            .fill_time
            .or(value.timestamp)
            .ok_or_else(|| Error::Protocol("fill history is missing a timestamp".to_owned()))?;
        Ok(Self {
            trade_id: value.trade_id,
            bill_id: value.bill_id,
            order_id: value.order_id,
            client_order_id: optional_id(value.client_order_id, ClientOrderId::new)?,
            instrument: value.instrument,
            side: value.side,
            fill_price: value.fill_price,
            fill_size: value.fill_size,
            timestamp,
            tag: value.tag,
            fee: value.fee,
            fee_currency: nonempty(value.fee_currency),
        })
    }
}

#[derive(Debug, Deserialize)]
struct OrderHistoryWire {
    #[serde(rename = "ordId")]
    order_id: OrderId,
    #[serde(rename = "clOrdId", default)]
    client_order_id: String,
    #[serde(rename = "algoId", default)]
    algo_order_id: String,
    #[serde(rename = "algoClOrdId", default)]
    algo_client_order_id: String,
    #[serde(default)]
    tag: String,
    side: Side,
    #[serde(
        rename = "avgPx",
        default,
        deserialize_with = "decimal::deserialize_option"
    )]
    average_price: Option<Decimal>,
    #[serde(
        rename = "accFillSz",
        default,
        deserialize_with = "decimal::deserialize_option"
    )]
    accumulated_fill_size: Option<Decimal>,
    #[serde(
        rename = "fillTime",
        default,
        deserialize_with = "deserialize_optional_timestamp"
    )]
    fill_time: Option<Timestamp>,
}

impl TryFrom<OrderHistoryWire> for OrderHistory {
    type Error = Error;

    fn try_from(value: OrderHistoryWire) -> Result<Self> {
        let accumulated_fill_size = value.accumulated_fill_size.unwrap_or_default();
        if value
            .average_price
            .is_some_and(|number| number < Decimal::ZERO)
            || accumulated_fill_size < Decimal::ZERO
        {
            return Err(Error::InvalidNumber {
                field: "order history avgPx or accFillSz",
                value: format!("{:?} / {accumulated_fill_size}", value.average_price),
            });
        }
        if matches!(value.side, Side::Unknown(_)) {
            return Err(Error::Protocol(format!(
                "unsupported order history side: {}",
                value.side
            )));
        }
        Ok(Self {
            order_id: value.order_id,
            client_order_id: optional_id(value.client_order_id, ClientOrderId::new)?,
            algo_order_id: optional_id(value.algo_order_id, AlgoOrderId::new)?,
            algo_client_order_id: optional_id(value.algo_client_order_id, AlgoClientOrderId::new)?,
            tag: value.tag,
            side: value.side,
            average_price: value.average_price,
            accumulated_fill_size,
            fill_time: value.fill_time,
        })
    }
}

#[derive(Debug, Deserialize)]
struct AlgoOrderHistoryWire {
    #[serde(rename = "algoId")]
    algo_order_id: AlgoOrderId,
    #[serde(rename = "algoClOrdId", default)]
    algo_client_order_id: String,
    #[serde(rename = "ordId", default)]
    order_ids: String,
    #[serde(rename = "ordIdList", default)]
    order_id_list: Vec<String>,
    #[serde(default)]
    tag: String,
    #[serde(default)]
    state: String,
    #[serde(default)]
    side: String,
    #[serde(
        rename = "actualPx",
        default,
        deserialize_with = "decimal::deserialize_option"
    )]
    actual_price: Option<Decimal>,
    #[serde(
        rename = "actualSz",
        default,
        deserialize_with = "decimal::deserialize_option"
    )]
    actual_size: Option<Decimal>,
    #[serde(
        rename = "triggerTime",
        default,
        deserialize_with = "deserialize_optional_timestamp"
    )]
    trigger_time: Option<Timestamp>,
    #[serde(
        rename = "uTime",
        default,
        deserialize_with = "deserialize_optional_timestamp"
    )]
    update_time: Option<Timestamp>,
}

impl TryFrom<AlgoOrderHistoryWire> for AlgoOrderHistory {
    type Error = Error;

    fn try_from(value: AlgoOrderHistoryWire) -> Result<Self> {
        if value
            .actual_price
            .is_some_and(|number| number < Decimal::ZERO)
            || value
                .actual_size
                .is_some_and(|number| number < Decimal::ZERO)
        {
            return Err(Error::InvalidNumber {
                field: "algo history actualPx or actualSz",
                value: format!("{:?} / {:?}", value.actual_price, value.actual_size),
            });
        }
        let mut seen = HashSet::new();
        let mut order_ids = Vec::new();
        for raw in value
            .order_ids
            .split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
            .chain(
                value
                    .order_id_list
                    .iter()
                    .map(String::as_str)
                    .map(str::trim)
                    .filter(|item| !item.is_empty()),
            )
        {
            let order_id = OrderId::new(raw.to_owned())?;
            if seen.insert(order_id.clone()) {
                order_ids.push(order_id);
            }
        }
        let side = nonempty(value.side)
            .map(|side| side.parse::<Side>().expect("side parsing is infallible"));
        if side
            .as_ref()
            .is_some_and(|side| matches!(side, Side::Unknown(_)))
        {
            return Err(Error::Protocol("unsupported algo history side".to_owned()));
        }
        Ok(Self {
            algo_order_id: value.algo_order_id,
            algo_client_order_id: optional_id(value.algo_client_order_id, AlgoClientOrderId::new)?,
            order_ids,
            tag: value.tag,
            state: value.state,
            side,
            actual_price: value.actual_price,
            actual_size: value.actual_size,
            trigger_time: value.trigger_time,
            update_time: value.update_time,
        })
    }
}

impl RestClient {
    pub async fn spot_instrument(&self, instrument: &InstrumentId) -> Result<SpotInstrument> {
        let path = encode_query(
            "/api/v5/public/instruments",
            &[("instType", "SPOT"), ("instId", instrument.as_str())],
        );
        first(
            self.get_public::<SpotInstrumentWire>(&path)
                .await?
                .into_iter()
                .map(SpotInstrument::try_from)
                .collect::<Result<Vec<_>>>()?,
            "spot instrument response",
        )
    }

    pub async fn order_details(
        &self,
        instrument: &InstrumentId,
        order_id: &OrderId,
    ) -> Result<OrderDetails> {
        let path = encode_query(
            "/api/v5/trade/order",
            &[
                ("instId", instrument.as_str()),
                ("ordId", order_id.as_str()),
            ],
        );
        first(
            self.get_private::<OrderDetailsWire>(&path)
                .await?
                .into_iter()
                .map(OrderDetails::try_from)
                .collect::<Result<Vec<_>>>()?,
            "order details response",
        )
    }

    pub async fn pending_algo_orders_all(&self) -> Result<Vec<PendingAlgoOrder>> {
        const ORDER_TYPES: [&str; 7] = [
            "conditional,oco",
            "trigger",
            "move_order_stop",
            "iceberg",
            "twap",
            "smart_iceberg",
            "chase",
        ];
        let mut result = Vec::new();
        let mut seen = HashSet::new();
        for order_type in ORDER_TYPES {
            let mut after: Option<AlgoOrderId> = None;
            for page in 0..100 {
                let mut pairs = vec![("ordType", order_type), ("limit", "100")];
                if let Some(after) = &after {
                    pairs.push(("after", after.as_str()));
                }
                let path = encode_query("/api/v5/trade/orders-algo-pending", &pairs);
                let wire: Vec<PendingAlgoWire> = self.get_private(&path).await?;
                let page_len = wire.len();
                let next = wire.last().map(|order| order.algo_order_id.clone());
                for order in wire {
                    let order = PendingAlgoOrder::try_from(order)?;
                    if seen.insert(order.algo_order_id.clone()) {
                        result.push(order);
                    }
                }
                if page_len < 100 {
                    break;
                }
                let next = next.ok_or_else(|| {
                    Error::Protocol(format!(
                        "pending {order_type} algo pagination returned no cursor"
                    ))
                })?;
                if after.as_ref() == Some(&next) {
                    return Err(Error::Protocol(format!(
                        "pending {order_type} algo pagination did not advance"
                    )));
                }
                after = Some(next);
                if page == 99 {
                    return Err(Error::Protocol(format!(
                        "pending {order_type} algo pagination exceeded 100 pages"
                    )));
                }
                tokio::time::sleep(Duration::from_millis(110)).await;
            }
        }
        Ok(result)
    }

    pub async fn cancel_algo_order(
        &self,
        instrument: &InstrumentId,
        algo_order_id: &AlgoOrderId,
    ) -> Result<BatchOutcome<AlgoOrderResult>> {
        let request = [AlgoCancelRequest {
            instrument,
            algo_order_id,
        }];
        to_outcome(
            self.post("/api/v5/trade/cancel-algos", &request, true)
                .await?,
        )
    }

    pub async fn fill_history_page(
        &self,
        instrument: &InstrumentId,
        limit: usize,
        after_bill_id: Option<&BillId>,
    ) -> Result<Vec<FillHistory>> {
        let limit = limit.clamp(1, 100).to_string();
        let mut pairs = vec![
            ("instType", "SPOT"),
            ("instId", instrument.as_str()),
            ("limit", limit.as_str()),
        ];
        if let Some(after) = after_bill_id {
            pairs.push(("after", after.as_str()));
        }
        let path = encode_query("/api/v5/trade/fills-history", &pairs);
        self.get_private::<FillHistoryWire>(&path)
            .await?
            .into_iter()
            .map(FillHistory::try_from)
            .collect()
    }

    pub async fn order_history_archive_page(
        &self,
        instrument: &InstrumentId,
        limit: usize,
        after_order_id: Option<&OrderId>,
    ) -> Result<Vec<OrderHistory>> {
        let limit = limit.clamp(1, 100).to_string();
        let mut pairs = vec![
            ("instType", "SPOT"),
            ("instId", instrument.as_str()),
            ("limit", limit.as_str()),
        ];
        if let Some(after) = after_order_id {
            pairs.push(("after", after.as_str()));
        }
        let path = encode_query("/api/v5/trade/orders-history-archive", &pairs);
        self.get_private::<OrderHistoryWire>(&path)
            .await?
            .into_iter()
            .map(OrderHistory::try_from)
            .collect()
    }

    pub async fn algo_order_history_page(
        &self,
        instrument: &InstrumentId,
        limit: usize,
        after_algo_order_id: Option<&AlgoOrderId>,
    ) -> Result<Vec<AlgoOrderHistory>> {
        let limit = limit.clamp(1, 100).to_string();
        let mut pairs = vec![
            ("ordType", "conditional"),
            ("state", "effective"),
            ("instId", instrument.as_str()),
            ("limit", limit.as_str()),
        ];
        if let Some(after) = after_algo_order_id {
            pairs.push(("after", after.as_str()));
        }
        let path = encode_query("/api/v5/trade/orders-algo-history", &pairs);
        self.get_private::<AlgoOrderHistoryWire>(&path)
            .await?
            .into_iter()
            .map(AlgoOrderHistory::try_from)
            .collect()
    }
}

fn to_outcome<T>(envelope: ApiEnvelope<T>) -> Result<BatchOutcome<T>> {
    if envelope.data.is_empty() {
        return Err(Error::Api {
            code: envelope.code,
            message: if envelope.msg.is_empty() {
                "OKX returned no per-item results".to_owned()
            } else {
                envelope.msg
            },
        });
    }
    Ok(BatchOutcome {
        code: envelope.code,
        message: envelope.msg,
        items: envelope.data,
    })
}

fn nonempty(value: String) -> Option<String> {
    (!value.trim().is_empty()).then_some(value)
}

fn optional_id<T>(
    value: String,
    constructor: impl FnOnce(String) -> Result<T>,
) -> Result<Option<T>> {
    nonempty(value).map(constructor).transpose()
}

fn deserialize_optional_algo_order_id<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<AlgoOrderId>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    value
        .filter(|value| !value.trim().is_empty())
        .map(|value| AlgoOrderId::new(value).map_err(serde::de::Error::custom))
        .transpose()
}

fn deserialize_optional_algo_client_order_id<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<AlgoClientOrderId>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    value
        .filter(|value| !value.trim().is_empty())
        .map(|value| AlgoClientOrderId::new(value).map_err(serde::de::Error::custom))
        .transpose()
}

fn deserialize_optional_timestamp<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Timestamp>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    value
        .filter(|value| !value.trim().is_empty() && value != "0")
        .map(|value| {
            value
                .parse::<i64>()
                .map_err(serde::de::Error::custom)
                .and_then(|value| Timestamp::new(value).map_err(serde::de::Error::custom))
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn pending_algo_reads_wire_size_and_preserves_trigger() {
        let wire: PendingAlgoWire = serde_json::from_str(
            r#"{
                "instId":"BTC-USDT",
                "algoId":"algo-1",
                "algoClOrdId":"client-1",
                "ordType":"conditional",
                "side":"sell",
                "sz":"0.002",
                "slTriggerPx":"51000.5",
                "tag":"strategy",
                "uTime":"1700000000123"
            }"#,
        )
        .expect("pending algo wire");
        let order = PendingAlgoOrder::try_from(wire).expect("pending algo");
        assert_eq!(order.size, Decimal::from_str("0.002").expect("size"));
        assert_eq!(
            order.stop_trigger_price,
            Some(Decimal::from_str("51000.5").expect("trigger"))
        );
        assert_eq!(order.update_time.as_millis(), 1_700_000_000_123);
    }

    #[test]
    fn fill_history_prefers_actual_fill_time() {
        let wire: FillHistoryWire = serde_json::from_str(
            r#"{
                "tradeId":"trade-1",
                "billId":"bill-1",
                "ordId":"order-1",
                "clOrdId":"client-1",
                "instId":"BTC-USDT",
                "side":"buy",
                "fillPx":"50000.25",
                "fillSz":"0.001",
                "fillTime":"1700000000123",
                "ts":"1700000000456",
                "fee":"-0.000001",
                "feeCcy":"BTC"
            }"#,
        )
        .expect("fill wire");
        let fill = FillHistory::try_from(wire).expect("fill");
        assert_eq!(fill.timestamp.as_millis(), 1_700_000_000_123);
        assert_eq!(
            fill.fill_price,
            Decimal::from_str("50000.25").expect("fill price")
        );
    }

    #[test]
    fn algo_history_merges_and_deduplicates_order_ids() {
        let wire: AlgoOrderHistoryWire = serde_json::from_str(
            r#"{
                "algoId":"algo-1",
                "ordId":"order-1,order-2",
                "ordIdList":["order-2","order-3"],
                "state":"effective",
                "side":"sell",
                "actualPx":"52000",
                "actualSz":"0.003",
                "triggerTime":"1700000000123",
                "uTime":"1700000000456"
            }"#,
        )
        .expect("algo history wire");
        let order = AlgoOrderHistory::try_from(wire).expect("algo history");
        assert_eq!(
            order
                .order_ids
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["order-1", "order-2", "order-3"]
        );
    }
}
