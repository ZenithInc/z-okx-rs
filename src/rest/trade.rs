use super::{ApiEnvelope, RestClient, encode_query};
use crate::types::{
    AmendOrderRequest, BatchOutcome, CancelOrderRequest, ClientOrderId, InstrumentId, OrderId,
    OrderRequest, OrderResult, PendingOrder,
};
use crate::{Error, Result};
use serde::Deserialize;
use std::collections::HashSet;
use std::time::Duration;

#[derive(Debug, Deserialize)]
struct PendingOrderWire {
    #[serde(rename = "instId")]
    instrument: InstrumentId,
    #[serde(rename = "ordId")]
    order_id: OrderId,
    #[serde(rename = "clOrdId", default)]
    client_order_id: String,
    side: crate::types::Side,
    #[serde(rename = "px", deserialize_with = "crate::types::decimal::deserialize")]
    price: rust_decimal::Decimal,
    #[serde(rename = "sz", deserialize_with = "crate::types::decimal::deserialize")]
    size: rust_decimal::Decimal,
    #[serde(default)]
    tag: String,
    #[serde(rename = "uTime")]
    update_time: crate::types::Timestamp,
}

impl TryFrom<PendingOrderWire> for PendingOrder {
    type Error = Error;

    fn try_from(value: PendingOrderWire) -> Result<Self> {
        if value.price <= rust_decimal::Decimal::ZERO || value.size <= rust_decimal::Decimal::ZERO {
            return Err(Error::InvalidNumber {
                field: "pending order price or size",
                value: format!("{} / {}", value.price, value.size),
            });
        }
        Ok(Self {
            instrument: value.instrument,
            order_id: value.order_id,
            client_order_id: if value.client_order_id.trim().is_empty() {
                None
            } else {
                Some(ClientOrderId::new(value.client_order_id)?)
            },
            side: value.side,
            price: value.price,
            size: value.size,
            tag: value.tag,
            update_time: value.update_time,
        })
    }
}

impl RestClient {
    pub async fn place_order(&self, order: &OrderRequest) -> Result<BatchOutcome<OrderResult>> {
        order.validate()?;
        to_outcome(self.post("/api/v5/trade/order", order, true).await?)
    }

    pub async fn batch_place_orders(
        &self,
        orders: &[OrderRequest],
    ) -> Result<BatchOutcome<OrderResult>> {
        validate_batch(orders.len())?;
        for order in orders {
            order.validate()?;
        }
        to_outcome(
            self.post("/api/v5/trade/batch-orders", orders, true)
                .await?,
        )
    }

    pub async fn batch_amend_orders(
        &self,
        orders: &[AmendOrderRequest],
    ) -> Result<BatchOutcome<OrderResult>> {
        validate_batch(orders.len())?;
        for order in orders {
            order.validate()?;
        }
        to_outcome(
            self.post("/api/v5/trade/amend-batch-orders", orders, true)
                .await?,
        )
    }

    pub async fn batch_cancel_orders(
        &self,
        orders: &[CancelOrderRequest],
    ) -> Result<BatchOutcome<OrderResult>> {
        validate_batch(orders.len())?;
        for order in orders {
            order.validate()?;
        }
        to_outcome(
            self.post("/api/v5/trade/cancel-batch-orders", orders, true)
                .await?,
        )
    }

    pub async fn cancel_order(
        &self,
        order: &CancelOrderRequest,
    ) -> Result<BatchOutcome<OrderResult>> {
        order.validate()?;
        to_outcome(self.post("/api/v5/trade/cancel-order", order, true).await?)
    }

    pub async fn pending_orders(&self, instrument: &InstrumentId) -> Result<Vec<PendingOrder>> {
        self.pending_orders_scoped(Some(instrument)).await
    }

    pub async fn pending_orders_all(&self) -> Result<Vec<PendingOrder>> {
        self.pending_orders_scoped(None).await
    }

    async fn pending_orders_scoped(
        &self,
        instrument: Option<&InstrumentId>,
    ) -> Result<Vec<PendingOrder>> {
        let mut result = Vec::new();
        let mut after: Option<OrderId> = None;
        let mut seen = HashSet::new();
        for page in 0..100 {
            let mut pairs = vec![("limit", "100")];
            if let Some(instrument) = instrument {
                pairs.push(("instId", instrument.as_str()));
            }
            if let Some(after) = &after {
                pairs.push(("after", after.as_str()));
            }
            let path = encode_query("/api/v5/trade/orders-pending", &pairs);
            let wire: Vec<PendingOrderWire> = self.get_private(&path).await?;
            let page_len = wire.len();
            let next = wire.last().map(|order| order.order_id.clone());
            result.extend(
                wire.into_iter()
                    .map(PendingOrder::try_from)
                    .collect::<Result<Vec<_>>>()?,
            );
            if page_len < 100 {
                return Ok(result);
            }
            let next = next.ok_or_else(|| {
                Error::Protocol("pending order pagination returned no cursor".to_owned())
            })?;
            if !seen.insert(next.clone()) {
                return Err(Error::Protocol(
                    "pending order pagination did not advance".to_owned(),
                ));
            }
            after = Some(next);
            if page == 99 {
                return Err(Error::Protocol(
                    "pending order pagination exceeded 100 pages".to_owned(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        unreachable!("bounded pagination loop always returns")
    }

    pub async fn cancel_all_pending(
        &self,
        instrument: &InstrumentId,
    ) -> Result<BatchOutcome<OrderResult>> {
        let pending = self.pending_orders(instrument).await?;
        let mut aggregate = BatchOutcome {
            code: "0".to_owned(),
            message: String::new(),
            items: Vec::with_capacity(pending.len()),
        };
        for chunk in pending.chunks(20) {
            let requests = chunk
                .iter()
                .map(|order| CancelOrderRequest {
                    instrument: order.instrument.clone(),
                    order_id: Some(order.order_id.clone()),
                    client_order_id: None,
                })
                .collect::<Vec<_>>();
            let outcome = self.batch_cancel_orders(&requests).await?;
            if outcome.code != "0" {
                aggregate.code = outcome.code;
                aggregate.message = outcome.message;
            }
            aggregate.items.extend(outcome.items);
        }
        Ok(aggregate)
    }
}

fn validate_batch(len: usize) -> Result<()> {
    if !(1..=20).contains(&len) {
        return Err(Error::Config(
            "OKX batch requests must contain between 1 and 20 items".to_owned(),
        ));
    }
    Ok(())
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
