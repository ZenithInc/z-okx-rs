use super::{RestClient, encode_query, first};
use crate::types::{InstrumentId, Ticker, Timestamp, decimal};
use crate::{Error, Result};
use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct TickerWire {
    #[serde(rename = "instId")]
    instrument: InstrumentId,
    #[serde(deserialize_with = "decimal::deserialize")]
    last: Decimal,
    #[serde(rename = "ts", default)]
    timestamp: Option<Timestamp>,
}

impl RestClient {
    pub async fn ticker(&self, instrument: &InstrumentId) -> Result<Ticker> {
        let path = encode_query("/api/v5/market/ticker", &[("instId", instrument.as_str())]);
        let ticker = first(
            self.get_public::<TickerWire>(&path).await?,
            "ticker response",
        )?;
        if ticker.last <= Decimal::ZERO {
            return Err(Error::InvalidNumber {
                field: "ticker last",
                value: ticker.last.to_string(),
            });
        }
        Ok(Ticker {
            instrument: ticker.instrument,
            last: ticker.last,
            timestamp: ticker.timestamp,
        })
    }
}
