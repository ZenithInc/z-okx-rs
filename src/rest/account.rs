use super::{RestClient, encode_query, first};
use crate::types::{
    AccountConfig, CurrencyBalance, InstrumentId, Position, TradeFeeRates, decimal,
};
use crate::{Error, Result};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::collections::HashSet;

#[derive(Debug, Deserialize)]
struct TradeFeeWire {
    #[serde(default)]
    maker: String,
    #[serde(default)]
    taker: String,
}

#[derive(Debug, Deserialize)]
struct AccountBalanceWire {
    #[serde(default)]
    details: Vec<BalanceDetailWire>,
}

#[derive(Debug, Deserialize)]
struct BalanceDetailWire {
    ccy: String,
    #[serde(rename = "cashBal", default)]
    cash_balance: String,
    #[serde(rename = "availBal", default)]
    available_balance: String,
    #[serde(rename = "frozenBal", default)]
    frozen_balance: String,
    #[serde(rename = "liab", default)]
    liability: String,
    #[serde(rename = "accAvgPx", default)]
    average_entry_price: String,
}

impl RestClient {
    pub async fn account_config(&self) -> Result<AccountConfig> {
        first(
            self.get_private("/api/v5/account/config").await?,
            "account config response",
        )
    }

    pub async fn positions(&self, instrument: &InstrumentId) -> Result<Vec<Position>> {
        let path = encode_query(
            "/api/v5/account/positions",
            &[("instId", instrument.as_str())],
        );
        self.get_private(&path).await
    }

    pub async fn trade_fee(&self, instrument: &InstrumentId) -> Result<TradeFeeRates> {
        let path = encode_query(
            "/api/v5/account/trade-fee",
            &[("instType", "SPOT"), ("instId", instrument.as_str())],
        );
        let fee = first(
            self.get_private::<TradeFeeWire>(&path).await?,
            "trade fee response",
        )?;
        let maker = parse_fee_rate("maker fee", &fee.maker)?;
        let taker = parse_fee_rate("taker fee", &fee.taker)?;
        Ok(TradeFeeRates {
            maker_fee_rate: maker,
            taker_fee_rate: taker,
        })
    }

    pub async fn currency_balance(&self, currency: &str) -> Result<CurrencyBalance> {
        if currency.trim().is_empty() {
            return Err(Error::Config("currency must not be empty".to_owned()));
        }
        let path = encode_query("/api/v5/account/balance", &[("ccy", currency)]);
        let accounts: Vec<AccountBalanceWire> = self.get_private(&path).await?;
        let detail = accounts
            .into_iter()
            .flat_map(|account| account.details)
            .find(|detail| detail.ccy == currency);
        let Some(detail) = detail else {
            return Ok(CurrencyBalance {
                currency: currency.to_owned(),
                cash_balance: Decimal::ZERO,
                available_balance: Decimal::ZERO,
                frozen_balance: Decimal::ZERO,
                liability: Decimal::ZERO,
                average_entry_price: Decimal::ZERO,
            });
        };
        balance_from_wire(detail)
    }

    pub async fn all_currency_balances(&self) -> Result<Vec<CurrencyBalance>> {
        let accounts: Vec<AccountBalanceWire> = self.get_private("/api/v5/account/balance").await?;
        let mut seen = HashSet::new();
        accounts
            .into_iter()
            .flat_map(|account| account.details)
            .map(|detail| {
                if detail.ccy.trim().is_empty() || !seen.insert(detail.ccy.clone()) {
                    return Err(Error::Protocol(
                        "account balance contains a missing or duplicate currency".to_owned(),
                    ));
                }
                balance_from_wire(detail)
            })
            .collect()
    }

    pub async fn all_positions(&self) -> Result<Vec<Position>> {
        self.get_private("/api/v5/account/positions").await
    }
}

fn balance_from_wire(detail: BalanceDetailWire) -> Result<CurrencyBalance> {
    let cash = parse_nonnegative("cashBal", &detail.cash_balance, false)?;
    let frozen = parse_nonnegative("frozenBal", &detail.frozen_balance, false)?;
    let available = if detail.available_balance.trim().is_empty() {
        (cash - frozen).max(Decimal::ZERO)
    } else {
        parse_nonnegative("availBal", &detail.available_balance, false)?
    };
    Ok(CurrencyBalance {
        currency: detail.ccy,
        cash_balance: cash,
        available_balance: available,
        frozen_balance: frozen,
        liability: parse_nonnegative("liab", &detail.liability, true)?,
        average_entry_price: parse_nonnegative("accAvgPx", &detail.average_entry_price, true)?,
    })
}

fn parse_fee_rate(field: &'static str, value: &str) -> Result<Decimal> {
    let value = decimal::parse(value).map_err(|_| Error::InvalidNumber {
        field,
        value: value.to_owned(),
    })?;
    if value.abs() >= Decimal::ONE {
        return Err(Error::InvalidNumber {
            field,
            value: value.to_string(),
        });
    }
    Ok(value)
}

fn parse_nonnegative(field: &'static str, value: &str, optional: bool) -> Result<Decimal> {
    if optional && value.trim().is_empty() {
        return Ok(Decimal::ZERO);
    }
    let parsed = decimal::parse(value).map_err(|_| Error::InvalidNumber {
        field,
        value: value.to_owned(),
    })?;
    if parsed < Decimal::ZERO {
        return Err(Error::InvalidNumber {
            field,
            value: value.to_owned(),
        });
    }
    Ok(parsed)
}
