//! Typed OKX V5 REST client.

mod account;
mod market;
mod reconciliation;
mod trade;

use crate::auth::{iso_timestamp_now, rest_auth};
use crate::config::{ClientConfig, Credentials, Environment, RetryPolicy};
use crate::{Error, Result};
use reqwest::{Method, Response};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::time::Duration;

pub use crate::types::{
    AccountConfig, AmendOrderRequest, BatchOutcome, CancelOrderRequest, CurrencyBalance,
    OrderRequest, OrderResult, PendingOrder, Position, Ticker, TradeFeeRates,
};
pub use reconciliation::{
    AlgoOrderHistory, AlgoOrderResult, FillHistory, OrderDetails, OrderHistory, PendingAlgoOrder,
    SpotInstrument,
};

/// Async REST client. Public-only clients cannot accidentally call authenticated methods.
#[derive(Debug, Clone)]
pub struct RestClient {
    config: ClientConfig,
    credentials: Option<Credentials>,
    http: reqwest::Client,
}

#[derive(Debug, Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct ApiEnvelope<T> {
    code: String,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    data: Vec<T>,
}

impl RestClient {
    pub fn public(config: ClientConfig) -> Result<Self> {
        Self::build(config, None)
    }

    pub fn authenticated(config: ClientConfig, credentials: Credentials) -> Result<Self> {
        Self::build(config, Some(credentials))
    }

    fn build(config: ClientConfig, credentials: Option<Credentials>) -> Result<Self> {
        config.validate()?;
        let http = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .build()
            .map_err(|error| Error::Config(format!("HTTP client construction failed: {error}")))?;
        Ok(Self {
            config,
            credentials,
            http,
        })
    }

    async fn get_private<T: DeserializeOwned>(&self, path: &str) -> Result<Vec<T>> {
        self.get(path, true).await
    }

    async fn get_public<T: DeserializeOwned>(&self, path: &str) -> Result<Vec<T>> {
        self.get(path, false).await
    }

    async fn get<T: DeserializeOwned>(&self, path: &str, authenticated: bool) -> Result<Vec<T>> {
        let (max_retries, initial_backoff) = match self.config.retry_policy {
            RetryPolicy::None => (0, Duration::ZERO),
            RetryPolicy::IdempotentGet {
                max_retries,
                initial_backoff,
            } => (max_retries, initial_backoff),
        };

        for attempt in 0..=max_retries {
            let response = self.send(Method::GET, path, "", authenticated).await?;
            let status = response.status().as_u16();
            let retry_after = parse_retry_after(&response);
            let body = response
                .text()
                .await
                .map_err(|error| Error::Transport(error.to_string()))?;
            let envelope = serde_json::from_str::<ApiEnvelope<T>>(&body);
            let api_rate_limited = envelope
                .as_ref()
                .is_ok_and(|envelope| envelope.code == "50011");
            if status == 429 || api_rate_limited {
                let (code, message) = envelope.map_or_else(
                    |_| ("429".to_owned(), "HTTP rate limit".to_owned()),
                    |envelope| (envelope.code, envelope.msg),
                );
                if attempt == max_retries {
                    return Err(Error::RateLimited {
                        code,
                        message,
                        retry_after,
                    });
                }
                let multiplier = 1_u32.checked_shl(attempt.min(16)).unwrap_or(u32::MAX);
                let delay =
                    retry_after.unwrap_or_else(|| initial_backoff.saturating_mul(multiplier));
                tracing::warn!(
                    path,
                    retry = attempt + 1,
                    delay_ms = delay.as_millis(),
                    "OKX GET rate limited"
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            if !(200..300).contains(&status) {
                return Err(Error::Http { status });
            }
            let envelope = envelope.map_err(|error| Error::Decode {
                context: "OKX REST response",
                message: error.to_string(),
            })?;
            if envelope.code != "0" {
                return Err(Error::Api {
                    code: envelope.code,
                    message: envelope.msg,
                });
            }
            return Ok(envelope.data);
        }
        unreachable!("bounded retry loop always returns")
    }

    async fn post<T, B>(&self, path: &str, body: &B, tolerate_batch: bool) -> Result<ApiEnvelope<T>>
    where
        T: DeserializeOwned,
        B: serde::Serialize + ?Sized,
    {
        let body = serde_json::to_string(body).map_err(|error| Error::Decode {
            context: "OKX request",
            message: error.to_string(),
        })?;
        let response = self.send(Method::POST, path, &body, true).await?;
        let status = response.status().as_u16();
        let retry_after = parse_retry_after(&response);
        let text = response
            .text()
            .await
            .map_err(|error| Error::Transport(error.to_string()))?;
        let envelope: ApiEnvelope<T> =
            serde_json::from_str(&text).map_err(|error| Error::Decode {
                context: "OKX REST response",
                message: error.to_string(),
            })?;
        if status == 429 || envelope.code == "50011" {
            return Err(Error::RateLimited {
                code: envelope.code,
                message: envelope.msg,
                retry_after,
            });
        }
        if !(200..300).contains(&status) {
            return Err(Error::Http { status });
        }
        if envelope.code != "0" && (!tolerate_batch || envelope.data.is_empty()) {
            return Err(Error::Api {
                code: envelope.code,
                message: envelope.msg,
            });
        }
        Ok(envelope)
    }

    async fn send(
        &self,
        method: Method,
        request_path: &str,
        body: &str,
        authenticated: bool,
    ) -> Result<Response> {
        if !request_path.starts_with('/') {
            return Err(Error::Config("request path must begin with '/'".to_owned()));
        }
        let url = format!(
            "{}{request_path}",
            self.config.endpoints.rest.trim_end_matches('/')
        );
        let mut request = self
            .http
            .request(method.clone(), url)
            .header("Content-Type", "application/json");
        if self.config.environment == Environment::Demo {
            request = request.header("x-simulated-trading", "1");
        }
        if authenticated {
            let credentials = self.credentials.as_ref().ok_or_else(|| {
                Error::Config("authenticated REST method requires credentials".to_owned())
            })?;
            let timestamp = iso_timestamp_now();
            let auth = rest_auth(credentials, &timestamp, method.as_str(), request_path, body)?;
            request = request
                .header("OK-ACCESS-KEY", auth.api_key())
                .header("OK-ACCESS-SIGN", &auth.signature)
                .header("OK-ACCESS-TIMESTAMP", &auth.timestamp)
                .header("OK-ACCESS-PASSPHRASE", auth.passphrase());
        }
        if !body.is_empty() {
            request = request.body(body.to_owned());
        }
        tracing::debug!(
            method = method.as_str(),
            path = request_path,
            authenticated,
            "sending OKX REST request"
        );
        request
            .send()
            .await
            .map_err(|error| Error::Transport(error.to_string()))
    }
}

fn parse_retry_after(response: &Response) -> Option<Duration> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

fn encode_query(path: &str, pairs: &[(&str, &str)]) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    serializer.extend_pairs(pairs.iter().copied());
    format!("{path}?{}", serializer.finish())
}

fn first<T>(mut values: Vec<T>, context: &'static str) -> Result<T> {
    if values.len() != 1 {
        return Err(Error::Protocol(format!(
            "{context} expected exactly one item, received {}",
            values.len()
        )));
    }
    Ok(values.remove(0))
}
