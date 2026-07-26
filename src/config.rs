use crate::{Error, Result};
use std::fmt;
use std::time::Duration;
use url::Url;

/// OKX trading environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Environment {
    Production,
    Demo,
}

/// REST and WebSocket endpoints used by a client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointSet {
    pub rest: String,
    pub public_ws: String,
    pub private_ws: String,
    pub business_ws: String,
}

impl EndpointSet {
    pub fn global(environment: Environment) -> Self {
        let ws_host = match environment {
            Environment::Production => "ws.okx.com",
            Environment::Demo => "wspap.okx.com",
        };
        Self {
            rest: "https://openapi.okx.com".to_owned(),
            public_ws: format!("wss://{ws_host}:8443/ws/v5/public"),
            private_ws: format!("wss://{ws_host}:8443/ws/v5/private"),
            business_ws: format!("wss://{ws_host}:8443/ws/v5/business"),
        }
    }

    fn validate(&self) -> Result<()> {
        validate_endpoint("REST", &self.rest, &["http", "https"])?;
        validate_endpoint("public WebSocket", &self.public_ws, &["ws", "wss"])?;
        validate_endpoint("private WebSocket", &self.private_ws, &["ws", "wss"])?;
        validate_endpoint("business WebSocket", &self.business_ws, &["ws", "wss"])
    }
}

fn validate_endpoint(name: &str, value: &str, schemes: &[&str]) -> Result<()> {
    let url = Url::parse(value)
        .map_err(|error| Error::Config(format!("{name} endpoint is invalid: {error}")))?;
    if !schemes.contains(&url.scheme()) {
        return Err(Error::Config(format!(
            "{name} endpoint must use one of: {}",
            schemes.join(", ")
        )));
    }
    if url.cannot_be_a_base() || url.host_str().is_none() {
        return Err(Error::Config(format!(
            "{name} endpoint must be an absolute URL"
        )));
    }
    Ok(())
}

/// Retry behavior for authenticated GET requests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RetryPolicy {
    #[default]
    None,
    IdempotentGet {
        max_retries: u32,
        initial_backoff: Duration,
    },
}

/// Connection and protocol configuration shared by REST and WebSocket clients.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub environment: Environment,
    pub endpoints: EndpointSet,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub heartbeat_interval: Duration,
    pub idle_timeout: Duration,
    pub reconnect_backoff: Duration,
    pub subscription_timeout: Duration,
    pub retry_policy: RetryPolicy,
    pub event_buffer_capacity: usize,
}

impl ClientConfig {
    pub fn new(environment: Environment) -> Self {
        Self {
            environment,
            endpoints: EndpointSet::global(environment),
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(10),
            heartbeat_interval: Duration::from_secs(25),
            idle_timeout: Duration::from_secs(30),
            reconnect_backoff: Duration::from_secs(2),
            subscription_timeout: Duration::from_secs(10),
            retry_policy: RetryPolicy::None,
            event_buffer_capacity: 4_096,
        }
    }

    #[must_use]
    pub fn with_endpoints(mut self, endpoints: EndpointSet) -> Self {
        self.endpoints = endpoints;
        self
    }

    #[must_use]
    pub fn with_retry_policy(mut self, retry_policy: RetryPolicy) -> Self {
        self.retry_policy = retry_policy;
        self
    }

    pub fn validate(&self) -> Result<()> {
        self.endpoints.validate()?;
        for (name, value) in [
            ("connect_timeout", self.connect_timeout),
            ("request_timeout", self.request_timeout),
            ("heartbeat_interval", self.heartbeat_interval),
            ("idle_timeout", self.idle_timeout),
            ("reconnect_backoff", self.reconnect_backoff),
            ("subscription_timeout", self.subscription_timeout),
        ] {
            if value.is_zero() {
                return Err(Error::Config(format!("{name} must be positive")));
            }
        }
        if self.event_buffer_capacity == 0 {
            return Err(Error::Config(
                "event_buffer_capacity must be positive".to_owned(),
            ));
        }
        if let RetryPolicy::IdempotentGet {
            initial_backoff, ..
        } = self.retry_policy
            && initial_backoff.is_zero()
        {
            return Err(Error::Config(
                "retry initial_backoff must be positive".to_owned(),
            ));
        }
        Ok(())
    }
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self::new(Environment::Production)
    }
}

/// API credentials. Secret material is intentionally private and redacted.
#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    api_key: String,
    secret_key: String,
    passphrase: String,
}

impl Credentials {
    pub fn new(
        api_key: impl Into<String>,
        secret_key: impl Into<String>,
        passphrase: impl Into<String>,
    ) -> Result<Self> {
        let credentials = Self {
            api_key: api_key.into(),
            secret_key: secret_key.into(),
            passphrase: passphrase.into(),
        };
        if credentials.api_key.trim().is_empty()
            || credentials.secret_key.trim().is_empty()
            || credentials.passphrase.trim().is_empty()
        {
            return Err(Error::Config(
                "API key, secret key and passphrase must all be non-empty".to_owned(),
            ));
        }
        Ok(credentials)
    }

    #[cfg(any(feature = "rest", feature = "ws"))]
    pub(crate) fn api_key(&self) -> &str {
        &self.api_key
    }

    pub(crate) fn secret_key(&self) -> &str {
        &self.secret_key
    }

    #[cfg(any(feature = "rest", feature = "ws"))]
    pub(crate) fn passphrase(&self) -> &str {
        &self.passphrase
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Credentials")
            .field("api_key", &"[REDACTED]")
            .field("secret_key", &"[REDACTED]")
            .field("passphrase", &"[REDACTED]")
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_debug_is_redacted() {
        let credentials = Credentials::new("visible-key", "visible-secret", "visible-pass")
            .expect("valid credentials");
        let debug = format!("{credentials:?}");
        assert!(!debug.contains("visible-key"));
        assert!(!debug.contains("visible-secret"));
        assert!(!debug.contains("visible-pass"));
        assert_eq!(debug.matches("[REDACTED]").count(), 3);
    }

    #[test]
    fn demo_uses_paper_websocket_host() {
        let endpoints = EndpointSet::global(Environment::Demo);
        assert!(endpoints.public_ws.contains("wspap.okx.com"));
        assert_eq!(endpoints.rest, "https://openapi.okx.com");
    }
}
