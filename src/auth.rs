use crate::config::Credentials;
use crate::{Error, Result};
use base64::Engine as _;
use chrono::{SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use sha2::Sha256;
#[cfg(feature = "rest")]
use std::fmt;

type HmacSha256 = Hmac<Sha256>;

/// Authentication headers for one REST request.
#[cfg(feature = "rest")]
pub struct RestAuth {
    pub timestamp: String,
    pub signature: String,
    api_key: String,
    passphrase: String,
}

#[cfg(feature = "rest")]
impl RestAuth {
    pub(crate) fn api_key(&self) -> &str {
        &self.api_key
    }

    pub(crate) fn passphrase(&self) -> &str {
        &self.passphrase
    }
}

#[cfg(feature = "rest")]
impl fmt::Debug for RestAuth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RestAuth")
            .field("timestamp", &self.timestamp)
            .field("signature", &"[REDACTED]")
            .field("api_key", &"[REDACTED]")
            .field("passphrase", &"[REDACTED]")
            .finish()
    }
}

pub fn iso_timestamp_now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub fn sign(
    secret_key: &str,
    timestamp: &str,
    method: &str,
    request_path: &str,
    body: &str,
) -> Result<String> {
    let prehash = format!(
        "{timestamp}{}{request_path}{body}",
        method.to_ascii_uppercase()
    );
    let mut mac = HmacSha256::new_from_slice(secret_key.as_bytes())
        .map_err(|error| Error::Signing(error.to_string()))?;
    mac.update(prehash.as_bytes());
    Ok(base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes()))
}

#[cfg(feature = "rest")]
pub fn rest_auth(
    credentials: &Credentials,
    timestamp: &str,
    method: &str,
    request_path: &str,
    body: &str,
) -> Result<RestAuth> {
    Ok(RestAuth {
        timestamp: timestamp.to_owned(),
        signature: sign(
            credentials.secret_key(),
            timestamp,
            method,
            request_path,
            body,
        )?,
        api_key: credentials.api_key().to_owned(),
        passphrase: credentials.passphrase().to_owned(),
    })
}

pub fn ws_login_signature(credentials: &Credentials, epoch_seconds: &str) -> Result<String> {
    sign(
        credentials.secret_key(),
        epoch_seconds,
        "GET",
        "/users/self/verify",
        "",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signs_exact_path_query_and_body() {
        let signature = sign(
            "secret",
            "2020-12-08T09:08:57.715Z",
            "GET",
            "/api/v5/account/balance?ccy=BTC%20TEST",
            "",
        )
        .expect("signature");
        assert_eq!(signature, "WtOMDXjuet3pVOvh8aZpL1M6iA+GBOjtqTIQFQ8whp4=");

        let signature = sign(
            "secret",
            "2020-12-08T09:08:57.715Z",
            "POST",
            "/api/v5/trade/order",
            r#"{"instId":"BTC-USDT"}"#,
        )
        .expect("signature");
        assert_eq!(signature, "I64FCA5BpQbPVAu81/jgcqwMMz/badKJDsMDOMpXB0Y=");
    }

    #[test]
    #[cfg(feature = "rest")]
    fn auth_debug_hides_all_credential_material() {
        let credentials =
            Credentials::new("visible-key", "visible-secret", "visible-pass").expect("credentials");
        let auth = rest_auth(&credentials, "timestamp", "GET", "/path", "").expect("auth");
        let debug = format!("{auth:?}");
        assert!(!debug.contains("visible-key"));
        assert!(!debug.contains("visible-secret"));
        assert!(!debug.contains("visible-pass"));
        assert!(!debug.contains(&auth.signature));
    }
}
