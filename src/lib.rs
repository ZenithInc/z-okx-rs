#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

pub mod auth;
pub mod config;
pub mod error;
#[cfg(feature = "rest")]
pub mod rest;
pub mod types;
#[cfg(feature = "ws")]
pub mod ws;

pub use config::{ClientConfig, Credentials, EndpointSet, Environment, RetryPolicy};
pub use error::{Error, Result};
pub use rust_decimal::Decimal;
