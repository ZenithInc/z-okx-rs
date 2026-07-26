# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-07-26

### Added

- Typed OKX V5 REST clients for market, account, and order operations.
- Spot instrument metadata, account-wide balance/position snapshots, order
  details, regular/algo pending orders and cancellation, and fill/order history
  endpoints used for reconciliation.
- Public and authenticated WebSocket clients with subscription
  acknowledgement, heartbeat, reconnect, and order-book sequence validation.
- Decimal wire types, forward-compatible enums, redacted credentials, demo
  trading support, and bounded retry handling for idempotent GET rate limits.

[Unreleased]: https://github.com/ZenithInc/z-okx-rs/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/ZenithInc/z-okx-rs/releases/tag/v0.1.0
