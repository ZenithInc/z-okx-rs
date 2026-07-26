# Contributing

Issues and pull requests are welcome. Keep changes scoped to reusable OKX
protocol behavior; account ownership, strategy policy, position limits, and
service-specific order prefixes belong in downstream applications.

Before opening a pull request, run:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo check --no-default-features
cargo doc --all-features --no-deps
```

Never add live API credentials, captured authenticated payloads, account IDs,
or customer-specific endpoints to tests or examples. Use synthetic fixtures.
