# Changelog

## Unreleased

- The `AccountSource` trait, and `first_reported`, which keeps for each provider the
  accounts of the first source to report it.
- The `OpenUsage` source, which reads the command of the `OpenUsage` app in either of
  its limits schemas.
- The `testing` feature, with a fake source.
- An `OpenUsage` account covers the adapter spelled as its provider.
- The Rust API carries no stability promise; the accounts a server sends do.
