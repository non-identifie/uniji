# Changelog

## Unreleased

- The `testing` feature's `Request` and `read_request` are gone: `uniji-server`'s
  `testing::read_body` reads the body behind `http::read_head` (**breaking**).
- A Uniji protocol server in front of a Hermes Agent dashboard, built on
  `uniji-server`'s `Backend`. Its Rust API carries no stability promise.
