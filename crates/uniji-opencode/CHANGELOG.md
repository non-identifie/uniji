# Changelog

## Unreleased

- The `testing` feature's `read_body` is gone: `uniji-server`'s `testing::read_body` takes the
  request head (**breaking**).
- `Config` and `run` are gone: `open_pipe` is the one way to serve it (**breaking**).
- The `testing` feature's `Hub::connect_unpinned` is gone: `Hub::connect_accepting` connects to
  the version it names (**breaking**).
- A Uniji protocol server in front of an `opencode serve` HTTP API, built on
  `uniji-server`'s `Backend`. Its Rust API carries no stability promise.
