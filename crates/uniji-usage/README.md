# uniji-usage

The usage sources a Uniji server reads provider accounts from.

A provider account reports how much of its plan's rolling and weekly allowance is
used, in the `Account` type of
[`uniji-protocol`](https://crates.io/crates/uniji-protocol). A server reads one
account source beside its backends and keeps, for each provider, the accounts of
the first source to report it.

- `AccountSource`, the trait a source implements, and `first_reported`, which
  combines several sources' readings;
- `OpenUsage`, a source that runs the command of the
  [`OpenUsage`](https://github.com/robinebers/openusage) app and maps its limits
  reading, in either schema version, onto accounts;
- a `testing` feature with a fake source for a test to answer for.

## Stability

The accounts a server sends are the contract. The Rust API carries no stability
promise: a release may change a type, a constant or a module while the accounts a
server sends stay the same.

## Licence

Licensed under either of the Apache License, Version 2.0 or the MIT licence,
at your option.
