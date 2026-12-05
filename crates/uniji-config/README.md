# uniji-config

The configuration a Uniji daemon and its clients read from disk: the user's
`config.toml`, the adapters and backends it declares, and where Uniji keeps its
data. None of it is on the wire.

The crate holds the typed `config.toml` and its checks (`UserConfig`), the layers
over it (environment, `--config <key>=<value>`, flags) and where each value came
from (`layers`), the list of keys it accepts, read back from the schema
(`config_keys`), the paths of one Uniji instance (`Instance`) and the credentials a
client keeps for the backends it connects to (`CredentialStore`).

## Stability

The Rust API carries no stability promise: a release may change a type, a
function or a module while `config.toml` keeps reading the same way.

## Licence

Licensed under either of the Apache License, Version 2.0 or the MIT licence,
at your option.
