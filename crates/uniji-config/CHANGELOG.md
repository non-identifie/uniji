# Changelog

## Unreleased

- `UserConfig`: the user's `config.toml`, parsed and validated, with the adapters,
  backends, files, worktrees, listener and terminal it declares.
- `Terminal`, `Glyphs` and `Notifications`: the `[terminal]` table, with the marks the
  terminal client draws and what it raises when a session needs its reader.
- `UserTool` and `ToolServer`: the `[tools.<server>]` tables, which turn an MCP server off
  or declare one.
- `UserBackend::ssh`: an `ssh` server at an address, for a client that declares none.
- `layers`: the environment, `--config <key>=<value>` and flags laid over the file,
  and the layer each value came from.
- `config_keys`: every key the file accepts, read back from the schema.
- `Instance`: the data directory of one Uniji and every path under it.
- `CredentialStore`: the credentials a client keeps for its backends.
- The Rust API carries no stability promise; the configuration file does.
