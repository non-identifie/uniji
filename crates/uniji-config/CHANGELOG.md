# Changelog

## Unreleased

- `CatalogError` is gone, with the `Catalog` variant of `UserConfigError` and of
  `AdapterConfigError`: parsing already refuses what it re-checked, and `UserConfig::resolve`
  no longer checks a hand-built configuration's adapters (**breaking**).
- `UserConfig::is_empty` is gone (**breaking**).
- `UserConfig::explain`, an `Explain`: the agent and the model that explain a shell command.
  `UserConfigError` gains `UnknownExplainer` and `BlankKey` (**breaking**: a match names them).
- `BackendKind::VSCODE`, a server with neither an address nor a credential, and
  `BackendKind::needs_address`. `UserBackend::address` is empty on one, and a file that gives one is
  refused (`UserConfigError::AddressOfKind`).
- `Store`: a JSON object kept in one private file, written under a lock and replaced by rename.
- `Instance::relayed_attention_file`: where the daemon keeps what relayed sessions ask of a person.
- `Sessions::auto_title`: whether the daemon titles a session nobody has named.
- `HookEvent::SessionTitle` and `SessionTitleInput`: a hook that answers a session's title, as a
  `command` or a `side-chat`.
- `HookEnvelope`: what every hook input carries, flattened into `StopInput`, `PreArchiveInput` and
  `SessionTitleInput`, with the session's `title` and its `title_source`, a `TitleSource`,
  in a `TitleHeld` (**breaking**: the fields moved into `envelope`). `ToolCall` carries that too.
- `UserConfig`: the user's `config.toml`, parsed and validated, with the adapters,
  backends, files, worktrees, listener and terminal it declares.
- `Terminal`, `Glyphs` and `Notifications`: the `[terminal]` table, with the marks the
  terminal client draws and what it raises when a session needs its reader.
- `UserTool` and `ToolServer`: the `[tools.<server>]` tables, which turn an MCP server off
  or declare one.
- `Hook`, `HookEvent` and `StopInput`: the `[[hooks]]` entries, the catalog of events a hook or
  a plugin names by Claude Code's names, and what a `Stop` hook reads, in `snake_case`.
- `Handler` and `Hook::handler`: a `[[hooks]]` entry takes one of `command`, `followup` and `skill`;
  the last two are refused on an event where no turn can start (`HookEvent::can_start_a_turn`).
- `McpTool` and `Handler::McpTool`: a `[[hooks]]` entry takes `mcp-tool`, a tool of a server a
  `[tools.<server>]` table declares, on every event a `command` runs on.
- `ToolFilter`, `ToolHookInput`, `ToolCall` and `ToolProfile`: `PreToolUse` and `PostToolUse`
  entries, what `tool` narrows them to, and what their hooks read, in Agent Plugins 1.1's tool
  profiles.
- `HookEvent::UserPromptSubmit`, and `SessionStart` run from the file: `StartSource` is what
  `source` narrows it to, `side-chat` runs on both, and `HookInput`, `PromptInput` and
  `SessionStartInput` are what the events a caller may ask for read.
- `UserBackend::ssh`: an `ssh` server at an address, for a client that declares none.
- `layers`: the environment, `--config <key>=<value>` and flags laid over the file,
  and the layer each value came from.
- `config_keys`: every key the file accepts, read back from the schema.
- `Instance`: the data directory of one Uniji and every path under it.
- `CredentialStore`: the credentials a client keeps for its backends.
- The Rust API carries no stability promise; the configuration file does.
