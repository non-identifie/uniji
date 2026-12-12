# Changelog

Each release of the `uniji-protocol` crate, newest first. A heading names the
crate's version and the wire version it holds. The wire's breaks and additions
are listed by wire version in the
[protocol changelog](https://github.com/non-identifie/uniji/blob/main/docs/protocol/CHANGELOG.md),
which is their source; an entry here lists what changed in the Rust API, and
names a wire version that moved.

## 0.2.0 (wire 0.1.1)

- `error_code::REWIND_UNSUPPORTED` and `error_code::FORK_UNSUPPORTED` are removed.
  `session::rewind_unsupported` and `RpcError::fork_unsupported` now build
  `INVALID_PARAMS` with the reason `rewindUnsupported` or `forkUnsupported`.
- `RpcError::is_rewind_unsupported` and `RpcError::is_fork_unsupported` tell
  those refusals apart.
- `key::FIRST_PROMPT`, `SessionCapabilitiesExt::first_prompt`,
  `SessionNewMeta::prompt` and `NewSessionRequest::with_prompt` are removed.
- `SessionInfoMeta::parent` names the session whose agent started a session
  (**breaking**: a struct literal names the field).
- `SessionInfoMeta::subagent` marks an agent's own sub-agent (**breaking**: a struct
  literal names the field).

## 0.1.0 (wire 0.1.0)

The first release. Every type is new in it.
