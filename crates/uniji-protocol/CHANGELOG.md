# Changelog

Each release of the `uniji-protocol` crate, newest first. The crate's version is
the wire version it holds, so a break of the Rust API can ship under a patch
number, marked **breaking** on its line. The wire's breaks and additions are
listed by version in the
[protocol changelog](https://github.com/non-identifie/uniji/blob/main/docs/protocol/CHANGELOG.md),
which is their source; an entry here lists what changed in the Rust API.

## Unreleased

- `session::prompt_cursor` and `cursor_prompt` mint and read a prompt's cursor, sent as
  `Event::CursorUpdate`; `ClientRequest::RewindSession` and `Event::SessionRewound` carry ACP's
  `session/rewind` and `session_rewound` (**breaking**: a match on `ClientRequest` or `Event`
  names the variants, and an implementation of `ClientCapabilitiesExt` `declares_rewind`).
- `OpenSessionResponse`, `PageResponse` and `ForkSessionRequest` gain `cursors` and `cursor_id`
  (**breaking**: a struct literal names the field).
- `auth` holds what `_sh.uniji/auth/status`, `_sh.uniji/auth/login`, `_sh.uniji/auth/logout` and
  `_sh.uniji/auth/changed` carry, sent as `ClientRequest::AuthStatus`, `AuthLogin` and
  `AuthLogout`, `Event::AuthChanged` and `Topic::Auth` (**breaking**: a match on
  `ClientRequest` names the variants).
- `question::page_request` builds a URL `elicitation/create` scoped to a client's own request.
- `backend` holds `AdvertisedBackend`, `BackendLink` and `BackendChangedNotification`,
  read with `AgentCapabilitiesExt::backends` and sent as `Event::BackendChanged`
  (**breaking**: a match on `Event` names the variant, and an implementation of the
  trait the method).
- `AdvertisedAgent::backend` is the id of the backend an agent runs on (**breaking**: a
  struct literal names the field).
- `daemon` holds the methods only the Uniji daemon serves, its `trusted` profile and
  its `_meta` members on a session, moved from `uniji-daemon`'s `wire` module.
- `error_code::OVERLOADED` is ACP's `-32004`, an agent at capacity.
- `SessionInfoMeta::background_paused` is how many of `background` are paused
  (**breaking**: a struct literal names the field).
- `SessionFailure::resets_at` is when the limit that refused a turn resets
  (**breaking**: a struct literal names the field).

## 0.1.1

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

## 0.1.0

The first release. Every type is new in it.
