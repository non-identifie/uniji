# Changelog

Each release of the `uniji-protocol` crate, newest first. The crate's version is
the wire version it holds, so a break of the Rust API can ship under a patch
number, marked **breaking** on its line. The wire's breaks and additions are
listed by version in the
[protocol changelog](https://github.com/non-identifie/uniji/blob/main/docs/protocol/CHANGELOG.md),
which is their source; an entry here lists what changed in the Rust API.

## 0.1.2

- `backend::AdvertisedBackend::away` says that a server is down because it is closed (**breaking**: a
  literal names it).
- `RpcError::signed_out` takes its `resource` as an `Option` (**breaking**): `None` for an agent
  signed in where it runs.
- `daemon::DiscoveredServer::address` is an `Option` (**breaking**): `None` for a kind that is
  looked up.
- `daemon::DaemonRequest::ConfigureSelf` sends `_sh.uniji/self/configure`, with
  `ConfigureSelfRequest`, its `OptionChanges` and `ConfigureSelfResponse` (**breaking**: a match
  on `DaemonRequest` names the variant).
- `session::SessionMark::Parked` and `initialize::MarkKind::Parked` are renamed `SetAside`
  (**breaking**), written `set_aside`.
- `credential::CleartextCredential` is `Clone`.
- `ClientRequest::DisarmArchive` carries `session::DisarmArchiveRequest` under
  `key::PENDING_ARCHIVE` and `SessionCapabilitiesExt::pending_archive` (**breaking**: a match on
  `ClientRequest` names the variant). `SessionInfoMeta` gains `pending_archive`, a
  `session::PendingArchive` (**breaking**: a literal names it).
- `ClientRequest::SetParent` carries `session::SetParentRequest` under `key::PARENT` and
  `SessionCapabilitiesExt::set_parent` (**breaking**: a match on `ClientRequest` names the
  variant).
- `ClientRequest::DismissAttention` carries `session::DismissAttentionRequest` under
  `key::ATTENTION` and `SessionCapabilitiesExt::attention` (**breaking**: a match on
  `ClientRequest` names the variant). `SessionInfoMeta` gains `attention`, an
  `AttentionRequest`, `daemon::NeedsUserRequest` gains `details`, and
  `daemon::NeedsUserResponse` gains `dismissed` (**breaking**: a struct literal names each).
- `daemon::DaemonRequest::RunHooks` sends `_sh.uniji/hook/run`, with `RunHooksRequest`,
  `RunHooksResponse`, `HookAnswer`, `HookDecision` and `HookFailure` (**breaking**: a match on
  `DaemonRequest` names the variant).
- `ClientRequest::GenerateTitle` carries `session::GenerateTitleRequest`, a `session/set_title`
  with no `title`, under `key::GENERATE_TITLE` and `SessionCapabilitiesExt::generate_title`
  (**breaking**: a match on `ClientRequest` names the variant). `SessionSetTitleMeta` gains
  `hook` and `propose`, and `daemon::SetSelfTitleRequest::title` is optional (**breaking**).
- `RpcError::title_refused`, `title_superseded`, `session_asleep` and `nothing_to_name` build
  the refusals of a title that could not be generated.
- `RpcError::hooks_not_loaded` builds `-31004` reason `hooksNotLoaded`, for an agent that would
  run none of the hooks declared on tool calls.
- `RpcError::prompt_denied` builds `-32602` reason `promptDenied`, for a prompt a hook refused.
- `RpcError::option_unconfirmed` builds an `optionRefused` carrying `confirm`, and
  `session_options::SetSessionConfigOptionRequestExt` reads and sets it on the set that
  confirms.
- `RpcError::signed_out` builds `-31004` reason `signedOut`, for an agent that needs a sign-in
  to a resource the server holds none for.
- `Event::AgentsChanged` carries `_sh.uniji/agents/changed` with an `AgentList`, under
  `notification::AGENTS_CHANGED` (**breaking**: a match on `Event` names the variant).
- `SessionListResponseMeta` gains `partial_backends`, and `ListSessionsResponse::list_meta`
  reads the whole meta (**breaking**: a struct literal names the field).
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
- `SessionInfoMeta` gains `origin`, a `session::SessionOrigin` with an `OriginKind`
  (**breaking**: a literal names it).
- `session::SideChatRequest` is `SessionForkMeta::side_chat`, set with
  `ForkSessionRequest::with_side_chat`. `ForkCapability` gains `side_chat`, and
  `ForkCapability::carrying` builds one without it. `SessionOrigin` gains `message_id` and
  `selection`, `OriginKind` gains `SideChat`, and `SessionOrigin::side_chat` builds one
  (**breaking**: a literal of `SessionForkMeta`, `ForkCapability` or `SessionOrigin` names the
  new members).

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
