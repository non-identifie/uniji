# Changelog

## Unreleased

- The wire says *agent* where it said *adapter*: the row's, `session/new`'s and `session/options`'s
  `agent`, an account's `agents`, the capabilities `sh.uniji/agents` and `sh.uniji/agentList`
  (`meta::key::AGENTS`, `meta::key::AGENT_LIST`), the method `_sh.uniji/agent/list`
  (`method::LIST_AGENTS`, `ClientRequest::ListAgents`), the refusal reason `unknownAgent`
  (`RpcError::unknown_agent`) and `noDefault`'s `agent` (`NoDefault::Agent`).
  `AdvertisedAdapter` is `AdvertisedAgent`, and `AdapterList` is `AgentList`, holding `agents`
  (**breaking**). The Rust fields keep `adapter` and `adapters`.
- A pushed row states its session's turn state, and omits `state` only when its server does not
  know it. `SessionInfo::pushed_over` takes whether the session is active on the connection,
  where `state_update` carries the turn state instead (**breaking**).
- `question`: a server asks a client ACP's `session/request_permission` and `elicitation/create`,
  built by `question::permission_request` and `question::elicitation_request` with the server's
  id under the new `meta::key::PERMISSION` and `meta::key::ELICITATION`, and read back by
  `question::permission_id` and `question::elicitation_id`. `Question::answer` turns a client's
  response into the respond request it stands for, and `question::CANCEL_REQUEST` names ACP's
  `$/cancel_request`. `ClientCapabilitiesExt::declares_forms` reads `elicitation.form`, which
  `InitializeRequest::uniji_client` now declares, and `ActiveSessions::sessions` lists a
  connection's active sessions.
- `active::ActiveSessions`: the sessions active on one connection, as ACP's session lifecycle
  has them, with the refusal of a session-scoped request naming another
  (`RpcError::inactive_session`) and the `session/cancel` it ignores.
- The row's `status` is `state`, ACP's name for it, as `SessionInfoMeta::state` and
  `OpenSessionResponse::state`, and its type is `SessionState`, where it was `SessionStatus`.
  `state_update`'s value, which was `SessionState`, is `TurnState` (**breaking**).
- `session/new` takes `unattended`, `SessionNewMeta::unattended` with
  `NewSessionRequest::with_unattended` and `SessionNewMeta::is_unattended`, and the row reads it
  back as `SessionInfoMeta::unattended`. An unattended session never pushes `finished`
  (**breaking**: a struct literal names the field).
- `EntryBody::SessionMessage` holds ACP v2's `session_message`, a message another session sent,
  growing by `session_message_chunk`; `EntryBody::is_prompt` answers for it and for a
  `user_message` (**breaking**: a match over `EntryBody` names the variant).
- `sh.uniji/message`'s `sender` is gone, with `entry::Sender`, `entry::mark_sender`,
  `entry::sender` and `MessageMeta::sender`: a message another session sent is its
  `session_message`, whose `senderSessionId` names that session (**breaking**).
- `prompt::STOP_INTERRUPTED` is gone, with the stop reason `_sh.uniji/interrupted`: a turn a
  restart cut off ends `cancelled`, `prompt::STOP_CANCELLED` (**breaking**).
- Every method, notification, value, `_meta` key and capability of Uniji's is `_sh.uniji/<name>` or
  `sh.uniji/<name>`, the reverse-DNS form of `uniji.sh`, where it was `_uniji/<name>` or
  `uniji/<name>`. No old name is accepted (**breaking**).
- `scripted` is gone from the row and from `session/new`, with `SessionInfoMeta::scripted`,
  `SessionNewMeta::scripted`, `SessionNewMeta::is_scripted` and
  `NewSessionRequest::with_scripted`: only one server's command line read it, and that server
  now marks it under a key of its own (**breaking**).
- `Sender::review` is gone, with `ReviewSender` and `ReviewId`: a review submission's marker
  belongs to the review extension, which records it under its own `_meta` key.
  `entry::with_meta_keys` puts such keys on a message beside `sh.uniji/message` (**breaking**).
- The row's `bot` is gone, with `SessionInfoMeta::bot`, `Bot` and `RpcError::session_is_bot`: a
  bot's chat is one product's concept, marked under its own `_meta` key by the server that has
  bots (**breaking**).
- `SessionInfo::extensions` keeps the row's `_meta` keys beside `sh.uniji/session` as they come,
  read and written with `SessionInfo::extension` and `SessionInfo::set_extension`; a row no
  longer drops them (**breaking**: a struct literal names the field).
- `_sh.uniji/self/archive`, `_sh.uniji/self/needs_user`, `_sh.uniji/self/set_title` and `_sh.uniji/self/fork`
  are gone, with `method::SELF_*`, `ArchiveSelfRequest`, `ArchiveSelfResponse`,
  `ArchiveSelfOutcome`, `NeedsUserRequest`, `NeedsUserResponse`, `SetSelfTitleRequest`,
  `ForkSelfRequest`, their `ClientRequest` variants, `key::SESSION_TOOLS` and
  `AgentCapabilitiesExt::session_tools`: no client called them, and they are one server's
  channel to its own tools. The row's `needsUser` stays (**breaking**).
- `Profile` is gone, with `InitializeRequestMeta::profile`, `InitializeResponseMeta::profile`,
  `InitializeRequestExt::profile_or_client` and `RpcError::method_not_granted`;
  `InitializeRequestExt::uniji_client` takes no profile. Every peer is a client, and a server
  may read a member of its own beside the protocol's. `METHOD_NOT_GRANTED` stays
  (**breaking**).
- `_sh.uniji/shutdown` is gone, with `method::SHUTDOWN`, `ShutdownResponse`,
  `ClientRequest::Shutdown`, `key::SHUTDOWN` and `AgentCapabilitiesExt::shutdown`: no client
  called it (**breaking**).
- `_sh.uniji/subscribe` replays nothing: `SubscribeRequest::since_seq`, `SubscribeResponse::replayed`
  and `SubscribeResponse::gap` are gone, with `Gap`, `GapReason`, `RESUME_WINDOW` and
  `Topic::is_resumable`, and `sh.uniji/subscriptions` lists `topics` alone, without `resume` or
  `window`. No client sent `sinceSeq`; a client re-reads a snapshot and reconciles it by
  `sh.uniji/seq` (**breaking**).
- `Event::is_replayable` is `Event::is_recorded` (**breaking**).
- `_sh.uniji/unsubscribe` is gone, with `method::UNSUBSCRIBE`, `UnsubscribeRequest`,
  `UnsubscribeResponse` and `ClientRequest::Unsubscribe`: no client called it, and a
  connection drops its topics by closing (**breaking**).
- The row's `lastActivityAt` is gone, with `SessionInfoMeta::last_activity_at`: a reader takes
  ACP's `updatedAt`, which says the same (**breaking**).
- The row's `archiveArmed` is gone, with `SessionInfoMeta::archive_armed`: no client read it,
  and the server keeps whether a session is armed to itself (**breaking**).
- `sh.uniji/choice`'s `noLevel` is gone, with `ChoiceMeta::no_level`, `names_no_level` and
  `marked_no_level`: no client read it (**breaking**).
- The `sh.uniji/entryKinds` capability is gone, with `key::ENTRY_KINDS` and
  `AgentCapabilitiesExt::entry_kinds`: a client reads a kind it does not know as
  `_sh.uniji/unknown` (**breaking**). `entry::ENTRY_KINDS` stays.
- The `sh.uniji/fileLinks` capability is gone, with `key::FILE_LINKS`: a message's `links` is an
  addition a client that reads none ignores, so nothing announces it (**breaking**).
- `_sh.uniji/push/unregister` is gone, with `method::PUSH_UNREGISTER`, `PushUnregisterRequest`,
  `PushUnregisterResponse` and `ClientRequest::PushUnregister`: a client unregisters at the
  push service, whose `410` drops the binding (**breaking**).
- `_sh.uniji/session/lost` is gone, with `notification::SESSION_LOST`, `SessionLostNotification`
  and `Event::SessionLost`: the row's `_sh.uniji/lost` status says it, its `lastError` carries
  why, and the turn's `idle` `state_update` ends it (**breaking**).
- `initialize::InitializeRequestExt::declares_uniji`: whether an `initialize` carries a
  `sh.uniji/initialize` that decodes. A connection whose `initialize` does not is an ACP
  client, and receives only the sessions it creates, forks or resumes there, until it
  closes them (**breaking** for a client that sent a bare `initialize` and read every
  session).
- `initialize::SessionForkCapabilities`: a server that implements `session/fork` declares
  `capabilities.session.fork`; a session's `controls.fork` still grants.
- The JSON-RPC 2.0 envelope and the error codes of the Uniji protocol.
- The `sh.uniji/` keys under ACP's `_meta`, and the helpers that read and write them.
- `initialize` and its capabilities, with Uniji's members under `_meta`.
- `meta::member`, which reads one member of a `sh.uniji/` object on its own.
- `session::TITLE_LIMIT`: the most characters `session/set_title` accepts.
- `meta.json` lists each `sh.uniji/` key in `meta_keys`.
- The method set: `method` and `notification` name each method and notification,
  and the params and results of the session, prompt and subscription methods sit
  in `session`, `prompt`, `sequence` and `entry`.
- `session_options`: ACP's session config options, the `sh.uniji/choice` marks and
  `readings`.
- `request::ClientRequest` and `event::Event`: a request and a server's push,
  typed by their method, with the envelope each goes out as and the decoding of
  a notification back into an event.
- `event::ExtensionEvent` carries a notification under a method outside the set;
  one naming no session is on no topic.
- The package ships the canonical frames under `frames/`, beside the schema.
- `meta.json` names each `meta_keys` entry by `name`.
- The Rust API carries no stability promise; the wire does.
- `SessionNewMeta::scripted` and `SessionInfoMeta::scripted`: a session a program
  started, and its row saying so.
- `prompt::name_sender` and `prompt::named_sender` read and write the sending session
  under a prompt's `sh.uniji/message`; `SteerRequest::sender` carries it on a steer
  (**breaking**: `SteerRequest` gains a field).
- `session::generated_title`, `session::is_generated_title` and
  `key::SESSION_SET_TITLE` mark a title the session generated for itself.
- `method::SELF_SET_TITLE` and `method::SELF_FORK`, with `SetSelfTitleRequest` and
  `ForkSelfRequest`: the session a token is bound to titles or forks itself.
- The schema requires what the pages require (**breaking**): a snapshot's
  `pendingPermissions`, `pendingElicitations`, `status` and `seq`, a page's `seq`,
  and every member of a row a server always sends. `session::DEFAULT_ADAPTER` is gone.
- An entry's `id` is required and at least 1, in a snapshot and live (**breaking**); an
  `OpenSessionResponse` or `PageResponse` drops an entry without one, alone.
- A known entry kind whose body does not decode reads as `EntryBody::Unknown`.
- `RewindDuringTurn::Other` and `PushEvent::Other` keep a value this version does not know
  (**breaking**: neither enum is `Copy`).
- `push::PushRegisterResponse` carries the events bound; `PushResponse` is
  `PushUnregisterResponse` (**breaking**).
- An account's unknown members, and a bot's absent `avatar`, are omitted rather than `null`
  (**breaking**).
- A row's `closedAt` is `archivedAt`: `SessionInfoMeta::archived_at` (**breaking**).
- `session/list` filters with ACP's `archived`, `exclude`, `only` or `include`, at the root of
  its params, and absent lists the sessions not archived; another value is refused. Uniji's
  `filter` under `_meta["sh.uniji/sessionList"]` is gone, and `session::SessionArchiveFilter` is
  ACP's type. `ListSessionsRequestExt::archived_if_served` sets it only for a server that
  advertises `session.archive` (**breaking**).
- A row's `turnCapabilities` is `controls`, a `SessionControls` (**breaking**).
- `_sh.uniji/session/adapter_exited` is `_sh.uniji/session/lost`: `notification::SESSION_LOST`,
  `Event::SessionLost`, `SessionLostNotification` (**breaking**).
- The reasons `unknownAgent` and `backendFailed` are `unknownAdapter` and `agentFailed`, and
  `noDefault`'s `what` is `adapter` for `agent` (**breaking**).
- `_sh.uniji/session/open` answers `status`, the session's whole status, for `running`
  (**breaking**). `SessionStatus::has_turn` says whether a turn is in flight.
- The stop reason `_interrupted` is `_sh.uniji/interrupted` (**breaking**).
- An agent's methods on its own session are `_sh.uniji/self/archive`, `_sh.uniji/self/needs_user`,
  `_sh.uniji/self/set_title` and `_sh.uniji/self/fork`: `method::SELF_ARCHIVE` and
  `method::SELF_NEEDS_USER` join the two above (**breaking**).
- `ArchiveSelfRequest` carries its token alone, and `ArchiveSelfResponse` an
  `ArchiveSelfOutcome` of `armed` or `archived` for the bool `armed` (**breaking**).
- Every `sh.uniji/` key is `camelCase`: `sh.uniji/sessionNew`, `sh.uniji/sessionList`,
  `sh.uniji/sessionFork`, `sh.uniji/sessionOptions`, `sh.uniji/sessionSetTitle` and `sh.uniji/toolCall`.
  `sh.uniji/diff` is `sh.uniji/diffChange`, after the ACP type it sits on: `key::DIFF_CHANGE`,
  `DiffChangeMeta` (**breaking**).
- A tool call's role `notice` is `task_report` (**breaking**).
- An elicitation's `deadlineMs` is `deadlineAt`, and a usage window's `durationMs` is
  `duration` (**breaking**).
- The push event `needs_you` is `needsUser`: `PushEvent::NeedsUser` (**breaking**).
- `_sh.uniji/account/usage_update` is `_sh.uniji/account/changed`: `notification::ACCOUNT_CHANGED`,
  `Event::AccountChanged`, `AccountChangedNotification`. An account's `id` is `accountId`, and
  its `adapters` names the adapters it covers, apart from its `provider` (**breaking**).
- A directory entry's `isDirectory` is `browsable` (**breaking**), and a listing may say it is
  `truncated`.
- Every sequenced notification carries its `seq` and `topic` in `_meta["sh.uniji/seq"]`, and its
  schema declares it: `key::SEQ`, `SeqMeta`, `SequencedMeta`, `Sequenced`. `sh.uniji/update`,
  `UpdateMeta`, `SEQ_KEY` and `TOPIC_KEY` are gone (**breaking**).
- `sh.uniji/entry` carries an `op` of `add`, `append` or `patch`: `EntryOp`. `EntryMeta::whole`,
  `EntryMeta::mutation` and `EntryMeta::is_whole` are `add`, `append` and `patch`
  (**breaking**).
- `SubscribeResponse::gap` is a `Gap`, whose `reason` is one of four and open (**breaking**).
- `_sh.uniji/unsubscribe`: `method::UNSUBSCRIBE`, `UnsubscribeRequest`, `UnsubscribeResponse` and
  `ClientRequest::Unsubscribe`.
- `error_code::TURN_RUNNING` (-31020) and `RpcError::turn_running`: a rewind refused while a
  turn runs answers it, for `INVALID_REQUEST` (**breaking**).
- The reason `unanswered`, under -31004, says a request was sent and never answered:
  `RpcError::unanswered`. A steer and a rewind answer it for `unreachable` (**breaking**).
- The reasons `sessionArchived` and `sessionIsBot`: `RpcError::session_archived` and
  `RpcError::session_is_bot`.
- `SteerResponse::message_id` names the entry a steered message was recorded as, and
  `SteerRequest::sender` is a `SenderRef`, a `sessionId` alone (**breaking**).
- `session/fork` takes `configOptions` and a preferred `history`, and answers `configOptions`,
  `availableCommands` and the `history` it carries: `ForkSessionRequest::config_options`,
  `SessionForkMeta::history`, `SessionForkResponseMeta`, `session::forked` and
  `session::fork_history` (**breaking**: `ForkSessionRequest` gains a field).
- `RpcError::no_commits` and `RpcError::worktree_failed`: a worktree refused of a repository
  with no commit, and one that could not be made.
- `_sh.uniji/server/stopping`: `notification::SERVER_STOPPING`, `ServerStoppingNotification` and
  `Event::ServerStopping` (**breaking**: `Event` gains a variant).
- `EntryBody::append` takes the chunk's `ChunkTarget` and refuses another kind's chunk or
  another item's; `EntryBody::grow` is what a server appends with. A patch of a plan names its
  `planId`, and one that does not is refused (**breaking**).
- `UnknownBody::update` is always present, `null` when what was received was not kept
  (**breaking**).
- `tool_call`: a call's `source`, `role` and `steps` are `ToolCallSource`, `ToolCallRole` and
  `ToolCallStep`, tagged and open, for untyped values. `ToolCallMeta` is there, for `entry`
  (**breaking**).
- `sh.uniji/option`'s `readOnly` marks an option the session cannot change, which keeps its type,
  and `sh.uniji/choice`'s `noLevel` the choice of a `thought_level` select that names no level:
  `OptionMeta`, `is_read_only`, `marked_read_only`, `names_no_level`, `marked_no_level`
  (**breaking**: `ChoiceMeta` gains a field).
- `sh.uniji/fetch` has `paths` when a fetch reads a file in a browsable root by its path:
  `FetchCapability::paths`, `FetchPathsCapability`, `FetchCapability::links`,
  `FetchCapability::with_paths` (**breaking**: `FetchCapability` gains a field).
- `_sh.uniji/account/list`: `method::LIST_ACCOUNTS`, `AccountListResponse` and
  `ClientRequest::ListAccounts`. `_sh.uniji/account/changed` and `_sh.uniji/account/removed` are
  sequenced on `accounts`, and reach only a connection subscribed to it (**breaking**).
- `_sh.uniji/client/presence` sends `sinceActivity`, a duration, for `lastActivityAt`, and a
  visible client sends one within `push::MAX_PRESENCE_INTERVAL`
  (**breaking**: `ClientPresenceNotification::since_activity`).
- `sh.uniji/push` carries the server's bounds: `initialize::PushCapability`, which
  `AgentCapabilitiesExt::push` answers (**breaking**).
- A refused `_sh.uniji/push/register` says why: `tooLarge` of a `pushUrl` or a `sendToken`
  (`TooLargeOf::PushUrl`, `TooLargeOf::SendToken`), `tooManyBindings` and `accessRevoked`
  (`RpcError::too_many_bindings`, `RpcError::access_revoked`).
- `_sh.uniji/push/install` and `sh.uniji/pushInstall` are no longer the protocol's:
  `method::PUSH_INSTALL`, `key::PUSH_INSTALL`, `PushInstallRequest` and
  `PushInstallResponse` are gone (**breaking**).
- A steer is a `session/prompt` under `key::PROMPT`: `PromptDelivery`, `PromptMeta`,
  `PromptRequestExt::steering` and `PromptRequestExt::delivery`. `method::STEER`,
  `ClientRequest::Steer`, `SteerRequest`, `SteerResponse`, `SteerOutcome` and `SenderRef` are
  gone (**breaking**).
- The reason `steeringUnsupported`, under -32602, replaces the code -31012:
  `RpcError::steering_unsupported` answers it, and `error_code::STEERING_UNSUPPORTED` is gone
  (**breaking**).
- `prompt::IdempotencyKey`, ACP's.
- `RequestId::Null` is gone: a message with a `method` and an `id` of `null` does not decode, and a
  response's `null` id still reads as none (**breaking**).
- `event::Event::PlanRemoved` and `entry::PlanRemovedNotification`: ACP's `plan_removed`,
  sent live after a removed plan's entry is patched empty, with no `sh.uniji/entry` and no
  `sh.uniji/seq` (**breaking**: `Event` gains a variant).
