# Changelog

## Unreleased

- `pipe::OpenError::Cleartext` is an open that `credential::refuse_cleartext` refused, which read
  as `Failed` before, or as `Unreachable` from a backend that wrapped it so (**breaking**: a match
  on `OpenError` names the variant).
- `Backend::disarm_archive` serves `_sh.uniji/session/disarm_archive`, and by default answers it
  is not served. `features` reads `session.disarmArchive`.
- `Backend::dismiss_attention` serves `_sh.uniji/session/dismiss_attention`, and by default
  answers it is not served. `features` reads `session.dismissAttention`.
- `Origin::local` says a peer came in on a socket of this machine that only its user can open,
  and `Backend::capabilities_for` declares a backend's capabilities by origin.
- `Backend::serves_beside` names the methods of a backend's own that are served alongside the
  connection's other requests, and dropped on a `$/cancel_request`.
- `Backend::generate_title` serves a `session/set_title` with no `title`, and by default refuses
  it as a missing member. `features` reads `session.generateTitle`.
- `Backend::NAME` and `Backend::KIND` are required (**breaking**). With the implementation's
  name as id they make `Backend::identity`, which the handshake lists under
  `sh.uniji/backends` and names on every agent.
  `features::check_backend` checks both against a connected server.
- `air::prompt_suggestions` reads the texts of a `promptSuggestions` payload, or `None` when
  the payload is not that list.
- A pushed `_sh.uniji/session/changed` keeps the turn state its row was built with:
  `state::for_uniji_client` is gone, and `StateFollower` derives no `state_update` from a row
  that states no `state` (**breaking**).
- A connection is sent `session/request_permission`, and `elicitation/create` when it declared
  `elicitation.form`, for each question pending in a session active on it, and a response is
  served as the respond method it stands for; a question that resolves, or a session leaving the
  connection, withdraws its requests with `$/cancel_request` (`questions::Asked`). A backend lists
  a session's pending questions through `Backend::pending_questions`, by default from
  `open_session`.
- A `session/prompt`, `session/set_config_option`, `tool_call/cancel` or `terminal/cancel`
  naming a session not active on the connection is answered `-32002`, and such a
  `session/cancel` is ignored, as ACP has it; a session is active from a `session/new`,
  `session/fork` or `session/resume` on the connection until its close, archive or delete
  there (**breaking**).
- A `session/resume` with no `replayFrom` sends the session's `state_update`, and its
  `usage_update` when there is a reading, before it answers: `replay::Replaying`,
  `replay::current`, `replay::state`, and `Backend::current_state`, which every backend
  implements (**breaking**).
- Serves and reads the `_sh.uniji/` and `sh.uniji/` names, and no longer the `_uniji/` and
  `uniji/` ones (**breaking**).
- `scripted::ScriptedSessions` is gone: the mark is the Uniji daemon's own, and a translator holds
  none (**breaking**).
- `accounts::not_resumable` is gone, and `accounts::subscriptions` declares `topics` alone: a
  subscription replays nothing (**breaking**).
- `_sh.uniji/unsubscribe` is gone from `granted` and the loop, with `AccountsFeed::leave` and
  `Delivery::unsubscribe` (**breaking**).
- The connection loop over WebSocket and byte streams, and the `Backend` trait a
  server answers it through.
- The transports, their framing and the message size limit.
- Device pairing, device tokens, the listener token, and the refusal of a
  credential sent in cleartext.
- The checks on working directories, uploads, rewinds, forks and push URLs.
- The transcript fold, and the presentation of model choices, thinking levels and
  settings.
- The Rust API carries no stability promise; the wire does.
- `state::bound_status`: what a session with an agent bound reads as.
- `granted` names `_sh.uniji/unsubscribe` for both profiles.
- `source::claude_mcp_source` and `source::named_call_source` answer a `ToolCallSource`
  (**breaking**).
- `Backend::accounts` answers `_sh.uniji/account/list`, and a backend that advertises accounts
  is served `_sh.uniji/subscribe` for the `accounts` topic. `Backend::greet` answers the live
  events alone (**breaking**).
- `accounts::Accounts` numbers each change and lists them: `Accounts::list` for
  `Accounts::retained` (**breaking**). `accounts::AccountsFeed` is what one connection hears.
- `granted` withholds `_sh.uniji/account/list` from `trusted`.
- `Backend::push` answers a `PushCapability`, and `Backend::extension` a method the protocol
  does not define, in place of `Backend::push_install` and `Backend::install_push`
  (**breaking**).
- `Backend::prompt` takes the prompt's `PromptDelivery`, and `Backend::steer` and
  `sender::named_on_steer` are gone (**breaking**).
- A `session/prompt`'s `idempotencyKey`: `Backend::submissions` holds a server's keyed
  prompts, each of which reaches `Backend::prompt` once (**breaking**).
