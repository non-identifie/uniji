# ACP, method by method

What the Uniji protocol does with each part of ACP v2, every method a client
calls with its gate, and what the protocol adds.
[overview.md](./overview.md#what-uniji-adds) says what the additions are for.

## The superset

One row per ACP v2 method or concept, marked:

- **carried**: ACP's name, params, logic and result, unchanged;
- **extended**: ACP's, with Uniji's members, values or behaviour beside it,
  so every answer is still a valid ACP answer;
- **diverged**: Uniji serves the concept in a shape of its own, listed in
  [departures.md](./departures.md) with the reason it stands;
- **absent**: not served.

*Unstable* marks what ACP's schema still gates as unstable.

| ACP v2 | Mark | The Uniji protocol | Page |
| --- | --- | --- | --- |
| `initialize` | extended | The Uniji protocol's `version` in `_meta["sh.uniji/initialize"]`, Uniji's capabilities in `capabilities._meta` | [initialization.md](./initialization.md) |
| A repeated `initialize` | carried | Taken until the first other request, the latest in effect, then refused `-32600` | [initialization.md](./initialization.md#repeating-initialize) |
| `auth/login`, `auth/logout`, `auth/status` | absent | They name no agent, and a server runs several: `_sh.uniji/auth/*` stands in for them. `-32000` is only relayed, and an agent's `auth/status_update` reaches a client as `_sh.uniji/auth/changed`, and as a `notice` once signed out | [accounts.md](./accounts.md), [errors.md](./errors.md) |
| `session/new` | extended | `cwd` optional ([D1](./departures.md#d1)); `mcpServers` and `additionalDirectories` passed to the session's agent, or refused; `systemPrompt` passed to the session's agent, or refused; ACP's `configOptions`, and Uniji's agent, worktree, `notify` and `startKey` under `_meta` | [session-setup.md](./session-setup.md#creating-a-session) |
| `session/options` | extended | ACP's request; `cwd` optional ([D1](./departures.md#d1)); `additionalDirectories` passed to the agent, or refused; Uniji's agent and starting values under `_meta` | [session-config-options.md](./session-config-options.md#before-a-session-exists) |
| `session/list` | extended | ACP's unstable `archived`; Uniji's `reread` under `_meta`, and the snapshot's `seq` and `partial`; one page | [session-setup.md](./session-setup.md#listing-sessions) |
| `SessionInfo` | extended | The session row: Uniji's members under `_meta["sh.uniji/session"]`, which is required, `title` never null; `cwd` nullable ([D1](./departures.md#d1)) | [session-state.md](./session-state.md#the-row) |
| `session/resume` | extended | Makes the session active on the connection and binds no agent; an archived session is refused; `replayFrom: {type: "start"}` for any connection; a `systemPrompt` replaces the session's, refused for a bound session holding another | [session-setup.md](./session-setup.md#resuming-a-session) |
| `session/close` | carried | Stops the agent; the session stays listed. Closing an unbound session answers `{}`. Ends the session's activity, and an ACP client's delivery of it, on its connection | [session-setup.md](./session-setup.md#closing-a-session) |
| `session/archive`, `session/unarchive` | extended | ACP's unstable requests. Archiving closes the session and files it, marked by `archivedAt`; unarchiving does not bind the agent. The archived state persists across a restart | [session-setup.md](./session-setup.md#archiving-a-session) |
| `session/set_title` | extended | ACP's request; answers the stored title. With no `title`, generates one ([D5](./departures.md#d5)); Uniji's `generated` and `hook` under `_meta` | [session-setup.md](./session-setup.md#setting-a-sessions-title) |
| `session/delete` | carried | Closes an active session first, as ACP requires | [session-setup.md](./session-setup.md#deleting-a-session) |
| `session/rewind` | extended | ACP's unstable request, with Uniji's `mode` under `_meta`; granted per cursor | [rewind.md](./rewind.md#sessionrewind) |
| `session/fork` | extended | ACP's unstable request, at an unstable cursor, with Uniji's `messageId`, `prompt` and `history` under `_meta`; granted per session; without a `systemPrompt`, the source's | [fork.md](./fork.md) |
| `session/prompt` | extended | Answers `{messageId}` on insertion, and a retry under its `idempotencyKey` with the same one. Uniji's `delivery` and `sender` under `_meta` | [prompt-turn.md](./prompt-turn.md) |
| `session/cancel` | carried | ACP's notification, never answered; queued prompts survive it ([D2](./departures.md#d2)) | [cancellation.md](./cancellation.md) |
| `$/cancel_request` | carried | From a client, withdraws a queued `session/prompt`; from the server, a question request that resolved | [cancellation.md](./cancellation.md#withdrawing-a-queued-prompt), [permissions.md](./permissions.md#asking-every-connection) |
| `session/set_config_option` | carried | | [session-config-options.md](./session-config-options.md) |
| `session/status` | absent | ACP's unstable request, whether the agent has a session in memory. `session/list` and `_sh.uniji/session/open` answer the session state without binding an agent | [session-state.md](./session-state.md#where-a-client-reads-it) |
| `session/update` | extended | Sent, as ACP has it, to every connection the session is active on. Uniji's entry envelope and sequencing ride in `_meta` | [subscriptions.md](./subscriptions.md#a-session-active-on-a-connection) |
| `user_message`, `agent_message`, `agent_thought`, `tool_call_update`, `plan_update`, `terminal_update`, `compaction_update`, and the chunk of each | extended | ACP's items, each an entry of the transcript, with Uniji's envelope in the notification's `_meta["sh.uniji/entry"]` | [transcript.md](./transcript.md#entry-kinds) |
| `plan_removed` | carried | Sent live after the plan's entry is patched to hold no items; never recorded | [transcript.md](./transcript.md#plan_update) |
| `replay_complete` | carried | Sent once after each `replayFrom` replay, before the session's state | [session-setup.md](./session-setup.md#resuming-a-session) |
| `subagent_update` | absent | A sub-agent is a session of its own on the `sessions` topic, marked `subagent`, rather than an update on its parent | [session-state.md](./session-state.md#sub-agent) |
| `session_message`, `session_message_chunk` | extended | An entry of the receiving session's transcript: a prompt another session's agent sent, or the delegation a sub-agent's session opens on | [transcript.md](./transcript.md#messages-from-another-session) |
| `ToolCallContent::session` | carried | Names a sub-agent's session on the `think` call that delegated to it | [tool-calls.md](./tool-calls.md#what-each-kind-carries) |
| `cursor_update` | extended | ACP's unstable update, before each prompt a fork or a rewind can cut at; the modes a rewind serves under `_meta` | [rewind.md](./rewind.md#cursors) |
| `session_rewound` | carried | ACP's unstable update, sent to a client declaring `session.rewind` | [rewind.md](./rewind.md#sessionrewind) |
| `config_option_update` | carried | Relayed unchanged | [session-config-options.md](./session-config-options.md) |
| `session_info_update` | absent | Not sent: the row travels whole as `_sh.uniji/session/changed`, an extension | [session-state.md](./session-state.md) |
| `StateUpdate` | carried | A bound session's turn state; ACP's `unknown` is never sent. `_sh.uniji/asleep` and `_sh.uniji/lost`, for a session with no agent bound, are values of the row's `state` and never ride a `state_update` | [session-state.md](./session-state.md#where-a-client-reads-it) |
| `StopReason` | carried | A turn a restart cut off ends `cancelled`; a failed turn ends `error` | [prompt-turn.md](./prompt-turn.md#stop-reasons) |
| Work the agent starts on its own | carried | A turn, with a prompted turn's lifecycle; a cancelled one ends `cancelled` | [prompt-turn.md](./prompt-turn.md#a-turn-the-agent-starts-on-its-own) |
| `usage_update` | extended | `usage` on the session row's `_meta["sh.uniji/session"]`, under ACP's `used` and `size`, with `measuredAt` beside them; each new reading also as ACP's update, with `measuredAt` under its `_meta["sh.uniji/usage"]` | [session-state.md](./session-state.md#usage) |
| `available_commands_update` | carried | Relayed unchanged | [session-setup.md](./session-setup.md#creating-a-session) |
| `notice` | carried | Relayed live, never recorded | [prompt-turn.md](./prompt-turn.md#notices) |
| `prompt_suggestions_update` | carried | ACP's unstable update, sent to a client declaring `session.promptSuggestions` | [prompt-turn.md](./prompt-turn.md#prompt-suggestions) |
| `tool_call/cancel` | carried | ACP v2's request; granted per call by its `capabilities.cancel` | [tool-calls.md](./tool-calls.md#background-work) |
| `terminal/cancel` | carried | ACP v2's request; granted per terminal by its `terminal_update`'s `capabilities.cancel` | [tool-calls.md](./tool-calls.md#cancelling-a-terminal) |
| `session/request_permission` | extended | Sent to every connection where the session is active, the first answer winning and the rest withdrawn with `$/cancel_request`; the server's `permissionId` under `_meta` | [permissions.md](./permissions.md#asking-every-connection) |
| `elicitation/create`, `elicitation/complete` | extended | `elicitation/create` as a permission is sent, a form to a connection declaring `elicitation.form` and a URL to one declaring `elicitation.url`, under the server's id; `elicitation/complete` goes to the connections a URL was sent to | [elicitation.md](./elicitation.md#asking-every-connection) |
| `PromptCapabilities`, `ContentBlock` | carried | v2's; each session's own on its row | [prompt-turn.md](./prompt-turn.md#sending-a-prompt) |
| Error codes | extended | ACP's codes for ACP's meanings; Uniji's own outside the two ranges ACP reserves | [errors.md](./errors.md) |
| Capabilities | extended | Uniji's in the `_meta` of the object they extend | [initialization.md](./initialization.md#capabilities) |
| Request ids | carried | A string or an integer; `null` is refused, as ACP v2 refuses it, though v1 allowed it | [transports.md](./transports.md#the-envelope) |
| JSON-RPC batches | carried | Refused, as ACP refuses them | [transports.md](./transports.md#batches) |
| `_meta` | carried | One `sh.uniji/<type>` key per ACP type Uniji extends, such as `sh.uniji/toolCall` | [extensibility.md](./extensibility.md) |
| `mcp/message`, `providers/*`, `proxy/*` | absent | Unstable in ACP | |

## Methods

Every method and notification a client sends. *Gate* names what decides
whether a call is taken; *If absent* is what a client that calls anyway gets
when the gate is shut. A gate that is a server capability removes the method
from the connection, so the call is `METHOD_NOT_FOUND` (`-32601`); a gate on a
session, a call or a terminal leaves the method in place, and a call it shuts
is refused with the code given ([errors.md](./errors.md)). Which of them a
server MUST serve is in [conformance.md](./conformance.md#methods-a-server-serves).

| Method | Gate | If absent | Page |
| --- | --- | --- | --- |
| `initialize` | none | | [initialization.md](./initialization.md) |
| `session/new` | none | | [session-setup.md](./session-setup.md#creating-a-session) |
| `session/list` | none: baseline in ACP v2 | | [session-setup.md](./session-setup.md#listing-sessions) |
| `session/resume` | none: baseline in ACP v2 | | [session-setup.md](./session-setup.md#resuming-a-session) |
| `session/close` | none: baseline in ACP v2 | | [session-setup.md](./session-setup.md#closing-a-session) |
| `session/delete` | `capabilities.session.delete` | `METHOD_NOT_FOUND` | [session-setup.md](./session-setup.md#deleting-a-session) |
| `session/archive` | `capabilities.session.archive` | `METHOD_NOT_FOUND` | [session-setup.md](./session-setup.md#archiving-a-session) |
| `session/unarchive` | `capabilities.session.archive` | `METHOD_NOT_FOUND` | [session-setup.md](./session-setup.md#archiving-a-session) |
| `session/set_title` | `capabilities.session.title` | `METHOD_NOT_FOUND` | [session-setup.md](./session-setup.md#setting-a-sessions-title) |
| `session/options` | `capabilities.session.options` | `METHOD_NOT_FOUND` | [session-config-options.md](./session-config-options.md#before-a-session-exists) |
| `session/fork` | `capabilities.session.fork`, then the session's `capabilities.fork` | `METHOD_NOT_FOUND`, then `INVALID_PARAMS`, reason `forkUnsupported` | [fork.md](./fork.md) |
| `session/rewind` | The cursor's `capabilities.rewind` | `INVALID_PARAMS`, reason `noForkPoint` or `rewindUnsupported` | [rewind.md](./rewind.md#sessionrewind) |
| `session/prompt` | none; a steer, the session's `capabilities.steer` | A steer: `INVALID_PARAMS`, reason `steeringUnsupported` | [prompt-turn.md](./prompt-turn.md), [steering.md](./steering.md) |
| `session/cancel` | The session's `capabilities.cancel` | Nothing changes: ACP's notification, never answered | [cancellation.md](./cancellation.md) |
| `session/set_config_option` | none | | [session-config-options.md](./session-config-options.md) |
| `$/cancel_request` | none | Ignored, except on a `session/prompt` not yet handed to the agent, which is withdrawn | [cancellation.md](./cancellation.md#withdrawing-a-queued-prompt) |
| `tool_call/cancel` | The call's `capabilities.cancel` | `INVALID_PARAMS` (`-32602`) | [tool-calls.md](./tool-calls.md#background-work) |
| `terminal/cancel` | The terminal's `capabilities.cancel` | `INVALID_PARAMS` (`-32602`) | [tool-calls.md](./tool-calls.md#cancelling-a-terminal) |
| `_sh.uniji/session/open` | none | | [session-setup.md](./session-setup.md#opening-a-session) |
| `_sh.uniji/session/mark_read` | none | A server that tracks no read state answers `{}` | [session-setup.md](./session-setup.md#marking-a-session-read) |
| `_sh.uniji/session/page` | `sh.uniji/page` | `METHOD_NOT_FOUND`; `limit` on an open is ignored | [session-setup.md](./session-setup.md#paging-a-transcript) |
| `session/archive`'s `force` | `sh.uniji/archiveForce` | `force` is ignored | [session-setup.md](./session-setup.md#a-guarded-archive) |
| `session/set_title` with no `title` | `sh.uniji/generateTitle` | `INVALID_PARAMS` | [session-setup.md](./session-setup.md#asking-for-a-title) |
| `_sh.uniji/session/set_mark` | `sh.uniji/mark` | `METHOD_NOT_FOUND`; a mark not listed, `INVALID_PARAMS` | [session-setup.md](./session-setup.md#pinning-or-setting-aside-a-session) |
| `_sh.uniji/session/set_parent` | `sh.uniji/parent` | `METHOD_NOT_FOUND` | [session-setup.md](./session-setup.md#moving-a-session) |
| `_sh.uniji/session/detach` | The row's `sideChat.detachable` | `INVALID_PARAMS`, reason `notDetachable`; `METHOD_NOT_FOUND` from a server that ties none | [session-setup.md](./session-setup.md#detaching-a-side-chat) |
| `_sh.uniji/session/dismiss_attention` | `sh.uniji/attention` | `METHOD_NOT_FOUND` | [session-setup.md](./session-setup.md#dismissing-a-request) |
| `_sh.uniji/session/disarm_archive` | `sh.uniji/pendingArchive` | `METHOD_NOT_FOUND` | [session-setup.md](./session-setup.md#keeping-an-armed-session) |
| `_sh.uniji/session/diff` | `sh.uniji/diff` | `METHOD_NOT_FOUND` | [session-diff.md](./session-diff.md) |
| `_sh.uniji/session/references` | `sh.uniji/references` | `METHOD_NOT_FOUND` | [session-references.md](./session-references.md) |
| `_sh.uniji/session/explain` | The session's `capabilities.explain` | `INVALID_PARAMS`, reason `explainUnsupported` | [tool-calls.md](./tool-calls.md#explaining-a-command) |
| `_sh.uniji/session/rewind` | The session's `capabilities.rewind` | `INVALID_PARAMS`, reason `rewindUnsupported` | [rewind.md](./rewind.md) |
| `_sh.uniji/permission/respond` | none | | [permissions.md](./permissions.md) |
| `_sh.uniji/elicitation/respond` | none | | [elicitation.md](./elicitation.md) |
| `_sh.uniji/agent/list` | `sh.uniji/agentList` | `METHOD_NOT_FOUND` | [initialization.md](./initialization.md#the-servers-capabilities) |
| `_sh.uniji/subscribe` | `sh.uniji/subscriptions` | `METHOD_NOT_FOUND`; every event reaches every Uniji client | [subscriptions.md](./subscriptions.md) |
| `_sh.uniji/file/upload` | `sh.uniji/upload` | `METHOD_NOT_FOUND` | [files.md](./files.md) |
| `_sh.uniji/file/fetch` | `sh.uniji/fetch` | `METHOD_NOT_FOUND` | [files.md](./files.md) |
| `_sh.uniji/account/list` | `sh.uniji/accounts` | `METHOD_NOT_FOUND` | [accounts.md](./accounts.md) |
| `_sh.uniji/auth/status` | `sh.uniji/auth` | `METHOD_NOT_FOUND` | [accounts.md](./accounts.md#_shunijiauthstatus) |
| `_sh.uniji/auth/login` | `sh.uniji/auth` | `METHOD_NOT_FOUND` | [accounts.md](./accounts.md#_shunijiauthlogin) |
| `_sh.uniji/auth/logout` | `sh.uniji/auth`, then the agent's `signOut` | `METHOD_NOT_FOUND` | [accounts.md](./accounts.md#_shunijiauthlogout) |
| `_sh.uniji/directory/list` | `sh.uniji/directories` | `METHOD_NOT_FOUND` | [directories.md](./directories.md) |
| `_sh.uniji/push/register` | `sh.uniji/push` | `METHOD_NOT_FOUND` | [push.md](./push.md) |
| `_sh.uniji/client/presence` | `sh.uniji/push` | Ignored: a client's notification, never answered | [push.md](./push.md) |

## Uniji's additions

Uniji's own methods, notifications and members, and the capability that gates
each one:

| Addition | What it adds | Gate | Page |
| --- | --- | --- | --- |
| `_sh.uniji/session/open` | Reads a session's snapshot without binding an agent | none | [session-setup.md](./session-setup.md#opening-a-session) |
| `_sh.uniji/session/mark_read` | Clears the row's `unreadSince` for every client | none | [session-setup.md](./session-setup.md#marking-a-session-read) |
| `_sh.uniji/session/set_mark`, the row's `mark` | Pins a session or sets it aside for every client | `sh.uniji/mark` | [session-setup.md](./session-setup.md#pinning-or-setting-aside-a-session) |
| `_sh.uniji/session/set_parent`, the row's `parent` and `origin` | Moves a session under another one for every client, and says where it came from | `sh.uniji/parent` for the move; none for the row | [session-setup.md](./session-setup.md#moving-a-session) |
| `_sh.uniji/session/detach`, the row's `sideChat` | Ties a side chat to its parent, and ends the tie | the row's `sideChat.detachable` | [session-setup.md](./session-setup.md#detaching-a-side-chat) |
| The row's `background`, `backgroundPaused` and `unreadSince` | Background work still live, how much of it is paused, and the earliest unread turn end | none; absent where unobserved | [session-state.md](./session-state.md#background-and-unread) |
| `session/prompt`'s `_meta["sh.uniji/prompt"].delivery` | Puts the prompt into the running turn | `capabilities.steer` on the row | [steering.md](./steering.md) |
| `session/update`'s `_meta["sh.uniji/entry"]` | The transcript's envelope: one integer id per entry, the operation on it and a turn counter | none | [transcript.md](./transcript.md#notifications) |
| `_sh.uniji/session/changed` | The whole session row, to every client of the list | none | [session-state.md](./session-state.md) |
| `_sh.uniji/session/deleted` | The `sessions` topic's other event | none | [session-state.md](./session-state.md#_shunijisessiondeleted) |
| `_sh.uniji/permission/*`, `_sh.uniji/elicitation/*` | A question pushed to every connection the session is active on, and answered from any of them | none | [permissions.md](./permissions.md), [elicitation.md](./elicitation.md) |
| `_sh.uniji/subscribe`, a notification's `_meta["sh.uniji/seq"]` | Topics, sequencing and resuming after a disconnect | `sh.uniji/subscriptions` | [subscriptions.md](./subscriptions.md) |
| `_sh.uniji/file/upload`, `_sh.uniji/file/fetch` | Attaching a file, and reading media a transcript links | `sh.uniji/upload`, `sh.uniji/fetch` | [files.md](./files.md) |
| `_sh.uniji/account/list`, `_sh.uniji/account/changed`, `_sh.uniji/account/removed` | The login a session runs under, and its plan's usage | `sh.uniji/accounts` | [accounts.md](./accounts.md) |
| `_sh.uniji/auth/status`, `_sh.uniji/auth/login`, `_sh.uniji/auth/logout`, `_sh.uniji/auth/changed` | Whether each agent is signed in, and signing it in and out | `sh.uniji/auth` | [accounts.md](./accounts.md#an-agents-sign-in) |
| `_sh.uniji/directory/list` | Browsing the host to choose where a session runs | `sh.uniji/directories` | [directories.md](./directories.md) |
| `_sh.uniji/session/page` | Reads a long transcript a page at a time, newest first | `sh.uniji/page` | [session-setup.md](./session-setup.md#paging-a-transcript) |
| `_sh.uniji/session/rewind`, `_sh.uniji/session/transcript_replaced` | Takes a session back to an earlier message, and tells every client its snapshot is void | `capabilities.rewind` on the row | [rewind.md](./rewind.md), [subscriptions.md](./subscriptions.md#a-replaced-transcript) |
| `_sh.uniji/agent/list` | Lists the agents a server can start a session on | `sh.uniji/agentList` | [initialization.md](./initialization.md#the-servers-capabilities) |
| `_sh.uniji/push/register`, `_sh.uniji/client/presence` | Reaching a client that is not connected, and whether a person is in front of one | `sh.uniji/push` | [push.md](./push.md) |
| Links to files in an agent's message | Which paths and URLs a server marks as links | none | [file-links.md](./file-links.md) |
| `sh.uniji/backends`, `_sh.uniji/backend/changed` | The servers whose sessions one serves beside its own, and whether it reaches each | none | [servers.md](./servers.md) |
| `_sh.uniji/server/stopping` | Tells every client the server is about to stop | none | [transports.md](./transports.md#a-server-that-stops) |
| The row's `needsUser` | What the agent says a person has to do before anything moves | none | [session-state.md](./session-state.md#background-and-unread) |
| `_sh.uniji/session/dismiss_attention`, the row's `attention` | What the agent gave to read beside `needsUser`, and putting the request aside for every client | `sh.uniji/attention`; the row's member, none | [session-setup.md](./session-setup.md#dismissing-a-request) |
| `_sh.uniji/session/disarm_archive`, the row's `pendingArchive` | That a session is archived when its turn ends, or its agent is checking first, and a person keeping it | `sh.uniji/pendingArchive` | [session-state.md](./session-state.md#pending-archive), [session-setup.md](./session-setup.md#keeping-an-armed-session) |
| `_sh.uniji/session/diff` | What a session's worktree changed since its base, or since its last turn began | `sh.uniji/diff` | [session-diff.md](./session-diff.md) |
| `_sh.uniji/session/references` | What a session's transcript names or holds, one entry for each thing | `sh.uniji/references` | [session-references.md](./session-references.md) |
| `_sh.uniji/session/explain`, a call's `explanation` | A model's account of a shell command, kept on its call for every client | `capabilities.explain` on the row | [tool-calls.md](./tool-calls.md#explaining-a-command) |

Where a server does not honour a row yet, the page it links says so in a
**Divergence** note.
