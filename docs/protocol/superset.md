# ACP, method by method

What the Uniji protocol does with each part of ACP v2, and what it adds.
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
| `auth/login`, `auth/logout`, `auth/status` | absent | `auth/status` is unstable. The server owns the logins its agents run under; `-32000` is only relayed, and an agent's `auth/status_update` reaches a client as a `notice` | [accounts.md](./accounts.md), [errors.md](./errors.md) |
| `session/new` | extended | `cwd` optional ([D1](./departures.md#d1)); `mcpServers` and `additionalDirectories` passed to the session's agent, or refused; `systemPrompt` passed to the session's agent, or refused; ACP's unstable `configOptions`, and Uniji's agent, worktree, `notify` and `startKey` under `_meta` | [session-setup.md](./session-setup.md#creating-a-session) |
| `session/options` | extended | ACP's unstable request; `cwd` optional ([D1](./departures.md#d1)); `additionalDirectories` passed to the agent, or refused; Uniji's agent and starting values under `_meta` | [session-config-options.md](./session-config-options.md#before-a-session-exists) |
| `session/list` | extended | ACP's unstable `archived`; Uniji's `reread` under `_meta`, and the snapshot's `seq` and `partial`; one page | [session-setup.md](./session-setup.md#listing-sessions) |
| `SessionInfo` | extended | The session row: Uniji's members under `_meta["sh.uniji/session"]`, which is required, `title` never null; `cwd` nullable ([D1](./departures.md#d1)) | [session-state.md](./session-state.md#the-summary) |
| `session/resume` | extended | Makes the session active on the connection and binds no agent; brings an archived session back; `replayFrom: {type: "start"}` for any connection; a `systemPrompt` replaces the session's, refused for a bound session holding another | [session-setup.md](./session-setup.md#resuming-a-session) |
| `session/close` | carried | Stops the agent; the session stays listed. Closing an unbound session answers `{}`. Ends the session's activity, and an ACP client's delivery of it, on its connection | [session-setup.md](./session-setup.md#closing-a-session) |
| `session/archive`, `session/unarchive` | extended | ACP's unstable requests. Archiving closes the session and files it, marked by `archivedAt`; unarchiving does not bind the agent. The archived state persists across a restart | [session-setup.md](./session-setup.md#archiving-a-session) |
| `session/set_title` | carried | ACP's unstable request; answers the stored title | [session-setup.md](./session-setup.md#setting-a-sessions-title) |
| `session/delete` | carried | Closes an active session first, as ACP requires | [session-setup.md](./session-setup.md#deleting-a-session) |
| `session/fork` | extended | ACP's unstable request, with Uniji's `messageId`, `prompt` and `history` under `_meta`; granted per session; without a `systemPrompt`, the source's | [fork.md](./fork.md) |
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
| `cursor_update` | absent | ACP's unstable update | |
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
| `elicitation/create`, `elicitation/complete` | extended | `elicitation/create` as a permission is sent, to a connection declaring `elicitation.form`; form mode only, so `elicitation/complete` never occurs | [elicitation.md](./elicitation.md#asking-every-connection) |
| `PromptCapabilities`, `ContentBlock` | carried | v2's; each session's own on its row | [prompt-turn.md](./prompt-turn.md#sending-a-prompt) |
| Error codes | extended | ACP's codes for ACP's meanings; Uniji's own outside the two ranges ACP reserves | [errors.md](./errors.md) |
| Capabilities | extended | Uniji's in the `_meta` of the object they extend | [initialization.md](./initialization.md#capabilities) |
| Request ids | carried | A string or an integer; `null` is refused, as ACP refuses it | [transports.md](./transports.md#the-envelope) |
| JSON-RPC batches | carried | Refused, as ACP refuses them | [transports.md](./transports.md#batches) |
| `_meta` | carried | One `sh.uniji/<type>` key per ACP type Uniji extends, such as `sh.uniji/toolCall` | [extensibility.md](./extensibility.md) |
| `mcp/message`, `providers/*`, `proxy/*` | absent | Unstable in ACP | |

## Uniji's additions

Uniji's own methods, notifications and members, and the capability that gates
each one:

| Method or member | What it adds | Gate | Page |
| --- | --- | --- | --- |
| `_sh.uniji/session/open` | Reads a session's snapshot without binding an agent | none | [session-setup.md](./session-setup.md#opening-a-session) |
| `_sh.uniji/session/mark_read` | Clears the row's `unreadSince` for every client | none | [session-setup.md](./session-setup.md#marking-a-session-read) |
| `_sh.uniji/session/set_mark`, the row's `mark` | Pins or parks a session for every client | `capabilities.session._meta["sh.uniji/mark"]` | [session-setup.md](./session-setup.md#pinning-or-parking-a-session) |
| The row's `background` and `unreadSince` | Background work still live, and the earliest unread turn end | none; absent where unobserved | [session-state.md](./session-state.md#background-and-unread) |
| `session/prompt`'s `_meta["sh.uniji/prompt"].delivery` | Puts the prompt into the running turn | `capabilities.steer` on the row | [steering.md](./steering.md) |
| `session/update`'s `_meta["sh.uniji/entry"]` | The transcript's envelope: one integer id per entry, the operation on it and a turn counter | none | [transcript.md](./transcript.md#notifications) |
| `_sh.uniji/session/changed` | The whole session row, to every client of the list | none | [session-state.md](./session-state.md) |
| `_sh.uniji/session/deleted` | The `sessions` topic's other event | none | [session-state.md](./session-state.md#_shunijisessiondeleted) |
| `_sh.uniji/permission/*`, `_sh.uniji/elicitation/*` | A question pushed to every connection the session is active on, and answered from any of them | none | [permissions.md](./permissions.md), [elicitation.md](./elicitation.md) |
| `_sh.uniji/subscribe`, a notification's `_meta["sh.uniji/seq"]` | Topics, sequencing and resuming after a disconnect | `sh.uniji/subscriptions` | [subscriptions.md](./subscriptions.md) |
| `_sh.uniji/file/upload`, `_sh.uniji/file/fetch` | Attaching a file, and reading media a transcript links | `sh.uniji/upload`, `sh.uniji/fetch` | [files.md](./files.md) |
| `_sh.uniji/account/list`, `_sh.uniji/account/changed`, `_sh.uniji/account/removed` | The login a session runs under, and its plan's usage | `sh.uniji/accounts` | [accounts.md](./accounts.md) |
| `_sh.uniji/directory/list` | Browsing the host to choose where a session runs | `sh.uniji/directories` | [directories.md](./directories.md) |
| `_sh.uniji/session/page` | Reads a long transcript a page at a time, newest first | `capabilities.session._meta["sh.uniji/page"]` | [session-setup.md](./session-setup.md#paging-a-transcript) |
| `_sh.uniji/session/rewind`, `_sh.uniji/session/transcript_replaced` | Takes a session back to an earlier message, and tells every client its snapshot is void | `capabilities.rewind` on the row | [rewind.md](./rewind.md), [subscriptions.md](./subscriptions.md#a-replaced-transcript) |
| `_sh.uniji/agent/list` | Lists the agents a server can start a session on | `sh.uniji/agentList` | [initialization.md](./initialization.md#the-servers-capabilities) |
| `_sh.uniji/push/register`, `_sh.uniji/client/presence` | Reaching a client that is not connected, and whether a person is in front of one | `sh.uniji/push` | [push.md](./push.md) |
| Links to files in an agent's message | Which paths and URLs a server marks as links | none | [file-links.md](./file-links.md) |
| `_sh.uniji/server/stopping` | Tells every client the server is about to stop | none | [transports.md](./transports.md#a-server-that-stops) |
| The row's `needsUser` | What the agent says a person has to do before anything moves | none | [session-state.md](./session-state.md#background-and-unread) |

Where a server does not honour a row yet, the page it links says so in a
**Divergence** note.
