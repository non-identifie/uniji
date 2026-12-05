# Overview

The Uniji protocol is how a client reads and drives the coding-agent sessions
a server keeps. A server runs agents, over
[ACP](https://agentclientprotocol.com) where they speak it, keeps every session
they run, and serves those sessions to any number of clients at once.

## Roles

| Role | What it is | Speaks |
| --- | --- | --- |
| **Server** | The long-running program that owns every session, starts the agents, and keeps the transcripts | The Uniji protocol as the server; ACP, or another protocol, towards the agents |
| **Client** | A program that connects to a server to read and drive sessions | The Uniji protocol, as the client |
| **Agent** | What the server starts a session on: the program it speaks to, with the coding agent and model behind it | ACP, as the agent, or another protocol |

A *peer* is either party on a connection.

## Topology

```mermaid
flowchart LR
    subgraph peers["clients"]
        C1["client"]
        C2["client"]
    end
    S["server"]
    C1 -- "Unix socket" --> S
    C2 -- "WebSocket" --> S
    S -- "ACP" --> A1["agent"]
    S -- "ACP" --> A2["agent"]
```

Many clients connect to one server, and one server drives many agents. The
server is an ACP **client** towards each agent and a Uniji protocol
**server** towards every peer. The two vocabularies meet only inside the
server.

## The Uniji protocol and ACP

Why the protocol is built on ACP, and what a client that knows only ACP gets,
is in [README.md](./README.md#built-on-acp). The protocol is specified against
ACP protocol version 2, as `agent-client-protocol-schema` `1.22.0` defines it,
and a server plays ACP's agent role towards every peer.

Two defaults keep the protocol close to ACP, and either gives way when a Uniji
need calls for a different shape:

**ACP first.** Where ACP defines a concept, the Uniji protocol takes ACP's
definition: its name, its shape, its field names and its values. A page links
ACP's section and specifies only what Uniji adds. Each place the protocol
departs from an ACP definition is listed, with its reason, in
[departures.md](./departures.md). A method, notification or value of Uniji's is
`_sh.uniji/<name>`, the reverse-DNS form of `uniji.sh` that
[ACP asks for](https://agentclientprotocol.com/protocol/v2/extensibility#advertising-custom-capabilities).

**A superset of ACP by default.** Where ACP defines a method, Uniji's
carries ACP's logic, not only its name, and accepts ACP's params, ignoring the
ones it has no use for, so that every answer is a valid ACP answer. Where that
would cost a Uniji need, the protocol departs and lists the departure. Uniji's own
methods and values take ACP's extension form, and a member Uniji adds to an
ACP type sits in that type's `_meta`.

What follows from them:

- The protocol's types depend on ACP's types-only schema, not on an ACP
  runtime. Where a page carries an ACP type whole, it is ACP's type; an older
  type that carries an ACP definition mirrors it rather than redefining it.
- A server translates each ACP session update into the protocol's transcript
  vocabulary ([transcript.md](./transcript.md)), mints its own ids for
  sessions, entries, permissions and elicitations, and owns the turn counter.
- Where ACP already has a word for a concept, the Uniji protocol uses it:
  prompt, cancel, close, title, tool call, plan, permission, elicitation,
  config option, stop reason, session state. Uniji's own words cover what
  ACP does not define: topic, headline, and steer, which ACP leaves to a
  future capability. One word differs for a
  concept ACP has. A turn is what ACP calls
  [foreground work](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#foreground-and-background-work),
  from the `running` that starts it to the `idle` that ends it.

### The superset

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
| `subagent_update`, `session_message`, `session_message_chunk` | absent | A server announces no child session | |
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

## Message flow

Every connection opens with ACP's `initialize`
([initialization.md](./initialization.md)). After it, a peer calls **methods**
and the server answers each one, and the server pushes **notifications** that
are never answered. The server's own requests are ACP's two questions, sent
for the sessions active on a connection
([permissions.md](./permissions.md#asking-every-connection)).

A typical session for a Uniji client:

1. `initialize`: agree the versions.
2. `session/list`: read the list of sessions; `_sh.uniji/session/changed` keeps it
   current afterwards.
3. `session/new` or `_sh.uniji/session/open`: create one, or read one's snapshot.
4. `session/prompt`: start a turn. Its output streams as `session/update`s
   carrying `sh.uniji/entry` (each entry whole, then its chunks and patches),
   and it ends with an `idle` `state_update`.
5. `_sh.uniji/permission/requested`: the agent asks; any peer answers with
   `_sh.uniji/permission/respond`.

## Conventions on the wire

**Casing.** Every key is spelled `camelCase`, as ACP spells its own.

**Time.** Every timestamp is a count of Unix epoch **milliseconds**, and every
duration is a count of milliseconds, except `updatedAt` on the session row,
which is ACP's own member and an RFC 3339 string, as ACP spells it. No key
spells its unit. Where a timestamp
field is an integer rather than optional, zero means *unknown*, and a peer
computing a duration or a gap MUST treat zero as no answer rather than as 1970.
One field is the exception: an entry's `updatedAt` of zero means *not moved*
since the entry was recorded, not unknown.
[transcript.md](./transcript.md#time) states which fields are which.

**Identifiers.** Session ids, entry ids, permission ids and elicitation ids are
issued by the server, the last two under
[one rule](./permissions.md#a-questions-id). A peer MUST treat each as opaque,
and MUST NOT derive one from an agent's own ids: an agent's id promises
nothing across agents or sessions.

**Paths.** A path a server sends is absolute and names a location on the
server's host, which is not necessarily the peer's.
