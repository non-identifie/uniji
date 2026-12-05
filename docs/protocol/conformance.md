# Conformance

What a server MUST serve, send and keep to conform, what it MAY leave out, and
what a client gets when it does. Every other page states its rules in full;
this one is the index of the minimum, and links to each rule rather than
restating it. Where this page and a linked page disagree, the linked page is
right.

A server conforms when it serves every method in
[Methods a server serves](#methods-a-server-serves), sends every notification in
[Notifications a server sends](#notifications-a-server-sends) when what it
reports happens, keeps what [What a server keeps](#what-a-server-keeps) asks,
and advertises a capability only for what it serves
([initialization.md](./initialization.md#capabilities)).

## The agent side

These pages specify the wire between a server and its clients, and nothing
behind it ([overview.md](./overview.md#topology)). Which ACP version a server
speaks to its agents, or whether it speaks ACP to them at all, is outside this
specification: a server that reaches its agents through another protocol
conforms as well as one that runs ACP agents. What reaches a client is in
ACP v2's terms either way, as [README.md](./README.md#built-on-acp) states.

## Methods a server serves

A server MUST serve each method below. *Gate* names what decides whether a
call is taken; a call it refuses is refused with the code given, never with
`METHOD_NOT_FOUND` (`-32601`), since the method exists
([errors.md](./errors.md)).

| Method | Gate, and the refusal when it is shut | Page |
| --- | --- | --- |
| `initialize` | none | [initialization.md](./initialization.md) |
| `session/new` | none | [session-setup.md](./session-setup.md#creating-a-session) |
| `session/list` | none: baseline in ACP v2 | [session-setup.md](./session-setup.md#listing-sessions) |
| `session/resume` | none: baseline in ACP v2 | [session-setup.md](./session-setup.md#resuming-a-session) |
| `session/close` | none: baseline in ACP v2 | [session-setup.md](./session-setup.md#closing-a-session) |
| `_sh.uniji/session/open` | none | [session-setup.md](./session-setup.md#opening-a-session) |
| `_sh.uniji/session/mark_read` | none. A server that tracks no read state answers `{}` | [session-setup.md](./session-setup.md#marking-a-session-read) |
| `session/prompt` | none | [prompt-turn.md](./prompt-turn.md) |
| `session/cancel` | The session's `capabilities.cancel`. ACP's notification, never answered, so a cancel the gate shuts changes nothing | [cancellation.md](./cancellation.md) |
| `session/set_config_option` | none | [session-config-options.md](./session-config-options.md) |
| `_sh.uniji/session/rewind` | The session's `capabilities.rewind`: `REWIND_UNSUPPORTED` (`-31018`) | [rewind.md](./rewind.md) |
| `_sh.uniji/permission/respond` | none | [permissions.md](./permissions.md) |
| `_sh.uniji/elicitation/respond` | none | [elicitation.md](./elicitation.md) |
| `tool_call/cancel` | The call's `capabilities.cancel`: `INVALID_PARAMS` (`-32602`) | [tool-calls.md](./tool-calls.md#background-work) |
| `terminal/cancel` | The terminal's `capabilities.cancel`: `INVALID_PARAMS` (`-32602`) | [tool-calls.md](./tool-calls.md#cancelling-a-terminal) |

A server that runs no agent able to raise a permission or an elicitation still
serves both answers, and refuses each with `UNKNOWN_PERMISSION` (`-31008`)
or `UNKNOWN_ELICITATION` (`-31013`), as an answer to a question that is not
pending.

A steer is a `session/prompt`, gated by the session's `capabilities.steer` and
refused with `INVALID_PARAMS`, reason `steeringUnsupported`
([steering.md](./steering.md)).

## Notifications a server sends

A server MUST send each notification below to the connections that follow
what it reports ([subscriptions.md](./subscriptions.md)), whenever that
happens. One gated by a capability is sent only by a server that advertises
it.

| Notification | Sent when | Gate | Page |
| --- | --- | --- | --- |
| `session/update` | A session's transcript, state, options, usage or commands change | none | [transcript.md](./transcript.md#notifications) |
| `_sh.uniji/session/changed` | A session is created, or a change [session-state.md](./session-state.md#_shunijisessionchanged) lists, among them `state`, `title`, `mark` and a `mark_read` clearing `unreadSince`. A move of `updatedAt` or `headline` alone need not be pushed | none | [session-state.md](./session-state.md#_shunijisessionchanged) |
| `_sh.uniji/session/deleted` | A session is deleted | none | [session-state.md](./session-state.md#_shunijisessiondeleted) |
| `_sh.uniji/permission/requested` | An agent asks for a permission | none | [permissions.md](./permissions.md) |
| `_sh.uniji/permission/resolved` | A permission is answered or withdrawn | none | [permissions.md](./permissions.md) |
| `_sh.uniji/elicitation/requested` | An agent asks for a form | none | [elicitation.md](./elicitation.md) |
| `_sh.uniji/elicitation/resolved` | A form is answered or withdrawn | none | [elicitation.md](./elicitation.md) |
| `_sh.uniji/session/transcript_replaced` | A session's transcript stops extending what the server last served, as after a rewind or a reload of the agent's history | none | [subscriptions.md](./subscriptions.md#a-replaced-transcript) |
| `_sh.uniji/account/changed` | A login or its usage changes | `sh.uniji/accounts` | [accounts.md](./accounts.md) |
| `_sh.uniji/account/removed` | A login goes | `sh.uniji/accounts` | [accounts.md](./accounts.md) |
| `_sh.uniji/server/stopping` | The server is about to stop. SHOULD, not MUST | none | [transports.md](./transports.md#a-server-that-stops) |

## Requests a server sends

A server MUST send each request below to every connection where the question's
session is active, and withdraw it with `$/cancel_request` once the question
resolves ([permissions.md](./permissions.md#asking-every-connection)).

| Request | Sent when | Gate | Page |
| --- | --- | --- | --- |
| `session/request_permission` | An agent asks for a permission | none | [permissions.md](./permissions.md#asking-every-connection) |
| `elicitation/create` | An agent asks for a form | The client's `elicitation.form` | [elicitation.md](./elicitation.md#asking-every-connection) |

## What a server may leave out

Everything below is optional. A server that leaves one out advertises nothing
for it, and a client offers nothing that needs it
([initialization.md](./initialization.md#capabilities)). The last column is
what a client that sends anyway gets.

### Methods behind a capability

A method gated by a capability the server did not advertise does not exist on
that connection ([errors.md](./errors.md)).

| Method | Capability | Without it |
| --- | --- | --- |
| `session/delete` | `capabilities.session.delete` | `METHOD_NOT_FOUND` |
| `session/archive` | `capabilities.session.archive` | `METHOD_NOT_FOUND` |
| `session/unarchive` | `capabilities.session.archive` | `METHOD_NOT_FOUND` |
| `session/set_title` | `capabilities.session.title` | `METHOD_NOT_FOUND` |
| `session/options` | `capabilities.session.options` | `METHOD_NOT_FOUND` |
| `session/fork` | `capabilities.session.fork`, then the session's `capabilities.fork` | `METHOD_NOT_FOUND`, then `FORK_UNSUPPORTED` (`-31019`) |
| `_sh.uniji/session/page` | `sh.uniji/page` | `METHOD_NOT_FOUND`; `limit` on an open is ignored |
| `_sh.uniji/session/set_mark` | `sh.uniji/mark` | `METHOD_NOT_FOUND`; a mark not listed, `INVALID_PARAMS` |
| `_sh.uniji/agent/list` | `sh.uniji/agentList` | `METHOD_NOT_FOUND` |
| `_sh.uniji/subscribe` | `sh.uniji/subscriptions` | `METHOD_NOT_FOUND`; every event reaches every Uniji client |
| `_sh.uniji/file/upload` | `sh.uniji/upload` | `METHOD_NOT_FOUND` |
| `_sh.uniji/file/fetch` | `sh.uniji/fetch` | `METHOD_NOT_FOUND` |
| `_sh.uniji/account/list` | `sh.uniji/accounts` | `METHOD_NOT_FOUND` |
| `_sh.uniji/directory/list` | `sh.uniji/directories` | `METHOD_NOT_FOUND` |
| `_sh.uniji/push/register` | `sh.uniji/push` | `METHOD_NOT_FOUND` |
| `_sh.uniji/client/presence` | `sh.uniji/push` | Ignored: a client's notification, never answered |

### Capabilities

Each of Uniji's capabilities, with what a server that does not advertise it
does instead. ACP's own, in `capabilities.session`, are in
[initialization.md](./initialization.md#the-servers-capabilities).

| Capability | Where | Without it |
| --- | --- | --- |
| `sh.uniji/agents` | `capabilities._meta` | Not optional: always sent, listing every agent |
| `sh.uniji/agentList` | `capabilities._meta` | A client keeps the `initialize` list for the connection |
| `sh.uniji/subscriptions` | `capabilities._meta` | No topics: a Uniji client receives every event, an ACP client the sessions it set up |
| `sh.uniji/home` | `capabilities._meta` | A client shows paths whole |
| `sh.uniji/defaultCwd` | `capabilities._meta` | A client takes only an absolute path, or one under `~` |
| `sh.uniji/upstream` | `capabilities._meta` | A client names the server from its address |
| `sh.uniji/upload` | `capabilities._meta` | A client attaches no file ([files.md](./files.md)) |
| `sh.uniji/fetch` | `capabilities._meta` | A client fetches no media a transcript links ([files.md](./files.md)) |
| `sh.uniji/accounts` | `capabilities._meta` | No `accounts` topic and no usage ([accounts.md](./accounts.md)) |
| `sh.uniji/directories` | `capabilities._meta` | A client offers no browser for a `cwd` ([directories.md](./directories.md#capability)) |
| `sh.uniji/push` | `capabilities._meta` | Nothing reaches a client that is not connected ([push.md](./push.md#capability)) |
| `sh.uniji/sessionOptions` | `capabilities.session._meta` | A preview takes no agent and no starting values ([session-config-options.md](./session-config-options.md#before-a-session-exists)) |
| `sh.uniji/worktree` | `capabilities.session._meta` | A `session/new` asking for a worktree is refused `INVALID_PARAMS`, never run in `cwd` |
| `sh.uniji/mark` | `capabilities.session._meta` | Every session reads `default` |
| `sh.uniji/startKey` | `capabilities.session._meta` | A `startKey` is ignored, and a client never repeats a start on its own ([session-setup.md](./session-setup.md#reclaiming-a-start)) |
| `sh.uniji/firstPrompt` | `capabilities.session._meta` | A `session/new` takes no first prompt ([session-setup.md](./session-setup.md#creating-a-session)) |
| `sh.uniji/page` | `capabilities.session._meta` | An open answers the whole transcript, with no `earlier` |

### What each session grants

Some features are granted per session, on its row, because one server runs
agents that differ ([session-state.md](./session-state.md#capabilities)). A
server MAY grant none of them on any session, and still serves the method,
refusing as [Methods a server serves](#methods-a-server-serves) says. A turn
that cannot be cancelled runs until its agent ends it.

## What a server keeps

A server MAY keep its sessions in memory only. Such a server conforms: it
starts empty after a restart, and a client that asks for a session it held
before is answered `RESOURCE_NOT_FOUND` (`-32002`), as for any session the
server does not know. Every rule that keeps a session's state *across a
restart* binds only a **persisting server**, one that keeps sessions across a
restart, and a memory-only server is excused from each of them. State that
belongs to the server rather than to a session, such as push bindings, keeps
its own rule.

A persisting server MUST keep, for every session it restores:

| What | Rule |
| --- | --- |
| Its id, unchanged | [session-setup.md](./session-setup.md#session-ids) |
| Its row: title, agent, `cwd` and `updatedAt` | [session-setup.md](./session-setup.md#setting-a-sessions-title), [session-state.md](./session-state.md#the-summary) |
| A title a person or a generated title set, as outranking what an agent volunteers | [session-setup.md](./session-setup.md#titles-an-agent-volunteers) |
| `archivedAt`, persisted before an archive or a resume answers | [session-setup.md](./session-setup.md#archiving-a-session) |
| Its mark | [session-setup.md](./session-setup.md#pinning-or-parking-a-session) |
| Its transcript, with a turn the restart cut off settled `cancelled` | [prompt-turn.md](./prompt-turn.md#a-turn-a-restart-cut-off) |
| The last option set it recorded, with its values | [session-config-options.md](./session-config-options.md#across-close-and-restart) |

It SHOULD keep a session's `systemPrompt`; one that does not binds a restored
session without it ([session-setup.md](./session-setup.md#a-system-prompt)).

Push bindings are the server's, not a session's: a server advertising
`sh.uniji/push` holds them across a restart whether or not it keeps sessions
([push.md](./push.md)).

The start keys a server has seen MAY be kept across a restart or forgotten
([session-setup.md](./session-setup.md#reclaiming-a-start)).

Every server, persisting or not, holds the following live only, and a restart
clears it:

- whether a session is bound, unless its agent outlived the server: a restored
  session reads `_sh.uniji/asleep` ([Binding at a glance](./session-setup.md#binding-at-a-glance));
- a session's `lastError` and `usage` ([session-state.md](./session-state.md));
- a pending permission or elicitation, unless the agent's connection outlived
  the server ([permissions.md](./permissions.md), [elicitation.md](./elicitation.md));
- a session's MCP servers and roots, since they can hold secrets
  ([session-setup.md](./session-setup.md#mcp-servers-and-directories));
- connections, their subscriptions and presence. A topic's `seq` counter MAY
  start again with the server ([subscriptions.md](./subscriptions.md)).
