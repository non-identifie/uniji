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

A server MUST serve each method in the
[method table](./superset.md#methods) whose gate is none, or is a capability
it advertises, and MUST refuse a call its gate shuts as that table's
*If absent* column says. A gate is checked in the order the table lists it,
so a method behind a server capability, such as `session/fork`, is
`METHOD_NOT_FOUND` (`-32601`) until that capability is advertised. Once the
method exists, a gate on a session, a call or a terminal shuts a call with the
code given, never with `METHOD_NOT_FOUND` ([errors.md](./errors.md)).

A server that runs no agent able to raise a permission or an elicitation still
serves both answers, and refuses each with `UNKNOWN_PERMISSION` (`-31008`)
or `UNKNOWN_ELICITATION` (`-31013`), as an answer to a question that is not
pending.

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
| `_sh.uniji/elicitation/requested` | An agent asks for a form or a page to open | none | [elicitation.md](./elicitation.md) |
| `_sh.uniji/elicitation/resolved` | A form or a page is answered or withdrawn | none | [elicitation.md](./elicitation.md) |
| `elicitation/complete` | An agent is done with a page the connection was asked to open, by a URL `elicitation/create` | The client's `elicitation.url` | [elicitation.md](./elicitation.md#url-mode) |
| `_sh.uniji/session/transcript_replaced` | A session's transcript stops extending what the server last served, as after a rewind or a reload of the agent's history | none | [subscriptions.md](./subscriptions.md#a-replaced-transcript) |
| `_sh.uniji/account/changed` | A login or its usage changes | `sh.uniji/accounts` | [accounts.md](./accounts.md) |
| `_sh.uniji/account/removed` | A login goes | `sh.uniji/accounts` | [accounts.md](./accounts.md) |
| `_sh.uniji/auth/changed` | An agent says whether it is signed in | `sh.uniji/auth` | [accounts.md](./accounts.md#the-auth-topic) |
| `_sh.uniji/backend/changed` | The server's link to another server it lists changes | none | [servers.md](./servers.md#when-a-link-changes) |
| `_sh.uniji/agents/changed` | The agents the server runs change while a connection stays open. SHOULD, not MUST | none | [initialization.md](./initialization.md#when-the-agents-change) |
| `_sh.uniji/server/stopping` | The server is about to stop. SHOULD, not MUST | none | [transports.md](./transports.md#a-server-that-stops) |

## Requests a server sends

A server MUST send each request below to every connection where the question's
session is active, and withdraw it with `$/cancel_request` once the question
resolves ([permissions.md](./permissions.md#asking-every-connection)). A page a
client's own request needs goes to that client alone
([elicitation.md](./elicitation.md#url-mode)).

| Request | Sent when | Gate | Page |
| --- | --- | --- | --- |
| `session/request_permission` | An agent asks for a permission | none | [permissions.md](./permissions.md#asking-every-connection) |
| `elicitation/create` | An agent asks for a form, or a page to open | The client's `elicitation.form`, or `elicitation.url` for a page | [elicitation.md](./elicitation.md#asking-every-connection) |

## What a server may leave out

Everything below is optional. A server that leaves one out advertises nothing
for it, and a client offers nothing that needs it
([initialization.md](./initialization.md#capabilities)). What a client that
calls a method behind one anyway gets is the
[method table](./superset.md#methods)'s *If absent* column.

### Capabilities

Each of Uniji's capabilities, with what a server that does not advertise it
does instead. ACP's own, in `capabilities.session`, are in
[initialization.md](./initialization.md#the-servers-capabilities).

| Capability | Where | Without it |
| --- | --- | --- |
| `sh.uniji/agents` | `capabilities._meta` | Not optional: always sent, listing every agent |
| `sh.uniji/backends` | `capabilities._meta` | Not optional: always sent, listing the server itself. A client that finds none reads one server ([servers.md](./servers.md#capability)) |
| `sh.uniji/agentList` | `capabilities._meta` | A client keeps the `initialize` list for the connection |
| `sh.uniji/subscriptions` | `capabilities._meta` | No topics: a Uniji client receives every event, an ACP client the sessions it set up |
| `sh.uniji/home` | `capabilities._meta` | A client shows paths whole |
| `sh.uniji/defaultCwd` | `capabilities._meta` | A client takes only an absolute path, or one under `~` |
| `sh.uniji/upstream` | `capabilities._meta` | A client names the server from its address |
| `sh.uniji/upload` | `capabilities._meta` | A client attaches no file ([files.md](./files.md)) |
| `sh.uniji/fetch` | `capabilities._meta` | A client fetches no media a transcript links ([files.md](./files.md)) |
| `sh.uniji/accounts` | `capabilities._meta` | No `accounts` topic and no usage ([accounts.md](./accounts.md)) |
| `sh.uniji/auth` | `capabilities._meta` | A client offers no sign-in, and an agent is signed in where it runs ([accounts.md](./accounts.md#an-agents-sign-in)) |
| `sh.uniji/directories` | `capabilities._meta` | A client offers no browser for a `cwd` ([directories.md](./directories.md#capability)) |
| `sh.uniji/push` | `capabilities._meta` | Nothing reaches a client that is not connected ([push.md](./push.md#capability)) |
| `sh.uniji/sessionOptions` | `capabilities.session._meta` | A preview takes no agent and no starting values ([session-config-options.md](./session-config-options.md#before-a-session-exists)) |
| `sh.uniji/worktree` | `capabilities.session._meta` | A `session/new` asking for a worktree is refused `INVALID_PARAMS`, never run in `cwd` |
| `sh.uniji/mark` | `capabilities.session._meta` | Every session reads `default` |
| `sh.uniji/parent` | `capabilities.session._meta` | A session stays under the `parent` its server gave it, unless a client keeps another itself |
| `sh.uniji/attention` | `capabilities.session._meta` | A row's `attention` can be read, and a client offers no way to dismiss it |
| `sh.uniji/startKey` | `capabilities.session._meta` | A `startKey` is ignored, and a client never repeats a start on its own ([session-setup.md](./session-setup.md#reclaiming-a-start)) |
| `sh.uniji/page` | `capabilities.session._meta` | An open answers the whole transcript, with no `earlier` |
| `sh.uniji/archiveForce` | `capabilities.session._meta` | `force` is ignored, and no guard runs |
| `sh.uniji/pendingArchive` | `capabilities.session._meta` | No row says it is about to be archived, and a client offers no way to keep one |
| `sh.uniji/diff` | `capabilities.session._meta` | A client shows no diff of a session's work ([session-diff.md](./session-diff.md)) |
| `sh.uniji/references` | `capabilities.session._meta` | A client offers no list of what a session named ([session-references.md](./session-references.md)) |
| `sh.uniji/generateTitle` | `capabilities.session._meta` | A `session/set_title` with no `title` is refused `INVALID_PARAMS`, and a client offers no way to ask for one |

### What each session grants

Some features are granted per session, on its row, because one server runs
agents that differ ([session-state.md](./session-state.md#capabilities)). A
server MAY grant none of them on any session, and still serves the method,
refusing as the [method table](./superset.md#methods) says. A turn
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
| Its row: title, agent, `cwd` and `updatedAt` | [session-setup.md](./session-setup.md#setting-a-sessions-title), [session-state.md](./session-state.md#the-row) |
| A title a person or a generated title set, as outranking what an agent volunteers | [session-setup.md](./session-setup.md#titles-an-agent-volunteers) |
| `archivedAt`, persisted before an archive or an unarchive answers | [session-setup.md](./session-setup.md#archiving-a-session) |
| Its mark | [session-setup.md](./session-setup.md#pinning-or-setting-aside-a-session) |
| Its `parent`, as last moved, and its `origin` | [session-setup.md](./session-setup.md#moving-a-session), [session-state.md](./session-state.md#origin) |
| Whether a side chat is detached | [session-setup.md](./session-setup.md#detaching-a-side-chat) |
| A dismissed request, until a person next writes | [session-setup.md](./session-setup.md#dismissing-a-request) |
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
