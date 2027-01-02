# Session state

`SessionInfo`, the row that describes one session in the list: its session
state, when it last did anything, why its last turn failed, what it is doing in
one phrase, and the `sessions` topic's whole-row events that keep every client's
list current.

The methods that create, read and change sessions are in
[session-setup.md](./session-setup.md).

## The row

A session's **row** is ACP's
[`SessionInfo`](https://agentclientprotocol.com/protocol/v2/session-list), the
entry of a `session/list` result. ACP's members sit at its root, and Uniji's in
one object under `_meta["sh.uniji/session"]`. Another key under `_meta` is a
server's or an extension's own, and a server that relays the row keeps it
([extensibility.md](./extensibility.md#receiving-what-you-do-not-know)).

```json
{
  "sessionId": "sess_123",
  "title": "Fix the parser",
  "cwd": "/home/someone/project-worktrees/fix-parser",
  "updatedAt": "2025-09-26T07:02:03.456Z",
  "_meta": {
    "sh.uniji/session": {
      "agent": "agent-a",
      "createdAt": 1758870000000,
      "state": "running",
      "lastError": null,
      "headline": "`cargo build`",
      "capabilities": { "cancel": {}, "steer": {} },
      "promptCapabilities": { "image": {}, "embeddedContext": {} },
      "archivedAt": null,
      "usage": { "used": 41200, "size": 200000, "measuredAt": 1758870120000 },
      "account": null,
      "settings": [
        { "configId": "model", "name": "Model", "category": "model", "value": "Large" },
        { "configId": "fast", "name": "Fast mode", "value": true }
      ],
      "checkout": {
        "isGit": true, "repo": "project", "branch": "fix-parser", "dirty": true,
        "worktree": "linked",
        "mainCheckout": "/home/someone/project",
        "base": { "ref": "main", "ahead": 3, "behind": 0 },
        "upstream": { "ref": "origin/fix-parser", "ahead": 2, "behind": 1 }
      },
      "lastPromptAt": 1758870100000,
      "turnStartedAt": 1758870120000,
      "agentSessionId": "agent-session-82d48db2"
    }
  }
}
```

ACP's members, with what Uniji adds to them
([departure D1](./departures.md#d1)):

| Field | Type | Meaning |
| --- | --- | --- |
| `sessionId` | string | The session id ([session-setup.md](./session-setup.md#session-ids)) |
| `title` | string | The session's title: one the server chose when it minted the session, then whatever `session/set_title` or the agent set ([session-setup.md](./session-setup.md#setting-a-sessions-title)). Never `null`, which ACP allows |
| `cwd` | string or null | The absolute directory the session runs in. ACP requires it |
| `updatedAt` | string, absent when unknown | When the session last recorded a transcript entry, as an RFC 3339 timestamp, in UTC, to the millisecond |
| `archived` | boolean, on a server that serves archive | Whether the session is archived ([session-setup.md](./session-setup.md#archiving-a-session)) |
| `_meta` | object | Carries `sh.uniji/session`, which a server MUST send |

ACP's `additionalDirectories` lists the session's roots beyond `cwd`, in order,
as a client named them ([session-setup.md](./session-setup.md#mcp-servers-and-directories)).
It is absent when there are none, which ACP reads as empty.

Uniji's own members, in the object under `_meta["sh.uniji/session"]`
([extensibility.md](./extensibility.md)). A client reads that key and ignores
any other key of `_meta`:

| `sh.uniji/session` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `agent` | string | required | | The name of the agent the session runs on |
| `createdAt` | integer | required | epoch milliseconds | When the session was minted |
| `state` | string | absent only on a pushed row whose server does not know a bound session's turn state, read by the [merge table](#merging-a-pushed-row) | | The [session state](#state), as [Where a client reads it](#where-a-client-reads-it) has it |
| `lastError` | string or null | required | | Why the session's most recent turn failed |
| `headline` | string or null | required | | What the session is doing, in one phrase ([Headline](#headline)) |
| `capabilities` | object | required; an absent member is unsupported | | What a client may send to this session over its turn and its history right now ([Capabilities](#capabilities)) |
| `promptCapabilities` | object | required; an absent member is not granted | | ACP v2's [`PromptCapabilities`](https://agentclientprotocol.com/protocol/v2/initialization#session-prompt-capabilities): which content blocks a `session/prompt` may carry |
| `archivedAt` | integer or null | required | epoch milliseconds | When the session was archived; `null` while it is active ([session-setup.md](./session-setup.md#archiving-a-session)) |
| `usage` | object or null | required | | How full the session's context window is ([Usage](#usage)) |
| `account` | string or null | required | | The `accountId` of the account the session runs under, on a server that advertises `accounts` ([accounts.md](./accounts.md)) |
| `settings` | array or null | required | | The current value of each of the session's config options ([Settings](#settings)) |
| `checkout` | object or null | required | | The git checkout `cwd` is in ([Checkout](#checkout)) |
| `lastPromptAt` | integer or null | required | epoch milliseconds | When a person last sent the session a prompt |
| `turnStartedAt` | integer or null | required | epoch milliseconds | When the running turn started; `null` while no turn runs |
| `agentSessionId` | string or null | required | | The id the agent itself gives the ACP session behind this one |
| `background` | integer | absent: unknown | 0 or more | How much of the session's work is still live in the background ([Background and unread](#background-and-unread)) |
| `backgroundPaused` | integer | absent: none is paused | at most `background` | How much of `background` is paused ([Background and unread](#background-and-unread)) |
| `unreadSince` | integer | absent: read | epoch milliseconds | The earliest turn end no client has read ([Background and unread](#background-and-unread)) |
| `mark` | string | absent: `default` | `pinned`, `set_aside` | Where a person keeps the session in the list ([Mark](#mark)) |
| `needsUser` | string | absent: nobody is awaited | | What the agent says a person has to do before anything moves ([Background and unread](#background-and-unread)) |
| `attention` | `{details?}` | absent: no agent raised a request | | What an agent asked beside `needsUser`, which a person can dismiss ([Background and unread](#background-and-unread)) |
| `pendingArchive` | string | absent: none waits | `armed`, `checking` | The archive the running turn holds ([Pending archive](#pending-archive)) |
| `unattended` | boolean | absent: `false` | | The session was started unattended ([Unattended](#unattended)) |
| `parent` | string | absent: none | | The id of the session this one sits under ([Parent](#parent)) |
| `origin` | `{sessionId, kind, messageId?, selection?, throughMessageId?}` | absent: made from nothing | `kind`: `started`, `forked`, `subagent`, `side_chat` | The session this one came from, and how ([Origin](#origin)) |
| `subagent` | boolean | absent: `false` | | The session is an agent's own sub-agent ([Sub-agent](#sub-agent)) |
| `sideChat` | `{detachable}` | absent: not a tied side chat | `detachable`: boolean | The session is a side chat still tied to its parent ([Side chat](#side-chat)) |

Every timestamp Uniji defines is Unix epoch milliseconds. `updatedAt` is ACP's,
and carries ACP's format.

A server MUST emit every member the Default column marks required, sending
`null` for one with no value rather than omitting it, and MUST omit `updatedAt`
for a session that has recorded no entry. A client reads an absent member as
its Default says, a required one that may be `null` as `null`, as ACP reads an
absent capability. No other member has a reading when absent
([Decoding](#decoding)).

- **`agent`** is how a client tells which agent a session is on. A client MUST
  read it here, never from the session id or the title.
- **`cwd`** is `null` when the server does not know the directory, which ACP's
  required `cwd` does not allow ([D1](./departures.md#d1)). A client MUST NOT substitute any directory
  for it.
- **`updatedAt`** is the `recordedAt` of the session's most recently
  recorded entry. Continuing an entry with a chunk or patching its body does
  not move it ([transcript.md](./transcript.md#notifications)).
  It is absent for a session that has recorded no entry. A server that keeps
  sessions across a restart keeps it.
- **`lastError`** is set when a turn ends with stop reason `error`, to the
  `message` of the turn's `error` object
  ([prompt-turn.md](./prompt-turn.md#a-turn-that-fails)), and cleared when a
  later turn ends with any other stop reason, `cancelled` and `refusal`
  included. Starting a turn does not clear it, nor does a prompt withdrawn
  before it is inserted, which ends no turn, nor does a `state_update`
  `idle` that ends none. It is also set, to why, when the
  connection to the session's agent ends
  ([When an agent's connection ends](#when-an-agents-connection-ends)). It is
  live state: a server restart clears it.
- **`promptCapabilities`** is what the agent behind the session declared in
  its ACP `initialize` response, in v2's shape: each member an object, `{}`
  included, when granted. `initialize`'s `capabilities.session.prompt` is
  what every agent grants; this member is what this session's does. Like
  `capabilities`, it grants nothing while no agent is bound, so it is `{}`
  for every `_sh.uniji/asleep` or `_sh.uniji/lost` session, since what the next
  prompt binds may declare differently. A client SHOULD withhold a source of
  content it does not grant, saying why ([prompt-turn.md](./prompt-turn.md#sending-a-prompt)).
- **`settings`**, **`checkout`**, **`lastPromptAt`**, **`turnStartedAt`** and
  **`agentSessionId`** describe a session for a reader who has not opened it.
  Each is `null` when the server does not report it. A server that reports one
  MUST push `_sh.uniji/session/changed` when it changes, without the session being
  opened.
- **`lastPromptAt`** is `null` for a session no person has prompted yet.
- **`agentSessionId`** is the agent's own name for the conversation, such as
  the id the agent's own tools resume it by. It is `null` until the agent has
  named one.

### Usage

`usage` is ACP's
[`usage_update`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-usage-updates)
reading, held on the row:

| Member | Type | Meaning |
| --- | --- | --- |
| `used` | integer | Tokens in the context window. ACP's |
| `size` | integer | The context window's size, in tokens. ACP's |
| `measuredAt` | integer | When the reading was taken, in Unix epoch milliseconds. Uniji's |
| `cost` | object, absent until the agent reports one | What the session has cost so far: `amount` and `currency`. ACP's |

- `usage` is `null` until the agent has measured the session. Once set it
  holds the last reading, including after the agent stops reporting one,
  and `measuredAt` stays the time that reading was first taken.
- `size` is never 0: an agent that reports no window gives no reading.
- A reading that omits `cost` keeps the last one, since ACP's cost is
  cumulative.
- It is live state: a server restart clears it.
- ACP's `session/update` `usage_update` carries each new reading on the
  session's own topic, `used`, `size` and `cost` as ACP has them and
  `measuredAt` under the update's `_meta["sh.uniji/usage"]`
  ([subscriptions.md](./subscriptions.md#sequence-numbers)).
- A server MUST send both `used` and `size` in every `usage_update`, as integers.
  ACP lets either be omitted or `null` as a patch; a client of this protocol
  MAY rely on both being present.

| `sh.uniji/usage` | Type | Default | Limit |
| --- | --- | --- | --- |
| `measuredAt` | integer | required | epoch milliseconds |

### Capabilities

`capabilities` says what a client may send to the session over its turn and
its history, under ACP's name for a session's own capabilities
(`subagent_update`'s `capabilities`). Each member takes the form of ACP v2's
per-session capabilities (`SubagentSessionCapabilities.cancel`): an object,
`{}` included, means served, and an absent or `null` member means not
served.

| Member | Grants |
| --- | --- |
| `cancel` | [`session/cancel`](./cancellation.md). ACP's name |
| `steer` | [A `session/prompt` delivered as a steer](./steering.md). Uniji's own |
| `rewind` | [`_sh.uniji/session/rewind`](./rewind.md) in each mode its `modes` lists. Uniji's own |
| `fork` | [`session/fork`](./fork.md), carrying a kind its `history` lists, and a [side chat](./fork.md#side-chats) where its `sideChat` is `true`. ACP's draft method, extended |
| `explain` | [`_sh.uniji/session/explain`](./tool-calls.md#explaining-a-command). Uniji's own |

- Every member but `explain` MUST be absent while the session is unbound, so none of them is on an
  `_sh.uniji/asleep` or `_sh.uniji/lost` session, since what the next bind serves
  may differ. `explain` asks nothing of the session's own agent, and stays.
- A client MUST offer the stop, steer, rewind, fork and explain actions on these members and
  nothing else, and MUST ignore a member it does not recognise.
- A change to any member publishes `_sh.uniji/session/changed`.

> **Divergence.** Some servers report
> `capabilities` on unbound sessions too.

### Settings

`settings` holds one reading per [config option](./session-config-options.md),
in the order the options are listed. A reading carries the option's
`configId`, `name` and, when it has one, `category`, along with its current
`value`:

- for a `select` option, the `name` of the selected choice, or the value's id
  when no choice carries it;
- for a `boolean` option, the boolean.

An option of any other type has no reading. `[]` means the agent offers no
option. The Uniji protocol names no model, mode or level, so a client that
wants the model finds it by `category`.

A server that knows only some values of a session it does not hold, such as
the model alone, MAY report a reading for those only; a missing reading says
nothing of the option. Labels follow the same
[presentation](./session-config-options.md) `session/options` serves.

### Checkout

`checkout` describes the git checkout `cwd` is in. `{"isGit": false}` means
`cwd` is in no repository, and carries no other member. A server that knows the
repository and has read nothing else of the checkout sends `{"isGit": true,
"repo": ...}`, and a client reads no other fact from it: not a detached head, and
not a branch that tracks nothing. Otherwise:

| Member | Type | Meaning |
| --- | --- | --- |
| `isGit` | boolean | `true` |
| `repo` | string, absent when the server cannot tell | The name of the repository `cwd` belongs to ([below](#the-repository)) |
| `branch` | string, absent when detached or not read | The checked-out branch |
| `dirty` | boolean, absent when unknown | Whether the tree has uncommitted changes |
| `worktree` | string, absent for the main checkout | `managed` for a worktree the server made for the session, or `linked` for another linked worktree. A client MUST read an unknown value as a linked worktree |
| `mainCheckout` | string, absent for the main checkout | The absolute path of the repository's main checkout, beside `worktree`. Absent too when the server cannot say. A client offering a recent directory offers this rather than a worktree's `cwd`, and offers nothing for a `managed` worktree without it, nor for a session whose `checkout` is `null`, or names its `repo` alone and a `cwd` whose last component is not that name, since that `cwd` may be a worktree |
| `base` | object, absent when there is none | The branch the session's work is measured against |
| `upstream` | object, absent when the branch tracks nothing | The ref the branch tracks |
| `kept` | string, absent unless held | Why an archived session's `managed` worktree is still on disk: the server removes it on archive, and keeps it while removing it would lose something or something still works inside. Prose for a person, not a code |

`base` and `upstream` carry a `ref`, written as git names it (`main`,
`origin/main`), and `ahead` and `behind`, the commits on either side. A count
is `null` when git could not count it, which leaves the ref still known.

#### The repository

`repo` is the directory name of the repository's main worktree, resolved by
asking git on the server's host, so a session in a linked worktree reports the
repository and not the worktree's branch-named directory. It is absent when git
cannot answer or when `cwd` is `null`. A server resolves it once per session,
when the session is minted or restored. A client that finds no `repo` SHOULD
fall back to the last component of `cwd`.

> **Divergence.** A server whose agent made a `managed` worktree hands it back
> to that agent rather than removing it, and `kept` names the agent when it
> refuses, or when it has no way to be asked. A server whose agent reports a
> checkout's changes only for the directories it observes keeps any other
> checkout at the status it first read, and reports none for a session until
> it has read that session's directory.

### Background and unread

Four facts say whether an `idle` session has anything left for a person. All
are Uniji's: ACP has no read state, and carries background work as a
`background` list of items on `state_update`, not as a count on the session's
row. None changes `state`, which keeps ACP's meaning of
foreground work only: ACP lets background activity continue while an agent
reports `idle`.

- **`background`** is how many pieces of the session's work are still live in
  the background: its child sub-agents, background shells, monitors and
  workflows, each counted only where the agent reports it as a task with an
  end. A paused task is counted, as ACP counts a `paused` call as live
  background work. The session may be idle meanwhile, and the agent will wake
  when they finish. A
  server MUST NOT count work it cannot see end, such as a shell inferred from
  a call and a later notice, which would leave the count stuck above zero. A
  server that cannot observe background work omits the member, and an
  archived session carries none. A client MUST read an absent `background`
  as unknown, not as `0`.
- **`backgroundPaused`** is how many of `background` are paused. A server MUST
  NOT report it above `background`, and omits it when none is paused or
  `background` is absent; a client reads it absent as `0`. A client MUST read
  the paused share from it and the running share as `background` less it,
  never by counting `paused` calls in a transcript, which a client reading a
  page of it cannot see whole.
- **`unreadSince`** is the earliest turn end no client has read. The server
  holds it, so every client reads the same value, and
  `_sh.uniji/session/mark_read` clears it
  ([session-setup.md](./session-setup.md#marking-a-session-read)). A server
  that tracks no read state omits it.
- **`needsUser`** is the agent saying that nothing moves until a person does.
  `background` cannot say this: a live task does not say what ends it, and a
  watcher on a merge mostly ends on a person's action. Nothing is blocked, so
  `state` stays `idle` and a prompt is accepted as usual. How an agent says so is the
  server's own: the protocol defines the member a client reads, not the call that sets it.
  A server also sets it while background work holds a pending permission or
  elicitation and the agent has said nothing, since `state` stays `idle` for
  such a request ([State](#state)). `attention` tells the two apart.
- **`attention`** is present beside `needsUser` when an agent, or a
  review, raised the request, and absent when the server wrote the
  sentence for a request held in the background, which the request itself already shows.
  Its `details` is Markdown to read before acting, absent when the reason says it all. A
  client MAY let a person dismiss a request that carries it
  ([session-setup.md](./session-setup.md#dismissing-a-request)).

### Pending archive

`pendingArchive` says the session is about to be archived, and what that waits on. It is
Uniji's, on a server that declares `capabilities.session._meta["sh.uniji/pendingArchive"]`.

| Value | Meaning |
| --- | --- |
| `armed` | The session is archived when its turn ends normally |
| `checking` | A guard sent the agent to check first ([session-setup.md](./session-setup.md#a-guarded-archive)): nothing is archived until the agent asks again, which arms the session |

- It changes neither `state` nor where a client files the row: the turn is running as any
  other.
- A server MUST clear `armed` when the session is disarmed
  ([session-setup.md](./session-setup.md#keeping-an-armed-session)), cancelled,
  [rewound](./rewind.md#a-running-turn), sent a prompt, closed or archived, or when its turn
  ends otherwise. It MUST clear `checking` when the turn carrying the check ends, and on a
  cancel, a close or another prompt. A prompt the server's own hooks send as a turn ends clears
  neither.
- A server MUST publish an `_sh.uniji/session/changed` for each change.
- A server that keeps sessions across a restart keeps `armed` with a turn that outlives it, and
  MAY forget `checking`.

A client MUST read a value it does not know as none.

### Mark

`mark` is where a person keeps a session in the list, set by
`_sh.uniji/session/set_mark` ([session-setup.md](./session-setup.md#pinning-or-setting-aside-a-session))
on a server that lists a mark in `capabilities.session._meta["sh.uniji/mark"]`. It
is Uniji's: ACP has no notion of it.

| Value | Meaning |
| --- | --- |
| `pinned` | Kept above the rest of the list until unpinned |
| `default` | Ordered with the rest; sent by omitting `mark` |
| `set_aside` | Kept below the rest of the list until brought back. Still live and listed, unlike an archived session |

One field holds both, so a session is never pinned and set aside at once. The
server holds it, so every client shows the same mark. An archived session is
always `default`: archiving clears the mark.

A server that lists no mark holds none, and the wire is unchanged for it: a
client MAY keep the mark itself, keyed by the server and the session, and show
it in the list. A mark the server serves is read from the server only.

A client MUST read a value it does not know as `default`, and a server that
relays one MUST keep it as received
([extensibility.md](./extensibility.md#receiving-what-you-do-not-know)).

### Unattended

`unattended` is true for a session started with `session/new`'s `unattended`
([session-setup.md](./session-setup.md#creating-a-session)): one a program
started for nobody in particular to watch, such as a scheduled job. It is set
once, at the start, and the server keeps it for as long as it keeps the session.

- **It pushes only what needs a person**: `needsUser`, `failed` and `lost`,
  never `finished` ([push.md](./push.md#unattended)).
- **A client MAY list it apart** from the sessions a person started, and SHOULD
  still show it among them while it needs that person: `requires_action`, or a
  `needsUser`.
- A server that does not keep it ignores the request, and its rows carry none.

### Parent

`parent` is the id of the session this one sits under, one the same server lists: a
server that relays others lists theirs, so its own session MAY sit under a relayed one
([session-setup.md](./session-setup.md#moving-a-session)). A new session starts under
its [origin](#origin), a fork included: the server sets `parent` when it creates the session. On a server that lists `sh.uniji/parent` in
`capabilities.session._meta`, `_sh.uniji/session/set_parent` moves it under another
session or to the top level ([session-setup.md](./session-setup.md#moving-a-session)).

- **It is information for a reader**, never a gate: it changes nothing either
  session may do, unless the row is a [tied side chat](#side-chat)'s. A client MAY draw a
  session under its parent.
- **A session outlives its parent.** A session whose parent is not in the list
  is drawn as a row of its own.
- A server with nothing to say omits it, and its sessions are drawn flat.
- **A server that serves no move leaves the wire unchanged for it**: a client MAY
  keep a parent itself, keyed by the server and the session, and draw the list by
  it. A parent on a server that serves the move is read from the server only.

### Origin

`origin` is the session this one came from, on the same server, and how:

| `kind` | This session |
| --- | --- |
| `started` | was started by the other's agent, as `session/new`'s `parent` says ([session-setup.md](./session-setup.md#creating-a-session)) or as the server knows itself |
| `forked` | is a fork of the other ([fork.md](./fork.md)) |
| `subagent` | is a [sub-agent](#sub-agent) of the other's agent |
| `side_chat` | is a [side chat](./fork.md#side-chats) of the other |

- The server sets it when it creates the session, MUST NOT change it, and keeps
  it for as long as it keeps the session. It is the history where `parent` is
  the place.
- A fork's origin is the session it was forked from, itself a fork or not.
- A side chat's origin also holds the `messageId` and the `selection` it was asked
  about, as the request named them, each absent when it named none. No other kind
  carries either.
- A fork's origin also holds `throughMessageId`: the `messageId` of the last message, a
  person's or the agent's, its transcript inherited from its source. It is where the two
  part, so a client MAY mark it there. A server omits it where the fork inherited no
  message, or where it does not know the point, and one that learns the point later MAY
  add it then. No other kind carries it.
- A rewind MAY take the message `throughMessageId` names out of the fork's transcript, and
  leaves the origin as it is. A client that does not find the message marks nothing.
- **It outlives the session it names.** The `sessionId` MAY name a session no
  longer listed.
- A server omits it on a session made from nothing, and on one whose source it
  does not know, which MAY still have a `parent`.
- A client MUST tolerate a `kind` it does not know, and reads it as no origin.

### Side chat

`sideChat` marks a [side chat](./fork.md#side-chats) still tied to its `parent`. It is present
from the side chat's start until a person detaches it, and `origin.kind` stays `side_chat`
after.

- **It follows its parent**: it is archived, restored and deleted with it
  ([session-setup.md](./session-setup.md#what-follows-the-parent)).
- **It is not moved.** A server MUST refuse `_sh.uniji/session/set_parent` on it, and a client
  MUST NOT offer the move.
- **`detachable`** says `_sh.uniji/session/detach` ends the tie
  ([session-setup.md](./session-setup.md#detaching-a-side-chat)). A client offers it only where
  it is `true`.
- A server that ties no side chat to its parent omits it, and a client reads its side chats as
  sessions like any other.

### Sub-agent

`subagent` marks a session an agent brought about on its own to do part of its
parent's work: ACP's subagent session
(`subagent_update`,
[#2939](https://github.com/agentclientprotocol/agent-client-protocol/pull/2939)),
which a server lists as a session of its own. Its `parent` and its `origin`'s
`sessionId` are the session whose agent delegated to it, and the `agent` call on
the parent names it
([tool-calls.md](./tool-calls.md#what-each-kind-carries)).

- **It is listed while it is live.** A server lists a sub-agent while its
  `state` is `running` or `requires_action`: a `session/list` result omits it
  otherwise, and the `_sh.uniji/session/changed` that takes it to `idle` is its
  last on the `sessions` topic. A client MUST remove a sub-agent's row whose
  pushed `state` is neither.
- **Its transcript stays readable.** `_sh.uniji/session/open` and
  `_sh.uniji/session/page` serve it, live or ended, and across a server restart
  ([session-setup.md](./session-setup.md#opening-a-session)). It opens on the
  `session_message` its parent delegated with
  ([transcript.md](./transcript.md#messages-from-another-session)).
- **Its `state` is its own**: `running` while it works, `requires_action`
  while a permission or elicitation it asked for waits, and `idle` once it ended. It is never
  `_sh.uniji/asleep` or `_sh.uniji/lost`: a sub-agent is never bound anew.
- **It takes no prompt, mark, move or archive.** Its `promptCapabilities` grant
  nothing, and a server MUST refuse `session/prompt`,
  `_sh.uniji/session/set_mark`, `_sh.uniji/session/set_parent` and
  `session/archive` on it, and a move of another session under it. A client MUST NOT
  offer a composer, pin, set aside, move or archive on its row.
- **Its options are a reading.** `settings` and the session's `configOptions` say
  the model, effort and permission mode it runs on, as far as its agent reports
  them, and an option MAY list its current value alone. A server MUST refuse
  `session/set_config_option` on it, and a client MUST NOT offer one.
- **It is cancelled only where its agent permits.** `capabilities.cancel` is
  present exactly when the agent granted the child `cancel`
  (`SubagentSessionCapabilities.cancel`), and `session/cancel` then stops the
  child's work alone, leaving its parent's turn running. Every other member
  of `capabilities` is absent.
- **It is active wherever its root is.** A sub-agent is never resumed, so a
  server delivers its session topic to every connection its root session is
  active on ([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)),
  and takes its `session/cancel` there.
- **A permission or elicitation it asks for is answerable on every session above
  it.** It is requested on its own topic, on its root session's and on each
  sub-agent's between them, carried by each one's `_sh.uniji/session/open`, and
  resolved on each ([permissions.md](./permissions.md#asking-every-connection),
  [elicitation.md](./elicitation.md#asking-every-connection)). It is background
  work on its root, whatever turn runs there: its root's turn neither waits on
  it nor ends it.
- **It ends with its root's agent.** When the agent behind its root session
  goes, a server ends a sub-agent still running with a turn end and an
  `error` `state_update`.
- A server that does not serve sub-agents as sessions omits it, and a
  sub-agent stays a call on its parent.

## State

`state`, under the row's `_meta["sh.uniji/session"]`, says what a session is
doing and whether an agent stands behind it.
This section is the one account of it: every other page that names a
session's state points here. Its first three values are ACP's
[`StateUpdate`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-states),
the state of an agent's foreground work; Uniji adds two for a session with no
agent behind it, each `_`-prefixed as ACP spells an extension's value
([extensibility.md](./extensibility.md)). ACP's fourth, `unknown`, is never a
value here, since the rules below always reach one of the five. A client
that receives a `state_update` state it does not recognize MUST NOT read it
as `idle` or keep presenting the previous state as live, and shows a generic
busy state until a known one arrives, as ACP requires
([session states](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-states)).

| Value | Defined by | An agent is bound | Meaning |
| --- | --- | --- | --- |
| `running` | ACP | yes | A turn is running, or has been accepted and is queued to run |
| `requires_action` | ACP | yes | A running turn waits on a permission or an elicitation: it cannot proceed until somebody answers it ([permissions.md](./permissions.md#asking-every-connection)) |
| `idle` | ACP | yes | No turn is running, so none waits on a person; background work may still hold a request, which `needsUser` says |
| `_sh.uniji/asleep` | Uniji | no | No agent, and nothing went wrong: restored after a server restart without its agent and never prompted, or released by `session/close` or `session/archive`. The next prompt binds one |
| `_sh.uniji/lost` | Uniji | no | No agent, because the connection to the session's agent ended under it. The next prompt binds one |

A server MUST derive `state` from live state each time it builds a row,
never from a stored copy, taking the first rule that holds:

1. the connection to the session's agent ended under it, and it has not been
   bound since → `_sh.uniji/lost`;
2. no live ACP session backs it → `_sh.uniji/asleep`;
3. a turn is running or accepted, and a permission or an elicitation
   ([elicitation.md](./elicitation.md)) that blocks it is pending →
   `requires_action`;
4. one or more turns are running or accepted → `running`;
5. otherwise → `idle`.

Only the agent knows which work a request belongs to
([Cancellation](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#cancellation)),
so a server reads one raised while a turn runs, or as the agent opens a turn of
its own, as blocking that turn. One raised while no turn runs is background
work's: it leaves the session `idle`, as ACP has it
([elicitation § Foreground state](https://agentclientprotocol.com/protocol/v2/elicitation#foreground-state)),
and a later turn does not wait on it. `needsUser` surfaces it instead
([Background and unread](#background-and-unread)).

A turn counts from the moment `session/prompt` is acknowledged, not from when
the agent starts it, and a turn the agent starts on its own counts too
([prompt-turn.md](./prompt-turn.md)). ACP's `idle` lets background work go on;
Uniji's `idle` does too, and a turn the agent starts on its own makes it
`running`.

`state` does not consult `lastError`. A session whose every turn fails is
`idle` between turns, with its trouble in `lastError`. `_sh.uniji/asleep` does
not say whether the session was closed, archived or restored: `archivedAt` says
whether it is archived, and a reader can act on the rest no differently.

```mermaid
stateDiagram-v2
    direction LR
    state "_sh.uniji/asleep" as asleep
    state "_sh.uniji/lost" as lost
    state "agent bound" as bound {
        idle --> running: prompt
        running --> requires_action: permission requested
        requires_action --> running: permission resolved
        running --> idle: turn ends
    }
    [*] --> idle: session/new
    [*] --> asleep: server restart, agent gone
    [*] --> bound: server restart, agent kept
    bound --> asleep: session/close or session/archive
    bound --> lost: agent's connection ends
    asleep --> idle: bind
    lost --> idle: bind
```

### Where a client reads it

- **`session/list` and `_sh.uniji/session/open` answer the full `state`**, all
  five values, which a server MUST send on every row `session/list` answers.
  It is what a client reads after a reconnect, and the fallback for a client
  that missed live state.
- **The row `_sh.uniji/session/changed` pushes states it too**, read from
  the same live source as the session's `state_update`. A server MUST omit
  `state` from a pushed row only while an agent is bound and the server does
  not know its turn state, and MUST NOT state a bound value it did not read
  that way.
- **A client reads the turn state of a session active on its connection from
  ACP's `state_update`** on the session's own topic
  ([prompt-turn.md](./prompt-turn.md#session-state)), and **every other
  session's from its pushed rows**, which win over any `state_update` before them
  ([session-setup.md](./session-setup.md#a-session-active-on-a-connection)).
- **An ACP client** reads the same `session/update`s: a `state_update` when
  the agent's state moves and a `usage_update` when `usage` does. No
  `session_info_update` is sent, since the row travels whole as
  `_sh.uniji/session/changed`, which such a client ignores.

The row and `state_update` state one fact from one source, so for a session
not active on the connection the later of the two is current, and for an
active one the row's bound state never overrides the `state_update`s.

### Merging a pushed row

A pushed row replaces every member of the row a client holds but `state`, which
it and the session's `state_update`s move by this table. A **bound** state is
`idle`, `running` or `requires_action`; every other value is unbound, one the
client does not know included. **Active** means active on the client's
connection.

| What arrives | Over a bound state | Over an unbound state | Over no row |
| --- | --- | --- | --- |
| `_sh.uniji/session/changed` with no `state` | The state held stands | `idle` | A new row, `idle` |
| `_sh.uniji/session/changed` with an unbound `state` | The row's | The row's | A new row, the row's |
| `_sh.uniji/session/changed` with a bound `state`, the session active | The state held stands | The row's | A new row, the row's |
| `_sh.uniji/session/changed` with a bound `state`, the session not active | The row's | The row's | A new row, the row's |
| `state_update` `running` or `requires_action` | That state | That state | Nothing, or kept for the row to come |
| `state_update` `idle` | `idle` | The state held stands | Nothing |
| A `session/list` row, or `_sh.uniji/session/open`'s `state` | The state answered | The state answered | The state answered |

- An absent `state` says an agent is bound and the server does not know its
  turn. A client MUST NOT read it as `idle` over a bound state.
- A client MUST NOT read a bound `state` on a pushed row over the turn state of
  a session active on its connection: a server sends no `state_update` for a
  state it has already sent, so a client that connected mid-turn hears only
  the turn's end, and the row may be read before or after it.
- A client MUST apply a `state_update` whether or not its session is active: a
  server sends the state it replays for `session/resume` before the answer
  that makes the session active.
- A session that stops being active on the connection takes the state of the
  next row that states one.
- A `state_update` `idle` binds no agent. A server sends one after the row that
  says a running session lost its agent or went to sleep.
- A client MAY keep a turn state that a `state_update` gave it on this
  connection over a bound state answered by `session/list`, since a
  `state_update` carries no `seq` to say which of the two is later.

### Turn state in a list

`state_update` travels on `session:<id>` only, and the `sessions` topic carries
each session's turn state on its rows. What a list shows does not depend on
which of them its connection receives
([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)):

- For a session active on its connection, a client shows the turn state its
  `state_update`s say.
- For any other row, it shows the state its latest pushed row states, or the
  one `session/list` or `_sh.uniji/session/open` last answered.

### Decoding

The value set is open, as ACP's is. A server MUST send one of the five values
above unless it has one of its own to report, which it spells beginning with
`_`; any other value is reserved for later versions of this page or of ACP.

A row with no `sessionId`, `title` or `_meta["sh.uniji/session"]`, or with no
`agent`, `createdAt`, `capabilities` or `promptCapabilities`
there, is malformed, and so is a `session/list` row with no `state`.
A client that receives a value it does not know, a bare `asleep` or `lost`
included, MUST keep it as received and read the session as having no agent
bound. It MUST NOT read the value as `idle`, which would report a session with
no agent as one waiting for a prompt, nor as any other known value. It MAY show
the value verbatim. A malformed row costs that row only: a client MUST NOT
discard the rest of a `session/list` result for it.

## What an agent may not supply

A server sends a member its agent cannot supply as `null`, and a client reads
`null` as unknown rather than as a fact:

- **`headline`**: a server whose agent exposes no transcript, or none until a
  task finishes, sends `null` until it has one.
- **`lastError`**: a server whose agent reports a failure with no message sends
  `"failed"` rather than `null`, so a failed session is not read as a clean
  one.
- **`updatedAt`**: a server whose agent gives only a coarse last-updated
  time sends that time; it MUST NOT send the creation time in its place.
- **`requires_action`**: a session whose agent has no way to ask a person
  anything never reaches it.
- **`_sh.uniji/lost`**: a session whose agent cannot die under it, or whose dead
  agent is reported as a failed turn, never reaches it.

No state, member or push here needs a capability: each gap is a value a
client already reads.

## Headline

`headline` is read off the most recent transcript entry that has something to
say, walking back past entries that do not:

| Entry | Phrase |
| --- | --- |
| message, thought | its first non-blank line, trimmed |
| tool call | for an `mcp` [source](./tool-calls.md#where-a-call-comes-from), `<server> · <tool in words>` (`tracker · Create issue`); else the first non-blank line of its title, as one inline code span (fenced past any backtick it holds) when its kind is `execute` |
| permission | the first non-blank line of its title, if it has one |
| elicitation | the first non-blank line of its form's first property's `title`, else of that property's `description`, else of its message, prefixed with "asked: " |
| plan | the step in progress, else the first pending step; a plan with neither says nothing |
| diff | its path |
| turn end, unknown kind | nothing |

It is `null` when no entry has anything to say. A server derives it on every
read and stores it nowhere. It is sent whole, however long: fitting it to a row
is the client's layout. It is a fact, not a sentence, and is not ranked against
`state` or `lastError`.

## `_sh.uniji/session/changed`

```json
{"jsonrpc": "2.0", "method": "_sh.uniji/session/changed", "params": {
  "session": {"sessionId": "sess_123", "title": "Fix the parser", "cwd": "/home/someone/project",
    "_meta": {"sh.uniji/session": {"agent": "agent-a", "...": "..."}}},
  "_meta": {"sh.uniji/seq": {"seq": 42, "topic": "sessions"}}
}}
```

| `_sh.uniji/session/changed` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `session` | params | [`SessionInfo`](#the-row) | required | |
| `_meta["sh.uniji/seq"]` | params | object | required | [subscriptions.md](./subscriptions.md#sequence-numbers) |

`_sh.uniji/session/changed` carries one session's **whole** `SessionInfo` as
it stands now, on the `sessions` topic, its turn state included
([Where a client reads it](#where-a-client-reads-it)). It is not a delta. A client MUST
replace the row with that id by the one it carries, adding it if the client
has no such row, with the `state` the
[merge table](#merging-a-pushed-row) gives, subject to the
[ordering rule](#ordering-the-sessions-topic).
A client that misses one is stale until the next, never wrong.

ACP's `session_info_update` patches a session's `title`, `updatedAt` and
`_meta` on the session's own stream. A server does not send it: the Uniji
protocol's push carries the whole row instead,
to every client of the list, so a client never assembles a row from parts.
It is an extension method, so an ACP client that does not know it ignores it.

A server MUST publish an `_sh.uniji/session/changed` after every change to a
session's `state`, `title`, `lastError`, `archivedAt`, `mark`,
`parent` or `capabilities`, and when a session is created. Concretely, after:

- `session/new` creates a session, before it answers;
- a bind, which takes a session out of `_sh.uniji/asleep` or `_sh.uniji/lost`;
- `session/prompt` is accepted on a bound session;
- a permission or an elicitation is requested, or answered;
- `cancel` resolves the turn's pending permissions and elicitations;
- a turn ends, however it ends, which also covers a change to `lastError`;
- the agent starts or ends a turn of its own;
- `session/close` releases a bound session;
- `session/archive` files a session, bound or not;
- `session/unarchive` or a prompt brings an archived session back;
- the connection to the session's agent ends;
- `session/set_title`, or the adoption of a title the agent volunteered;
- `_sh.uniji/session/set_mark`, `_sh.uniji/session/set_parent`, `_sh.uniji/session/detach` or
  `_sh.uniji/session/mark_read` changes the row.

A server MAY publish a row identical to the last one it published.

A server MUST build each row and assign its `seq` together, so that of two
publications about one session, the higher `seq` always carries the later
reading.

`updatedAt` and `headline` move with every recorded entry,
streamed chunks included, and a server need not publish at that rate. In a
pushed row they are current only as of that push; a `session/list` row is
current in every field. A client MUST NOT infer from a still `updatedAt`
that a session is not running; its `state` says that.

## When an agent's connection ends

When the connection to an agent ends, a server moves each session that was
bound to that connection to `_sh.uniji/lost` and sets its `lastError` to why. For
each such session, in order:

1. an `_sh.uniji/session/changed` whose state is `_sh.uniji/lost` and whose
   `lastError` says why;
2. if a turn was running, its end with stop reason `error`, whose `error`
   object carries `AGENT_UNAVAILABLE`, on the session's own topic
   ([prompt-turn.md](./prompt-turn.md#an-agent-that-exits)).

A session that was not bound to the ended connection (asleep, or already bound
to a newer connection to the same agent) MUST NOT be reported, and its state
MUST NOT change.

`_sh.uniji/lost` is about the session's agent, not about a turn. A turn that
failed while its agent lives on ends with the agent's own error and leaves the
session `idle`, and the two MUST NOT be conflated
([prompt-turn.md](./prompt-turn.md#a-turn-that-fails)). ACP has no
counterpart: an agent's connection ending is outside the protocol it speaks.

## `_sh.uniji/session/deleted`

```json
{"jsonrpc": "2.0", "method": "_sh.uniji/session/deleted", "params": {
  "sessionId": "sess_123",
  "_meta": {"sh.uniji/seq": {"seq": 44, "topic": "sessions"}}
}}
```

| `_sh.uniji/session/deleted` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `_meta["sh.uniji/seq"]` | params | object | required | [subscriptions.md](./subscriptions.md#sequence-numbers) |

A server publishes one `_sh.uniji/session/deleted` when a session leaves its list
for good ([session-setup.md](./session-setup.md#deleting-a-session)), after
the session's last `_sh.uniji/session/changed`. A client MUST remove the row. An
archived session is not deleted: it is an `_sh.uniji/session/changed` with
`archivedAt` set, and a client showing only active sessions removes that row too.

## Ordering the `sessions` topic

`_sh.uniji/session/changed` and `_sh.uniji/session/deleted` are the `sessions`
topic's events. Each
carries a `seq` from one counter the server keeps for the topic, and a
`session/list` result carries the `seq` its snapshot reflects
([session-setup.md](./session-setup.md#listing-sessions)).

The counter MAY start again at zero when the server does, so a client compares
no `seq` across connections and lists again on each one.

A client keeps one **watermark** for the topic: the highest `seq` it has
applied.

- It MUST apply an event whose `seq` is above the watermark, then raise the
  watermark to it, and MUST drop an event at or below it.
- It MUST apply a `session/list` result whose `seq` is at or above the
  watermark, then set the watermark to it, and MUST discard one below it. How a
  whole, a filtered and a partial result apply is under
  [Applying a result](./session-setup.md#applying-a-result). A client holding a
  list per filter keeps a watermark for each.
- It MUST reset the watermark on every new connection, before reading anything
  on it. A reconnect can reach a restarted server whose counter began again at
  zero; a watermark carried across would drop every event from it.

After a reconnect a client SHOULD call `session/list` rather than rely on
pushes alone.

## What a server derives, and what a client decides

A server decides every fact a row states: the state and its precedence,
whether an agent is bound, when the session was last active, why its last turn
failed, its headline and its repository. There is one right answer to each, and
a client MUST NOT recompute one from other fields or from its own history.

A client decides how to present them: how it groups rows, what age counts as
stale, how loudly a row shows `lastError`, how much of a `headline` fits, and
what it shows for a state it does not know. Two clients may present one row
differently, and neither is wrong.
