# Subscriptions

Remote clients disconnect constantly (a phone locking is not an error), so a
server numbers what it sends, and a client that comes back re-reads a snapshot
and reconciles it with the live stream by number. This page specifies the
**topics** events belong to, which of them reach a connection, the **sequence
numbers** (`seq`) events carry, what **every server** provides, the
`_sh.uniji/subscribe` method that names the topics a session's activity does
not carry, and how a client reconciles a snapshot with the live stream.

A session's events follow ACP: they reach the connections where the session is
active ([Session lifecycle](https://agentclientprotocol.com/protocol/v2/session-setup#session-lifecycle)),
and a client resumes the sessions it opens, shows or waits on, never every
session it lists ([Which sessions a client resumes](#which-sessions-a-client-resumes)).
Every session's
row reaches a Uniji client as `_sh.uniji/session/changed`, an extension,
whether the session is active on its connection or not
([session-state.md](./session-state.md)). Subscription is opt-in, and optional
for a server too: `_sh.uniji/subscribe` names the session list, the accounts or agents' sign-ins,
on a server that declares the
[`sh.uniji/subscriptions` capability](#the-shunijisubscriptions-capability).

**ACP numbers no notification.** A client coming back calls `session/resume`
with
[`replayFrom`](https://agentclientprotocol.com/protocol/v2/session-setup#resuming-sessions),
which replays the history the agent retains, and nothing tells it which. Uniji
numbers what it records, so a client that re-reads can tell which live events
its snapshot holds. Sequencing sits in a notification's `_meta`, which an ACP
client ignores, and such a client resumes as ACP has it.

## Topics

A topic is a string naming a stream.

| Topic | Carries | Reaches a connection |
| --- | --- | --- |
| `session:<id>` | One session's events: its transcript, its turns, its permissions, its configuration, its commands and its notices | While the session is active on it ([below](#a-session-active-on-a-connection)) |
| `sessions` | The list of sessions: `_sh.uniji/session/changed` and `_sh.uniji/session/deleted` | A Uniji client always; an ACP client once it names it |
| `accounts` | Account usage, on a server that advertises `sh.uniji/accounts` | A connection that named it ([accounts.md](./accounts.md)) |
| `auth` | Agents' sign-ins, on a server that advertises `sh.uniji/auth` | A connection that named it ([accounts.md](./accounts.md#the-auth-topic)) |

- `<id>` is the whole session id, colons included: a server strips the
  `session:` prefix once and does not split on colons.
- A server MUST refuse a topic of any other shape with `INVALID_PARAMS`
  (`-32602`), naming the string it could not read. That includes a bare
  `session:`.
- A server MUST refuse a `_sh.uniji/subscribe` naming a topic its capability's
  `topics` does not list with `INVALID_PARAMS`. A `session:<id>` topic is never
  listed: a session's events follow its activity, so it is not named.

A session's commands are the agent's, and travel on its topic as ACP's
`session/update` `available_commands_update`.

Error codes are specified in [errors.md](./errors.md); which events each topic
carries, in the table under [Sequence numbers](#sequence-numbers).

## What a connection receives

Once a connection is promoted by `initialize` ([initialization.md](./initialization.md)),
it receives the events of each session active on it, whatever its kind. Beyond
those, what a server MUST deliver depends on whether its latest successful
`initialize` carried `_meta["sh.uniji/initialize"]`. One that did is a **Uniji
client**, and also receives the `sessions` topic and every event that belongs
to no topic.

One that did not, or whose `sh.uniji/initialize` does not decode, which reads as
absent ([initialization.md](./initialization.md#initialize)), is an **ACP client**, and also receives
the `sessions` topic once it names it with `_sh.uniji/subscribe`, and nothing
else. An event that belongs to no topic does not reach it.

**`accounts` and `auth` are apart from both**: a connection receives the events of
either only while it is subscribed to it ([accounts.md](./accounts.md#the-accounts-topic)).

A connection that has not completed `initialize` receives no event at all.

Besides these events, a connection receives the replies to its own requests and
what follows them: the replay of a `session/resume` it sent with `replayFrom`.

### A session active on a connection

ACP makes a session active on the connection that created or resumed it, until
it is closed there or the connection ends, and sends that session's updates on
that connection
([Session lifecycle](https://agentclientprotocol.com/protocol/v2/session-setup#session-lifecycle)).
A server delivers a session's topic to each connection where it is active, by
the same record that decides which session-scoped requests a connection may
send ([session-setup.md](./session-setup.md#a-session-active-on-a-connection)):

- A successful `session/new` or `session/resume` makes its session active, and a
  successful `session/fork` the session it answers with, as ACP's draft
  lifecycle makes a fork's new session active. A refused request makes nothing
  active.
- A prompt makes nothing active, and neither does `_sh.uniji/session/open`: ACP
  makes a session active through those three requests alone. A client that
  reads a session without resuming it, as a session read from the archive,
  receives none of its live events.
- The connection receives the topic's events from then on, Uniji's own
  included, which an ACP client ignores as it ignores any extension.
- Its `session/close`, `session/archive` or `session/delete` of the session ends
  that delivery, so no event of the session follows the reply. An archive
  answered `checking: true` ends nothing: the session is not archived yet. A session
  resumed again is active once, as ACP has a resume of an active session
  synchronize it again, so its first close ends the delivery.
- A `session/close` from another connection stops the agent and ends nothing on
  this one: ACP closes a session on the connection that closes it, and the
  session stays active on this one. Its updates continue when a client prompts
  it again.
- The session's deletion ends the delivery, since a deleted session sends
  nothing more.
- A sub-agent's topic reaches every connection its root session is active on,
  since a sub-agent is never resumed
  ([session-state.md](./session-state.md#sub-agent)).

A connection holds what is active on it until it closes, or until a repeated
`initialize` restarts its stream ([initialization.md](./initialization.md)).
A client coming back on a new connection resumes the sessions it shows again.

A resume loses no event of its session. From the moment a server starts on a
request that may make a session active until it has settled the request, before
the reply is written, it holds every event that session may claim rather than
dropping it, then delivers those the request claims ahead of any later event of
the session. A server MAY close a connection holding more than it lets any
connection [fall behind](#a-connection-that-falls-behind-is-closed) by.
`session/resume`'s replay is written before its reply, and a held or live event
the replay reflects is dropped, so the history comes before every live update
it does not already hold ([transcript.md](./transcript.md#one-stream-for-every-client)).
A `config_option_update` the request itself raised is not sent to that
connection, since its result carries the set
([session-config-options.md](./session-config-options.md)).

### Which sessions a client resumes

A row pushed on `sessions` states the session's turn state
([session-state.md](./session-state.md#turn-state-in-a-list)), so a client's
list stays live without resuming the sessions it lists. A Uniji client:

- resumes a session it opens, shows or waits on, before it reads it with
  `_sh.uniji/session/open`, so its transcript, its asks and its other updates
  reach the connection;
- does not resume every session it lists: on a server whose resume loads its
  agent, that loads every agent on each connection, and a resume that reaches
  the server after another client archived the session brings it back;
- does not resume an archived session, since a resume brings it back to the
  active list ([session-setup.md](./session-setup.md#resuming-a-session)). A
  session opened from the archive is read with `_sh.uniji/session/open` alone,
  and receives none of its live events.

## Sequence numbers

A **`seq`** is the ordinal of a record in the stream its topic counts. It is
there for one purpose: a snapshot names the last `seq` it reflects, so a client
can tell which live events the snapshot already holds
([Reconciling](#reconciling-a-snapshot-with-the-live-stream)). Nothing asks a
server for the events after a `seq`; a client that missed some re-reads.

- On `session:<id>`, it is the ordinal of a record in what the server keeps of
  the session: the first record is `seq: 1`, and a record's `seq` and its
  position are one fact. A server that keeps nothing counts the session's
  records since it began reading it.
- On `sessions`, it counts list events since the server started, and starts
  again with the server.
- On `accounts`, it counts account changes since the server started, and starts
  again with the server. On `auth`, it counts agents' sign-in readings the same way.

A `seq` is not an `EntryId`. An id names an entry, which keeps its id while it
grows and is patched; a `seq` names a record, and a chunk or a patch takes a
new one without minting an id.

| Notification | Topic | Carries `seq` |
| --- | --- | :---: |
| `session/update` carrying `sh.uniji/entry`: a whole entry, a chunk or a patch | `session:<id>` | yes |
| `session/update` `config_option_update` | `session:<id>` | yes, when the server records the change |
| `session/update` `state_update`, `_sh.uniji/permission/requested`, `_sh.uniji/permission/resolved`, `_sh.uniji/elicitation/requested`, `_sh.uniji/elicitation/resolved` | `session:<id>` | no |
| `session/update` `usage_update`, `available_commands_update` | `session:<id>` | no |
| `session/update` `notice`, `plan_removed`, `prompt_suggestions_update`, `cursor_update`, `session_rewound` | `session:<id>` | no |
| `session/update` `replay_complete`, to the connection whose `session/resume` asked for a replay | `session:<id>` | no |
| `_sh.uniji/session/transcript_replaced` | `session:<id>` | no |
| `_sh.uniji/session/changed`, `_sh.uniji/session/deleted` | `sessions` | yes |
| `_sh.uniji/account/changed`, `_sh.uniji/account/removed` | `accounts` | yes |
| `_sh.uniji/auth/changed` | `auth` | yes |
| [`_sh.uniji/backend/changed`](./servers.md#when-a-link-changes) | none | no |
| [`_sh.uniji/agents/changed`](./initialization.md#when-the-agents-change) | none | no |
| [`_sh.uniji/server/stopping`](./transports.md#a-server-that-stops) | none | no |

`config_option_update` carries the session's whole option set
([session-config-options.md](./session-config-options.md)). A change a server
announces without recording it, such as options read back when an agent is
bound again, carries no `seq` and is live-only.

`usage_update` is sent when a session's `used` or `size`
changes, and never for an unchanged reading. It carries no `seq`:
the reading is session state, and a client that comes back reads the current
one from the row's `usage` ([session-state.md](./session-state.md)).
ACP's
[`available_commands_update`](https://agentclientprotocol.com/protocol/v2/slash-commands#notifications)
carries none either: ACP says such an update describes a past value and
is not replayed
([Current-State Synchronization](https://agentclientprotocol.com/protocol/v2/session-setup#current-state-synchronization)),
and a client that comes back reads the current commands from `_sh.uniji/session/open`'s `availableCommands`.

ACP's
[`notice`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-notices)
is live-only: ACP says a notice is not history and SHOULD NOT be
replayed, so a server records nothing for it and gives it no `seq`. A client
that was not connected when one was sent never sees it.

Uniji keeps ACP's `plan_removed` live-only too: it follows the patch that empties the
plan's entry, and that patch is the record. A client that reads the session
afterwards reads the entry empty and no `plan_removed`
([transcript.md](./transcript.md#plan_update)).

`_sh.uniji/backend/changed` carries a listed server's whole state and none is missed: the
`initialize` result lists them all as the connection's stream starts
([servers.md](./servers.md#when-a-link-changes)).

A server sends these updates for every session active on a connection, not
only the one it prompted ([A session active on a connection](#a-session-active-on-a-connection)).

A **sequenced** notification, whatever its method, carries `sh.uniji/seq` in its
params' `_meta`, and a **live-only** one carries none:

| `sh.uniji/seq` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `seq` | integer | required | 1 or more | The record's ordinal on the topic |
| `topic` | string | required | `sessions`, `accounts`, `auth` or `session:<id>` | The topic `seq` counts on |

A client MUST NOT compare a `seq` across topics: each topic has its own count.
On a `session/update` it sits beside the entry's `sh.uniji/entry`
([transcript.md](./transcript.md#notifications)):

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "s1",
    "update": {
      "sessionUpdate": "agent_message_chunk", "messageId": "msg_3",
      "content": {"type": "text", "text": "here it is."}
    },
    "_meta": {
      "sh.uniji/seq": {"seq": 42, "topic": "session:s1"},
      "sh.uniji/entry": {"id": 8, "op": "append", "at": 1758870005123}
    }
  }
}
```

and on a notification of Uniji's own:

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/session/deleted",
  "params": {
    "sessionId": "s1",
    "_meta": {"sh.uniji/seq": {"seq": 17, "topic": "sessions"}}
  }
}
```

- Within one topic, `seq` values ascend but are **not contiguous**. What a
  server keeps of a session also holds records that produce no notification on
  the session's topic (its header, a rename), and each consumes an ordinal. A
  client MUST NOT read a skipped number as a lost event.
- A server MUST deliver the sequenced events of one topic in ascending `seq`
  order ([What every server provides](#what-every-server-provides)).
- An event that describes a moment rather than a record (a permission
  waiting, a turn ending) carries no `seq`.
  [`_sh.uniji/session/open`](./session-setup.md) is where a client that missed one
  recovers it, as `state` and `pendingPermissions`.
- An event whose record could not be written is still sent, live-only.

## What every server provides

Whether or not it serves `_sh.uniji/subscribe`, a server:

1. MUST return with `_sh.uniji/session/open` the `seq` its transcript reflects, with
   `session/list` the `sessions` `seq` its rows reflect, and with
   `_sh.uniji/account/list` and `_sh.uniji/auth/status`, where it serves them, the
   `accounts` and `auth` `seq` they reflect, each read together with its snapshot
   ([Reconciling](#reconciling-a-snapshot-with-the-live-stream)).
2. MUST deliver the sequenced events of one topic to one connection in
   ascending `seq` order. That holds when a server rebuilds a topic's stream
   under a live connection, as when it re-reads a transcript its agent
   replaced: the rebuilt stream continues numbering above the one it replaced,
   so no client holding an older snapshot reads a new event as an echo.
3. MUST close a connection that falls behind
   ([below](#a-connection-that-falls-behind-is-closed)) rather than drop events
   from it.

A client MAY rely on those three on every server. It MUST NOT compare a `seq`
across connections: a counter may restart with the server, as `sessions` does
on every server. A client re-reads on every connection: connect,
`session/list`, resume and `_sh.uniji/session/open` each session shown, and
reconcile by the snapshots' `seq`.

[`_sh.uniji/subscribe`](#_shunijisubscribe) is what a server serving it adds: a
connection names the session list, the accounts or agents' sign-ins.

## `_sh.uniji/subscribe`

```json
{"jsonrpc": "2.0", "id": 7, "method": "_sh.uniji/subscribe",
 "params": {"topic": "sessions"}}
```

```json
{"jsonrpc": "2.0", "id": 7,
 "result": {"topic": "sessions", "seq": 60}}
```

| `_sh.uniji/subscribe` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `topic` | params | string | required | `sessions`, `accounts`, `auth` or `session:<id>`, as `sh.uniji/subscriptions` lists | The topic to receive |
| `topic` | result | string | required | | The topic subscribed |
| `seq` | result | integer | required | 0 or more | The topic's current `seq`: the last one the server has assigned |

A server:

1. After the reply, MUST deliver every event of the topic whose `seq` is
   greater than the reply's `seq`, exactly once, and MUST NOT deliver one at or
   below it. Unsequenced events of the topic are delivered as they happen.
2. MUST NOT deliver an event of the topic whose `seq` is greater than the
   reply's `seq` before the reply. It holds what it publishes meanwhile, and
   MAY hold the connection's other events with it.

A subscription carries no history. A client reads what the topic holds from
its snapshot (`session/list` for `sessions`, `_sh.uniji/account/list` for
`accounts`, `_sh.uniji/auth/status` of each agent for `auth`) and reconciles it with the live stream as
[below](#reconciling-a-snapshot-with-the-live-stream).

A client MUST subscribe to a topic before it reads that topic's snapshot, on
every connection: an event published between a snapshot and a later
subscription reaches it in neither, since the reply's `seq` is above it and the
topic was not yet delivered. For the same reason a client resumes a session
before it reads it with `_sh.uniji/session/open`.

`_sh.uniji/subscribe` **adds** a topic; it never replaces the set. Subscribing
again to a topic already named keeps it subscribed, from the new reply's `seq`.
A connection holds the topics it named until it closes.

`_sh.uniji/subscribe` is served by a server that declares `sh.uniji/subscriptions`. One that does
not answers it with `METHOD_NOT_FOUND` (`-32601`).

## A replaced transcript

An agent can rewrite a session's history under a live connection, as a
rewind does. The new transcript does not extend the snapshot a client holds,
so no run of transcript updates can bring that snapshot up to date. The
server says so with a push instead:

```json
{"jsonrpc": "2.0", "method": "_sh.uniji/session/transcript_replaced",
 "params": {"sessionId": "s1"}}
```

| `_sh.uniji/session/transcript_replaced` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |

- A server whose session's transcript stops extending what it last served
  MUST publish `_sh.uniji/session/transcript_replaced` on that session's topic.
- A client receiving it MUST discard its transcript for that session and
  re-read it with `_sh.uniji/session/open`, then reconcile as
  [below](#reconciling-a-snapshot-with-the-live-stream). A client not holding
  that session ignores it.
- It carries no `seq`. A client that missed it while disconnected re-reads the
  session on reconnecting anyway.
- The rebuilt stream numbers above the one it replaced
  ([What every server provides](#what-every-server-provides), item 2), so an
  event that arrives between the push and the re-read is never mistaken for
  an echo.

## Reconciling a snapshot with the live stream

A snapshot and the live stream overlap. A server writes a record before it
broadcasts it, so an entry already in a `_sh.uniji/session/open` reply can still arrive
as a notification afterwards. The snapshot's `seq` settles which is which.

**A session.** `_sh.uniji/session/open` returns the `seq` its `transcript` reflects:
every record up to and including it is in the snapshot. A server MUST read the
two together, so they cannot disagree. `_sh.uniji/session/page` answers the same
kind of snapshot, of one page.

**Events before the reply.** From the moment it reads a snapshot until it has
written the reply, a server MUST hold every event of that session's topic it
publishes, sequenced or live-only. So an event above the snapshot's `seq`
always follows the reply, and a client holds nothing back while its request is
unanswered. A server MAY hold the connection's other events as long, so that
they keep their order. It MUST NOT hold any event while it waits for what it
reads the snapshot from, so a slow open delays no other session.

A client:

- MUST drop an event on that session's topic whose `seq` is at or below the
  snapshot's `seq`, on whichever side of the reply it arrives;
- MUST apply a live-only event that follows the reply, which no snapshot covers;
- folds the rest as [transcript.md](./transcript.md) § *Folding a transcript*
  describes.

**The list of sessions.** `session/list` returns the `sessions` `seq` its
snapshot reflects, and a client reconciles it with the topic's events by the
watermark rule in
[session-state.md](./session-state.md#ordering-the-sessions-topic).

**The accounts.** `_sh.uniji/account/list` returns the `accounts` `seq` its answer
reflects, held and reconciled as
[accounts.md](./accounts.md#applying-a-list-and-its-changes) has it. An agent's
`_sh.uniji/auth/status` does the same on `auth` ([accounts.md](./accounts.md#the-auth-topic)).

## A connection that falls behind is closed

A connection that stops reading long enough for its outbound queue to fill is
**closed** by the server rather than left open with a hole in its stream, and its queue is bounded so that it
does fill. The close is the only signal that events were lost: a partial
stream would leave a client unable to tell which topics lost what.

A client MUST therefore treat a closed connection as "reconnect, then re-read":

1. connect and `initialize` again;
2. reset its `sessions` watermark, and `session/list`, and follow the accounts
   again if it did;
3. for each session it shows, resume it and `_sh.uniji/session/open` it.

## The `sh.uniji/subscriptions` capability

A server that serves `_sh.uniji/subscribe` says so in its
`initialize` result, under `capabilities._meta` ([initialization.md](./initialization.md#capabilities)):

```json
{
  "capabilities": {
    "_meta": {
      "sh.uniji/subscriptions": {
        "topics": ["sessions", "accounts"]
      }
    }
  }
}
```

| `sh.uniji/subscriptions` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `topics` | array of strings | required | `sessions`, `accounts`, `auth` | The topics served. `accounts` is listed when the server advertises `sh.uniji/accounts`, `auth` when it advertises `sh.uniji/auth`, and only then. A server may list it alone, and then serves no other topic. A session's topic is never listed, since it follows the session's activity |

A client that finds the key absent, or cannot decode it, SHOULD NOT call
`_sh.uniji/subscribe`.
