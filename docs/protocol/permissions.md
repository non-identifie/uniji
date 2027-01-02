# Permissions

The Uniji protocol carries ACP's
[permission request](https://agentclientprotocol.com/protocol/v2/tool-calls#requesting-permission):
the request a client receives is ACP v2's `RequestPermissionRequest`, and the
answer it sends is ACP's `RequestPermissionOutcome`. Their members, the
[option kinds](https://agentclientprotocol.com/protocol/v2/tool-calls#permission-options),
the subjects and the outcomes mean what ACP says, and this page does not
restate them. It specifies only what Uniji adds so that several clients can see one request and any of them can
answer it.

**The server never originates an answer.** Every answer it gives the agent
either came from a connection, as its response to `session/request_permission`
or through `_sh.uniji/permission/respond`, or is `cancelled`. ACP lets a client answer on the user's behalf, and a Uniji server
does not. It forwards the agent's question and returns a person's choice, and
keeps no rules or remembered answers of its own, since the agent already
remembers what an `_always` option grants. Where the server is not the agent's
only client, a person may answer at another one, and the server reports that
answer ([`_sh.uniji/permission/resolved`](#_shunijipermissionresolved)).

## Asking every connection

ACP's request goes from the agent to its one client, and that client's
response is the answer. A Uniji server is that client to the agent, and asks
its own clients in turn with ACP's request: it sends
`session/request_permission` to every connection where the request's session is
[active](./session-setup.md#a-session-active-on-a-connection), the first valid
answer wins, and the other requests are withdrawn with
[`$/cancel_request`](https://agentclientprotocol.com/protocol/v2/cancellation).
The answer is ACP's: `selected` picks an option, and `cancelled` dismisses the
request ([Cancelling](#cancelling)).

```json
{ "jsonrpc": "2.0", "id": "question-4", "method": "session/request_permission", "params": {
  "sessionId": "sess_123", "title": "Write src/main.rs",
  "options": [{ "optionId": "allow", "name": "Allow", "kind": "allow_once" }],
  "_meta": { "sh.uniji/permission": { "permissionId": "sess_123/perm-7" } }
} }
```

| `session/request_permission` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `title` | params | string | required | |
| `description` | params | string | absent | |
| `subject` | params | `RequestPermissionSubject` | absent | |
| `options` | params | array of `PermissionOption` | required | at least one |
| `_meta["sh.uniji/permission"]` | params | object | required | |
| `outcome` | result | `RequestPermissionOutcome` | required | `selected` naming an offered option, or `cancelled` |

| `sh.uniji/permission` | Type | Default | Limit |
| --- | --- | --- | --- |
| `permissionId` | string | required | [A question's id](#a-questions-id) |

- The params are ACP's `RequestPermissionRequest`, carrying what
  [`_sh.uniji/permission/requested`](#_shunijipermissionrequested) carries, with
  Uniji's `permissionId` under `_meta["sh.uniji/permission"]` beside the agent's own
  `_meta` keys. The request's JSON-RPC `id` is the connection's own: a client
  MUST treat it as opaque, and MUST NOT match it against its own requests.
- A connection is sent the request when the agent asks, if the session is
  active on it then, and otherwise when the session becomes active on it while
  the request is pending, after the reply to the `session/new`, `session/fork` or
  `session/resume` that made it so. It holds at most one request per permission.
- **The response is an answer**, served as
  [`_sh.uniji/permission/respond`](#_shunijipermissionrespond) serves one, except
  that nothing answers a response: an answer the server or the agent refuses
  leaves the request pending without telling the connection, and an error
  response answers nothing.
- **Withdrawal.** Once a request resolves, however it resolves, the server MUST
  send `$/cancel_request` for each request it sent for it that no response has
  answered, and MUST do the same for a request whose session stops being active
  on the connection. A client answers a withdrawn request as ACP's cancellation
  has it, with `cancelled`; the server ignores that response, and any other
  response to a request it withdrew.

A client that answers through `_sh.uniji/permission/respond` while it holds the
request, which a Uniji client does to be told of a refusal, has its own request
withdrawn too.

## What Uniji adds to ACP

Each addition below exists because Uniji has several clients, a transcript,
and connections that come and go.

| Uniji adds | Why ACP has no equivalent |
| --- | --- |
| [`_sh.uniji/permission/requested`](#_shunijipermissionrequested), the push that carries the request to every connection the session is active on | ACP's request reaches its one client alone |
| `permissionId`, the server's id for the request, on the push and under the request's `_meta["sh.uniji/permission"]` ([rules](#a-questions-id)) | ACP's request is named by its JSON-RPC id, which only its one client sees |
| `sessionId`, Uniji's id for the session the request blocks; a client filters on it | ACP's is the agent's own session id, which a Uniji client does not see |
| [`_sh.uniji/permission/respond`](#_shunijipermissionrespond), an answer from any connection, holding the request or not, such as a phone answering a push notification; a later answer is refused with `UNKNOWN_PERMISSION` | ACP's answer is the response to its own request, and only the client that received it can send it |
| [`_sh.uniji/permission/resolved`](#_shunijipermissionresolved), sent to every connection, the answerer included | With one client, the answerer is the only party that needs to know |
| [`pendingPermissions`](#pending-requests-on-_shunijisessionopen) on `_sh.uniji/session/open` | ACP has no reconnecting client, so nothing can miss a request |
| [The `_sh.uniji/permission` transcript entry](#the-permission-entry) | ACP keeps no history |

No capability announces permissions. A server whose agents never ask raises
none, and a client has nothing to decide before it is asked.

## The life of a request

A request is **pending** until it is **resolved**, and resolves exactly once.

```mermaid
sequenceDiagram
    participant A as agent
    participant S as server
    participant C1 as client 1
    participant C2 as client 2
    A->>S: session/request_permission
    S-->>C1: session/update {tool_call_update, the subject's call}
    S-->>C2: session/update {tool_call_update, the subject's call}
    S-->>C1: session/update {_sh.uniji/permission, no outcome}
    S-->>C2: session/update {_sh.uniji/permission, no outcome}
    S-->>C1: _sh.uniji/permission/requested {permissionId: sess_123/perm-7}
    S-->>C2: _sh.uniji/permission/requested {permissionId: sess_123/perm-7}
    S->>C1: session/request_permission {id: q1, sess_123/perm-7}
    S->>C2: session/request_permission {id: q2, sess_123/perm-7}
    S-->>C1: session/update {state_update, state: requires_action}
    S-->>C2: session/update {state_update, state: requires_action}
    Note over S: turn held open, no timer
    C1->>S: _sh.uniji/permission/respond {sess_123/perm-7, selected: allow}
    C2->>S: _sh.uniji/permission/respond {sess_123/perm-7, selected: reject}
    S->>A: selected: allow
    Note over A: accepts
    S-->>C1: _sh.uniji/permission/resolved {sess_123/perm-7, selected: allow}
    S-->>C2: _sh.uniji/permission/resolved {sess_123/perm-7, selected: allow}
    S-->>C1: $/cancel_request {q1}
    S-->>C2: $/cancel_request {q2}
    S-->>C1: {}
    S-->>C2: error UNKNOWN_PERMISSION (-31008) {outcome: selected: allow}
    C1->>S: {id: q1, cancelled}
    C2->>S: {id: q2, cancelled}
    S-->>C1: session/update {state_update, state: running}
    S-->>C2: session/update {state_update, state: running}
    S-->>C1: session/update {_sh.uniji/permission patch, outcome: selected}
    S-->>C2: session/update {_sh.uniji/permission patch, outcome: selected}
```

An answer takes these steps, in this order:

1. The server checks the answer against the request, and hands it to the agent.
2. **The agent accepts it.** Where the agent's side acknowledges an answer, that
   acknowledgement is the acceptance. Where it does not, as ACP does not, an
   answer is accepted once the agent's connection has taken it.
3. **The server publishes `_sh.uniji/permission/resolved`**, and the request is no
   longer pending.
4. **The server withdraws every request still open for it** with
   `$/cancel_request` ([Asking every connection](#asking-every-connection)).
5. **The server answers `_sh.uniji/permission/respond`** with `{}`, when the answer
   came that way.
6. **The server patches the entry**
   ([The permission entry](#the-permission-entry)). The session's
   `state_update` and `_sh.uniji/session/changed` follow the result too, in any
   order with the patch.

What that gives each connection:

- **The connection that answered** MUST receive `_sh.uniji/permission/resolved`,
  then the result, then the patch.
- **A connection whose answer lost** MUST receive
  `_sh.uniji/permission/resolved` before the refusal of its own answer.
- **Every other connection** MUST receive `_sh.uniji/permission/resolved` before
  the patch.
- **A connection holding a request no response answered** MUST receive its
  `$/cancel_request` after `_sh.uniji/permission/resolved` and before the patch.
- The rule covers what a connection receives: one whose topics leave the
  session's events out ([subscriptions.md](./subscriptions.md)) receives its
  reply alone.

An answer that is not accepted resolves nothing. The request MUST stay pending
and the server MUST publish nothing, whether the server refused the answer, the
agent refused it, or the agent did not answer
([`_sh.uniji/permission/respond`](#_shunijipermissionrespond)). A server MUST NOT
refuse one answer for another that is still with the agent: it holds the second
until the first is accepted or not, then refuses it or serves it.

A request resolved without an answer takes the same order: the server answers
the agent with `cancelled` (or the agent's own recorded answer, the
[Divergence](./cancellation.md#pending-permissions-and-elicitations-leave-with-the-turn)
there), publishes `_sh.uniji/permission/resolved`, withdraws its requests, then
patches the entry.

## `_sh.uniji/permission/requested`

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/permission/requested",
  "params": {
    "sessionId": "sess_123",
    "permissionId": "sess_123/perm-7",
    "title": "Write src/main.rs",
    "subject": {
      "type": "tool_call",
      "toolCall": {
        "toolCallId": "call_2", "kind": "edit",
        "locations": [{ "path": "/repo/src/main.rs" }]
      }
    },
    "options": [
      { "optionId": "allow", "name": "Allow", "kind": "allow_once" },
      { "optionId": "always", "name": "Always allow", "kind": "allow_always" },
      { "optionId": "reject", "name": "Reject", "kind": "reject_once" }
    ]
  }
}
```

The params are ACP's
[`session/request_permission`](https://agentclientprotocol.com/protocol/v2/tool-calls#requesting-permission)
params, with Uniji's `sessionId` in place of the agent's and Uniji's
`permissionId` beside them. `title`, `description`, `subject`, `options` and
`_meta` are relayed as the agent sent them, but for a `tool_call` subject
naming no `toolCallId`, which the server mints
([The subject's call](#the-subjects-call)), and inline media, which is stored and linked
([transcript.md](./transcript.md#media)). A `tool_call` subject's `content`
holds the changes it proposes ([transcript.md](./transcript.md#diffs)). A `command`
subject, a shell command with its `cwd`, is relayed and recorded whole, as ACP
defines it.

| `_sh.uniji/permission/requested` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | | The Uniji session whose turn is blocked |
| `permissionId` | params | string | required | | The server's id for this request |
| `title` | params | string | required | | The agent's, relayed |
| `description` | params | string | absent | | The agent's, relayed |
| `subject` | params | `RequestPermissionSubject` | absent | | The agent's, relayed |
| `options` | params | array of `PermissionOption` | required | at least one | The agent's, relayed |

- The server issues `permissionId` ([A question's id](#a-questions-id)).
- `options` holds at least one option, as ACP requires. The server MUST NOT
  raise a request whose agent offered none: it refuses the agent's request
  with `INVALID_PARAMS` (-32602) and publishes nothing.
- An agent may describe nothing beyond its options, as ACP allows: `title`
  empty, `description` and `subject` absent. A client MUST render that case,
  and MUST render a `subject` type it does not recognise from `title` and
  `description` alone.
- The server MUST record the request as a pending `_sh.uniji/permission` entry
  ([The permission entry](#the-permission-entry)), then hold it as pending,
  before it publishes `_sh.uniji/permission/requested`: an answer sent the moment
  the push arrives MUST find the request. It then publishes
  `_sh.uniji/session/changed`, since the session's state is now
  `requires_action`, read where
  [session-state.md](./session-state.md#where-a-client-reads-it) says. The push and
  the entry carry the same request.
- `_sh.uniji/permission/requested` is delivered like every session event, to every
  connection the session is active on
  ([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)),
  which is also sent the request
  ([Asking every connection](#asking-every-connection)). It carries no `seq`
  and is never replayed. A client sees requests for sessions it is not driving, and MUST
  filter on `sessionId`.
- **There is no timer.** The server MUST hold the request open until it is
  answered or resolved as cancelled, and MUST NOT answer it on anyone's behalf,
  after a delay or otherwise. Whether any connection is able to answer does not
  change this.
- A session MAY hold several pending requests at once. A client MUST NOT assume
  one at a time.

### The subject's call

A `tool_call` subject's `toolCall` is applied to its call as ACP has a client apply it:
exactly like a `tool_call_update`, before the request is shown
([Requesting permission](https://agentclientprotocol.com/protocol/v2/tool-calls#requesting-permission)).
The transcript is the server's, so the server does it:

- The server MUST apply `toolCall` to the call's
  [`tool_call_update` entry](./transcript.md#tool_call_update) by
  [a patch's rules](./transcript.md#a-patch), after what the agent sent before the request,
  and before it records the permission entry and publishes
  `_sh.uniji/permission/requested`. A `toolCallId` no entry holds creates the entry.
- A client folds that entry or patch like any other, and MUST NOT make an entry of its own.
  Describing a pending request, it SHOULD read what the subject leaves out off the call the
  subject names.
- A call that carries a [`description`](./tool-calls.md#what-each-kind-carries) keeps it when
  `toolCall` leaves it out, and the server then sends the subject with the call's
  `_meta["sh.uniji/toolCall"]` whole but for its
  [`explanation`](./tool-calls.md#explaining-a-command), so the request shows it as the call does. The subject's
  `kind` may still be absent: it is the call's.
- A `command` subject carries no `toolCall` and changes no call.
- Where the agent names no call, the server mints the `toolCallId`, and names it after the
  request's `permissionId`. Nothing else reports on that call, so the server MUST give it a
  final status when the request resolves:
  `completed` when an `allow_once` or `allow_always` option was selected, `cancelled`
  otherwise.

> **Divergence.** A server that mints a call's id for an agent which reports the same
> operation under its own id shows both calls.

### A question's id

One rule governs `permissionId` and an elicitation's `elicitationId` alike:

- The server mints it, or, where the agent's side already names its requests,
  takes that name when it keeps the rules below.
- It carries its session's id: the session's `sessionId`, then `/`, then the part
  the server minted or took. Two servers mint their own parts alike, so a relay
  serving both tells their questions apart, and routes `*/respond` by the id alone.
- It MUST NOT be the agent's tool call id, which is unique only within its
  agent.
- It MUST NOT be reused while the server runs, across sessions and agents alike,
  and MUST NOT repeat within one session's transcript. A request the agent's
  side sends again, having outlived the connection it was first sent on, is the
  same request, and MAY keep its id.
- A client MUST treat it as opaque.

## Options

An option's `optionId` is the agent's own, relayed verbatim; the server never
mints one. Its `kind` is ACP's
[hint](https://agentclientprotocol.com/protocol/v2/tool-calls#permission-options),
and Uniji adds two rules to it:

- The server MUST NOT act on `kind`. The agent remembers what an `_always`
  option grants, and Uniji stores no answer.
- A client MUST NOT treat a `kind` it does not recognise as allow-shaped. Only
  `allow_once` and `allow_always` are.

## `_sh.uniji/permission/respond`

```json
{ "jsonrpc": "2.0", "id": 12, "method": "_sh.uniji/permission/respond", "params": {
  "permissionId": "sess_123/perm-7", "outcome": { "outcome": "selected", "optionId": "allow" }
} }
```

```json
{ "jsonrpc": "2.0", "id": 12, "result": {} }
```

| `_sh.uniji/permission/respond` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `permissionId` | params | string | required | | The request to answer |
| `outcome` | params | ACP `RequestPermissionOutcome` | required | `selected` naming one of the request's options, or `cancelled` | ([Cancelling](#cancelling)) |
| (none) | result | `{}` | | | |

The params carry no `sessionId`: the permission id alone names the request.

`_sh.uniji/permission/respond` answers from any connection, whether it holds the
request or not: a phone answering a push notification
([push.md](./push.md)) holds none. A connection that holds the request may
answer through it too, since it reports a refusal where a response cannot, and
its request is then withdrawn like the others.

- **The first answer wins.** The server MUST resolve the request with the first
  valid answer the agent accepts, from any
  [promoted](./initialization.md) connection, through this method or as a
  response to `session/request_permission`, and send that outcome to the agent.
- A `permissionId` that is not pending, whether never raised, already
  answered, or already resolved as cancelled, is refused with
  `UNKNOWN_PERMISSION` (-31008). The server MUST use this one code for all of
  those cases. A client receiving it SHOULD dismiss the request.
- That refusal MAY carry what the request resolved with, as `data.outcome`: the
  `outcome` its `_sh.uniji/permission/resolved` carried. A server that no longer
  holds it, or never raised the request, sends no `data`, so a client MUST NOT
  rely on it.
- An `optionId` that is not among the request's options is refused with
  `INVALID_PARAMS` (-32602), and the request MUST stay pending. The server MUST
  NOT substitute another option for it.
- An answer the agent did not take is refused with
  `AGENT_UNAVAILABLE` (-31004), and the request stays pending
  ([The life of a request](#the-life-of-a-request)): `unreachable` when the
  agent was not reached, `agentFailed` with the agent's own words in `detail`
  when it answered with an error, and `unanswered` when the answer was sent and nothing came
  back. After `unanswered` the agent may still take the answer, and the request
  then resolves as any other does.

### Cancelling

ACP's `cancelled` is sent when the turn is cancelled, and also when the person
dismisses the prompt or declines it by policy, including when the agent offers
no `reject_*` option
([Requesting permission](https://agentclientprotocol.com/protocol/v2/tool-calls#requesting-permission)).
A client SHOULD offer a dismiss beside the agent's options, and sends it as
`cancelled`, as its response or through `_sh.uniji/permission/respond`:

- The server MUST send the agent `cancelled` for that request alone, and MUST
  NOT cancel the turn: the agent decides what follows, and the turn goes on.
- The request resolves as `cancelled`, published like any other answer
  ([`_sh.uniji/permission/resolved`](#_shunijipermissionresolved)).
- A server whose agent takes only one of the options it offered, with no way
  to decline one request, refuses `cancelled` with `INVALID_PARAMS` (-32602),
  and the request stays pending. It MUST NOT substitute a `reject_*` option.
- Any other outcome is refused with `INVALID_PARAMS`, and the request stays
  pending.

No capability says whether a server takes a dismiss, so a client learns it from
`_sh.uniji/permission/respond`'s answer. A client whose dismiss is refused with `INVALID_PARAMS` MUST keep
the prompt open with the agent's options, so the person can still answer, and
SHOULD say that this request cannot be dismissed. It MUST NOT read the refusal
as a resolution.

To stop the whole turn instead, a client
[cancels it](./cancellation.md#pending-permissions-and-elicitations-leave-with-the-turn),
which resolves every pending request of the session.

## `_sh.uniji/permission/resolved`

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/permission/resolved",
  "params": {
    "sessionId": "sess_123", "permissionId": "sess_123/perm-7",
    "outcome": { "outcome": "selected", "optionId": "allow" }
  }
}
```

| `_sh.uniji/permission/resolved` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `permissionId` | params | string | required | |
| `outcome` | params | `RequestPermissionOutcome` | required | |

`outcome` is the ACP `RequestPermissionOutcome` the request resolved with:

- **Answered through a connection**, it is the outcome the agent accepted:
  `selected`, or `cancelled` for a [dismiss](#cancelling).
- **Answered at another client of the agent**, where the server is not the
  agent's only client and a person answers there, it is what the server can
  read of that answer: `selected` with the option chosen, and `cancelled` when
  it can read none.
- **Resolved without an answer**, it is `cancelled`. Beyond ACP's cancelled
  turn, Uniji resolves a foreground request as `cancelled` when its turn
  [was cancelled](./cancellation.md) or ended (background work's stay
  [pending](./cancellation.md#pending-permissions-and-elicitations-leave-with-the-turn)), its session was closed, its
  agent's connection ended, or the agent withdrew the request.

However it resolved:

- The server MUST publish `_sh.uniji/permission/resolved` exactly once per request,
  however it resolved, to every connection that receives the session's events,
  the answering connection included.
- After resolving, the server publishes `_sh.uniji/session/changed`, since the session
  may no longer be `requires_action`.
- It carries no `seq` and is never replayed.
- A client MUST accept an outcome it does not recognise, and treat the request
  as resolved.

## Pending requests on `_sh.uniji/session/open`

A connection that was not there when a request went out learns of it by opening
the session ([session-setup.md](./session-setup.md)).

- `_sh.uniji/session/open`'s `pendingPermissions` MUST list the session's pending
  requests, and only that session's, in the shape `_sh.uniji/permission/requested`
  carries, oldest first. A client MUST read the member's absence as none
  pending, the same as an empty list.
- `pendingPermissions` is the authority for what can still be answered. A
  client MUST rebuild its pending requests from it, never from `_sh.uniji/permission`
  entries in the transcript.
- A pending request survives a server restart only when the agent's
  connection does. The agent's request then reaches the restarted server again:
  it is pending under the `permissionId` its restored entry carries, and that entry is the one it
  resolves. Otherwise the agent's request dies with the agent's connection.

## The permission entry

The transcript also records a request: what was asked, what was offered, and
what was decided ([transcript.md](./transcript.md)).

```json
{
  "id": 14, "turn": 3, "recordedAt": 1758870001000, "updatedAt": 1758870004000,
  "body": {
    "sessionUpdate": "_sh.uniji/permission", "permissionId": "sess_123/perm-7",
    "title": "Write src/main.rs",
    "subject": {
      "type": "tool_call",
      "toolCall": {
        "toolCallId": "call_2", "kind": "edit",
        "locations": [{ "path": "/repo/src/main.rs" }]
      }
    },
    "options": [{ "optionId": "allow", "name": "Allow", "kind": "allow_once" }],
    "outcome": { "outcome": "selected", "optionId": "allow" },
    "requestedAt": 1758870001000, "decidedAt": 1758870004000
  }
}
```

The body is specified in [transcript.md](./transcript.md#_shunijipermission): the
request as `_sh.uniji/permission/requested` carries it, and ACP's outcome.

- The server MUST record the entry when the agent asks, without `outcome` or
  `decidedAt`, so it sits where the request was raised.
- When the request resolves, however it resolves, the server MUST patch the
  entry's body with a [patch](./transcript.md#a-patch), adding `outcome` and `decidedAt`
  and keeping the options offered.
- The server MUST publish `_sh.uniji/permission/resolved` before that
  patch ([The life of a request](#the-life-of-a-request)). A client may take its
  card down on the entry's outcome and dock the next pending request, so the
  resolved one has to have left the pending set by then, or it docks again.
- The entry does not record which connection answered; the server does not
  know. A client that tracks its own answers MAY say a request was answered
  elsewhere, and MUST NOT claim more than that.
- An entry restored with no `outcome` reads as `cancelled`, with no
  `decidedAt`, until the agent's request reaches the server again, which
  makes it pending once more.
