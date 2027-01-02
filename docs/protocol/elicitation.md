# Elicitation

The Uniji protocol carries ACP's
[elicitation](https://agentclientprotocol.com/protocol/v2/elicitation) in
[form mode](https://agentclientprotocol.com/protocol/v2/elicitation#form-mode)
and [URL mode](https://agentclientprotocol.com/protocol/v2/elicitation#url-mode),
with ACP v2's types. The request's members, the form (`ElicitationSchema`),
the response (`CreateElicitationResponse`, with its `accept`, `decline` and
`cancel` actions, per ACP's
[responses](https://agentclientprotocol.com/protocol/v2/elicitation#responses)),
what they mean, and how a client renders and fills a form, including ACP's
[user interaction requirements](https://agentclientprotocol.com/protocol/v2/elicitation#user-interaction-requirements),
are ACP's, and this page does not restate them. It specifies only what Uniji
adds so that several clients can
see one elicitation and any of them can answer it.

**The server never originates an answer.** Every response it gives the agent
either came from a connection, as its response to `elicitation/create` or
through `_sh.uniji/elicitation/respond`, or is `cancel`. A request the server does not raise is refused at once with
`-32602`, which carries no `action`
([Forms that are not raised](#forms-that-are-not-raised)).
Where the server is
not the agent's only client, a person may answer at another one, and the server
reports that answer
([`_sh.uniji/elicitation/resolved`](#_shunijielicitationresolved)).

## Asking every connection

ACP's `elicitation/create` goes from the agent to its one client. A Uniji
server asks its own clients in turn, as it asks a
[permission](./permissions.md#asking-every-connection): it sends
`elicitation/create` to every connection where the elicitation's session is
[active](./session-setup.md#a-session-active-on-a-connection) and whose
`initialize` declared ACP's
[`elicitation.form`](https://agentclientprotocol.com/protocol/v2/elicitation#checking-support)
capability, the first valid answer wins, and the other requests are withdrawn
with [`$/cancel_request`](https://agentclientprotocol.com/protocol/v2/cancellation).

- The params are ACP's session-scoped form request, carrying what
  [`_sh.uniji/elicitation/requested`](#_shunijielicitationrequested) carries, with
  Uniji's `elicitationId` and `deadlineAt` under `_meta["sh.uniji/elicitation"]`
  beside the agent's own `_meta` keys.
- When a connection is sent the request, what its response does, and how the
  other requests are withdrawn, are the permission's rules
  ([Asking every connection](./permissions.md#asking-every-connection)). A client
  answers a withdrawn request with the `cancel` action.
- A connection that did not declare `elicitation.form` is never sent a form
  `elicitation/create`, and one that did not declare ACP's `elicitation.url` is
  never sent a URL one, as ACP has it. Either answers through
  `_sh.uniji/elicitation/respond` if at all.

| `elicitation/create` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `toolCallId` | params | string | absent | |
| `mode` | params | `"form"`, `"url"` | required | |
| `message` | params | string | required | |
| `requestedSchema` | params | `ElicitationSchema` | required in form mode | carries `_meta["sh.uniji/form"]` |
| `elicitationId` | params | string | required in URL mode | the server's, never the agent's |
| `url` | params | string | required in URL mode | |
| `_meta["sh.uniji/elicitation"]` | params | object | required | |
| `action` | result | `"accept"`, `"decline"`, `"cancel"` | required | |
| `content` | result | object | absent | with `accept` only |

| `sh.uniji/elicitation` | Type | Default | Limit |
| --- | --- | --- | --- |
| `elicitationId` | string | required | [a question's id](./permissions.md#a-questions-id) |
| `deadlineAt` | integer | absent: no deadline | epoch milliseconds; advisory |

## URL mode

A URL elicitation asks a person to open a page outside the client, such as a
sign-in. A server MAY advertise ACP's `elicitation.url` to an agent, as ACP
lets a client do
([capabilities](https://agentclientprotocol.com/protocol/v2/elicitation#checking-support)).
One that does raises a session-scoped URL elicitation as it raises a form:

- It records the entry, publishes `_sh.uniji/elicitation/requested`, lists it in
  `pendingElicitations`, and sends `elicitation/create` to every connection
  where the session is active and whose `initialize` declared `elicitation.url`.
  The first answer wins, from any connection, as for a form.
- The request is ACP's URL-mode request, with the server's `elicitationId` as
  ACP's `elicitationId`. The agent's own id never reaches a client.
- `accept` means the person agreed to open the page, not that what it asks is
  done. It carries no `content`, and one that does is refused with
  `answerRefused`, as an answer naming a property the form does not ask is.
- **`elicitation/complete`.** When the agent sends ACP's
  [`elicitation/complete`](https://agentclientprotocol.com/protocol/v2/elicitation#completion-notifications)
  for it, the server sends `elicitation/complete` with its own `elicitationId`
  to each connection it sent the URL `elicitation/create` to, once. It may
  arrive after the elicitation resolved, and it changes neither the
  elicitation nor its entry.

A URL elicitation scoped by `requestId` belongs to one request a connection
made, which the server relayed to the agent. The server sends `elicitation/create`
to that connection alone, with ACP's request scope naming the connection's own
request id, and to no other. It has no session, so it is neither pushed,
recorded nor listed. One scoped to a request the server cannot trace to a
connection is not raised ([Forms that are not raised](#forms-that-are-not-raised)).
Only the response to that `elicitation/create` answers it: no
`_sh.uniji/elicitation/requested` is published, and `_sh.uniji/elicitation/respond`
naming it is refused `UNKNOWN_ELICITATION`. A response that is an error, or is no
answer to a page, reaches the agent as `cancel`. When the request it belongs to
ends, or the agent withdraws it, the server withdraws it with `$/cancel_request`. No
`elicitation/complete` follows the answer to that request, which says the page is done with.

| `elicitation/complete` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `elicitationId` | params | string | required | the server's |

## What Uniji adds to ACP

ACP's elicitation is a request from an agent to its one client. Each addition
below exists because Uniji has several clients, a transcript, and connections
that come and go.

| Uniji adds | Why ACP has no equivalent |
| --- | --- |
| [Advertising form elicitation](#fan-out-and-the-life-of-an-elicitation), and [URL elicitation](#url-mode), to each agent on behalf of every client | ACP's client advertises what it can itself show |
| [`_sh.uniji/elicitation/requested`](#_shunijielicitationrequested), the push that carries the request to every connection the session is active on | ACP's form reaches its one client alone |
| `elicitationId`, the server's id for the elicitation, on the push and under the request's `_meta["sh.uniji/elicitation"]` ([rules](#_shunijielicitationrequested)) | ACP's `elicitationId` exists only in URL mode, and is the agent's; in [URL mode](#url-mode) the server's replaces it |
| `sessionId`, Uniji's id for the session the elicitation blocks; a client filters on it | ACP's is the agent's own session id, which a Uniji client does not see |
| [`deadlineAt`](#_shunijielicitationrequested), advisory | ACP has no deadline |
| [`_meta["sh.uniji/form"].order`](#the-order-a-form-asks-in), the order of the form's properties | ACP's form is an object, and many decoders keep no member order |
| [`_meta["sh.uniji/property"].freeTextFor`](#pairing-a-typed-answer-with-options), pairing a typed answer with options | ACP's form has no way to say that one property is another's "type your own" field |
| [`_meta["sh.uniji/enumOption"].preview`](#an-options-preview), a preview shown under an option | ACP's `EnumOption` has a title and a description, and no slot for content to compare options by |
| [`_sh.uniji/elicitation/respond`](#_shunijielicitationrespond), an answer from any connection, holding the request or not; a later answer is refused with `UNKNOWN_ELICITATION` | ACP's answer is the response to its own request, and only the client that received it can send it |
| [The server validates a response against the form](#_shunijielicitationrespond) | ACP's client builds the response from the form it rendered itself |
| [Who answered](#who-answered): only a client's own successful respond counts as answered here | With one client, the answerer is always that client |
| [`_sh.uniji/elicitation/resolved`](#_shunijielicitationresolved), sent to every connection, the answerer included | With one client, the answerer is the only party that needs to know |
| [`pendingElicitations`](#pending-elicitations-on-_shunijisessionopen) on `_sh.uniji/session/open` | ACP has no reconnecting client, so nothing can miss a request |
| [Forms that are not raised](#forms-that-are-not-raised), decided once by the server for every client | ACP's client decides for itself what it can show |
| [The `_sh.uniji/elicitation` transcript entry](#the-elicitation-entry) | ACP keeps no history |

## Fan-out and the life of an elicitation

An elicitation is **pending** until it is **resolved**, and it resolves exactly
once.

```mermaid
sequenceDiagram
    participant A as agent
    participant S as server
    participant C1 as client 1
    participant C2 as client 2
    A->>S: elicitation/create {form}
    S-->>C1: session/update {_sh.uniji/elicitation, no response}
    S-->>C2: session/update {_sh.uniji/elicitation, no response}
    S-->>C1: _sh.uniji/elicitation/requested {elicitationId: sess_123/elicitation-3}
    S-->>C2: _sh.uniji/elicitation/requested {elicitationId: sess_123/elicitation-3}
    S->>C1: elicitation/create {id: q1, sess_123/elicitation-3}
    S->>C2: elicitation/create {id: q2, sess_123/elicitation-3}
    S-->>C1: session/update {state_update, state: requires_action}
    S-->>C2: session/update {state_update, state: requires_action}
    Note over S: turn held open, no timer
    C1->>S: _sh.uniji/elicitation/respond {sess_123/elicitation-3, accept}
    C2->>S: _sh.uniji/elicitation/respond {sess_123/elicitation-3, decline}
    S->>A: accept {content}
    Note over A: accepts
    S-->>C1: _sh.uniji/elicitation/resolved {sess_123/elicitation-3, accept}
    S-->>C2: _sh.uniji/elicitation/resolved {sess_123/elicitation-3, accept}
    S-->>C1: $/cancel_request {q1}
    S-->>C2: $/cancel_request {q2}
    S-->>C1: {}
    S-->>C2: error UNKNOWN_ELICITATION (-31013) {response: accept}
    C1->>S: {id: q1, cancel}
    C2->>S: {id: q2, cancel}
    S-->>C1: session/update {state_update, state: running}
    S-->>C2: session/update {state_update, state: running}
    S-->>C1: session/update {_sh.uniji/elicitation patch, response: accept}
    S-->>C2: session/update {_sh.uniji/elicitation patch, response: accept}
```

An answer takes these steps, in this order, as a
[permission's](./permissions.md#the-life-of-a-request) does:

1. The server checks the answer against the form, and hands it to the agent.
2. **The agent accepts it.** Where the agent's side acknowledges an answer, that
   acknowledgement is the acceptance. Where it does not, as ACP does not, an
   answer is accepted once the agent's connection has taken it.
3. **The server publishes `_sh.uniji/elicitation/resolved`**, and the elicitation is
   no longer pending.
4. **The server withdraws every request still open for it** with
   `$/cancel_request` ([Asking every connection](#asking-every-connection)).
5. **The server answers `_sh.uniji/elicitation/respond`** with `{}`, when the answer
   came that way.
6. **The server patches the entry**
   ([The elicitation entry](#the-elicitation-entry)). The session's
   `state_update` and `_sh.uniji/session/changed` follow the result too, in any
   order with the patch.

What that gives each connection:

- **The connection that answered** MUST receive `_sh.uniji/elicitation/resolved`,
  then the result, then the patch.
- **A connection whose answer lost** MUST receive
  `_sh.uniji/elicitation/resolved` before the refusal of its own answer.
- **Every other connection** MUST receive `_sh.uniji/elicitation/resolved` before
  the patch.
- **A connection holding a request no response answered** MUST receive its
  `$/cancel_request` after `_sh.uniji/elicitation/resolved` and before the patch.
- The rule covers what a connection receives: one whose topics leave the
  session's events out ([subscriptions.md](./subscriptions.md)) receives its
  reply alone.

An answer that is not accepted resolves nothing. The elicitation MUST stay
pending and the server MUST publish nothing, whether the server refused the
answer, the agent refused it, or the agent did not answer
([`_sh.uniji/elicitation/respond`](#_shunijielicitationrespond)). A server MUST NOT
refuse one answer for another that is still with the agent: it holds the second
until the first is accepted or not, then refuses it or serves it.

An elicitation resolved without an answer takes the same order: the server
answers the agent with `cancel`, publishes `_sh.uniji/elicitation/resolved`,
withdraws its requests, then patches the entry.

- A server that connects to ACP agents itself MUST advertise ACP's
  [`elicitation.form`](https://agentclientprotocol.com/protocol/v2/elicitation#checking-support)
  client capability to each agent on behalf of every client, whether or not
  any connected client can show an elicitation, so that an agent under Uniji
  never falls back to asking in prose. It MAY advertise URL mode
  ([URL mode](#url-mode)).
- A client is not required to show elicitations. A connection that shows none
  still sees the session `requires_action`, and can end the wait by
  [cancelling the turn](./cancellation.md), which resolves a foreground
  elicitation as `cancel`
  ([Uniji's sweep](./cancellation.md#pending-permissions-and-elicitations-leave-with-the-turn)).

### A question the turn does not wait for

An agent can ask a question and go on without the answer, which it takes later,
in the running turn or as a turn of its own. When the agent says so of a form, a
server holds it so:

- It is background work's from the moment it is raised, even while a turn runs:
  it does not make the session `requires_action`, and no turn's end, no
  `session/cancel` and no later turn resolves it
  ([cancellation.md](./cancellation.md#pending-permissions-and-elicitations-leave-with-the-turn)).
- **A message a person types answers it.** When the server accepts one, as a
  prompt, a queued prompt or a [steer](./steering.md), it MUST resolve the
  session's forms so marked as `cancel`, and MUST hand the agent that `cancel`
  before the message. A form left open could start a second turn on a question
  the message already settled. A queued message does so when it is accepted, not
  when it runs.
- A message another session sent, and a prompt the server sends itself, resolve
  nothing. Neither does a message the server refuses.
- A sub-agent's form is its own: a message typed to the session it is raised on
  leaves it pending, marked or not.
- A form the agent's connection brings back after a server restart carries the
  mark again, and is held the same way.

## `_sh.uniji/elicitation/requested`

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/elicitation/requested",
  "params": {
    "sessionId": "sess_123",
    "elicitationId": "sess_123/elicitation-3",
    "toolCallId": "call_4",
    "mode": "form",
    "message": "A few questions before I continue",
    "requestedSchema": {
      "type": "object",
      "properties": {
        "pace": { "type": "string", "enum": ["steady", "fast"] },
        "pace_other": { "type": "string", "_meta": { "sh.uniji/property": { "freeTextFor": "pace" } } }
      },
      "_meta": { "sh.uniji/form": { "order": ["pace", "pace_other"] } }
    },
    "deadlineAt": 1758870060000
  }
}
```

A URL elicitation carries `url` in place of `requestedSchema`:

```json
{ "jsonrpc": "2.0", "method": "_sh.uniji/elicitation/requested", "params": {
  "sessionId": "sess_123", "elicitationId": "sess_123/elicitation-4",
  "mode": "url", "message": "Sign in to continue", "url": "https://example.com/device"
} }
```

The params are ACP's session-scoped
[`elicitation/create`](https://agentclientprotocol.com/protocol/v2/elicitation#creating-an-elicitation)
params, with Uniji's `sessionId` in place of the agent's and Uniji's
`elicitationId` and `deadlineAt` beside them. `toolCallId`, `mode`, `message`,
`requestedSchema`, `url` and `_meta` are relayed as the agent sent them, except that
`requestedSchema` carries
[`_meta["sh.uniji/form"].order`](#the-order-a-form-asks-in), and may carry
[`_meta["sh.uniji/property"].freeTextFor`](#pairing-a-typed-answer-with-options) and
[`_meta["sh.uniji/enumOption"].preview`](#an-options-preview).

| `_sh.uniji/elicitation/requested` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | | The Uniji session whose turn is blocked |
| `elicitationId` | params | string | required | | The server's id for this elicitation |
| `toolCallId` | params | string | absent | | The agent's, relayed |
| `mode` | params | `"form"`, `"url"` | `"form"` | | The agent's, relayed |
| `message` | params | string | required | | The agent's, relayed |
| `requestedSchema` | params | `ElicitationSchema` | required in form mode, absent in URL mode | | The agent's, with `_meta["sh.uniji/form"]` |
| `url` | params | string | required in URL mode, absent in form mode | | The page to open, the agent's |
| `deadlineAt` | params | integer | absent: no deadline | epoch milliseconds | After which the agent stops waiting. Advisory |

- The server issues `elicitationId`, under the rule for
  [a question's id](./permissions.md#a-questions-id).
- The server MUST record the elicitation as a pending `_sh.uniji/elicitation` entry
  ([The elicitation entry](#the-elicitation-entry)), then hold it as pending,
  before it publishes `_sh.uniji/elicitation/requested`: an answer sent the moment
  the push arrives MUST find the elicitation. It then publishes
  `_sh.uniji/session/changed`, since the session's state is now
  `requires_action` when the elicitation blocks foreground work, read where
  [session-state.md](./session-state.md#where-a-client-reads-it) says.
- `_sh.uniji/elicitation/requested` is delivered like every session event, to every
  connection the session is active on, carries no `seq`, and is never
  replayed. A client sees elicitations for sessions it is not driving, and MUST
  filter on `sessionId`.
- **There is no timer in the server.** The server MUST hold the elicitation
  open until it is answered or resolved as `cancel`.
- **`deadlineAt` is advisory.** It carries a deadline the agent enforces
  itself, so a client can show one. The server MUST NOT resolve an
  elicitation when it passes, and a client MUST NOT treat a passed deadline as
  resolution: the elicitation is resolved when `_sh.uniji/elicitation/resolved` says so.

## The order a form asks in

ACP's form is a JSON object, whose member order many decoders do not keep, so
the order of its properties travels as an array beside them:

```json
{ "type": "object",
  "properties": { "region": { "type": "string" }, "approve": { "type": "boolean" } },
  "_meta": { "sh.uniji/form": { "order": ["region", "approve"] } } }
```

| `sh.uniji/form` | Type | Default | Limit |
| --- | --- | --- | --- |
| `order` | array of strings | required | every property's key once |

- A server MUST write `_meta["sh.uniji/form"].order` on every form it raises, naming
  every property's key once, in the order the agent asks them, and MUST keep
  the form's other `_meta` keys. That is the order of the members as the agent
  sent them, unless the agent wrote an `order` of its own: the keys that order
  names then come first, in that order.
- A client SHOULD present the properties in that order. Member order carries
  nothing on this wire: a server MAY write the members in any order, and a peer
  need not keep it.
- A client MUST present a property `order` does not name, after those it does,
  by key in code point order. It MUST ignore a name that is no property of the
  form, and a name given twice after the first. A form with no `order`, or one
  that is not an array, is therefore presented by key.

## Pairing a typed answer with options

A string property whose `_meta["sh.uniji/property"].freeTextFor` names another property of the
same form is that property's "type your own" field: typed text is answered
under the marked property, beside or instead of a pick from the options.

| `sh.uniji/property` | Type | Default | Limit |
| --- | --- | --- | --- |
| `freeTextFor` | string | absent: a field of its own | another property of the same form |

- A server that recognises an agent's own way of marking such a field MUST
  also write `_meta["sh.uniji/property"].freeTextFor` on it, and MUST keep the property's
  other `_meta` keys.
- A server MUST NOT raise a form whose `freeTextFor` names the property itself
  or a property the form lacks
  ([Forms that are not raised](#forms-that-are-not-raised)).
- A client MAY honour the key, drawing the marked property as the named
  property's "type your own" field. A client that ignores it shows the marked
  property as a text field of its own, which is still a correct reading of the
  form.
- A response that answers only the marked property, with no pick, is a valid
  answer.
- Typed text under the marked property answers the named property for
  `required`: a required property with no pick but with typed text is
  answered.

## An option's preview

An option of a choice property whose `_meta["sh.uniji/enumOption"].preview` is set
carries content shown under it, so the person can compare it with the others: a
mockup, a snippet, a draft.

```json
{ "const": "drafted", "title": "Publish as drafted",
  "_meta": { "sh.uniji/enumOption": { "preview": "Title: Watch a tree…" } } }
```

| `sh.uniji/enumOption` | Type | Default | Limit |
| --- | --- | --- | --- |
| `preview` | string, Markdown | absent: no preview | |

- A server that recognises an agent's own way of attaching a preview to an
  option MUST also write `_meta["sh.uniji/enumOption"].preview` on it, and MUST
  keep the option's other `_meta` keys.
- A client SHOULD show the preview with its option, in a monospace face, and
  MAY clip a long one as long as the whole of it can be reached. A client that
  ignores the key still reads the form correctly, though an agent's message
  may refer to a preview it does not show.
- A preview answers nothing: the answer is the option's `const`, as for any
  option.

## `_sh.uniji/elicitation/respond`

```json
{ "jsonrpc": "2.0", "id": 14, "method": "_sh.uniji/elicitation/respond", "params": {
  "elicitationId": "sess_123/elicitation-3",
  "response": { "action": "accept", "content": { "pace": "fast", "pace_other": "and quickly" } }
} }
```

```json
{ "jsonrpc": "2.0", "id": 14, "result": {} }
```

| `_sh.uniji/elicitation/respond` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `elicitationId` | params | string | required | | The elicitation to answer |
| `response` | params | ACP `CreateElicitationResponse` | required | `content` that fits the form | What the person did, as ACP's [responses](https://agentclientprotocol.com/protocol/v2/elicitation#responses) define it |
| (none) | result | `{}` | | | |

The params carry no `sessionId`: the elicitation id alone names the
elicitation. How a client fills `content` from the form is ACP's. It answers
from any connection, holding the request or not, as
[`_sh.uniji/permission/respond`](./permissions.md#_shunijipermissionrespond) does,
and reports a refusal where a response to `elicitation/create` cannot.

- **The server checks the response against the form**, the check ACP asks of
  the agent, and refuses with `INVALID_PARAMS` (-32602), reason
  `answerRefused`, an `accept` whose `content` does not fit it: a property the
  form does not ask, a value not of its property's type in ACP's schema, or a
  pick that is not one of that property's options. `data.key` MUST name that
  property. A whole number answers a `number` property. The elicitation stays
  pending.
- **An `action` the server does not know is relayed to the agent as
  received**, and resolves the elicitation as any other answer does. It falls
  under the catch-all of ACP's
  [responses](https://agentclientprotocol.com/protocol/v2/elicitation#responses),
  which the agent handles as `cancel`. A server whose agent has no way to be
  told the action MUST give it what it gives for a `cancel`.
- **`required` is the client's to enforce**, for example by keeping submit
  disabled until every required property has an answer. A server need not
  check it, and relays an `accept` with empty `content`, or none. A server
  MAY refuse an `accept` that leaves a required property unanswered, when the
  agent would reject that answer: with `INVALID_PARAMS`, reason
  `answerRequired`, and the property in `data.key`. The elicitation stays
  pending. A client MUST keep declining and cancelling reachable whatever the
  form requires.
- **ACP's bounds are the client's to keep.** The server does not check the
  bounds ACP's [form mode](https://agentclientprotocol.com/protocol/v2/elicitation#form-mode)
  lets a form state, and relays an answer outside them. A client SHOULD keep
  an answer within them.
- **Decline and cancel are both offered, and each is relayed as itself.** A
  client offers both controls wherever it offers an elicitation, as ACP's
  [user interaction requirements](https://agentclientprotocol.com/protocol/v2/elicitation#user-interaction-requirements)
  say. The server MUST NOT turn one into the other, and MUST keep them
  distinguishable in the transcript. What a `cancel` does is under
  [Cancelling](#cancelling).
- **The first answer wins.** The server MUST resolve the elicitation with the
  first valid response the agent accepts, from any
  [promoted](./initialization.md) connection, through this method or as a
  response to `elicitation/create`.
- An `elicitationId` that is not pending, whether never raised, already
  answered, or already resolved as `cancel`, is refused with
  `UNKNOWN_ELICITATION` (-31013). The server MUST use this one code for all of
  those cases, and only for them. A client receiving it SHOULD dismiss the
  elicitation.
- That refusal MAY carry what the elicitation resolved with, as
  `data.response`: the `response` its `_sh.uniji/elicitation/resolved` carried. A
  server that no longer holds it, or never raised the elicitation, sends no
  `data`, so a client MUST NOT rely on it.
- A response the agent refuses is refused with `INVALID_PARAMS`, reason
  `answerRefused` and the agent's own words in `detail`. One the agent never
  took or never answered is refused with `AGENT_UNAVAILABLE` (-31004):
  `unreachable` when the agent was not reached, `agentFailed` when it failed
  otherwise, and `unanswered` when the response was sent and nothing came back.
  The elicitation stays pending after each
  ([Fan-out](#fan-out-and-the-life-of-an-elicitation)). After `unanswered` the
  agent may still take the response, and the elicitation then resolves as any
  other does.

### Cancelling

A `cancel` dismisses the form, for every connection, as any answer resolves the
elicitation for all of them. It is relayed as ACP's `cancel`, and **the agent
decides what follows**: it may go on, ask again in prose, or give up the call it
was making. The server MUST NOT cancel or end the turn on account of it, and a
client that wants the turn stopped [cancels the turn](./cancellation.md), which
resolves every pending foreground elicitation as `cancel`. That sweep is
Uniji's: ACP leaves to the agent which elicitations a cancel withdraws
([cancellation.md](./cancellation.md#pending-permissions-and-elicitations-leave-with-the-turn)).

A permission is dismissed the same way, with ACP's `cancelled` outcome
([permissions.md](./permissions.md#cancelling)).

### Who answered

Nothing on the wire says which connection answered an elicitation:
`_sh.uniji/elicitation/resolved` and the entry carry the response, not its sender.

- A client MUST count an elicitation as answered here only when its own
  `_sh.uniji/elicitation/respond` succeeded. A response to `elicitation/create`
  reports nothing back, so a client that answers that way cannot count it.
- A refused `_sh.uniji/elicitation/respond`, whether refused with `UNKNOWN_ELICITATION`
  or with an error the server relays from the agent, means the client
  did not answer it. An elicitation that resolves without the client's own
  respond having succeeded was answered elsewhere, or withdrawn.

## `_sh.uniji/elicitation/resolved`

```json
{
  "jsonrpc": "2.0",
  "method": "_sh.uniji/elicitation/resolved",
  "params": { "sessionId": "sess_123", "elicitationId": "sess_123/elicitation-3", "response": { "action": "decline" } }
}
```

| `_sh.uniji/elicitation/resolved` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `elicitationId` | params | string | required | |
| `response` | params | `CreateElicitationResponse` | required | |

`response` is the ACP response the elicitation resolved with:

- **Answered through a connection**, it is the answering connection's own
  response, never a reading of it back from the agent.
- **Answered at another client of the agent**, where the server is not the
  agent's only client and a person answers there, it is what the server can
  read of that answer:
  an `accept` carrying the answers it can place under the form's properties,
  a `decline` when it reads an answer with nothing in it, and `cancel` when it
  can read nothing.
- **Resolved without an answer**, it is `cancel`: its foreground turn was
  [cancelled](./cancellation.md) or ended (background work's stay
  [pending](./cancellation.md#pending-permissions-and-elicitations-leave-with-the-turn)), its session was closed, its agent's
  connection ended, the agent withdrew the request, or a person typed a message
  instead of answering [a question no turn waits for](#a-question-the-turn-does-not-wait-for).

However it resolved:

- `response` MUST leave out the answer to a property whose `_meta` the agent
  marked secret, and the [typed answer](#pairing-a-typed-answer-with-options) of
  a choice it marked so: only the agent receives them. So does the
  [entry](#the-elicitation-entry), and the `data.response` a late answer is
  refused with.
- The server MUST publish `_sh.uniji/elicitation/resolved` exactly once per
  elicitation, to every connection that receives the
  session's events, the answering connection included.
- After resolving, the server publishes `_sh.uniji/session/changed`, since the session
  may no longer be `requires_action`.
- It carries no `seq` and is never replayed.
- An `action` a client does not know still decodes, through ACP's catch-all,
  and the elicitation still leaves the client's pending set.

## Pending elicitations on `_sh.uniji/session/open`

- `_sh.uniji/session/open`'s `pendingElicitations` MUST list the session's pending
  elicitations, and only that session's, in the shape `_sh.uniji/elicitation/requested`
  carries, oldest first. A client MUST read the member's absence as none
  pending.
- `pendingElicitations` is the authority for what can still be answered. A
  client MUST rebuild its pending elicitations from it, never from
  `_sh.uniji/elicitation` entries in the transcript.
- A pending elicitation survives a server restart only when the agent's
  connection does. The agent's request then reaches the restarted server again:
  it is pending under the `elicitationId` its restored entry carries, and that entry is the one it
  resolves. Otherwise the agent's request dies with the agent's connection.

## Forms that are not raised

The server raises every property type ACP's form mode defines. A request that
does not fit is not raised, and the server publishes nothing. As ACP has a
client answer a mode it did not advertise and a form it cannot render, the
server answers `-32602` with the reason in `data` to:

- URL mode, from a server that does not advertise it, or a mode the server does
  not know;
- a property of a type ACP does not define, or a multi-select whose items are
  neither titled options nor plain strings;
- a `freeTextFor` naming the property itself or a property the form lacks;
- a form scoped by `requestId` rather than a session. ACP lets a client that
  advertised form mode receive one, and a server has no session to raise it in;
- a URL elicitation scoped by a `requestId` the server cannot trace to a
  connection's request ([URL mode](#url-mode)).

The server MUST NOT answer any part of a form on the person's behalf, and
MUST NOT drop a property it cannot raise in order to raise the rest.

## The elicitation entry

The transcript also records an elicitation: what was asked and how it ended
([transcript.md](./transcript.md#_shunijielicitation)).

```json
{
  "id": 21, "turn": 3, "recordedAt": 1758870001000, "updatedAt": 1758870004000,
  "body": {
    "sessionUpdate": "_sh.uniji/elicitation", "elicitationId": "sess_123/elicitation-3", "toolCallId": "call_4",
    "mode": "form", "message": "A few questions before I continue",
    "requestedSchema": {
      "type": "object", "properties": { "pace": { "type": "string", "enum": ["steady", "fast"] } },
      "_meta": { "sh.uniji/form": { "order": ["pace"] } }
    },
    "response": { "action": "decline" },
    "requestedAt": 1758870001000, "decidedAt": 1758870004000
  }
}
```

- The server MUST record the entry when the agent asks, without `response` or
  `decidedAt`, so it sits where the elicitation was raised. The entry carries
  the request as `_sh.uniji/elicitation/requested` does.
- When the elicitation resolves, however it resolves, the server MUST patch
  the entry's body with a [patch](./transcript.md#a-patch), adding `response` and
  `decidedAt`.
- The server MUST publish `_sh.uniji/elicitation/resolved` before that
  patch ([Fan-out](#fan-out-and-the-life-of-an-elicitation)). A client may take
  its card down on the entry's response and dock the next pending elicitation,
  so the resolved one has to have left the pending set by then, or it docks
  again.
- The entry does not record which connection answered.
- An entry restored with no `response` reads as `cancel`, with no
  `decidedAt`, until the agent's request reaches the server again, which
  makes it pending once more.

## Plan approval

An agent asking a person to approve a plan is asking for a
[permission](./permissions.md), not filling in a form. The server raises it
through `_sh.uniji/permission/requested`, never as an elicitation, so this page does not
govern it.
