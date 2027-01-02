# Cancellation

`session/cancel` stops the turn running on a session. It is ACP v2's
[`session/cancel`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#cancellation),
with ACP's params: the agent stops, and the turn ends the way every turn ends
([prompt-turn.md](./prompt-turn.md#ending-a-turn)), normally with stop reason
`cancelled`. It stops one turn, and the prompts queued behind that turn stay
queued, as ACP's open prompt delivery change keeps a pending `queue` prompt
([departure D2](./departures.md#d2)).
`$/cancel_request` is ACP's
[request cancellation](https://agentclientprotocol.com/protocol/v2/cancellation),
served for the one request it can withdraw: a queued `session/prompt`. Stopping
one call is [`tool_call/cancel`](./tool-calls.md#background-work), and stopping
one terminal is [`terminal/cancel`](./tool-calls.md#cancelling-a-terminal).

What is Uniji's on this page, and everything else is ACP's:

- **Departures.** A cancel stops one turn, leaving queued prompts queued
  ([D2](./departures.md#d2)).
- **Additions where ACP leaves room.** `$/cancel_request` always withdraws a
  queued prompt, where ACP only allows it. The server answers the agent's
  pending permissions and elicitations itself, as ACP lets a client answer
  without waiting, and withdraws the requests it sent its connections. A prompt the server holds is
  cancelled without reaching the agent. Pending requests are swept a second
  time at the turn's end. A pending steer survives a cancel
  ([D2](./departures.md#d2)). The `_sh.uniji/` notifications are Uniji's.
- A **Divergence** note marks a server that falls short of the rule above it,
  not a departure from ACP ([README.md](./README.md#conventions)).

## `session/cancel`

`session/cancel` is ACP's notification, and a server never answers it.

```json
{ "jsonrpc": "2.0", "method": "session/cancel", "params": { "sessionId": "sess_123" } }
```

| `session/cancel` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | | The session whose turn to stop |

- A server MUST stop the turn, sending ACP's `session/cancel` to an ACP agent,
  or withdraw the prompt
  ([Which turn a cancel stops](#which-turn-a-cancel-stops)).
- A cancel naming an unknown session, a session not active on the connection
  ([session-setup.md](./session-setup.md#a-session-active-on-a-connection)), or
  a session with no turn running and no prompt accepted, changes nothing. An `_sh.uniji/asleep` or `_sh.uniji/lost`
  session has no turn running. A cancel changes nothing either on a session whose
  `capabilities.cancel` is absent: its turn runs until the agent ends it.
- A client reads what a cancel did from the session's state: the turn ends the
  way every turn ends ([prompt-turn.md](./prompt-turn.md#ending-a-turn)), with
  whatever stop reason the agent produced, `cancelled`, or `end_turn` from an
  agent that finished first, as ACP has it. A withdrawal is read from the
  pending `session/prompt`'s answer.
- A `session/cancel` sent as a request is answered `-32601`, as any method the
  server does not serve is.

```mermaid
sequenceDiagram
    participant C as client
    participant S as server
    participant A as agent
    Note over A: turn running, a permission pending
    C->>S: session/cancel {sessionId}
    S->>A: session/cancel (notification)
    S-->>C: _sh.uniji/permission/resolved {outcome: cancelled}
    S-->>C: session/update {state_update, state: running}
    A-->>S: stopReason: cancelled
    S-->>C: session/update {_sh.uniji/turn_end, stopReason: cancelled}
    S-->>C: session/update {state_update, state: idle, stopReason: cancelled}
    S-->>C: _sh.uniji/session/changed {turnStartedAt: null, no state}
```

## Which turn a cancel stops

A turn is cancellable from the moment its `session/prompt` is accepted, not
from the moment the agent starts it. What a cancel does to it depends on
whether the prompt is inserted
([Accepted, queued and inserted](./prompt-turn.md#accepted-queued-and-inserted)):

| When the cancel arrives | What it does |
| --- | --- |
| A turn is running | Stops that turn, which ends with the agent's stop reason |
| A prompt is inserted and its turn has not reached the agent | The server MUST NOT pass the prompt on, and MUST end the turn with stop reason `cancelled` |
| No turn runs, and an accepted prompt is not inserted yet | Withdraws that prompt, as ACP cancels a prompt received before the cancel and not yet inserted, and as [`$/cancel_request`](#withdrawing-a-queued-prompt) does: its `session/prompt` is answered `REQUEST_CANCELLED` (-32800), nothing is recorded, and no turn ends |

- A withdrawal leaves no turn. Taking the prompt was foreground work, which
  is why the session read `running`, so when nothing else is accepted its next
  state is an `idle` with no stop reason
  ([prompt-turn.md](./prompt-turn.md#session-state)), as ACP has for a
  prompt refused after foreground work started
  ([Prompts that are never inserted](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#prompts-that-are-never-inserted)). With several prompts
  accepted, it takes the one accepted first.
- A prompt a server is handing to the agent when the cancel arrives is
  inserted once the agent has it, and its turn is then stopped.
- A [steer](./steering.md#stopping-with-a-steer-pending) the stopped turn had
  not taken is not cancelled, and runs next.
- A `session/prompt` received after the cancel is not cancelled by it, and a
  server MUST NOT refuse it because the cancel is still in progress, as ACP
  requires.
- Prompts queued behind the stopped turn, or behind the withdrawn prompt, are
  not cancelled. They run in order, and each needs its own `session/cancel`
  once it runs. A client withdraws one before it runs with
  [`$/cancel_request`](#withdrawing-a-queued-prompt).

> **Divergence.** A server whose agent drops the prompts it queued with the
> turn it stops answers each `REQUEST_CANCELLED`, and one whose agent parks
> them hands each over when its session next runs.

- A turn the agent [started on its own](./prompt-turn.md#a-turn-the-agent-starts-on-its-own)
  is cancellable like any other, and ends with stop reason `cancelled`.

## Withdrawing a queued prompt

`$/cancel_request` names a request by its JSON-RPC `id`, as ACP defines it.

```json
{ "jsonrpc": "2.0", "method": "$/cancel_request", "params": { "requestId": 2 } }
```

- On a `session/prompt` that has not been handed to the agent yet, whether
  queued behind a running turn ([prompt-turn.md](./prompt-turn.md#queueing))
  or not yet passed on, or a [steer](./steering.md#stopping-with-a-steer-pending)
  no turn has taken, a server MUST withdraw the prompt, record nothing for it, and answer that `session/prompt` with `REQUEST_CANCELLED` (-32800). ACP
  lets a receiver honour a request cancellation; a Uniji server always does
  for these.
- On any other request, including a prompt already handed to the agent, a
  server ignores it, as ACP allows. A prompt already inserted is stopped with
  `session/cancel`.
- A prompt is either withdrawn or handed over, never both. A
  `$/cancel_request` racing the hand-off leaves the prompt answered exactly
  once: with `REQUEST_CANCELLED`, recording nothing, or with its `messageId`.

## Pending permissions and elicitations leave with the turn

In ACP, the agent cancels the stopped work's pending
`session/request_permission` requests with `$/cancel_request`, and a client
answers each with the `cancelled` outcome, or may answer without waiting
([Cancellation](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#cancellation)).
A server is that client to the agent: it answers at once, as ACP allows, and
withdraws with `$/cancel_request` the request it sent each connection
([permissions.md](./permissions.md#asking-every-connection)), and does the same
for elicitations. The reverse does not hold: a person's `cancel`
of one elicitation stops no turn ([elicitation.md](./elicitation.md#cancelling)).

- After forwarding the cancel, a server MUST resolve every permission the
  stopped turn left pending as cancelled: it answers the agent with ACP's
  `cancelled` outcome, publishes `_sh.uniji/permission/resolved` with outcome
  `{"outcome": "cancelled"}`, and records the outcome on the permission's
  transcript entry ([permissions.md](./permissions.md)).
- It MUST likewise resolve every elicitation the stopped turn left pending as
  `cancel`: it answers the agent with ACP's `cancel`, publishes
  `_sh.uniji/elicitation/resolved` with response `{"action": "cancel"}`, and records the
  response on the elicitation's transcript entry
  ([elicitation.md](./elicitation.md)).
- It then publishes `_sh.uniji/session/changed`, since the session's state is
  no longer `requires_action`, read where
  [session-state.md](./session-state.md#where-a-client-reads-it) says.
- A server MUST sweep again when the turn ends, however it ends, so that a
  request the agent raised after the cancel was served is resolved too.
- A request the agent sent before the cancel, but that the server held only
  after the cancel's sweep, MUST be resolved as soon as it is held, as that
  sweep would have resolved it, rather than left for the turn's end.
- Background work's permissions and elicitations MUST stay pending through
  both sweeps, as ACP has it: a cancel covers foreground work only. Which work a
  request belongs to is read as [session-state.md](./session-state.md#state)
  says. Closing or deleting the session resolves them, since no agent is left
  to act on an answer.
- An elicitation its agent marks as one the turn does not wait for is background
  work's, even when it is raised while a turn runs. It stays pending through both
  sweeps, until it is answered or a person types a message
  ([elicitation.md](./elicitation.md#a-question-the-turn-does-not-wait-for)).

> **Divergence.** A server whose agent records
> its own answer to a permission its turn left pending resolves it with that
> answer, `{"outcome": "selected", "optionId": "deny"}`, rather than
> `cancelled`.

## Cancel and close

`session/close` cancels a running turn before it releases the session,
best-effort and without refusing when the agent is unreachable
([session-setup.md](./session-setup.md)).
