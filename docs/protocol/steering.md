# Steering

A steer is a `session/prompt` whose message joins the turn running on a
session. It sits between a prompt that queues behind the turn's end and
cancelling the turn to send one at once. Not every agent can take a message
mid-turn, so a session says whether it serves one
([Which sessions can be steered](#which-sessions-can-be-steered)).

**The delivery is Uniji's own member**.
ACP v2 lets a client send `session/prompt` while work is running, and leaves to
the agent whether it inserts the prompt at once, which may steer the running
turn, or holds it for the next
([Prompts during active work](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#prompts-during-active-work)).
ACP's prompt delivery RFD
([#1261](https://github.com/agentclientprotocol/agent-client-protocol/pull/1261))
lets the client say which, in a `delivery` member of the request. A Uniji
server takes that member's `steer` under `_meta` until ACP adopts it, and
queues a prompt that names none
([prompt-turn.md](./prompt-turn.md#queueing)).

## Delivery

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "session/prompt",
  "params": {
    "sessionId": "sess_123",
    "prompt": [{ "type": "text", "text": "and check the tests too" }],
    "_meta": { "sh.uniji/prompt": { "delivery": "steer" } }
  }
}
```

```json
{ "jsonrpc": "2.0", "id": 1, "result": { "messageId": "msg_9" } }
```

| `_meta["sh.uniji/prompt"]` member | Type | |
| --- | --- | --- |
| `delivery` | `"steer"` | OPTIONAL. Absent or `null`, the prompt queues behind a running turn |

A steer is a prompt in everything else: its blocks, its
[sender](./transcript.md#messages-from-another-session), its refusals, its
answer and its withdrawal are `session/prompt`'s
([prompt-turn.md](./prompt-turn.md#sending-a-prompt)).

- **With no turn running**, a server MUST take the steer as the prompt it would
  be without `delivery`, whatever `capabilities.steer` says. So does an
  `_sh.uniji/asleep` or `_sh.uniji/lost` session, which the prompt binds.
- **While a turn runs**, a server MUST ask the agent to take the message into
  that turn, without cancelling a tool call the turn already started. A steer
  sent while a prompt waits for its turn to begin joins that prompt's turn.
- **While a permission or an elicitation is pending**, a server MUST accept the
  steer, which answers neither. The exception is
  [a question the turn does not wait for](./elicitation.md#a-question-the-turn-does-not-wait-for),
  which a person's steer closes.
- **When the turn ends first**, for any reason, the steer MUST run next: it
  opens the next turn, ahead of every queued prompt. Steers that miss the same
  turn keep the order they were accepted in, and one still waiting when that
  next turn opens joins it.
- A server MUST NOT hand the agent a message it may already have
  ([When a steer fails](#when-a-steer-fails)).

> **Divergence.** A server whose agent does not take a message into its turn
> ends the turn to deliver one, and one whose agent holds the queue runs a
> steer that missed its turn after the prompts queued there.

A server refuses a steer, beyond what it refuses any prompt for:

- with `INVALID_PARAMS` (-32602), a `delivery` it does not know, whatever runs;
- with `INVALID_PARAMS`, reason `steeringUnsupported`, a session with a turn
  running whose `capabilities.steer` is absent. It means *never on this session as
  it is bound now*, and a client MAY stop offering the action. A refused steer
  changes nothing. It refuses the `delivery`, never the prompt for its
  running turn, which ACP forbids.

## Insertion

- A steer is [inserted](./prompt-turn.md#accepted-queued-and-inserted) when the
  agent takes it into the running turn, or when it opens a turn as any prompt
  does. `session/prompt` is answered with its `messageId` then, so a steer the
  agent holds is unanswered until it takes it.
- A server MUST record the message as a `user_message` entry before it answers,
  since an agent that takes a message mid-turn may not echo it.
- A steer that joined the turn is an entry of that turn, where clients draw it
  as a segment ([transcript.md](./transcript.md)). One that opened a turn is
  that turn's first entry. A client reads which from the entry's turn counter,
  and MUST NOT send the message again on either.
- A [rewind](./rewind.md) and a [fork](./fork.md) take its `messageId` as they
  take any prompt's, and a server whose agent cannot cut inside a turn refuses
  it with `INVALID_PARAMS` (-32602), reason `noForkPoint`.

> **Divergence.** A server whose agent starts a turn of its own with the
> message, and never says it ended, records the message in the running turn.

## The turn count

A steer that joins a turn MUST NOT change the session's turn count: the one end
that closes the turn covers both messages. It publishes no
`_sh.uniji/session/changed`, since the session was `running` before and is
`running` after. A steer that opens a turn counts one, as any prompt does.

## Stopping with a steer pending

A `session/cancel` stops the turn and leaves a pending steer, which then
runs next ([cancellation.md](./cancellation.md#which-turn-a-cancel-stops),
[D2](./departures.md#d2)). That
is how a person interrupts an agent and has it act on their message. A client
that wants to take the message back withdraws it with
[`$/cancel_request`](./cancellation.md#withdrawing-a-queued-prompt).

A server that has handed the agent a steer and has no answer yet cannot take it
back. It MUST hold the withdrawal: a steer the agent then hands back is answered
`REQUEST_CANCELLED` (-32800) and never run, and one the agent took is answered
with its `messageId`.

## When a steer fails

Past the checks, a steer the server could not settle fails with
`AGENT_UNAVAILABLE` (-31004), whose reason says whether the message may have
reached the agent. Nothing is recorded for any of them, and the server does not
run the message as a prompt instead. A client that sends it again sends the
same `idempotencyKey` ([Retrying a prompt](./prompt-turn.md#retrying-a-prompt)).

| `data.reason` | Means | A client |
| --- | --- | --- |
| `unreachable` | The message was not sent | MAY send it again |
| `agentFailed` | The agent answered with an error, and did not take the message | MAY send it again without `delivery`. SHOULD NOT steer with it again unprompted: the agent would likely answer the same |
| `unanswered` | The message was sent and no answer came, so the agent may have it | MUST NOT send it again unprompted |

A server sends `unanswered` only once its connection to the agent has ended
before the answer came, so no later answer can arrive. While the connection
holds, it waits for the answer however late it comes, and the steers behind it
wait too.

## Which sessions can be steered

Whether a session can be steered is a fact about what is bound behind it, so
it rides on each session's row as `capabilities.steer`, not on
`initialize` ([session-state.md](./session-state.md#capabilities)).

- `capabilities.steer` MUST be present exactly when the session is bound
  and what it is bound to can take a message mid-turn. It is absent for an
  `_sh.uniji/asleep` or `_sh.uniji/lost` session.
- A server MUST re-read it on every bind, since a rebound session may sit on a
  different agent build. The bind's `_sh.uniji/session/changed` carries the new
  value.
- A client SHOULD offer the steer action only on a session whose
  `capabilities.steer` is present and which has a turn running.
- A client MAY send a person's mid-turn send as a steer on such a session.

> **Divergence.** Some servers report
> `capabilities` on unbound sessions too.
