# Rewind

`_sh.uniji/session/rewind` returns a session to before one of its prompts, so it
can be sent again, edited or not. What it takes back is the conversation, the
files the agent changed, or both. Not every agent can do each, so a session
says which it serves ([Which sessions can rewind](#which-sessions-can-rewind)).

**`_sh.uniji/session/rewind` is Uniji's own method**.
ACP defines no rewind. Its unstable
[session cursors](https://agentclientprotocol.com/protocol/v2/draft/prompt-lifecycle#session-cursors-unstable) name
rewinding as an operation at a position, and leave the method to an RFD of its
own; there, the position is a cursor the agent announces, where Uniji's is the
`messageId` of a prompt.

## `_sh.uniji/session/rewind`

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "_sh.uniji/session/rewind",
  "params": { "sessionId": "sess_123", "messageId": "msg_7", "mode": "both" }
}
```

```json
{ "jsonrpc": "2.0", "id": 1, "result": {} }
```

| Param | Type | |
| --- | --- | --- |
| `sessionId` | string | REQUIRED. The session |
| `messageId` | string | REQUIRED. The `messageId` of a `user_message` entry in its transcript. The session returns to before that prompt |
| `mode` | string | REQUIRED. What is taken back; see [Modes](#modes) |

The result is `{}` once the agent has rewound. A server checks, in this order:

1. An unknown session is refused with `RESOURCE_NOT_FOUND` (-32002).
2. A `mode` the session does not list is refused with `INVALID_PARAMS`
   (-32602), reason `rewindUnsupported`. An unbound session lists none
   ([Which sessions can rewind](#which-sessions-can-rewind)).
3. On a session whose `capabilities.rewind.duringTurn` is `refuse`, a turn
   running or a prompt accepted refuses the rewind with `TURN_RUNNING`
   (-31020). So does work of the agent's own it cannot cut under, such as a
   compaction. It means *try again when that ends*, where `rewindUnsupported`
   means *never on this session as it is bound now*. On a session whose
   `duringTurn` is `stop`, the rewind stops the turn instead
   ([A running turn](#a-running-turn)).
4. A `messageId` that names no prompt in the session's transcript, or a prompt
   the agent cannot cut before, is refused with `INVALID_PARAMS` (-32602),
   reason `noForkPoint`.

Nothing is sent to the agent for a refusal a server can make on its own, and
a refused rewind changes nothing and publishes nothing.

- The rewind sends the agent no prompt. A client that wants the prompt sent
  again, edited or not, sends it as an ordinary `session/prompt`.
- When `mode` touches the conversation (`conversation` or `both`), a server
  MUST publish [`_sh.uniji/session/transcript_replaced`](./subscriptions.md#a-replaced-transcript)
  for the session **before** it replies. A client re-reads on that push and
  never on the reply. For `files` it MUST NOT publish it, since the transcript
  is unchanged.
- The rewind runs to its end even when the connection that asked for it
  closes, and the push still reaches every other client.

> **Divergence.** A server whose agent cuts a
> conversation only with the session's next prompt replies before the agent
> has rewound.

### A running turn

On a session whose `duringTurn` is `stop`, a rewind that passes every check
stops the running turn first, as [`session/cancel`](./cancellation.md) does:
the turn ends with its own `_sh.uniji/turn_end` and `idle`. With it go:

- every prompt accepted and not inserted, queued ones included, each answered
  `REQUEST_CANCELLED` (-32800) and recording nothing, which a cancel leaves
  queued;
- every permission and elicitation the stopped turn left pending, resolved as
  a cancel resolves them; background work's stay pending through both of the
  cancel's sweeps
  ([cancellation.md](./cancellation.md#pending-permissions-and-elicitations-leave-with-the-turn));
- `needsUser` ([session-state.md](./session-state.md#background-and-unread)).

A rewind with no turn running discards none of these. One that fails after it
stopped the turn leaves the turn stopped and these discarded, and the
transcript and the files as they were.

### When a rewind fails

Past the checks, a rewind fails with `AGENT_UNAVAILABLE` (-31004), whose
reason says what became of it:

| `data.reason` | Rewound | A client |
| --- | --- | --- |
| `unreachable` | No | MAY send it again |
| `agentFailed` | No | Tells the person why. The agent would likely refuse the same rewind again |
| `unanswered` | Not known, and read as done | Re-reads, and MUST NOT send it again without reading what the session holds |

- On `unanswered`, a server whose `mode` touches the conversation MUST publish
  `_sh.uniji/session/transcript_replaced` before it replies, since a needless
  re-read costs less than a stale transcript.
- A client MUST read any other error, an `INTERNAL_ERROR` (-32603) included,
  as not rewound.

### Modes

| `mode` | Takes back |
| --- | --- |
| `conversation` | The prompt and everything after it in the transcript; the files stay as they are |
| `files` | The file changes made since the prompt; the transcript stays |
| `both` | Both |

A client MUST tolerate a mode it does not know in
`capabilities.rewind.modes`, and MUST NOT offer it.

## Which sessions can rewind

`capabilities.rewind` ([session-state.md](./session-state.md#capabilities))
is an object, or absent:

| Member | Meaning |
| --- | --- |
| `modes` | The modes the session serves. Never empty |
| `duringTurn` | `stop` when a rewind stops a running turn first, `refuse` when a running turn refuses it |

```json
{ "rewind": { "modes": ["conversation", "both"], "duringTurn": "stop" } }
```

- An absent or `null` member means the session serves no rewind.
- A client MUST offer rewind only in a listed mode, and SHOULD NOT offer it
  while a turn runs on a session whose `duringTurn` is `refuse`.
- A client MUST read a `duringTurn` it does not know as `refuse`.
- The member is absent while the session is unbound, as `steer` is.
