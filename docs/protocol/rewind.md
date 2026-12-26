# Rewind

A rewind returns a session to before one of its prompts, so it can be sent
again, edited or not. What it takes back is the conversation, the files the
agent changed, or both. Not every agent can do each, so a session says which it
serves ([Which sessions can rewind](#which-sessions-can-rewind)), and a
[cursor](#cursors) which prompts it can return to.

**`session/rewind` is ACP's unstable method, extended**. It takes the shape of
ACP's [session rewind RFD](https://agentclientprotocol.com/rfds/session-rewind).
ACP's rewind never touches files; Uniji's `mode`, in one object under
`_meta["sh.uniji/sessionRewind"]`, is what does.

**[`_sh.uniji/session/rewind`](#_shunijisessionrewind) is leaving.** It is the
same rewind, naming its position by a prompt's `messageId`, from before ACP
defined one. A server serves both until every server announces cursors.

## Cursors

A server names the prompts it can cut before with ACP's unstable
[session cursors](https://agentclientprotocol.com/rfds/session-cursors):

```json
{
  "cursorId": "cur_7",
  "capabilities": {
    "fork": {},
    "rewind": { "_meta": { "sh.uniji/sessionRewind": { "modes": ["conversation", "both"] } } }
  },
  "anchor": { "type": "user_message", "messageId": "msg_7", "position": "before" }
}
```

| `sh.uniji/sessionRewind` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `modes` | a cursor's `capabilities.rewind` | array of `"conversation"`, `"files"`, `"both"` | required | never empty | The [modes](#modes) this position serves |
| `mode` | [`session/rewind`](#sessionrewind)'s params | `"conversation"`, `"files"`, `"both"` | `"conversation"` | a mode the cursor lists | What is taken back |

- `capabilities.fork` says [`session/fork`](./fork.md) takes the cursor, and
  `capabilities.rewind` that `session/rewind` does, in the modes it lists.
- A server announces a cursor in the `cursors` of
  [`_sh.uniji/session/open`](./session-setup.md#opening-a-session) and
  `_sh.uniji/session/page`, for the prompts each answers; in a replay, before
  `replay_complete`; and live, as ACP's `cursor_update`, once a prompt is
  recorded and once an agent is bound to the session.
- A server MUST push a `cursor_update` with `capabilities: null` for a cursor it
  announced that no fork and no rewind takes any more, unless a rewind dropped it.
- As ACP has it, a server MUST send `capabilities.rewind` in a `cursor_update`
  only to a client that declared `session.rewind`. The `cursors` of an open or a
  page carry it for every client.
- A client MUST offer a rewind only where a cursor grants it, and only while the
  session's row grants one. A prompt with no cursor cannot be cut before.
- A server MUST NOT announce a cursor before a message another session sent, or
  before a prompt steered into a running turn.
- A `cursorId` is opaque. A client MUST NOT parse or build one.

> **Divergence.** A server that announces no cursor yet serves
> `_sh.uniji/session/rewind` alone.

## `session/rewind`

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "session/rewind",
  "params": {
    "sessionId": "sess_123",
    "cursorId": "cur_7",
    "_meta": { "sh.uniji/sessionRewind": { "mode": "both" } }
  }
}
```

```json
{ "jsonrpc": "2.0", "id": 1, "result": {} }
```

| `session/rewind` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | | ACP's |
| `cursorId` | params | string | required | a cursor whose `capabilities.rewind` is set | ACP's: the session returns to this position |
| `_meta["sh.uniji/sessionRewind"]` | params | object | absent: the conversation | | Uniji's `mode`, [above](#cursors) |

It is checked, refused and carried out as
[`_sh.uniji/session/rewind`](#_shunijisessionrewind) is, its cursor standing for
the prompt it lies before. A cursor the server did not issue, or one a rewind
dropped, is refused with `INVALID_PARAMS` (-32602), reason `noForkPoint`.

**A client that declared `session.rewind` hears where the cut fell**, as ACP's
`session_rewound`, before the reply and before `_sh.uniji/session/transcript_replaced`:

```json
{"jsonrpc": "2.0", "method": "session/update",
 "params": {"sessionId": "sess_123",
            "update": {"sessionUpdate": "session_rewound", "cursorId": "cur_7"}}}
```

- A server MUST send it for every rewind that touches the conversation, whoever
  asked for it, and MUST NOT send it for `files`.
- The cursor it names, and every cursor after it, are gone with it.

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

| `_sh.uniji/session/rewind` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | | The session |
| `messageId` | params | string | required | the `messageId` of a `user_message` entry in its transcript | The session returns to before that prompt |
| `mode` | params | `"conversation"`, `"files"`, `"both"` | required | a mode `capabilities.rewind.modes` lists | What is taken back; see [Modes](#modes) |
| (none) | result | `{}` | | | Once the agent has rewound |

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
5. A `mode` that touches the conversation, on a session whose agent would run
   none of the hooks the server holds its tool calls to, is refused with
   `AGENT_UNAVAILABLE` (-31004), reason `hooksNotLoaded`.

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

A rewind that passes every check also clears an
[armed archive](./session-state.md#pending-archive), whether or not a turn is
running: the hooks a server runs as a turn ends can hold the archive past it.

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
