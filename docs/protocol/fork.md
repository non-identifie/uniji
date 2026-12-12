# Fork

`session/fork` makes a new session from an existing one, holding the source
session up to now or up to before one of its prompts. The source session is
never changed. What the fork carries of its source differs between agents,
so a session says which kinds it serves
([Which sessions can fork](#which-sessions-can-fork)).

**`session/fork` is ACP's unstable method, extended**.
The request takes the shape of ACP's
[session fork RFD](https://agentclientprotocol.com/rfds/session-fork), with
Uniji's `messageId`, `prompt` and `history` in one object under
`_meta["sh.uniji/sessionFork"]`. ACP forks at an earlier position
through an unstable [session cursor](https://agentclientprotocol.com/protocol/v2/draft/prompt-lifecycle#session-cursors-unstable)
the agent announces; Uniji names the position by a prompt's `messageId`
instead, and does not serve a cursor. Should ACP stabilise either, ACP's logic wins.

## `session/fork`

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "session/fork",
  "params": {
    "sessionId": "sess_123",
    "configOptions": [{"configId": "model", "type": "id", "value": "fast"}],
    "_meta": {"sh.uniji/sessionFork": {
      "messageId": "msg_7",
      "prompt": [{"type": "text", "text": "Try it with a queue"}],
      "history": "verbatim"
    }}
  }
}
```

```json
{ "jsonrpc": "2.0", "id": 1, "result": {
  "sessionId": "sess_456",
  "configOptions": [{"configId": "model", "type": "select", "...": "..."}],
  "_meta": {"sh.uniji/sessionFork": {"history": "verbatim"}}
} }
```

| Param | Type | |
| --- | --- | --- |
| `sessionId` | string | REQUIRED. The source session. ACP's |
| `cursorId` | any | ACP's draft. A non-null value is refused `INVALID_PARAMS` (-32602): the server announces no session cursor, so it serves none. Absent and `null` are the same as leaving it out |
| `cwd` | string | OPTIONAL. Where the fork runs, checked as `session/new` checks one ([session-setup.md](./session-setup.md#creating-a-session)). ACP's, which ACP requires as `session/load` does; absent, the fork runs where the source does ([D1](./departures.md#d1)) |
| `configOptions` | array | OPTIONAL. ACP's [starting values](./session-config-options.md#starting-values): the values the fork starts with, over those it takes from its source, in effect before its first prompt. Refused as ACP refuses them, with nothing forked; a value the agent does not take leaves its option as it was, and the fork is made all the same |
| `additionalDirectories` | array | ACP's. Replaces the source's roots; absent or `null` keeps them, where ACP's omitted list activates none ([session-setup.md](./session-setup.md#mcp-servers-and-directories)) |
| `mcpServers` | array | ACP's. Replaces the source's servers; absent or `null` keeps them |
| `systemPrompt` | object | OPTIONAL. ACP's: instructions for the fork's agent, refused `INVALID_PARAMS` when it cannot apply them. Absent, the fork starts with its source's ([session-setup.md](./session-setup.md#a-system-prompt)) |
| `_meta["sh.uniji/sessionFork"].messageId` | string | OPTIONAL. The `messageId` of a `user_message` entry in the source's transcript. The fork holds the session up to before that prompt, as [`_sh.uniji/session/rewind`](./rewind.md) means it. Absent, the fork holds everything up to now |
| `_meta["sh.uniji/sessionFork"].prompt` | array | OPTIONAL. The fork's first prompt, as `session/prompt` carries it. A `context` fork requires it. An empty array reads as absent, where `session/prompt` refuses one |
| `_meta["sh.uniji/sessionFork"].history` | string | OPTIONAL. The [kind of history](#history-kinds) the client prefers |

| Result | Type | |
| --- | --- | --- |
| `sessionId` | string | REQUIRED. The new session's id, once it exists |
| `configOptions` | array | ACP's: the options the fork declares and their values, absent when it declares none |
| `availableCommands` | array | ACP's: the commands the fork offers, absent when there are none |
| `_meta["sh.uniji/sessionFork"].history` | string | REQUIRED. The kind of history the fork carries |

- The fork is a session like any other. Creating it publishes what a
  `session/new` publishes, `_sh.uniji/session/changed` on the `sessions` topic,
  and it appears in `session/list`.
- The source session's transcript and summary are unchanged by the fork.
- A fork starts with no background work, as ACP has it: calls and terminals
  copied into its history are not live.
- With `prompt`, the fork's first turn starts on it, as a `session/prompt`
  would. Its `messageId` is not in the result; a client reads it off the
  fork's transcript.
- An unknown source session is refused with `RESOURCE_NOT_FOUND` (-32002).
- A non-null `cursorId` is refused with `INVALID_PARAMS` (-32602), and no
  session is made. The server announces no session cursor, so any value there
  is a cursor it did not issue. Absent and `null` fork as if it were not sent.
- A `messageId` that names no prompt in the source's transcript, or a point
  the agent cannot cut at, is refused with `INVALID_PARAMS` (-32602), reason
  `noForkPoint`, and no session is made.
- An agent that fails to fork is `AGENT_UNAVAILABLE` (-31004), and no session
  is made.
- A refused fork makes no session and publishes nothing.

### History kinds

| Kind | The fork carries |
| --- | --- |
| `verbatim` | The source's transcript, copied |
| `summary` | A summary of it, which the agent writes |
| `context` | The transcript as text, attached to the fork's first prompt |

A `context` fork first exists when its prompt is sent, which is why it needs
`prompt`.

- When a session lists several kinds, which one a fork carries is the
  server's, except that a fork without `prompt` never carries `context`.
- A server carries the kind the request's `history` names when the session
  lists it and this fork can carry it. Otherwise it picks one as if `history`
  were absent: a preference refuses no fork. The result's `history` says which
  it carries, and a client reads it rather than assuming its preference held.
- A client MUST tolerate a kind it does not know.

## Which sessions can fork

A server that implements `session/fork` MUST declare ACP's
`capabilities.session.fork`, as `{}`, at `initialize`
([initialization.md](./initialization.md#the-servers-capabilities)), even
while none of its sessions grants a fork: one server runs several agents, and
whether a session's agent forks is known only once the session is bound. A
server that makes no fork, as a read-only one, declares none. The capability
grants no session a fork.

`capabilities.fork` ([session-state.md](./session-state.md#capabilities))
is `{"history": [...]}`, listing the kinds a fork of the session can carry. An
absent or `null` member means the session cannot fork. A list is never empty.

- A client MUST offer fork only on a session whose member is present.
- A fork the session does not grant is refused with `INVALID_PARAMS`
  (-32602), reason `forkUnsupported`, with nothing sent to the agent. So is a fork without `prompt`
  from a session whose only kind is `context`.
- The member is absent while the session is unbound, as `steer` is, so an
  asleep session is forked only after a bind.
