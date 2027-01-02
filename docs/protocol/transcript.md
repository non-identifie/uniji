# Transcript

A session's **transcript** is its whole history: a flat list of **entries**,
each one an ACP v2 session item (a message, a thought, a tool call, a plan, a
terminal or a compaction) or one of Uniji's own: a permission, an elicitation,
an error, or the end of a turn. A server builds it from what its agent
streams, and serves it in the `transcript` field of
[`_sh.uniji/session/open`](./session-setup.md), whole or
[in pages](./session-setup.md#paging-a-transcript), and live.

There is no nesting on the wire beyond what an ACP item nests itself: no turn
object, no step object, no container. How a client groups the list into turns,
and a turn into prompt, process and payload, is the client's own reading of
it, and not part of this specification.

**The items are ACP v2's.** An entry's body is an ACP v2 `session/update`
item in its whole form, with ACP's tag, names, members and values
([Session Updates](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-updates)).
This page links ACP for each and specifies only what Uniji adds: the envelope,
turns, time, Uniji's own kinds, and the notifications that carry them to a
Uniji client. ACP v2 is in Preview, so the Uniji protocol follows the schema
version it pins, and a server and a client read an item the same way. What a
server puts in a tool call of each kind is Uniji's profile, in
[tool-calls.md](./tool-calls.md).

## One stream for every client

Every connection receives a transcript live as ACP's `session/update`, in the
same frame. An entry is its item, an append the item's chunk, and an update
the item's patch, and the entry's envelope rides the notification's `_meta`
under `sh.uniji/entry` ([Notifications](#notifications)). An ACP client reads
the frame by ignoring `_meta`, and Uniji's own kinds by ignoring a
`sessionUpdate` it does not know, as ACP asks. A Uniji client reads the
envelope too.

- `session/resume` honours ACP's `replayFrom: {type: "start"}` for any
  connection: it sends each entry whole, then `replay_complete`, then the
  session's `state_update` and its `usage_update` when it has a reading,
  before it answers
  ([Resuming Sessions](https://agentclientprotocol.com/protocol/v2/session-setup#resuming-sessions)).
  A live update the replay already reflects is not sent again, and one that
  lands during the replay follows `replay_complete`.

## Entries

```json
{
  "id": 8,
  "turn": 1,
  "recordedAt": 1758870005000,
  "updatedAt": 1758870005123,
  "body": {
    "sessionUpdate": "agent_message",
    "messageId": "msg_3",
    "content": [{ "type": "text", "text": "Sure, here it is." }]
  }
}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | integer, at least 1 | The entry's identity within its transcript, minted by the server |
| `turn` | integer, absent read as 0 | The turn the entry belongs to, a number that rises with each turn of the session |
| `recordedAt` | integer, absent read as 0 | When the server opened the entry. See [Time](#time) |
| `updatedAt` | integer, absent read as 0 | When the entry last grew or was patched. See [Time](#time) |
| `body` | object | What the entry *is*: a tagged union keyed by `sessionUpdate`. See [Entry kinds](#entry-kinds) |

The server mints `id`, `turn` and `recordedAt` together, at the moment the
entry joins the transcript. None of them is supplied from outside that moment,
and none of them changes afterwards.

- A server MUST number entries from at least 1, in the order they join the
  transcript, each one greater than the last. The numbers need not be
  contiguous: a server that reads a stored transcript from its newest page back
  leaves room below it for the older entries. An `id` is unique within one
  transcript and promises nothing across sessions.
- A server MUST NOT send an entry, or a mutation naming an entry, without an
  `id` of at least 1, in a snapshot or live. A client MUST drop such an entry
  or mutation, alone.
- An `id` is not a sequence number. It names an entity that can grow and be
  patched while keeping its id; a sequence number counts records, and a
  mutation takes a new one without minting an id. See
  [subscriptions.md](./subscriptions.md).
- An `id` is Uniji's, not ACP's. The item's own ACP id (`messageId`,
  `toolCallId`, `planId`, `terminalId`, `compactionId`) names the item to its
  agent. ACP identifies an item by its type together with that id
  ([Entity IDs](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#entity-ids)),
  and a server MUST hold one entry per such pair within a session.
- The body MUST be nested under `body`, never flattened into the entry.
- A peer MUST read an absent `turn`, `recordedAt` or `updatedAt` as 0. `id` and
  `body` have no such reading.
- A peer MUST ignore a field of an entry, or of a body, that it does not know,
  per [extensibility.md](./extensibility.md).

## Turns

**The server owns `turn`.** A client groups entries on it and MUST NOT compute
it for itself, so that every client groups the same entries into the same
turns. The boundary is the `_sh.uniji/turn_end` entry.

A server derives the turn of each new entry from the transcript as it stands,
at the moment it mints the id:

- the first entry of a session is turn 0, or a higher number on a server that
  reads a stored transcript from its newest page back;
- an entry that follows a `_sh.uniji/turn_end` entry opens the next turn, a
  higher number than the `_sh.uniji/turn_end`'s, and its plus one unless the server
  leaves room between turns. A client MUST NOT read a count off it;
- any other entry belongs to the turn of the entry before it.

A `_sh.uniji/turn_end` entry therefore carries the turn it **closes**: it is the last
entry of that turn, not the first of the next. Every way a turn ends records
one (see [prompt-turn.md](./prompt-turn.md)), and a server MUST NOT omit or
filter out a `_sh.uniji/turn_end` entry on its way to a client, because every later
turn's index is read off it.

A turn with no `_sh.uniji/turn_end` entry is the turn still running; one a restart cut
off, or whose background work a restart cut off, is ended when the session is
restored
([prompt-turn.md](./prompt-turn.md#a-turn-a-restart-cut-off)). A steer joins the
running turn and does not open a new one ([steering.md](./steering.md)).

## Time

Every time on a transcript is Unix epoch **milliseconds**, read from the
server's clock. A client MUST NOT substitute its own clock for any of them: a
replayed transcript arrives in a burst, and stamping on arrival would date a
whole session to the moment it was reopened.

| Field | Where | Zero means |
| --- | --- | --- |
| `recordedAt` | every entry | **unknown** |
| `updatedAt` | every entry | **not moved** since it was recorded, as far as the server knows |
| `at` | a chunk's or a patch's `sh.uniji/entry` | **unknown** |
| `requestedAt` | `_sh.uniji/permission`, `_sh.uniji/elicitation` bodies | **unknown** |
| `decidedAt` | `_sh.uniji/permission`, `_sh.uniji/elicitation` bodies | absent rather than zero while pending |

- `recordedAt` is when the entry was **opened**. Neither a streamed chunk nor
  a patch changes it: a message keeps the time of its first chunk, and a tool
  call keeps the time it started.
- `updatedAt` is the `at` of the last chunk or patch that reached the
  entry. It is not a copy of
  `recordedAt`: an entry that never moved has `updatedAt: 0`. The entry's last
  known time is the larger of the two.
- A consumer computing a duration or a gap MUST treat a zero it reads as "no
  answer", never as 1970.

## Entry kinds

| `sessionUpdate` | What it is | ACP | Its id | Grows by a chunk of | Patched |
| --- | --- | --- | --- | --- | --- |
| [`user_message`](#messages-and-thoughts) | What a person said | v2 `UserMessage` | `messageId` | a `ContentBlock` | yes |
| [`session_message`](#messages-from-another-session) | What another session sent | v2 `SessionMessage` | `messageId` | a `ContentBlock` | yes |
| [`agent_message`](#messages-and-thoughts) | What the agent said | v2 `AgentMessage` | `messageId` | a `ContentBlock` | yes |
| [`agent_thought`](#messages-and-thoughts) | The agent reasoning aloud | v2 `AgentThought` | `messageId` | a `ContentBlock` | yes |
| [`tool_call_update`](#tool_call_update) | The agent doing something | v2 `ToolCallUpdate` | `toolCallId` | a `ToolCallContent` | yes |
| [`plan_update`](#plan_update) | The agent's plan | v2 `PlanUpdate` | `plan.planId` | none | yes |
| [`terminal_update`](#terminal_update) | A terminal the agent owns | v2 `TerminalUpdate` | `terminalId` | a `TerminalOutputChunk`'s `data` | yes |
| [`compaction_update`](#compaction_update) | The agent compacting its context | v2 `CompactionUpdate` | `compactionId` | a `ContentBlock` of its summary | yes |
| [`_sh.uniji/permission`](#_shunijipermission) | A permission the agent asked for, and how it ended | Uniji's | `permissionId` | none | yes |
| [`_sh.uniji/elicitation`](#_shunijielicitation) | A form the agent asked a person to fill in, and how it ended | Uniji's | `elicitationId` | none | yes |
| [`_sh.uniji/error`](#_shunijierror) | Something the agent reported failing | Uniji's | none | none | never |
| [`_sh.uniji/turn_end`](#_shunijiturn_end) | Closes the turn it carries | Uniji's | none | none | never |
| [`_sh.uniji/unknown`](#unknown-kinds) | A known update or a body the server could not read, kept whole | Uniji's | none | none | never |

**Its id** is the member that names the item, which its chunks and its patches
repeat ([Notifications](#notifications)).

A kind ACP defines carries ACP's tag value. A kind ACP has no history item for
is Uniji's, and its tag is `_sh.uniji/<name>`: the leading `_` is ACP's reserve for
implementation extensions, so it cannot collide with a later ACP variant.

No capability lists the kinds a server emits: a client reads a kind it does
not know as [`_sh.uniji/unknown`](#unknown-kinds).

ACP's session-state updates are never entries. A server sends each as ACP's
own `session/update`, with no `sh.uniji/entry`, to every connection the session is
active on ([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)):

| ACP update | What a server sends |
| --- | --- |
| `state_update` | ACP's, and the end of a turn ([prompt-turn.md](./prompt-turn.md#ending-a-turn)) |
| `usage_update` | ACP's, with the reading's `measuredAt` under the update's `_meta["sh.uniji/usage"]` ([session-state.md](./session-state.md)) |
| `session_info_update` | Not sent: the row travels whole as `_sh.uniji/session/changed`, an extension ([session-state.md](./session-state.md#_shunijisessionchanged)) |
| `config_option_update` | ACP's ([session-config-options.md](./session-config-options.md)) |
| `available_commands_update` | ACP's, since a session's commands are the agent's |
| `notice` | ACP's, live and never recorded, since ACP says it is not history ([prompt-turn.md](./prompt-turn.md#notices)) |
| `plan_removed` | ACP's, live and never recorded, after the plan's entry is patched empty ([`plan_update`](#plan_update)) |
| `prompt_suggestions_update` | ACP's draft update ([prompt-turn.md](./prompt-turn.md#prompt-suggestions)) |
| `cursor_update`, `session_rewound` | ACP's draft updates, live and never recorded ([rewind.md](./rewind.md)) |

**Every enumeration a peer can widen ends in a catch-all.** Nearly all of ACP's do
([Enum and Tagged-Union Variants](https://agentclientprotocol.com/protocol/v2/extensibility#enum-and-tagged-union-variants)),
and Uniji's own follow the same rule. A value this build does not know MUST NOT
fail the entry, let alone the transcript that carries it, and a client renders
it as "cannot say" rather than guessing.

### Messages and thoughts

```json
{
  "sessionUpdate": "user_message",
  "messageId": "msg_1",
  "content": [
    { "type": "text", "text": "What is wrong in this screenshot?" },
    { "type": "resource_link", "name": "a.png", "uri": "uniji://media/L3QvYS5wbmc", "mimeType": "image/png" }
  ]
}
```

The body of `user_message`, `agent_message` and `agent_thought` is ACP v2's
[message update](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#message-ids).

- A server MUST give every message and thought a `messageId`, unique among
  the session's items of its kind, minting one when its agent supplies none,
  or supplies one the session already holds for an item of that kind the chunk
  cannot continue.
- Media in `content` is carried by reference, as a `resource_link` block. See
  [Media](#media).

A server records a `user_message` for each prompt it inserts
([prompt-turn.md](./prompt-turn.md#where-the-prompt-is-recorded)), for each
steer ([steering.md](./steering.md)), and for a user message the agent relays
after it has produced output in the turn. A user message the agent echoes
before producing anything is the prompt coming back, and a server MUST NOT
record it a second time.

Uniji's members of a message sit under `_meta["sh.uniji/message"]`, on a
`user_message`, an `agent_message` or an `agent_thought`, and on a
`session/prompt` whose message it records:

| `sh.uniji/message` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `links` | array of file links | absent: none | an `agent_message` only | [File links](#file-links) |
| `sessionLinks` | array of session mentions | absent: none | an `agent_message` only | [Session mentions](#session-mentions) |
| `externalLinks` | array of external links | absent: none | a `user_message` or an `agent_message` only | [External links](#external-links) |
| `progressUpdate` | boolean | absent: reasoning | an `agent_thought` only | [Progress updates](#progress-updates) |
| `delivery` | `{name}` | absent: a person's prompt | a `user_message` only | [Deliveries](#deliveries) |

### File links

```json
{
  "sessionUpdate": "agent_message",
  "messageId": "msg_4",
  "content": [{ "type": "text", "text": "The fold is in `crates/x/fold.rs:42`." }],
  "_meta": { "sh.uniji/message": { "links": [
    { "start": 16, "end": 35, "uri": "uniji://file/srv/x/crates/x/fold.rs", "line": 42 }
  ] } }
}
```

```json
{
  "sessionUpdate": "agent_message",
  "messageId": "msg_5",
  "content": [{ "type": "text", "text": "The demo is `shots/demo.mp4`." }],
  "_meta": { "sh.uniji/message": { "links": [
    { "start": 13, "end": 27, "uri": "uniji://media/L3Nydi94L3Nob3RzL2RlbW8ubXA0", "mimeType": "video/mp4" }
  ] } }
}
```

An `agent_message` MAY carry `_meta["sh.uniji/message"].links`: the paths and URLs
in its text that the server resolved to a file. A server that
marks file links writes them, as [file-links.md](./file-links.md) specifies. A client draws a
link only where the wire marks one and detects nothing itself, so every client
links the same spans.

| Member | Type | Meaning |
| --- | --- | --- |
| `start`, `end` | integer | UTF-8 byte offsets into the message's text: its `text` blocks concatenated in order. `end` is exclusive |
| `uri` | string | For a text file, its [`uniji://file/` address](./files.md#reading-a-file-in-a-browsable-root), of its canonical path. For any other file, a [`uniji://media/` address](./files.md#fetching-a-file) a client fetches with the message's `sessionId` |
| `mimeType` | string | The file's type, read from its bytes. Present on a `uniji://media/` link, absent on a `uniji://file/` one |
| `line` | integer | The 1-based line the path named, absent when it named none |
| `heading` | string | The heading a Markdown link's `#fragment` named, percent-decoded ([file-links.md](./file-links.md#reading-a-token)); absent when it named none. A client scrolls to the first heading of the file whose text, or whose anchor (its text lowercased, punctuation but `-` and `_` dropped, spaces as `-`), reads as it, case aside |

- Only an `agent_message` carries links. A thought and a user message carry
  none.
- A span MAY sit on a URL. A client then opens the link's `uri` in that URL's place
  ([file-links.md § A span on a URL](./file-links.md#a-span-on-a-url)).
- A client opens a `uniji://file/` link in a file reader and a `uniji://media/`
  link as it opens a [`resource_link`](#media) of the same `uri` and `mimeType`.
  A linked file is not media the message carries: a client that collects a
  message's media does not collect it.
- A client MUST read an item it cannot decode as absent and keep the others, and
  MUST ignore a link whose range is empty, runs past the end of the text or
  does not fall on character boundaries of it.

### Session mentions

```json
{
  "sessionUpdate": "agent_message",
  "messageId": "msg_5",
  "content": [{ "type": "text", "text": "Waiting on 6929db03." }],
  "_meta": { "sh.uniji/message": { "sessionLinks": [
    { "start": 11, "end": 19, "sessionId": "agent:1:6929db03-c47b-4edf-9952-186432e45a0c" }
  ] } }
}
```

An `agent_message` MAY carry `_meta["sh.uniji/message"].sessionLinks`: the spans of
its text that name another session the server lists. A server that writes them
follows [session-links.md](./session-links.md), and no capability announces it. A
client detects none itself.

| Member | Type | Meaning |
| --- | --- | --- |
| `start`, `end` | integer | As a [file link](#file-links)'s |
| `sessionId` | string | The session named, one the server lists, archived included |

- Only an `agent_message` carries them.
- A client MUST read an item it cannot decode as absent and keep the others, and
  MUST ignore an item whose range is empty, runs past the end of the text or
  does not fall on character boundaries of it.
- A mention carries no title. A client that draws one takes it from the session
  list, and SHOULD leave the text as written for a session it does not list.

### External links

```json
{
  "sessionUpdate": "agent_message",
  "messageId": "msg_6",
  "content": [{ "type": "text", "text": "Red: https://github.com/acme/app/actions/runs/42" }],
  "_meta": { "sh.uniji/message": { "externalLinks": [
    { "start": 5, "end": 48, "url": "https://github.com/acme/app/actions/runs/42",
      "label": "app · run", "glyph": "github", "rule": "github-run" }
  ] } }
}
```

A `user_message` or an `agent_message` MAY carry
`_meta["sh.uniji/message"].externalLinks`: the spans of its text that refer to another
system, such as an issue or a CI run, each with a short form to draw in its place. A
server that writes them follows [external-links.md](./external-links.md), and no
capability announces it. A client detects none itself.

| Member | Type | Meaning |
| --- | --- | --- |
| `start`, `end` | integer | As a [file link](#file-links)'s |
| `url` | string | Where the reference leads, an `http` or `https` address |
| `label` | string | The short form to draw |
| `glyph` | string | The name of the mark to draw beside it |
| `rule` | string | The name of the rule that matched |

- Only a `user_message` and an `agent_message` carry them.
- A client MUST read an item it cannot decode as absent and keep the others, and
  MUST ignore an item whose range is empty, runs past the end of the text or
  does not fall on character boundaries of it.
- A client MUST make a reference tappable, or write it as a terminal hyperlink, only
  when its `url` is an `http` or `https` address.
- A client that has no mark named `glyph` draws the label alone, or beside a generic link
  glyph. It MUST draw a mark that stands for a system only on a `url` whose host is that system's.
- The span MAY be the destination of a Markdown link. The client then keeps the link's
  own text, and draws the mark on it.
- `label` is text, never Markdown.

### Progress updates

```json
{
  "sessionUpdate": "agent_thought",
  "messageId": "msg_7",
  "content": [{ "type": "text", "text": "Found the fold; wiring the hub next." }],
  "_meta": { "sh.uniji/message": { "progressUpdate": true } }
}
```

A **progress update** is the note an agent writes for the person between tool
calls, about what it found and what it does next. It is not reasoning. Some
models write it as a reasoning block just before the call it introduces, so it
reaches Uniji as a thought.

- An `agent_thought` MAY carry `_meta["sh.uniji/message"].progressUpdate: true`. A client
  SHOULD draw a marked thought as narration, and keep it in view when the
  turn's process folds. A thought without the marker is reasoning.
- A value other than `true` means the thought is not a progress update. It
  MUST NOT make the entry unreadable.
- A server MUST NOT mark a thought it cannot tell apart from reasoning. An
  ACP `agent_thought_chunk` does not say which kind of block it came from, so
  a server relaying an ACP agent marks none; only a server whose agent says
  which block a thought came from marks one.

### Deliveries

```json
{
  "sessionUpdate": "user_message",
  "messageId": "m-9",
  "content": [{ "type": "text", "text": "Sources checked: 14" }],
  "_meta": { "sh.uniji/message": { "delivery": { "name": "Morning digest" } } }
}
```

An agent can run scheduled jobs whose output lands in a session as a prompt
the agent then answers, and a server can send its agent a prompt for a hook. Nobody typed
either, and the marker says so.

- A `user_message` a scheduled job's output opened MUST carry
  `_meta["sh.uniji/message"].delivery`, on every read of the transcript, live and replayed. `name`
  is the job's name, and `content` holds the output alone, with no preamble
  added for the agent.
- A `user_message` a hook had the server send MUST carry it too, with `hook: true` beside a
  `name` saying what sent it, such as `Stop hook`. `hook` absent or `false` is a scheduled job.
- A client MUST NOT draw it as the person's words, or offer to edit or rewind to it.
- A value it cannot read means no delivery is known. It MUST NOT make the entry
  unreadable.

### Prompts a hook sent

A `user_message` a `Stop`, `SessionStart`, `PreToolUse` or `PostToolUse` hook sent as the session's next prompt carries `_meta["sh.uniji/hook"]`, an object naming the hook's
`event`, and a [delivery](#deliveries) with `hook: true`. A server reads the `event` back to tell a turn a hook started from one a person did, across
a restart. A client MAY ignore that key, and draws the delivery.

### Messages from another session

```json
{
  "sessionUpdate": "session_message",
  "messageId": "m-7",
  "senderSessionId": "a-parent",
  "content": [{ "type": "text", "text": "Fix the login redirect" }]
}
```

A server can let one session's agent prompt another's: agents that message
each other, or a session one agent starts, which opens on its parent's
message. That message is the turn's prompt.

The entry is ACP v2's
[`session_message`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-directed-messages),
the incoming view in the receiving session's transcript, and it grows by
`session_message_chunk`.

- A client reads a `session_message` as it reads a `user_message`: it opens a
  turn, or steers the running one, and is the prompt the turn answers.
- `senderSessionId` names the sending session. The entry carries no title: a
  client names the sender by the title its session list holds for that
  session, on the transcript's server, and as "another agent" when the list
  holds none. A `session_message` with no `senderSessionId` is still from
  another session, never a person's prompt.
- A client MUST NOT offer to edit, rewind to or fork from a `session_message`:
  no person typed it.
- A server MUST record a prompt another session's agent sent as a
  `session_message`, on every read of the transcript, live and replayed, never
  as a `user_message`: no member of a `user_message`'s `_meta` names a sender.
- A client names a sending session on the prompt it sends: a command run inside
  a session names it as `session/prompt`'s `_meta["sh.uniji/prompt"].sender`,
  giving only its `sessionId` ([prompt-turn.md](./prompt-turn.md)). A server
  that keeps senders MUST refuse a sender session it does not list with
  `INVALID_PARAMS`, and records the prompt as a `session_message` whose
  `senderSessionId` names it.
- A server extension MAY say more about the sender under a `_meta` key of its
  own on the `session_message`; a client's prompt sets none of those keys.
- A client MAY name the sender on the prompt. A `senderSessionId` it cannot
  read means no sender is known. It MUST NOT make the entry unreadable.

### Media

```json
{
  "type": "resource_link",
  "name": "a.png", "title": "Image", "uri": "uniji://media/L3QvYS5wbmc",
  "mimeType": "image/png", "size": 48213,
  "_meta": { "sh.uniji/media": { "width": 1280, "height": 800 } }
}
```

A file or an image in the transcript is an ACP v2
[`resource_link`](https://agentclientprotocol.com/protocol/v2/content#resource-link)
content block, carried by reference and never as bytes
([departure D3](./departures.md#d3)). It sits in the `content` of the message
it belongs to, or of the tool call that produced it. Its members are ACP's;
Uniji adds what it means by them:

| Field | Meaning |
| --- | --- |
| `uri` | What [`_sh.uniji/file/fetch`](./files.md#fetching-a-file) resolves, under one of [the schemes the server issues](./files.md#the-addresses-a-server-issues), or, for a link a person sent to somewhere else, that address as they sent it |
| `mimeType` | An image or a sound is a `resource_link` with an `image/*` or `audio/*` type, because ACP's `image` and `audio` blocks require their bytes |
| `size` | Absent when the server could not read the file. A server that reads it later gives it, and the dimensions below, in a patch of the entry |

| `sh.uniji/media` | Type | Default | Limit |
| --- | --- | --- | --- |
| `width` | integer | absent: not known | in pixels; an image only |
| `height` | integer | absent: not known | in pixels; an image only |
| `path` | string | absent: not known, or the bytes came from no file | an absolute path on the server's machine: where the bytes were copied from |

**What becomes a link.** A server MUST turn media an agent produces into
`resource_link` blocks, whatever shape its agent delivers it in, storing the
bytes where it has to: an ACP `image` or `audio` block, or an embedded
resource's `blob`, in a message, a tool call's content or a compaction's
summary, is stored and linked, and one whose bytes are not base64 is dropped. A blob's link takes the last path segment of its `uri`,
percent-decoded, as its name, or `resource.<ext>` when that segment is empty,
`.` or `..`, holds a separator or a control character, or the `uri` is a
`data:` URI; its type is `application/octet-stream` when the blob names none. An ACP
`resource_link` passes through,
given the `mimeType` the server stored its file with when it links a file the
server holds, and one read from its extension otherwise. A
person's own attachments are linked the same way: the `user_message` the
server records for a prompt carries the prompt's blocks in prompt order, each
block that carries bytes stored and linked, whether the person sent the
prompt live or the agent replays it. A server MUST keep what a person sent for
as long as it serves the transcript that links it, so the links survive a
reopen and resolve from another client. A file a server attaches to an agent's turn on the
agent's behalf is stored and linked the same way, in an `agent_message` of its own.

A link whose target is gone stays in the transcript. Telling it apart is
`_sh.uniji/file/fetch`'s job.

An embedded resource whose contents are text is carried as ACP's `resource`
block, in a message, a tool call's content or a person's prompt.

> **Divergence.** A server that receives an image block already flattened to text
> links only the images written to a file.

### Fetching media

`_sh.uniji/file/fetch` is specified in [files.md](./files.md#fetching-a-file).

### `tool_call_update`

```json
{
  "sessionUpdate": "tool_call_update",
  "toolCallId": "call_1",
  "title": "Edit src/lib.rs",
  "kind": "edit",
  "status": "completed",
  "content": [
    {
      "type": "diff",
      "changes": [{ "operation": "modify", "path": "/repo/src/lib.rs", "fileType": "text" }],
      "patch": { "format": "git_patch", "text": "diff --git …" }
    }
  ],
  "locations": [{ "path": "/repo/src/lib.rs" }]
}
```

The body is ACP v2's
[`ToolCallUpdate`](https://agentclientprotocol.com/protocol/v2/tool-calls#reporting),
its members, enumerations and catch-alls ACP's. Uniji adds:

- The entry holds the call's **whole current state**: every member the call
  has had a value for so far, not only the last one to change.
- `toolCallId` is the agent's namespace, never Uniji's `id`, and promises
  nothing across agents or sessions. A client MUST NOT use it as an entry's
  identity. It is what ties a call to the `_sh.uniji/permission` that asked about it.
- A file change the call makes is a diff **in the call's content**, never an
  entry of its own.
- Adjacent text items in the call's content are
  [one text](#adjacent-text). A server MUST send two texts that are not one
  stream, such as an output and its error, as one item, a line apart.
- Which members a server fills for each kind of tool, and the
  `_meta["sh.uniji/toolCall"].source` and `_meta["sh.uniji/toolCall"].role` annotations, are
  [tool-calls.md](./tool-calls.md).

#### Diffs

A diff is ACP v2's [`Diff`](https://agentclientprotocol.com/protocol/v2/tool-calls#diffs).
Uniji narrows it:

- A server MUST supply `patch`, in the `git_patch` format, covering every
  change whose `fileType` is `text`. ACP leaves it optional; Uniji requires it,
  because a client renders a diff from it.
- Paths are absolute, as ACP requires. An agent's relative path is resolved
  against the directory the agent runs in. A server that cannot tell where
  that is drops the diff rather than send the path relative or make one up.
- The patch names each file by that absolute path, with no `a/` or `b/`
  prefix, as ACP requires: `diff --git /p /p`, then `--- /p` and `+++ /p`.
- `operation` is ACP's: `add` is a file that did not exist before the change,
  and `modify` a change to one that did, a write over an existing file
  included. A `modify`'s patch is diffed from the file's old content; an
  `add`'s holds the whole new content and carries `new file mode 100644` and
  `--- /dev/null`. A missing final newline is git's
  `\ No newline at end of file` marker in the patch.
- A server knows a file existed only when its agent sends the old content. An
  agent that reports a write as its new text alone, as ACP v1 reports a new
  file, is sent as an `add`, even when the write replaced a file.
- A client MUST NOT expect hunks on the wire: it parses `patch`.
- A change whose hunks do not say where in the file they sit carries
  `_meta["sh.uniji/diffChange"].unplaced: true`. Such a patch was diffed from two snippets, so
  its hunk starts count from the snippet's first line, not the file's. A
  client MUST NOT present them as a position; the gaps between hunks are
  still real. Absent, a change's hunk starts locate it: the marker is the
  exception, so the common case carries nothing.

| `sh.uniji/diffChange` | Type | Default | Limit |
| --- | --- | --- | --- |
| `unplaced` | boolean | `false`: the hunk starts locate the change | |

> **Divergence.** A server that diffs an ACP v1
> `Diff`'s two texts never marks a change unplaced.

#### Locations

`locations` is ACP's `ToolCallLocation[]`. A server resolves an agent's
relative path against the directory the agent runs in, as for a diff, and
drops the location when it cannot tell where that is.

### `plan_update`

```json
{
  "sessionUpdate": "plan_update",
  "plan": {
    "type": "items",
    "planId": "plan_1",
    "entries": [
      { "content": "Parse the header", "priority": "high", "status": "completed" },
      { "content": "Widen the body", "priority": "low", "status": "in_progress" }
    ]
  }
}
```

The body is ACP v2's
[`PlanUpdate`](https://agentclientprotocol.com/protocol/v2/agent-plan), one
entry per `planId`, held at the position where the plan was first announced.
An agent whose plans carry no id has one plan per session, and the server
mints its `planId`.

A plan is `items`, as above, or `markdown`:

```json
{
  "sessionUpdate": "plan_update",
  "plan": { "type": "markdown", "planId": "plan-mode", "content": "# Plan\n\n1. Parse the header\n" }
}
```

A revision replaces the entry's plan whatever its type, since ACP has each
update replace the earlier content of its `planId`. A plan type
this build does not know is held as received and a client draws no steps for it.
ACP's `plan_removed` leaves the entry in place holding an empty `items` plan,
because a transcript only grows, and a snapshot read later agrees with the
stream. The server then sends `plan_removed` for the same `planId`, which ACP
has follow the empty plan for a client that predates it. It travels as a
[`notice`](./prompt-turn.md#notices) does: live, with no `sh.uniji/entry` and no
`sh.uniji/seq`, never recorded and never replayed, so a client that reads the
session afterwards reads the plan's entry empty and no `plan_removed`
([subscriptions.md](./subscriptions.md#sequence-numbers)). A Uniji client MAY
ignore it, since the empty plan already says everything it folds. One for a
`planId` never announced records and sends nothing.

### `terminal_update`

The body is ACP v2's
[`TerminalUpdate`](https://agentclientprotocol.com/protocol/v2/tool-calls#display-only-terminals),
one entry per `terminalId`. A tool call shows it by naming the `terminalId` in
its `content`. Uniji adds:

- The entry is recorded before the call that names it, so a client folding in
  order meets the terminal first. A client MAY draw it as part of that call
  rather than as a row of its own.
- An ACP `terminal_output_chunk` is a chunk of the entry, its bytes in
  `data`, which are [joined as bytes](#a-terminals-chunk); a patch's `output`
  replaces the bytes held, as ACP has it.

### `compaction_update`

The body is ACP v2's
[`CompactionUpdate`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-compaction):
one entry per `compactionId`, at the position its first update arrived, as
ACP places it.

- An ACP `compaction_summary_chunk` is a chunk of the entry,
  whose `content` is the chunk's `ContentBlock`, added to `summary`.
- A later `compaction_update` patches the entry.

### `_sh.uniji/permission`

```json
{
  "sessionUpdate": "_sh.uniji/permission",
  "permissionId": "sess_1/perm-1",
  "title": "Write src/lib.rs",
  "subject": {
    "type": "tool_call",
    "toolCall": { "toolCallId": "call_2", "title": "Write src/lib.rs", "kind": "edit" }
  },
  "options": [
    { "optionId": "allow", "name": "Allow", "kind": "allow_once" },
    { "optionId": "reject", "name": "Reject", "kind": "reject_once" }
  ],
  "outcome": { "outcome": "selected", "optionId": "allow" },
  "requestedAt": 1758870001000,
  "decidedAt": 1758870004000
}
```

The members ACP defines are ACP v2's
[`session/request_permission`](https://agentclientprotocol.com/protocol/v2/tool-calls#requesting-permission)
request and outcome, recorded as well as sent to the connections where the
session is active ([permissions.md](./permissions.md#asking-every-connection)).
Uniji adds the rest.

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `permissionId` | string | required | Uniji's id for the request, the one `_sh.uniji/permission/respond` names |
| `title`, `description`, `subject`, `options`, `_meta` | as ACP's request | | What was asked, as `_sh.uniji/permission/requested` carried it |
| `outcome` | ACP `RequestPermissionOutcome` | absent | How it ended. Absent while pending |
| `requestedAt` | integer | `0` | When the agent asked |
| `decidedAt` | integer | absent | When it ended. Absent while pending |

A permission is **recorded where it was asked**, pending, before
`_sh.uniji/permission/requested` is broadcast, and is resolved in place: once it ends,
the server sends a patch filling in `outcome` and `decidedAt`.
The entry does not carry who answered. The lifecycle of a request is
specified in [permissions.md](./permissions.md).

- An absent `outcome` reads as pending. A client MUST NOT read it as a live
  request: live requests are `_sh.uniji/session/open`'s `pendingPermissions`. A server
  that restores a transcript reads an entry still pending on disk as
  `cancelled` ([permissions.md](./permissions.md#the-permission-entry)), with no
  `decidedAt`, since nobody recorded when it ended.
- A `tool_call` subject's `toolCall` is also applied to the call's
  [`tool_call_update`](#tool_call_update) entry before this one is recorded, creating it for
  a `toolCallId` not yet held ([permissions.md](./permissions.md#the-subjects-call)). The
  subject here stays as the request carried it, whatever the call does afterwards.
- ACP requires a `tool_call` subject's `toolCall` to name a `toolCallId`. When the agent
  names no call, the server mints one, and ends that call with the request
  ([permissions.md](./permissions.md#the-subjects-call)).

### `_sh.uniji/elicitation`

```json
{
  "sessionUpdate": "_sh.uniji/elicitation",
  "elicitationId": "sess_1/elicitation-3",
  "toolCallId": "call_4",
  "mode": "form",
  "message": "A few questions before I continue",
  "requestedSchema": { "type": "object", "properties": { "pace": { "type": "string", "enum": ["steady", "fast"] } }, "_meta": { "sh.uniji/form": { "order": ["pace"] } } },
  "response": { "action": "decline" },
  "requestedAt": 1758870001000,
  "decidedAt": 1758870004000
}
```

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `elicitationId` | string | required | The server's id for the elicitation, the one `_sh.uniji/elicitation/respond` names |
| `toolCallId` | string | absent | The id of the call the elicitation belongs to |
| `mode` | string | `form` | ACP's mode, `form` or `url` |
| `message` | string | required | The agent's framing of the form or the page |
| `requestedSchema` | ACP `ElicitationSchema` | empty form | What was asked; absent in URL mode |
| `url` | string | absent | The page the person was asked to open, in URL mode |
| `_meta` | object | absent | As the agent sent it |
| `response` | ACP `CreateElicitationResponse` | absent | How it ended. Absent while pending |
| `requestedAt` | integer | `0` | When the agent asked |
| `decidedAt` | integer | absent | When it ended. Absent while pending |

An elicitation is recorded where it was asked and resolved in place, as a
`_sh.uniji/permission` is. An absent `response` reads as pending, and a client MUST NOT
read it as a live elicitation: live elicitations are `_sh.uniji/session/open`'s
`pendingElicitations`. The rules are in [elicitation.md](./elicitation.md).

### `_sh.uniji/error`

```json
{ "sessionUpdate": "_sh.uniji/error", "message": "Rate limit reached", "code": "rate_limit" }
```

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `message` | string | required | What failed, in the agent's words |
| `code` | string | absent | The failure's code, when it has one: the code of the `error` object a failed turn ends with, in decimal (`"-32603"`), or the agent's own. An open vocabulary |
| `failure` | object | absent | What the agent said of the failure, typed, when it did: see [Typed failures](#typed-failures) |

An error the agent reports during a turn is recorded where it happened, in
the running turn. A turn that fails records its `error` here, before the
`_sh.uniji/turn_end` whose stop reason is `error`
([prompt-turn.md](./prompt-turn.md#a-turn-that-fails)). An `_sh.uniji/error` does not
itself end the turn: a turn ends only with a `_sh.uniji/turn_end`. A server MUST NOT
record an error as a message.

A server also records one with `code` `context_lost` when a resumed
session's agent refused to load it, so the agent behind the turn has none of
the earlier conversation, one with `code` `worktree_recut` when a resume
recut a managed worktree's deleted branch, and one with `code`
`worktree_unrestored` when a resume rebuilt a managed worktree without the
changes it was archived with
([prompt-turn.md](./prompt-turn.md#prompting-an-asleep-or-lost-session)).
None of them fails the turn.

#### Typed failures

```json
{ "sessionUpdate": "_sh.uniji/error", "message": "The agent is temporarily rate limited.",
  "code": "session_failure",
  "failure": { "category": "limit", "reason": "rate_limit", "actions": ["retry"] } }
```

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `category` | string | required | The kind of failure: `access`, `limit`, `service`, `request`, `connection` or `unknown`. An open vocabulary |
| `reason` | string | absent | The agent's refinement of the category, such as `rate_limit` |
| `details` | string | absent | More of the agent's words than `message` carries |
| `actions` | array of string | `[]` | What the agent offers a person: `login`, `new_session` and `retry`. An open vocabulary |
| `resetsAt` | integer | absent | When the limit that refused the turn resets, in Unix epoch milliseconds |

An agent can send its failures typed, through an extension of ACP the server
declares to it. A server records one as an `_sh.uniji/error` with `code`
`session_failure`, whose `message` is the agent's title and whose `failure`
carries the rest. A failure the agent ends a prompt with fails the turn, as
any `error` does, with the same `failure` in its `error.data.sessionFailure`;
one it sends during a turn or between turns records without ending anything.
A failure that is only a warning, such as a retry in progress, is not
recorded. A server MUST leave `resetsAt` absent when the agent gives no reset or
one it cannot read, and keep the rest of the failure. An agent that sends no typed
failure leaves `failure` absent, and `message` and `code` read as above.

A client MUST NOT drop `message` when it draws a typed failure, and MUST ignore a
`category` or an action it does not know, drawing the failure as an error with
`message` alone.

### `_sh.uniji/turn_end`

```json
{ "sessionUpdate": "_sh.uniji/turn_end", "stopReason": "end_turn" }
```

| Field | Type | Meaning |
| --- | --- | --- |
| `stopReason` | string | Why the turn ended: ACP's `StopReason`, an open vocabulary ([prompt-turn.md](./prompt-turn.md#stop-reasons)) |

The **last** entry of the turn it closes. It is the history half of a fact a
Uniji client is told live ([prompt-turn.md](./prompt-turn.md#ending-a-turn));
a server records the entry before it sends the notification, and every
ending does both, except the one
[a restart records](./prompt-turn.md#a-turn-a-restart-cut-off) with no client
connected. A client MUST accept a `stopReason` it does not know.

### Unknown kinds

```json
{ "sessionUpdate": "hologram", "shimmer": 4 }
```

```json
{
  "sessionUpdate": "_sh.uniji/unknown",
  "update": { "sessionUpdate": "tool_call_update", "status": 4 }
}
```

What a server could not read has two forms, the same live and in a snapshot:

- **A tag the server does not know** is relayed as it came: the body is the
  update itself, its own `sessionUpdate` included, as ACP asks of anything
  that stores or relays history
  ([Extensibility](https://agentclientprotocol.com/protocol/v2/extensibility#enum-and-tagged-union-variants)).
- **Anything else** it could not read, a known tag (an entry kind or any ACP v1 or v2
  `SessionUpdate` tag) whose payload it cannot parse, or a body it did not keep,
  is wrapped: the body is `_sh.uniji/unknown`, with what was received under
  `update`.

| Field | Type | Meaning |
| --- | --- | --- |
| `update` | any JSON value | What the server could not read, whole and as received, its own `sessionUpdate` included. REQUIRED. `null` when the server did not keep it |

- `_sh.uniji/unknown` is reserved and will never name a kind.
- A server that receives an ACP `session/update` it cannot type keeps it,
  records the entry, and sends it as an `add` in the form above. An update that
  arrives while no turn is open is recorded with the next turn's `turn`, ahead
  of that turn's prompt. A server whose agent does not speak ACP records none.
- A server that restores an entry whose body it cannot read, such as one a
  newer build recorded, serves it in the same forms: raw for a tag it does not
  know, wrapped for a stored body it cannot type or did not keep.
- A client reads a body whose `sessionUpdate` it does not know, or one it knows
  and cannot decode, as an `_sh.uniji/unknown` whose `update` is that body. So a
  kind this build does not know and one its server did not know read alike.
- Such an entry keeps its `id`, `turn` and stamps, and MUST NOT fail the
  transcript. A client renders it as a placeholder row and keeps it in the list
  like any other entry. A chunk or a patch naming it is ignored.
- An entry a client cannot read at all, whose `body` is not an object or whose
  `id` is not an integer of at least 1, costs that entry only: a client MUST
  NOT discard the rest of a `_sh.uniji/session/open` or `_sh.uniji/session/page`
  transcript for it.

## Notifications

A transcript is built from ACP's `session/update`, sent by the server, with
Uniji's members in the notification's own `_meta`, never in `update`. Each
names its session in `sessionId` and belongs to the topic `session:<id>`.
Delivery, sequence numbers (`sh.uniji/seq`) and replay are
[subscriptions.md](./subscriptions.md).

| `op` in `_meta["sh.uniji/entry"]` | Beside it | `update` | Does |
| --- | --- | --- | --- |
| `add` | `id`, `turn`, `recordedAt`, `updatedAt` | The entry's body, whole | Adds one whole entry at the end |
| `append` | `id`, `at` | The item's ACP chunk | Appends one chunk to the entry `id` names |
| `patch` | `id`, `at` | The item's ACP patch | Patches the body of the entry `id` names |

- `update` is ACP's: an item in its whole form, its chunk, or its patch, with
  ACP's tag, names and values. Uniji's own kinds carry their `_sh.uniji/` tags
  the same way.
- **`op` says what the update does**, and a server MUST send it in every
  `sh.uniji/entry`. Neither the tag nor a stamp says so: `tool_call_update` is both
  an item and its patch, and `recordedAt` is data.
- `op` is an open vocabulary. A client MUST ignore an update whose `op` it does
  not know, whatever its tag.
- A chunk is addressed by Uniji's entry `id`, never by "the last entry", which
  stops being the right one as soon as a tool call lands between a message and
  its continuation. It also carries the item's ACP id, as ACP's chunk does.
- A `session/update` with no `sh.uniji/entry` is a session-state update
  ([Entry kinds](#entry-kinds)), never part of the transcript.

| `session/update` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `update` | params | ACP's `SessionUpdate`, or a Uniji kind | required | |
| `_meta["sh.uniji/entry"]` | params | object | absent: a session-state update | |
| `_meta["sh.uniji/seq"]` | params | object | absent: live-only | [subscriptions.md](./subscriptions.md#sequence-numbers) |

| `sh.uniji/entry` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `op` | `"add"`, `"append"`, `"patch"` | required | | What the update does |
| `id` | integer | required | 1 or more | The entry the update makes or names |
| `turn` | integer | `0` | `add` only | As an [entry](#entries)'s |
| `recordedAt` | integer | `0` | `add` only; epoch milliseconds | As an [entry](#entries)'s |
| `updatedAt` | integer | `0` | `add` only; epoch milliseconds | As an [entry](#entries)'s |
| `at` | integer | `0`: unknown | `append` and `patch` only; epoch milliseconds | When the chunk or the patch was recorded |

### A whole entry

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_1",
    "update": {
      "sessionUpdate": "agent_message", "messageId": "msg_3",
      "content": [{ "type": "text", "text": "Sure — " }]
    },
    "_meta": {
      "sh.uniji/seq": { "seq": 41, "topic": "session:sess_1" },
      "sh.uniji/entry": { "id": 8, "op": "add", "turn": 1, "recordedAt": 1758870005000, "updatedAt": 0 }
    }
  }
}
```

- A server MUST send entries in the order it minted their ids.
- A new entry's `updatedAt` is 0.

### A chunk

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_1",
    "update": {
      "sessionUpdate": "agent_message_chunk", "messageId": "msg_3",
      "content": { "type": "text", "text": "here it is." }
    },
    "_meta": {
      "sh.uniji/seq": { "seq": 42, "topic": "session:sess_1" },
      "sh.uniji/entry": { "id": 8, "op": "append", "at": 1758870005123 }
    }
  }
}
```

The chunk is ACP's for the entry's kind, and is appended as ACP appends it
([Message IDs](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#message-ids)):
a block is added at the end of the entry's `content` (or a compaction's
`summary`), and a terminal's bytes [after its output](#a-terminals-chunk).

| Entry kind | Chunk | Its ACP id | The chunk rides |
| --- | --- | --- | --- |
| `user_message` | `user_message_chunk` | `messageId` | `content` |
| `agent_message` | `agent_message_chunk` | `messageId` | `content` |
| `agent_thought` | `agent_thought_chunk` | `messageId` | `content` |
| `session_message` | `session_message_chunk` | `messageId` | `content` |
| `tool_call_update` | `tool_call_content_chunk` | `toolCallId` | `content` |
| `terminal_update` | `terminal_output_chunk` | `terminalId` | `data` |
| `compaction_update` | `compaction_summary_chunk` | `compactionId` | `content` |

- A server MUST send a chunk only for an entry already sent, and only for an
  entry whose kind grows by one (see [Entry kinds](#entry-kinds)).
- A server MUST send the entry's own ACP id in the chunk.
- A client MUST ignore a chunk whose tag it does not know, one naming an entry
  it does not hold, one whose entry's kind does not grow, one whose tag is not
  the entry's kind's, and one whose ACP id is absent or not the entry's. It MUST
  NOT apply such a chunk as a patch.

#### Adjacent text

Adjacent `text` blocks are **one text**, wherever blocks stream: in a message,
a thought, a compaction's `summary`, or the text items of a tool call's
content. A client joins them with nothing between, and a
[link's offsets](#file-links) count into the joined text. A server MAY merge
adjacent text blocks in a snapshot, so a client MUST NOT read a meaning into
where one ends.

#### A terminal's chunk

A chunk's `data` is base64, and base64 strings do not concatenate. To append
one, a client decodes the output held and the chunk, joins the bytes, and
encodes them again if it keeps base64. Joining the two strings loses output
whenever the first ends in padding:

| | `data` | Bytes |
| --- | --- | --- |
| The first chunk | `aGk=` | `"hi"` |
| The second chunk | `IHRoZXJl` | `" there"` |
| The output held | `aGkgdGhlcmU=` | `"hi there"` |
| The strings joined, which is wrong | `aGk=IHRoZXJl` | not base64 |

- A client MUST ignore a chunk whose `data` is not base64.
- A chunk MAY end inside a UTF-8 character, so a client decodes text from the
  joined bytes, never from one chunk.

### A patch

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "sess_1",
    "update": { "sessionUpdate": "tool_call_update", "toolCallId": "call_1", "status": "in_progress" },
    "_meta": {
      "sh.uniji/seq": { "seq": 43, "topic": "session:sess_1" },
      "sh.uniji/entry": { "id": 3, "op": "patch", "at": 1758870005200 }
    }
  }
}
```

A patch to the entry `id` names, applied with ACP v2's patch semantics for the
item: an omitted member keeps its value, `null` clears it, and a value
replaces it, an array whole
([Message IDs](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#message-ids),
[Updating](https://agentclientprotocol.com/protocol/v2/tool-calls#updating)).
Uniji's `_sh.uniji/permission` and `_sh.uniji/elicitation` bodies patch the same way.

**A patch is shallow, and `_meta` patches by key.** A patch works on the body's
own members alone, and a value replaces the held one whole, an object as an
array. `_meta` follows ACP's
[metadata patch](https://agentclientprotocol.com/protocol/v2/extensibility#metadata-patches)
rule instead: a key the patch's `_meta` leaves out keeps its held value, a key
set to `null` is removed, and any other value replaces that key's value whole,
with no merge below it. A `_meta` of `null` removes it all, and one that is not
an object reads as left out. A key therefore never holds a literal `null`. A
plan's `_meta` is the exception ACP makes: it is not a patch, and a value
replaces it whole like any other member. So a server sends
only the `_meta` keys that changed, and `null` for a marker it drops, such as
`"sh.uniji/message": null`; a client merges them into the `_meta` it holds, and
keeps a key another extension put there. The links of a message are written
this way when its turn ends:

```json
{
  "sessionUpdate": "agent_message", "messageId": "msg_4",
  "_meta": { "sh.uniji/message": { "links": [
    { "start": 16, "end": 35, "uri": "uniji://file/srv/x/crates/x/fold.rs", "line": 42 }
  ] } }
}
```

The patch's `sessionUpdate` MUST equal the entry's, and the entry's `id`,
`turn` and `recordedAt` do not change. A patch carries the
[item's id](#entry-kinds), as ACP requires, and it MUST equal the held one. A
plan's is inside its `plan`, so every patch of a plan carries `plan`.

- A server MUST send a patch only for an entry already sent, and only for a
  kind that is patched (see [Entry kinds](#entry-kinds)).
- A patch carries only the members that changed, besides the tag, the item's
  id, and what ACP requires on the item's update: a compaction's `status` and a
  plan's `plan`. An agent re-sending an item with nothing changed produces no
  patch at all.
- A client MUST ignore a patch naming an entry it does not hold, one whose
  `sessionUpdate` differs from the entry's, and one whose item id is absent or
  not the entry's.

## Folding a transcript

A client builds a transcript from a snapshot and the `session/update`s that
carry `sh.uniji/entry`. For each one naming this session, in the order received,
it branches on `op`:

1. **`add`.** If an entry with the same `id` is already held, ignore
   the event: a server mints an id once, so it is a repeat. Otherwise add the
   entry, `update` as its body, at the end.
2. **`append`.** Find the entry by `id`. If there is none, if its kind does
   not grow, if the chunk's tag or ACP id is not the entry's, or if the chunk
   carries no `content` (no `data` for a terminal's), ignore the event. Otherwise append the chunk by the rule in [A chunk](#a-chunk) and set
   the entry's `updatedAt` to `at`.
3. **`patch`.** Find the entry by `id`. If there is none, or the patch's
   `sessionUpdate` or item id is not the entry's, ignore the event. Otherwise
   patch its body by the rule in [A patch](#a-patch) and set its `updatedAt` to
   `at`.
4. **Any other `op`.** Ignore the event.

A client MUST set `updatedAt` from `at` even when `at` is 0, so that its
folded entry equals the server's.

Which events to drop before folding (those a snapshot already contains) is
decided by sequence number, and is specified in
[subscriptions.md](./subscriptions.md) § *Reconciling a snapshot with the live
stream*.

A client MUST filter on `sessionId`: a connection receives the notifications of
every session active on it
([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)).
