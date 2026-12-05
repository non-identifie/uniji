# Schema

The Uniji protocol's shapes are published as a JSON Schema generated from its
Rust types, as
[ACP publishes its own](https://agentclientprotocol.com/protocol/v2/schema).
It ships with the `uniji-protocol` crate, in
[`crates/uniji-protocol/schema/`](../../crates/uniji-protocol/schema/):

| File | What it holds |
| --- | --- |
| `schema.json` | A [JSON Schema 2020-12](https://json-schema.org/draft/2020-12) document whose `$defs` carry every params type, every result type, and the types they reach that ACP does not define as they are |
| `acp.json` | ACP's own v2 schema, every type with its documentation, generated from the `agent-client-protocol-schema` crate Uniji builds against. It includes the unstable features Uniji serves (session fork, options, archive and title, prompt suggestions, agent skills), so a type there is not always stable ACP |
| `meta.json` | Uniji's protocol version, and for each method and notification the reference its `params` and `result` decode as. `null` where a method takes no params. `acp_methods` lists the methods and notifications whose name ACP also defines, and `acp_counterparts` the ACP type each of Uniji's stand-ins replaces |

The two schemas are separate documents with separate names. A type the
protocol carries as ACP defines it, such as `ContentBlock`, `ToolCallUpdate`
or the permission and elicitation types, is not copied into `schema.json`: a
reference to it reads `acp.json#/$defs/ContentBlock`, resolved relative to
`schema.json`. Every other reference, `#/$defs/…`, stays in `schema.json`. So
where a type comes from is read off its reference, and a type Uniji defines
under a name ACP also uses, such as `SessionInfo`, sits in
`schema.json` without clashing with ACP's. The test that writes the schema
generates ACP's six v2 root enums (`AgentRequest`, `AgentResponse`,
`AgentNotification` and the client's three) with the same settings, and moves
an entry to `acp.json` when its name and content equal one from that run and
everything it refers to moved too. An ACP crate bump shows in `acp.json`'s
diff.

`acp_methods` is a match by name alone, read from ACP's own method-name
tables: Uniji's `session/new` shares ACP's name but not its params, while
`session/prompt` and `session/set_config_option` carry ACP's types as they are.

Uniji's types follow ACP's naming: a method's params and result are
`…Request` and `…Response`, a notification's params `…Notification`. A type
that stands where ACP has one of its own takes that type's name, since the two
documents keep their names apart: Uniji's `NewSessionRequest` is
`#/$defs/NewSessionRequest`, ACP's `acp.json#/$defs/NewSessionRequest`. A type
Uniji carries as ACP defines it is ACP's own, referred to in `acp.json`, as
`session/cancel`'s `CancelSessionNotification` is.

`acp_counterparts` maps each `schema.json` entry that stands where ACP has a
type of its own onto that type's name in `acp.json`: the params or result of a
method ACP also names (`NewSessionRequest`, `ResumeSessionRequest`), an entry
under an ACP name with other content, and what a same-named field of a paired
type refers to on each side (`SessionInfo`).

ACP declares `_meta` as an open map, so what Uniji adds under it is invisible
in a type's own schema. `meta_keys` lists each `sh.uniji/` key instead: its
name (`name`), the references of the types it sits on (`on`), where in them (`at`: `_meta`,
`capabilities._meta` or `capabilities.session._meta`), and the JSON Schema of
its value (`value`), a `$ref` to its typed object or the schema inline. Its
`on` is an ACP type in `acp.json`, such as `InitializeResponse`, or one of
Uniji's stand-ins for one, such as its own `NewSessionRequest`.

The prose pages are the specification of *behaviour*: who sends what, when,
and what a peer does with it. The schema is the specification of *shape*.
Where an example on a prose page and the schema disagree, the schema is
right.

## The canonical frames

Beside the schema, `crates/uniji-protocol/frames/` holds messages a server
sends, one JSON file each: most responses, every notification, and several
files for `session/update`, which carries many kinds. The crate writes them
from its types.

**A frame is a shape fixture**: one whole message with invented values, and
many of the members it may carry filled. It is not a message a server was seen
to send, and the frames hold neither every entry kind nor every optional
member, so decoding them all is no proof of a complete decoder. They are no
session either: a `seq` or a time in one says nothing of another. The entry
frames alone share one transcript, and their `id` and `turn` follow from it.

A frame's values still follow the pages where a reader would copy them, and a
test fails when one does not:

- A notification carries `sh.uniji/seq` only where
  [Sequence numbers](./subscriptions.md#sequence-numbers) says it does.
- An entry's `turn`, its `updatedAt` and the members of its `sh.uniji/message`
  are what [transcript.md](./transcript.md) allows, in an entry's own frame and
  in a transcript a response holds.

The pages specify behaviour and the schema shape, so a frame settles neither.

## How it is kept current

The schema is never edited by hand. A test regenerates it from the types and
compares the result with the checked-in files, so a type that changes without
the schema fails the checks a change must pass. A second test fails when a
method or notification the protocol declares has no entry in `meta.json`, and
a third when a `sh.uniji/` key the protocol declares has none in `meta_keys`.

`acp.json` is also checked against what the server sends. Every canonical frame
(`crates/uniji-protocol/frames/`) of a method ACP also names is validated against
ACP's type for that method's params or result, and the error frame against
ACP's `Error`. A mismatch fails, naming the frame and the path, unless the test
(`crates/uniji-protocol/tests/acp_conformance.rs`) maps it to an entry of
[departures.md](./departures.md). A value no canonical frame holds, such as a
row whose `cwd` is `null`, is checked as a variant of one.

The diff a regeneration produces is a wire change: every line in it is
something a client has to be told about. A change in the ACP types arrives the
same way, with an update of the `agent-client-protocol-schema` crate.

## What it does not cover

- **The envelope.** ACP's schema defines the JSON-RPC envelope; Uniji's does
  not, and specifies it in [transports.md](./transports.md), which follows
  ACP's. `RpcError` is in `$defs` for the error object's own shape.
- **When a notification is sequenced.** A notification that can be declares
  `sh.uniji/seq` in its `_meta`, optional. Which ones carry it, and when, is
  specified in [subscriptions.md](./subscriptions.md).
- **Uniji's fallback kinds.** An ACP enum's fallback is an unconstrained string
  in the schema, as in ACP's, so a validator accepts any value. Uniji's
  `EntryBody` is the exception: its fallback appears as one more fixed member,
  `{"sessionUpdate": "_sh.uniji/unknown", "update": …}`, so a strict validator rejects an entry kind
  the server's own decoder accepts, and an update with an unknown tag the server relays raw. The rule a receiver follows is the one in
  [extensibility.md](./extensibility.md#receiving-what-you-do-not-know).
- **Behaviour.** Nothing in the schema says what order notifications arrive in, or what an error code means.
