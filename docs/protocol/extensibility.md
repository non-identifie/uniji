# Extensibility

The Uniji protocol extends ACP the way
[ACP's extensibility page](https://agentclientprotocol.com/protocol/v2/extensibility)
lets an implementation extend it, and only that way: everything Uniji adds sits
where ACP leaves room for extensions, so a peer that knows only ACP reads every
message as valid ACP. The rules below are what let a peer built against an
older revision of this specification keep working against a newer one.

## ACP's extension points, as Uniji uses them

**Methods and notifications.** A method or notification of Uniji's own is
named `_sh.uniji/<name>`, such as `_sh.uniji/session/open`: `uniji.sh` in the
reverse-DNS order
[ACP asks for](https://agentclientprotocol.com/protocol/v2/extensibility#advertising-custom-capabilities). One that ACP
defines, stable or unstable, keeps ACP's name and carries ACP's logic. A method a server
does not know, `_`-prefixed or not, is answered `-32601` as ACP specifies.

**Verbs.** A method's verb is ACP's (`session/new`, `session/load`), not the CLI's
(`session start`) and not a `uniji://` link's (`server/add`): the wire follows ACP, and
a person's commands and links follow the CLI.

**Values.** A value Uniji adds to an ACP enum or tagged union is
`_sh.uniji/<name>`, and follows
[ACP's rule for enum and tagged-union values](https://agentclientprotocol.com/protocol/v2/extensibility#enum-and-tagged-union-variants):
an unknown value that does not begin with `_` is ACP's future variant, never
Uniji's. A turn that fails ends with ACP's own `error` stop reason.

**Members.** What Uniji adds to a type ACP defines sits in that type's `_meta`,
under one key per type holding one typed object, such as `sh.uniji/session`
on `SessionInfo`. `session/update` is the one exception: its notification
carries two keys, `sh.uniji/seq` for where it sits on its topic and `sh.uniji/entry`
for the transcript entry it adds, grows or patches, since either can be absent
without the other. An annotation of an item relayed from the agent sits under
`sh.uniji/<name>` the same way. Every `sh.uniji/` key, a capability's included, is
`sh.uniji/` and one name spelled `camelCase`, as every other key is:
`sh.uniji/toolCall`, `sh.uniji/sessionNew`. A type that is Uniji's own keeps its members
at its root, except `sh.uniji/seq`, which sits in the `_meta` of every sequenced
notification so that a client reads it one way
([subscriptions.md](./subscriptions.md#sequence-numbers)). Every ACP type the protocol carries keeps its `_meta`, a peer
relays it unchanged, and a peer MUST NOT read a `_meta` key it does not know.
An update that patches an item patches the item's `_meta` one key at a time, by
ACP's [metadata patch](https://agentclientprotocol.com/protocol/v2/extensibility#metadata-patches)
rule: a key left out keeps its value, and `null` removes it
([transcript.md](./transcript.md#a-patch)).

**Capabilities.** A capability of Uniji's is advertised under
`capabilities._meta`, or under the `_meta` of the ACP capability object it
extends ([initialization.md](./initialization.md)).

When ACP adopts something Uniji added, it leaves the extension form for ACP's
name and shape.

**Where the wire is today.** Every method, notification, member, value and
capability of Uniji's takes this form.

## Receiving what you do not know

A receiver (the server reading a peer's request, or a peer reading the
server's response or notification) follows ACP: unknown notifications are
ignored, an unknown key is ignored and never fails the decode of its object,
capability keys included
([Unknown object fields](https://agentclientprotocol.com/protocol/v2/extensibility#unknown-object-fields)),
an unknown value in an enum or tagged union with a fallback decodes as that
fallback, and a request that cannot be served without understanding a value,
or that carries a malformed value of a known variant, is refused `-32602`
([Validation](https://agentclientprotocol.com/protocol/v2/extensibility#validation)).
The Uniji protocol adds:

1. **An undecodable capability is absent.** A capability whose value a peer
   cannot decode reads as one the peer does not have
   ([initialization.md](./initialization.md)).
2. **Unknown values are kept.** A server that records, replays or relays an
   unknown value MUST keep it and its payload as received, where ACP says
   SHOULD. An unrecognised value inside one transcript entry MUST NOT fail the
   decode of the transcript around it.
3. **A value the receiver acts on is strict.** A fallback is for a value whose
   loss means less: no metadata, an unsupported feature, a generic row. A
   value the receiver acts on (what it runs, reads, connects to or applies)
   is refused `-32602` when it does not decode.

## Sending something new

A change to the Uniji protocol is additive when it does only these things:

- **Adds a field** to an existing object, where the field is optional on
  decode: absent means what the object meant without it. A new field MUST NOT
  be required.
- **Adds a method.** A peer that never calls it is unaffected.
- **Adds a notification.** An older peer ignores it.
- **Adds a member to an open enum**, one with a fallback. An older peer reads
  it as the fallback.
- **Adds a capability key**, which is how a widening is announced.

Anything else is a **breaking change**: removing or renaming a key, a method,
a notification or an enum member; making an optional field required; changing
a field's type or meaning; adding a member to an enum with no fallback. A
rename forced by an ACP clash is one too, and is made all the same.

A refusal that moves to another code and `data.reason` is not a break: the
request was refused before and is refused after, and only what a person is
told changes ([errors.md](./errors.md#who-an-error-is-for)). It is listed in
the changelog and moves the patch.

## Open and closed enums

Every enum whose values come from ACP or an agent is widened by
software Uniji does not control, and so MUST be open. Every ACP v2 enum
the protocol carries is open as ACP defines it: its fallback keeps the value as
received (`ToolKind`, `ToolCallStatus`, `PlanEntryPriority`, `PlanEntryStatus`,
`ToolCallContent`, `PermissionOptionKind`, `RequestPermissionOutcome`,
`RequestPermissionSubject`, `StopReason`, `ContentBlock`). An enum is closed
only where Uniji mints every member and a new one would be a breaking change
anyway. Uniji's own:

| Type | Values come from | Fallback | Status |
| --- | --- | --- | --- |
| `EntryBody` (`sessionUpdate`) | ACP, plus Uniji's `_` kinds | an unknown tag as received; `_sh.uniji/unknown` for a known tag that does not decode or a stored body | open |
| `ToolCallSource`, `ToolCallRole` (`type`) | Uniji | the object as received, read as no source and no role | open |
| `SessionConfigKind` (`type`) | the agent | the unmodelled shape, preserved whole | open |
| `SessionConfigOption.category` | the agent | a string | open |
| `AccountReport` (`status`) | the provider | a status this build does not know, decoded and never sent | open |
| `UnavailableReason`, `BalanceUnit` | the provider | a string | open |
| `UsageLevel` | the provider | `unknown` | open |
| `BackendLink` | Uniji | `down` | open |
| `SessionState` | ACP v2, plus Uniji's own | the value as received, read as unbound | open |
| `EntryOp` | Uniji | the value as received, its update ignored | open |
| `SessionMark` | Uniji | the value as received, read as `default`; refused by `_sh.uniji/session/set_mark` | open |
| `PromptDelivery` | Uniji, after ACP's RFD | none | closed |

`SessionState` has no fallback among its known values: `idle`, the only
plausible one, is the false reading the field exists to rule out. Its
fallback is its own reading instead, a session with no agent bound
([session-state.md](./session-state.md#decoding)).

## Capabilities, and Uniji's version

A widening is announced through a capability, as
[ACP's capabilities](https://agentclientprotocol.com/protocol/v2/initialization#capabilities)
are, and a peer SHOULD decide whether to use a feature from its capability,
never from a version, as ACP forbids inferring support from a schema
([Experimental features and negotiation](https://agentclientprotocol.com/protocol/v2/extensibility#experimental-features-and-negotiation)).

ACP's integer `protocolVersion` is negotiated in `initialize` as ACP
specifies. Beside it, the Uniji protocol carries its own version, a
`major.minor.patch` string ([initialization.md](./initialization.md#the-uniji-protocols-version)).

This specification is a **draft** while its version is 0.x. Under 0.x, any
surface MAY break, and a name is never served twice: a renamed or removed name
is gone in the version that changes it. While the version is 0.1, a break moves
only the patch; a minor bump is a deliberate cut. Peers agree only on the same
major.minor, so every 0.1 peer agrees with every other, and an agreed 0.1
version names no surface both serve
([initialization.md](./initialization.md#the-uniji-protocols-version)). A
feature is announced by capability, never inferred from the version.

1.0.0 is cut by decision, not by a count of releases. From it:

- a breaking change MUST bump the major, and the name it breaks is marked
  deprecated in the schema at least one minor ahead;
- an additive change bumps the minor and is announced by capability; peers on
  one major negotiate the lower minor.

Renaming or reshaping an ACP name Uniji serves is a break, and is versioned as
one: when an ACP release renames a method, member or value the protocol
carries, taking it is a break like any other: the patch while the version is 0.1,
and the major from 1.0.0. Each
break and addition is listed by version in the protocol changelog
([CHANGELOG.md](./CHANGELOG.md)).

A break is judged by the peers it fails, not by the schema alone. Removing a
member a client sends only under a capability, together with that capability,
fails no peer, since no conforming client sends it once the capability is
gone. `crates/uniji-protocol/tests/wire_break.rs` cannot tell, so such a removal
is named in its `NOT_BREAKS` with why, and the entry is deleted once the
exported snapshot no longer holds the member.
