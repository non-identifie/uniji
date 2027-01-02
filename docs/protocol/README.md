# The Uniji protocol

The Uniji protocol is spoken between a server that keeps coding-agent
sessions and every client that connects to it. It is built on the
[Agent Client Protocol](https://agentclientprotocol.com) (ACP), which
standardizes communication between code editors and coding agents, local or
remote: the Uniji protocol is ACP version 2 with extensions. ACP is its
foundation for four reasons:

- **One vocabulary for many agents.** ACP has done the deep work of describing
  what different agents do in the same terms. A server that puts several agents
  behind one wire needs exactly that.
- **Agents already speak it.** What an agent reports can reach a client in the
  terms it was reported in, with Uniji's additions beside it.
- **Open to existing clients and readers.** A client that knows only ACP is
  served, and a reader who knows ACP already knows most of these pages.
- **Room to grow.** ACP sets aside names and `_meta` for extensions, so Uniji
  adds what it needs inside ACP's own rules, and takes up ACP's new features as
  they arrive.

This directory is the protocol's normative specification. **It is a draft.**
Its version is 0.1.0, and while it is 0.x any surface may break when the minor
moves ([extensibility.md](./extensibility.md#capabilities-and-unijis-version)).
[CHANGELOG.md](./CHANGELOG.md) lists each break and addition by version.

## Built on ACP

ACP's [introduction](https://agentclientprotocol.com/get-started/introduction)
and [overview](https://agentclientprotocol.com/protocol/v2/overview) say what it
covers, and these pages do not repeat them.

A server plays ACP's agent role towards every client. By default it keeps
ACP's methods, types and names, and adds its own in the places ACP leaves for
extensions: `_sh.uniji/<name>` methods and values, and `sh.uniji/<name>` keys in
`_meta`.

```mermaid
flowchart LR
    subgraph spec["What these pages specify"]
        direction LR
        C1["client<br/>(Uniji terminal client)"]
        C2["client<br/>(app on a phone)"]
        S["agent server<br/>(Uniji daemon)"]
        C1 -- "Uniji<br/>protocol" --> S
        C2 -- "Uniji<br/>protocol" --> S
    end
    S -- "ACP" --> A1["coding agent<br/>(pi agent)"]
    S -- "ACP" --> A2["coding agent<br/>(claude)"]
```

An agent server keeps coding-agent sessions and serves them to clients. Towards
its agents it is an ACP client, or speaks another protocol; towards
its clients it speaks the Uniji protocol, which is all these pages specify. The
parts behind the server are in [overview.md](./overview.md#topology).

ACP is specified for one client and one agent, and a Uniji server has several
of each. [overview.md](./overview.md#what-uniji-adds) says what the protocol
adds for that.

ACP is a facility here, not a constraint. The protocol follows ACP by default,
for what it gives, and departs where a need of its own calls for another shape:
it owes ACP no conformance. The two defaults are stated in
[overview.md](./overview.md#the-uniji-protocol-and-acp), and every departure is
listed, with its reason, in [departures.md](./departures.md).

### If you know ACP

A client that knows only ACP v2 connects, sends `initialize`, and is served.
It can list sessions, start one, prompt, cancel, and read the `session/update`
stream. Uniji's additions reach it as `_meta` keys, and as `_sh.uniji/` update
kinds, values and notifications, which it meets as it meets any
[extension](https://agentclientprotocol.com/protocol/v2/extensibility) it does
not know. The table of every ACP method, and what the Uniji protocol does with
each, is in [superset.md](./superset.md#the-superset).

What differs for such a client:

- **It is asked with ACP's requests.** A server sends
  `session/request_permission`, and `elicitation/create` when it declared
  `elicitation.form`, for each session it set up, and withdraws one another
  client answered first with `$/cancel_request`
  ([permissions.md](./permissions.md#asking-every-connection)).
- **It hears the sessions it set up.** It receives a session's `session/update`s
  from the moment it creates, forks or resumes it on the connection until it
  closes it there, and none of the session list's
  ([subscriptions.md](./subscriptions.md#a-session-active-on-a-connection)). It
  prompts only a session active on its connection, as ACP has it
  ([session-setup.md](./session-setup.md#a-session-active-on-a-connection)).
- **Its MCP servers and extra roots reach the agents that take them.** A
  server passes `mcpServers` and `additionalDirectories` on, beside its own
  servers, and refuses with a reason what a session's agent does not take
  ([session-setup.md](./session-setup.md#mcp-servers-and-directories)). They are
  held in memory only, so a server restart forgets them until a
  `session/resume` names them again.
- **A cancel stops one turn.** Prompts queued behind it still run
  ([D2](./departures.md#d2)).
- **It cannot log in.** ACP's `auth/*` is not served, since it names no agent and a
  server runs several. A Uniji client signs an agent in through
  `_sh.uniji/auth/login` ([accounts.md](./accounts.md#an-agents-sign-in)).
- **ACP v1 is not served.** A server speaks v2 alone, as the schema version
  [overview.md](./overview.md#the-uniji-protocol-and-acp) pins, and answers an
  `initialize` below 2 with `-32022`
  ([initialization.md](./initialization.md#protocol-version)). ACP v2 is in
  Preview and not frozen, so the protocol follows that schema, not v2 as it
  moves.

One answer fails ACP's own schema, and a client that validates strictly
rejects it:

| Answer | Where it fails ACP | Departure |
| --- | --- | --- |
| A `session/list` row with a null `cwd` | ACP's `SessionInfo` requires `cwd`. A server may leave a session's directory to be decided when its agent runs | [D1](./departures.md#d1) |

For the payloads, the list is complete: every canonical frame of a method ACP
names is validated against ACP's schema, and a mismatch fails the checks unless
it is that one ([schema.md](./schema.md#how-it-is-kept-current)). The
envelope is outside that check.

## Reading order

A reader new to ACP reads the pages in this order:

1. ACP's [introduction](https://agentclientprotocol.com/get-started/introduction)
   and [overview](https://agentclientprotocol.com/protocol/v2/overview): what a
   client, an agent and a session are, and how a JSON-RPC message travels.
2. [Overview](./overview.md): the roles, and what Uniji adds to ACP for several
   clients on one server.
3. [Glossary](./glossary.md): the words the pages use in a sense of their own.
4. [A worked session](./worked-session.md): one session's frames, from
   `initialize` to the end of its first turn.
5. [Transports](./transports.md) and [Initialization](./initialization.md): how
   a connection opens and what it agrees.
6. [Session setup](./session-setup.md) and [Session state](./session-state.md):
   the sessions, and the row the list holds for each.
7. [Prompt turn](./prompt-turn.md), [Transcript](./transcript.md) and
   [Subscriptions](./subscriptions.md): a turn, what it records, and how a
   client follows it.
8. [Permissions](./permissions.md), then the remaining pages as a client needs
   them, from the tables below.

A reader who knows ACP starts at [If you know ACP](#if-you-know-acp) and
[ACP, method by method](./superset.md).

## Two layers

The specification is laid out the way ACP specifies itself:

| Layer | Where | Authority |
| --- | --- | --- |
| Prose, one page per concern | this directory | **Normative.** What a conforming peer does |
| JSON Schema, generated from the Rust types | [`crates/uniji-protocol/schema/`](../../crates/uniji-protocol/schema/) | **Normative for shape.** Checked in, and regenerated with every change to a type |

Where the two disagree on a shape, the schema is right; where they disagree on
behaviour, the page is.

## Pages

### Start

| Page | Concern |
| --- | --- |
| [Overview](./overview.md) | Roles, the topology, what Uniji adds to ACP and for what need |
| [Glossary](./glossary.md) | The words the pages use in a sense of their own |
| [A worked session](./worked-session.md) | One session's frames, from `initialize` to the end of its first turn |
| [Conformance](./conformance.md) | What a server MUST serve, send and keep, what it may leave out, and whether a memory-only server conforms |
| [Changelog](./CHANGELOG.md) | Each break and addition, by protocol version |

### Connection

| Page | Concern |
| --- | --- |
| [Transports](./transports.md) | Unix socket and WebSocket, framing, the envelope, the connection lifecycle, and the stdio bridge for an ACP v1 editor |
| [Initialization](./initialization.md) | `initialize`, version negotiation, capabilities |
| [Subscriptions](./subscriptions.md) | Topics, `seq`, resume, gaps, and reconciling a snapshot with a live stream |
| [Errors](./errors.md) | Every error code, and when each is used |
| [Extensibility](./extensibility.md) | Versioning, capabilities, and the rules that keep every change additive |

### Sessions

| Page | Concern |
| --- | --- |
| [Session setup](./session-setup.md) | Creating, listing, opening, titling, closing, archiving and deleting a session |
| [Session state](./session-state.md) | `SessionInfo`: session state, activity, the last error, the headline, and the `sessions` topic's whole-row events |
| [Prompt turn](./prompt-turn.md) | A turn from `session/prompt` to its end, and every way it can end |
| [Cancellation](./cancellation.md) | `session/cancel`, and `capabilities.cancel` |
| [Steering](./steering.md) | A prompt delivered as a steer, and `capabilities.steer` |
| [Rewind](./rewind.md) | `_sh.uniji/session/rewind`, and `capabilities.rewind` |
| [Fork](./fork.md) | `session/fork`, and `capabilities.fork` |
| [Session diff](./session-diff.md) | `_sh.uniji/session/diff`: what a session's worktree changed |
| [Session references](./session-references.md) | `_sh.uniji/session/references`: what a session's transcript names or holds |
| [Push](./push.md) | `_sh.uniji/push/register`, what a server posts to a push service, `_sh.uniji/client/presence`, and a session's `notify` |

### Transcript

| Page | Concern |
| --- | --- |
| [Transcript](./transcript.md) | Entries, their kinds, and the `session/update`s that build a transcript, the same for every client |
| [Tool calls](./tool-calls.md) | What each kind of tool call carries, where a call comes from, what it is, `tool_call/cancel` and `terminal/cancel` |
| [Files](./files.md) | `_sh.uniji/file/upload` and `_sh.uniji/file/fetch` |
| [File links](./file-links.md) | Optional. Which paths and URLs in an agent's message a server marks as links to a file |
| [Session links](./session-links.md) | Optional. Which spans of an agent's message a server marks as naming another session |
| [External links](./external-links.md) | Optional. Which spans of a message a server marks as referring to another system, such as an issue |

### Asking

| Page | Concern |
| --- | --- |
| [Permissions](./permissions.md) | A permission raised to every connection, answered by the first |
| [Elicitation](./elicitation.md) | An agent's form elicitation raised to every connection, answered by the first |
| [Config options](./session-config-options.md) | The agent's own options, relayed |
| [Accounts](./accounts.md) | The login a session runs under, its plan's usage windows, and signing an agent in and out |
| [Servers](./servers.md) | The servers whose sessions one serves beside its own, and whether it reaches each |
| [Directories](./directories.md) | `_sh.uniji/directory/list` |

### Reference

| Page | Concern |
| --- | --- |
| [ACP, method by method](./superset.md) | What becomes of each part of ACP v2, every method with its gate and what a client gets without it, and every addition |
| [Schema](./schema.md) | The generated JSON Schema: what it covers and how it is kept current |
| [Departures from ACP](./departures.md) | Every deliberate departure from ACP, and why each stands |

## Conventions

**Requirement words.** The key words MUST, MUST NOT, REQUIRED, SHALL, SHALL
NOT, SHOULD, SHOULD NOT, RECOMMENDED, MAY and OPTIONAL are to be interpreted as
described in [BCP 14](https://www.rfc-editor.org/info/bcp14)
([RFC 2119](https://www.rfc-editor.org/rfc/rfc2119),
[RFC 8174](https://www.rfc-editor.org/rfc/rfc8174)) when, and only when, they
appear in all capitals. A lowercase *must* is prose.

**Who a rule binds.** Each rule names its subject: *a server*, *a client*,
or *a peer* (any party on the connection). A rule stated about a message binds
whoever sends it. *A server* is an agent server: whatever serves the Uniji
protocol, of which the Uniji daemon is one. No page here describes one server in
particular.

**Divergences.** A rule is written as intended, whether or not every server
honours it yet. Where a server's shortfall is one a client meets, the page says
so in a note, naming no server:

> **Divergence.** What such a server does instead.

**Examples.** JSON examples are illustrative and abbreviated.
