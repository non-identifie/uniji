# Overview

ACP connects one client to one agent, and
[leaves to the agent](https://agentclientprotocol.com/protocol/v2/session-setup#session-lifecycle)
whether a session can be active on more than one connection at once. A Uniji
server makes that the rule: it stands between several clients and several
agents, and several clients may show the same session at once. What the
protocol adds to ACP answers what that takes.

## Roles

| Role | What it is | Speaks |
| --- | --- | --- |
| **Server** | The long-running program that owns every session, starts the agents, and keeps the transcripts | The Uniji protocol as the server; ACP, or another protocol, towards the agents |
| **Client** | A program that connects to a server to read and drive sessions | The Uniji protocol, as the client |
| **Agent** | What the server starts a session on: the program it speaks to, with the coding agent and model behind it | ACP, as the agent, or another protocol |

A *peer* is either party on a connection.

## Topology

```mermaid
flowchart LR
    subgraph peers["clients"]
        C1["client"]
        C2["client"]
    end
    S["server"]
    C1 -- "Unix socket" --> S
    C2 -- "WebSocket" --> S
    S -- "ACP" --> A1["agent"]
    S -- "ACP" --> A2["agent"]
```

The two vocabularies meet only inside the server.

## What Uniji adds

Every method and member below, with the capability that gates it, is in
[superset.md](./superset.md#unijis-additions).

### Many clients on one session

Every client reads the same transcript. An update to it says which entry it
changes and how ([transcript.md](./transcript.md#notifications)), and a client
can read a session's snapshot without binding an agent
([session-setup.md](./session-setup.md#opening-a-session)), a page at a time
where the server serves pages. Where the session grants it, any client can put
a prompt into the running turn ([steering.md](./steering.md)) or take the
session back to an earlier message ([rewind.md](./rewind.md)).

### A list kept current

The whole session row is pushed to every client of the list when it changes
([session-state.md](./session-state.md)). The row says what a person scanning
the list needs: background work still live, what is unread, what the agent
waits on a person for, and a pin or a set-aside mark shared by every client.

### A stream that resumes

Events are numbered per topic, and a snapshot says which number it reflects, so
a client that reconnects reads the snapshot again and takes the live events
from there ([subscriptions.md](./subscriptions.md)). A server about to stop
says so
([transports.md](./transports.md#a-server-that-stops)).

### A question any client answers

An agent's permission or elicitation goes to every client where the session is
active, the first valid answer wins, and a client that holds no request can
still answer ([permissions.md](./permissions.md),
[elicitation.md](./elicitation.md)).

### What only a server has

A client may be on another machine than the sessions, or not connected at all:

- **Files**: attaching one, and reading media a transcript links
  ([files.md](./files.md)).
- **Directories**: browsing the host to choose where a session runs
  ([directories.md](./directories.md)).
- **Accounts**: the login a session runs under, and its plan's usage, and
  signing an agent in and out ([accounts.md](./accounts.md)).
- **Push**: reaching a client that is not connected ([push.md](./push.md)).

## The Uniji protocol and ACP

The protocol is specified against ACP protocol version 2, as
`agent-client-protocol-schema` `1.26.1` defines it. What ACP defines and what
becomes of it here is in [superset.md](./superset.md#the-superset).

Two defaults keep the protocol close to ACP:

**ACP first.** Where ACP defines a concept, the Uniji protocol takes ACP's
definition: its name, its shape, its field names and its values. A page links
ACP's section and specifies only what Uniji adds. Each place the protocol
departs from an ACP definition is listed, with its reason, in
[departures.md](./departures.md). A name of Uniji's carries `sh.uniji`, the
reverse-DNS form of `uniji.sh` that
[ACP asks for](https://agentclientprotocol.com/protocol/v2/extensibility#advertising-custom-capabilities).

**A superset of ACP by default.** Where ACP defines a method, Uniji's
carries ACP's logic, not only its name, and accepts ACP's params, ignoring the
ones it has no use for, so that every answer is a valid ACP answer. Where that
would cost a Uniji need, the protocol departs and lists the departure.

What follows from them:

- The protocol's types depend on ACP's types-only schema, not on an ACP
  runtime. Where a page carries an ACP type whole, it is ACP's type; an older
  type that carries an ACP definition mirrors it rather than redefining it.
- A server translates each ACP session update into the protocol's transcript
  vocabulary ([transcript.md](./transcript.md)), mints its own ids for
  sessions, entries, permissions and elicitations, and owns the turn counter.
- Where ACP already has a word for a concept, the Uniji protocol uses it:
  prompt, cancel, close, title, tool call, plan, permission, elicitation,
  config option, stop reason, session state. Uniji's own words cover what
  ACP does not define: topic, headline, and steer, which ACP leaves to a
  future capability. One word differs for a
  concept ACP has. A turn is what ACP calls
  [foreground work](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#foreground-and-background-work),
  from the `running` that starts it to the `idle` that ends it.

## Message flow

Every connection opens with ACP's `initialize`
([initialization.md](./initialization.md)). After it, a peer calls **methods**
and the server answers each one, and the server pushes **notifications** that
are never answered. The server's own requests are ACP's two questions, sent
for the sessions active on a connection
([permissions.md](./permissions.md#asking-every-connection)).

A typical session for a Uniji client:

1. `initialize`: agree the versions.
2. `session/list`: read the list of sessions; `_sh.uniji/session/changed` keeps it
   current afterwards.
3. `session/new` or `_sh.uniji/session/open`: create one, or read one's snapshot.
4. `session/prompt`: start a turn. Its output streams as `session/update`s
   carrying `sh.uniji/entry` (each entry whole, then its chunks and patches),
   and it ends with an `idle` `state_update`.
5. `_sh.uniji/permission/requested`: the agent asks; any peer answers with
   `_sh.uniji/permission/respond`.

## Conventions on the wire

**Casing.** Every key is spelled `camelCase`, as ACP spells its own.

**Time.** Every timestamp is a count of Unix epoch **milliseconds**, and every
duration is a count of milliseconds, except `updatedAt` on the session row,
which is ACP's own member and an RFC 3339 string, as ACP spells it. No key
spells its unit. Where a timestamp
field is an integer rather than optional, zero means *unknown*, and a peer
computing a duration or a gap MUST treat zero as no answer rather than as 1970.
One field is the exception: an entry's `updatedAt` of zero means *not moved*
since the entry was recorded, not unknown.
[transcript.md](./transcript.md#time) states which fields are which.

**Identifiers.** Session ids, entry ids, permission ids and elicitation ids are
issued by the server, the last two under
[one rule](./permissions.md#a-questions-id). A peer MUST treat each as opaque,
and MUST NOT derive one from an agent's own ids: an agent's id promises
nothing across agents or sessions.

**Paths.** A path a server sends is absolute and names a location on the
server's host, which is not necessarily the peer's.
