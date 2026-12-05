# Departures from ACP

Every place the Uniji protocol departs from ACP (protocol v2) on purpose,
each with the reason it stands. A page links its entry rather than arguing
the departure again.

ACP is a facility here, not a constraint
([README.md](./README.md#built-on-acp)). A departure needs
a reason drawn from what a remote, multi-agent server needs, and nothing
more. Names follow one rule: should ACP define a name Uniji uses, Uniji renames
its own, so that one name never carries two meanings
([overview.md](./overview.md#the-uniji-protocol-and-acp)). An entry ends when ACP adopts what it
adds, or when Uniji takes ACP's shape because doing so has become cheaper.
A canonical frame that departs from ACP's schema without an entry here fails
the checks ([schema.md](./schema.md#how-it-is-kept-current)).

Entries are numbered `D1`, `D2`, … in the order they were taken, and a number
is never reused or reassigned. An entry that ends stays as a heading marked
retired, with the date and what ended it, so a citation from outside keeps
pointing where it did.

A server that falls short of a rule, ACP's or Uniji's, is listed with that
server instead: this page holds only what the specification chooses.

## D1

**A session may have no directory.** ACP requires `cwd` on `session/new`,
`session/options` and `session/fork`, and on a `session/list` row
(`SessionInfo`). Uniji makes it optional on the three requests, ignores it on
`session/resume` ([session-setup.md](./session-setup.md#creating-a-session)),
and lets a row's `cwd` be null
([session-state.md](./session-state.md#the-summary)), which a client
validating strictly against ACP's schema rejects.

*Why:* some servers pick the directory when the agent runs, and one that
stores none for a session nobody picked a workspace for runs it wherever its
own default points at the time. A directory the server filled in would name a
place the agent may never run in, and a client on another device has no
directory on the server's host to name.

*Ends:* when ACP makes `cwd` optional.

## D2

**Queued prompts survive a cancel.** ACP v2's
[`session/cancel`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#cancellation)
answers every prompt the agent holds but has not inserted with `-32800`. A
Uniji `session/cancel` stops the running turn and leaves every queued prompt,
and a pending steer, in place
([cancellation.md](./cancellation.md#which-turn-a-cancel-stops)).

*Why:* several clients prompt one session, and a follow-up a person queued is
what they want next, so stopping a turn and withdrawing a prompt are two acts.
`$/cancel_request` withdraws one queued prompt.

*Ends:* when ACP's open prompt delivery change
([#2942](https://github.com/agentclientprotocol/agent-client-protocol/pull/2942)),
which keeps a pending `queue` prompt across a cancel, lands.

## D3

**Media is a link to a file the server keeps.** ACP carries an `image` or
`audio` block, and an embedded resource's `blob`, inline as base64. A
transcript carries each as a `resource_link` to the server's copy, read with
`_sh.uniji/file/fetch` ([transcript.md](./transcript.md#media)). An embedded
resource whose contents are text stays ACP's block.

*Why:* a transcript is replayed to every client that opens it, over
connections that may be a phone's, and outlives the agent that produced it.
Bytes inline would ride every replay; a link is fetched once, by the client
that shows it, and resolves after the agent is gone. ACP's `image` and `audio`
blocks require their bytes, so a link cannot keep their shape.

*Ends:* when ACP's `image` and `audio` blocks can carry a reference in place of
their bytes.
