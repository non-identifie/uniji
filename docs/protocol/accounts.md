# Accounts

An **account** is the login an agent runs under. Its plan's allowance is used
across every session on that login, and refills on the provider's clock
rather than with a turn. This page specifies the `sh.uniji/accounts` capability, the
`_sh.uniji/account/list` method, the `_sh.uniji/account/changed` and
`_sh.uniji/account/removed` notifications, the `accounts` topic, and the `account`
member of a session row. It also specifies
[whether an agent is signed in](#an-agents-sign-in), and signing it in and out.

ACP's stable spec has no account usage or quota surface: its
[`usage_update`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-usage-updates)
covers one session's context window and cost, and nothing covers rate limits
or quotas. Its unstable quota surface does: an agent advertising the `quota`
capability answers `quota/status` and sends `quota/status_update` with its
accounts' pools and meters, and can fail a turn with `-32003`, quota exceeded
([An agent's quota](#an-agents-quota)). ACP's
[`auth/*` methods](https://agentclientprotocol.com/protocol/v2/authentication)
sign in the one agent a client is connected to. A Uniji server runs several, so it
serves its own, which name the agent ([An agent's sign-in](#an-agents-sign-in)).
An agent's own authentication failure reaches a client as ACP has it: `-32000`
in the failed turn's
[`error`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#failures),
relayed unchanged ([prompt-turn.md](./prompt-turn.md)), since a code ACP
defines keeps ACP's meaning. That is a fact about a turn, not an account
report. An agent that reports its login lapsing says so earlier
([An agent's sign-in](#an-agents-sign-in)).

## Two things a server reports

- A **provider** is whose plan an account draws on. It has an id, `provider`,
  and a display name, `providerName`. It is not an agent: one provider's plan
  can be drawn on through several agents, and `agents` names the ones an
  account covers.
- A **usage server** reads plans for sessions other servers run. It is a
  server that advertises `role: "usage"`.

## Capability

A server that reports account usage advertises `sh.uniji/accounts` in
`capabilities._meta`
([initialization.md](./initialization.md#the-servers-capabilities)).

| `sh.uniji/accounts` | Type | Default | Limit |
| --- | --- | --- | --- |
| `role` | string | absent: the server's own sessions' logins | `"usage"`; any other value reads as absent |

`role`, when present, says whose accounts these are:

- **Absent:** the logins this server's own sessions run under.
- **`"usage"`:** readings this server takes for sessions other servers run. A
  client attributes such an account to a session on another connection whose
  `agent` is one of the account's `agents`, and prefers an account the
  session's own server reports. When accounts with different `accountId`s cover
  the session's agent, nothing says which login the session runs under, and a
  client MUST NOT attribute any of them to it.
- **Any other value:** read as absent.

Whatever the role:

- A server that advertises `sh.uniji/accounts` MUST serve `_sh.uniji/account/list`, and
  `_sh.uniji/subscribe` for the [`accounts` topic](#the-accounts-topic), which it
  lists in
  [`sh.uniji/subscriptions`](./subscriptions.md#the-shunijisubscriptions-capability). One
  that does not answers `_sh.uniji/account/list` `METHOD_NOT_FOUND` (-32601).
- A server MUST NOT send an account notification on a connection that did not
  subscribe to the topic.
- An absent capability means *this server cannot say*. That is not an empty
  reading, and a client MUST NOT draw it as one.

## An account

An account always travels whole:

```json
{
  "accountId": "acct_1",
  "provider": "example",
  "providerName": "Example",
  "agents": ["example-agent"],
  "login": "s•••@example.com",
  "plan": "Pro",
  "observedAt": 1759740000000,
  "report": {
    "status": "available",
    "windows": [
      { "id": "weekly", "label": "Weekly", "shortLabel": "wk", "primary": true,
        "usedPct": 78, "duration": 604800000, "resetsAt": 1760054400000,
        "runsOutAt": 1759990000000, "level": "warning" }
    ],
    "balances": [
      { "id": "extra_usage", "label": "Extra usage", "unit": "usd",
        "used": 3.2, "remaining": 46.8, "limit": 50, "level": "normal" }
    ]
  }
}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `accountId` | string | Opaque, and stable for as long as the login stays the same |
| `provider` | string | The provider's id |
| `providerName` | string | The provider's display name |
| `agents` | array of strings | The agents whose sessions draw on this account, each spelled as a session row's `agent`. Empty when the server cannot say |
| `login` | string, absent when unknown or withheld | Who the account is, as the provider names it, whole or masked |
| `plan` | string, absent when unknown | The plan's display name |
| `observedAt` | integer | When the server last read this report, in milliseconds since the epoch |
| `report` | object | Keyed on `status`: `available`, `unavailable` or `error` |

- A later account with the same `accountId` **replaces** the account whole. A
  client MUST NOT merge one into the other: a window absent from the later
  one is gone.
- `available` carries `windows` and `balances`, either of which may be empty.
- `unavailable` carries `reason`. That is `expired` when the login needs
  renewing, `rejected` when the provider refused the credentials, or `noQuota`
  when the account has no plan limits to report.
- `error` carries `message`, for when the read itself failed.
- `status`, `reason`, a balance's `unit` and a `level` are open vocabularies. A
  client MUST accept a value it does not know: a `status` as an account it cannot
  read, a `level` as `unknown`, and a `reason` or a `unit` as the string it is.
- `login` can be a person's email address. A server MAY leave it out, or mask
  part of it, whether or not it knows the whole. A client SHOULD NOT draw it
  unless asked to, and MUST NOT identify an account by it: `accountId` does that.

### Windows

A window is a share of an allowance that resets.

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | string | Stable within the account |
| `label` | string | The window's name |
| `shortLabel` | string, absent when the source gives none | A few characters for a compact surface. An empty string means *show the value alone* |
| `primary` | boolean | Whether this is one of the account's main limits. A client draws no compact mark for an account with none. Once one is marked, the mark may draw any window, for how tight it is, and which windows a client folds is its own choice |
| `usedPct` | number, absent when unknown | How much of the allowance is used, from 0 to 100 |
| `duration` | integer, absent when unknown | The window's length |
| `resetsAt` | integer, absent when unknown | When the window refills |
| `runsOutAt` | integer, absent when unknown | When the provider forecasts the allowance running out at the current rate |
| `level` | string | `normal`, `warning`, `critical` or `unknown` |

A **balance** is a quantity rather than a share. It has `id`, `label` and
`unit` (`usd`, `credits`, `requests` or `tokens`), plus `used`, `remaining`,
`limit` and `resetsAt`, each a number and absent when unknown, and a `level`.

- **`level` is the provider's reading.** Thresholds differ per provider, so a
  client MUST NOT derive `level` from `usedPct`.
- **The order of `windows` is the server's.** A server SHOULD send them shortest
  first and, of equal lengths, one that covers the whole account before one that
  covers a model or a part of it, whatever order its source used. A client that
  sorts them SHOULD keep that order between windows it finds equal.
- **Pace is the client's to compute**, from facts the window carries. Where
  usage would sit if spent evenly across the window is
  `100 × (1 − (resetsAt − now) / duration)`. A client MUST NOT draw a pace
  for a window without `duration` or `resetsAt`.
- **Staleness is the client's to judge**, from `observedAt`. A server that
  throttles its reads leaves `observedAt` behind while nothing else changes.

## `_sh.uniji/account/list`

```json
{ "jsonrpc": "2.0", "id": 4, "method": "_sh.uniji/account/list" }
```

It takes no params:

```json
{
  "jsonrpc": "2.0",
  "id": 4,
  "result": {
    "accounts": [
      { "accountId": "acct_1", "provider": "example", "providerName": "Example",
        "agents": ["example-agent"], "observedAt": 1759740000000,
        "report": { "status": "unavailable", "reason": "noQuota" } }
    ],
    "seq": 12
  }
}
```

| `_sh.uniji/account/list` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `accounts` | result | array of [accounts](#an-account) | required | | Every account the server knows. Empty when it knows none |
| `seq` | result | integer | required | 0 or more | The place on the `accounts` topic the list reflects |

- The list is whole. An empty one is the server's answer that it knows no account
  now; one it reads later arrives as a change.
- A server answers from what it last read, and MUST NOT hold the answer for a
  read. Keeping the reading fresh is its own job: there is no method to ask for
  one.

## `_sh.uniji/account/changed`

| `_sh.uniji/account/changed` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `account` | params | [account](#an-account) | required | |

One account's whole current state, sent when it changes or first becomes known.

- A server SHOULD send one only when the account changes, not on every read that
  returns the reading it already sent. A fresh `observedAt` is a change: a
  reading the server has refreshed and not resent would look stale to every
  client.

## `_sh.uniji/account/removed`

| `_sh.uniji/account/removed` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `accountId` | params | string | required | |

Sent when a login is gone. A client drops the account.
This is distinct from an `unavailable` report, which is a login that still
exists but cannot be read.

## The `accounts` topic

Both notifications sit on the `accounts` topic, which a connection **opts into**:

- A connection receives none of the topic's events until it names the topic with
  [`_sh.uniji/subscribe`](./subscriptions.md#_shunijisubscribe), and every one from
  then until the connection closes.
- **Naming it narrows nothing.** `_sh.uniji/subscribe` adds a topic and never replaces
  the set: a Uniji client that subscribed to `accounts` alone still receives the
  `sessions` topic and every event that belongs to no topic
  ([subscriptions.md](./subscriptions.md#what-a-connection-receives)).
- Each event carries a `seq` from one counter the server keeps for the topic,
  which counts its changes since the server started. A `_sh.uniji/subscribe` answers
  the topic's current `seq`, and the list the `seq` it reflects.

### Applying a list and its changes

A client subscribes, then lists, so that no change falls between the two. From
the moment it reads a list until it has written the reply, a server MUST hold
every event of the topic it publishes, as it does for a
[session's snapshot](./subscriptions.md#reconciling-a-snapshot-with-the-live-stream).
So an event above the list's `seq` always follows the reply. A client:

- MUST hold an event that arrives before the list's reply, and read it by the
  rules below once the reply is in;
- MUST replace every account it holds from that server with the list, and read one
  that is refused, does not decode, or is not answered in a time the client sets as
  an empty list at `seq` 0. A reply that comes after that time changes nothing;
- MUST drop an event whose `seq` is at or below the last it applied, the list's
  included;
- applies the rest in order;
- keeps no `seq` across connections, and lists again on each.

## An agent's sign-in

An agent runs under a login of its own on the server's host. ACP lets an agent
list the ways to sign it in, `authMethods`, and serve `auth/login` and
`auth/logout`; its unstable
[`auth/status`](https://agentclientprotocol.com/rfds/get-auth-state) and
`auth/status_update` say whether it is signed in. They name no session: they
are about the agent's whole connection. Uniji names the agent beside them, since
one server runs several.

A server that signs its agents in and out advertises `sh.uniji/auth`, `{}`, in
`capabilities._meta`. One that does MUST serve the three methods below, and list
the [`auth` topic](#the-auth-topic) in
[`sh.uniji/subscriptions`](./subscriptions.md#the-shunijisubscriptions-capability).
One that does not answers the three `METHOD_NOT_FOUND` (`-32601`).

| Uniji | ACP v2 | ACP v1 |
| --- | --- | --- |
| `_sh.uniji/auth/status` | `auth/status`, and `initialize`'s `authMethods` | the same |
| `_sh.uniji/auth/login` | `auth/login` | `authenticate` |
| `_sh.uniji/auth/logout` | `auth/logout` | `logout` |
| `_sh.uniji/auth/changed` | `auth/status_update` | the same |

An `agent` is a name `sh.uniji/agents` lists. One it does not list is refused
`INVALID_PARAMS` (`-32602`), reason `unknownAgent`. A server MAY refuse the same way
an agent another server [it lists](./servers.md) runs: that one is signed in there.

### `_sh.uniji/auth/status`

```json
{ "jsonrpc": "2.0", "id": 5, "method": "_sh.uniji/auth/status",
  "params": { "agent": "example-agent" } }
```

```json
{ "jsonrpc": "2.0", "id": 5,
  "result": {
    "state": "unauthenticated",
    "methods": [
      { "methodId": "browser", "name": "Sign in with a browser", "kind": "agent" },
      { "methodId": "cli", "name": "Sign in from a terminal", "kind": "terminal" }
    ],
    "signOut": true,
    "seq": 3 } }
```

| `_sh.uniji/auth/status` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `agent` | params | string | required | | |
| `state` | result | ACP's `AuthState` | required | | `authenticated`, `unauthenticated`, `not_required` or `unknown` |
| `accounts` | result | array of ACP's `AuthAccount` | absent: the agent does not say | | For display only. Empty when the agent is known to have none |
| `methods` | result | array of `{methodId, name, description?, kind}` | required | | The agent's `authMethods`, in its order |
| `signOut` | result | boolean | required | | Whether the server serves `_sh.uniji/auth/logout` for this agent |
| `seq` | result | integer | required | 0 or more | The place on the `auth` topic the reading reflects |

- **Asking starts no agent.** One with no live connection is answered `state`
  `unknown`, no `methods` and `signOut` `false`.
- An agent that serves no `auth/status`, fails it, or does not answer it in a
  time the server sets reads `unknown`, with its `methods` listed: it can still
  be signed in. Its `seq` is the topic's place when the server asked, so it replaces
  no reading the agent pushed meanwhile.
- `state` is an open vocabulary. A client MUST read a value it does not know as
  `unknown`.
- `kind` says how a method runs: `agent` when the agent signs itself in,
  `terminal` when its program does, in a terminal. Any other value is a kind the
  agent defines. A client MUST NOT offer a kind it does not know.
- `state` says a login is configured, not that the provider still takes it: a
  turn can fail `-32000` on an agent that reads `authenticated`.

### `_sh.uniji/auth/login`

| `_sh.uniji/auth/login` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `agent` | params | string | required | | |
| `methodId` | params | string | required | one of the agent's `methods` | |

The server starts the agent if it is not running, relays the login, and answers
`{}` once the agent is signed in. It can wait on a person for minutes:

- The server MUST serve it alongside the connection's other requests
  ([transports.md](./transports.md#ordering)).
- A page the agent asks for while it signs in, a URL elicitation it scopes to the
  login by `requestId`, goes to the connection that called and to no other
  ([elicitation.md](./elicitation.md#url-mode)).
- `$/cancel_request` on it cancels the agent's login and answers it `-32800`. The
  server MUST cancel the agent's login too when the connection closes.
- When it ends, however it ends, the server withdraws a page it left unanswered.
- A `methodId` the agent does not list, or of a kind the server cannot run, is
  refused `INVALID_PARAMS`.
- An agent that refuses or fails is `-31004`, reason `agentFailed`, with its own
  message, or the code of ACP's it answered, as
  [errors.md](./errors.md#acps-codes) relays it. One that cannot start is
  `cannotRun`, and one whose connection goes first is `unreachable`.

A client reads the new state from `_sh.uniji/auth/changed`, or asks for it: the
answer says the login went through, not who is signed in.

### `_sh.uniji/auth/logout`

| `_sh.uniji/auth/logout` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `agent` | params | string | required | |

The server starts the agent if it is not running, and answers `{}` once the agent is
signed out. An agent whose `signOut` is `false` is refused `METHOD_NOT_FOUND`, and
one that fails, cannot start or goes is refused as a login is. `$/cancel_request` on it
cancels the agent's logout and answers it `-32800`. It signs out every session on the
agent: a client SHOULD say so before it calls.

### The `auth` topic

| `_sh.uniji/auth/changed` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `agent` | params | string | required | |
| `state` | params | ACP's `AuthState` | required | |
| `accounts` | params | array of ACP's `AuthAccount` | absent: the agent does not say | |

The server sends one for every `auth/status_update` an agent sends, whatever its
state, on the `auth` topic. A connection opts into the topic as it does into
[`accounts`](#the-accounts-topic), and naming it narrows nothing. Its `seq` counts
the readings of every agent since the server started.

A client subscribes, then asks each agent's status. It MUST drop a status or a
change whose `seq` is below the last it applied for that agent, and takes what is
left as the agent's whole state: each replaces the one before.

### A lapsed sign-in in a session

- A server that reads `unauthenticated` from an agent SHOULD send a
  [`notice`](./prompt-turn.md#notices) of severity `error` on every
  session bound to that agent connection. A client learns of the lapse then,
  before the next prompt fails with `-32000`. No other reading is a notice.
- The notice is live and never recorded, as every notice is. A session bound
  after the reading hears nothing until the agent reports again.
- The reading does not touch the `accounts` topic: an account there is a
  plan's usage, not an agent connection's sign-in.

## An agent's quota

ACP's unstable quota surface, behind the `quota` capability an agent
declares, is an agent reporting its own accounts' allowances: `quota/status`
answers a snapshot of pools, each holding meters, and `quota/status_update`
sends a new snapshot whole. Like the sign-in, it names no session. The same
surface adds the error `-32003`, quota exceeded, whose `data` can name the
pool and meter that ran out and when it resets.

- A Uniji server does not yet read the surface: it neither asks for
  `quota/status` nor applies `quota/status_update`, and its accounts come from
  its usage sources alone. A pool an agent reports reaches no client.
- A turn the agent fails with `-32003` ends as every
  [failed turn](./prompt-turn.md#a-turn-that-fails) does, with the agent's own
  code and message, and with its `data` when it sent one, since that is where the
  agent names the pool and the reset. A server MUST NOT map it to another code: a code ACP
  defines keeps ACP's meaning, as `-32000` does.

## A session's account

On a server that advertises `sh.uniji/accounts`, a session row carries
`_meta["sh.uniji/session"].account`, a string or null: the `accountId` of the
account the session runs under ([session-state.md](./session-state.md)). It is
`null` until the server has resolved it, and resolving it later is an
ordinary `_sh.uniji/session/changed`.

A session whose row names no account may still run under one a usage server
reports ([Capability](#capability)).
