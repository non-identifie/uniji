# Accounts

An **account** is the login an agent runs under. Its plan's allowance is used
across every session on that login, and refills on the provider's clock
rather than with a turn. This page specifies the `sh.uniji/accounts` capability, the
`_sh.uniji/account/list` method, the `_sh.uniji/account/changed` and
`_sh.uniji/account/removed` notifications, the `accounts` topic, and the `account`
member of a session row.

ACP has no account or quota surface: its
[`usage_update`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#session-usage-updates)
covers one session's context window and cost, and nothing covers rate limits
or quotas. Uniji does not serve ACP's
[`auth/*` methods](https://agentclientprotocol.com/protocol/v2/authentication).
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
| `primary` | boolean | Whether a client shows this window unfolded. A client may also unfold a secondary window, and draw one on a compact surface, for how tight it is |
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

| Member | Type | Meaning |
| --- | --- | --- |
| `accounts` | array | Every [account](#an-account) the server knows. Empty when it knows none |
| `seq` | integer | The place on the `accounts` topic the list reflects |

- The list is whole. An empty one is the server's answer that it knows no account
  now; one it reads later arrives as a change.
- A server answers from what it last read, and MUST NOT hold the answer for a
  read. Keeping the reading fresh is its own job: there is no method to ask for
  one.

## `_sh.uniji/account/changed`

`{"account": …}`, one [account](#an-account)'s whole current state, sent when
it changes or first becomes known.

- A server SHOULD send one only when the account changes, not on every read that
  returns the reading it already sent. A fresh `observedAt` is a change: a
  reading the server has refreshed and not resent would look stale to every
  client.

## `_sh.uniji/account/removed`

`{"accountId": "acct_1"}`, sent when a login is gone. A client drops the account.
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

ACP's unstable [`auth/status_update`](https://agentclientprotocol.com/rfds/get-auth-state),
behind a capability the agent declares, is an agent telling its client whether
it is signed in. It names no session:
it is about the agent's whole connection.

- A server that reads `unauthenticated` from an agent SHOULD send a
  [`notice`](./prompt-turn.md#notices) of severity `error` on every
  session bound to that agent connection. A client learns of the lapse then,
  before the next prompt fails with `-32000`.
- Any other reading (`authenticated`, `not_required`, `unknown`, or a value
  the server does not know) is not relayed.
- The notice is live and never recorded, as every notice is. A session bound
  after the reading hears nothing until the agent reports again.
- The reading does not touch the `accounts` topic: an account there is a
  plan's usage, not an agent connection's sign-in.

## A session's account

On a server that advertises `sh.uniji/accounts`, a session row carries
`_meta["sh.uniji/session"].account`, a string or null: the `accountId` of the
account the session runs under ([session-state.md](./session-state.md)). It is
`null` until the server has resolved it, and resolving it later is an
ordinary `_sh.uniji/session/changed`.

A session whose row names no account may still run under one a usage server
reports ([Capability](#capability)).
