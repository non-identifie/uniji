# Push

This page specifies how a client asks a server to reach it while it is not
connected, what the server then sends and to whom, how a client says a person
is already looking, and how a session opts out.

Three parties take part. The **client** registers with a server. The **server**
posts an event when a session needs the person. The **push service** is an HTTP
service the client chose, which reaches the client when no connection does. This
page specifies what passes between the client and the server, and between the
server and the push service. How a client obtains a token from its push service,
and how that service reaches the client, is between those two.

## Capability

A server that serves these methods advertises `sh.uniji/push` in
`capabilities._meta`
([initialization.md](./initialization.md#the-servers-capabilities)):

| `sh.uniji/push` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `version` | string | absent: the server serves push itself | | The version of what serves push for the server, for a client to show |
| `maxBindings` | integer | absent: not bounded | | The most bindings the server holds |
| `maxPushUrl` | integer | absent: not bounded | | The longest `pushUrl` it takes, in bytes |
| `maxSendToken` | integer | absent: not bounded | | The longest `sendToken` it takes, in bytes |

A server that bounds one of the three MUST advertise the bound. One that is
absent is not bounded.

A server that does not advertise `sh.uniji/push` answers `_sh.uniji/push/register`
with `METHOD_NOT_FOUND` and ignores
`_sh.uniji/client/presence`, and a client MUST NOT register with it.

A server may also advertise `sh.uniji/pushInstall` and serve
`_sh.uniji/push/install`, which install the companion it serves push through,
whether or not it advertises `sh.uniji/push`, so a client reads both from one
greeting. They are not part of the Uniji protocol, and its schema omits them:
they belong to a plugin surface specified apart from this protocol, which a
server in front of a host with plugins of its own may serve.

## `_sh.uniji/push/register`

`_sh.uniji/push/register` binds the client: it asks the server to post `events`
to the push service at `pushUrl` with `sendToken`. That URL comes from the
client, so a server holds no push service host of its own.

| `_sh.uniji/push/register` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `pushUrl` | params | string | required | `https`, or `http` to a loopback host; no query or fragment; `maxPushUrl` bytes |
| `sendToken` | params | string | required | not empty; `maxSendToken` bytes |
| `events` | params | array of strings | required | |
| `key` | params | `{p256dh, auth}` | absent: only the event is sent | base64url without padding: 65 and 16 bytes |
| `events` | result | array of strings | required | the events bound, each once |

- **`pushUrl`** MUST be `https`, or `http` to a loopback host, and carry no
  query or fragment. The token is the permission to send, so a server MUST
  refuse any other URL.

- **`sendToken`** is the binding's identity, and MUST NOT be empty: registering
  a token again replaces that binding.

- **`events`** is the subset of these the client asks for:

  | Event | Means |
  | --- | --- |
  | `needsUser` | The session waits on a person |
  | `finished` | The session's work ended, background work included |
  | `failed` | The session's turn ended in an error. Sent instead of `finished` |
  | `lost` | The session's agent was lost |

  A server MUST ignore a name it does not know and bind the rest, so a client
  that names a later event keeps the others. The result's `events` lists the
  ones it bound, each once, in the order asked for.

- **`key`** `{ p256dh, auth }` is the client's half of
  [RFC 8291](https://rfc-editor.org/rfc/rfc8291) for this binding, each
  base64url without padding: a 65-byte uncompressed P-256 public key and a
  16-byte auth secret. With a key, each push carries
  [what it is about](#the-sealed-detail) sealed to it, and without one, only the
  event. A client SHOULD make a key for each binding.

A server refuses a register with `INVALID_PARAMS`:

| When | `data.reason` | Other members |
| --- | --- | --- |
| `pushUrl`, `sendToken` or `key` is not what the list above says | none | |
| `pushUrl` is longer than `maxPushUrl` | `tooLarge`, `what` `pushUrl` | `limit`, `size?` |
| `sendToken` is longer than `maxSendToken` | `tooLarge`, `what` `sendToken` | `limit`, `size?` |
| The access the connection was admitted with has been revoked | `accessRevoked` | |
| The binding would be one more than `maxBindings` | `tooManyBindings` | `limit` |

A server holds a binding, across a restart, until the push service says its
token is [gone](#the-answer), which is how a client that unregisters at the push
service drops it, or the access of the client that registered it is revoked. A server that revokes a client's access MUST drop
that client's bindings, and MUST refuse a register on a connection admitted with
access revoked since, so a revoked client cannot bind again before its
connection is cut.

## What a server posts

When one of the events happens to a session, the server posts it once to each
binding that named the event, unless the session [opted out](#notify), the event
is the `finished` of an [unattended](#unattended) session, or a person is
[already looking](#_shunijiclientpresence).

### The request

The server sends `POST` to `pushUrl` with `/v1/push` appended, after any `/` at
its end is removed, as `content-type: application/json` and with no credential
but the token. `https://push.example/base/` is posted to at
`https://push.example/base/v1/push`.

```json
{"sendToken": "tok_5c1e", "event": "needsUser",
 "collapseId": "9f2c41d07be86a35", "ciphertext": "DGv6ra1nlYgDCS1FRnbzlw…"}
```

| Member | Type | |
| --- | --- | --- |
| `sendToken` | string | REQUIRED. The binding's |
| `event` | string | REQUIRED. The event, spelled as `events` spells it |
| `collapseId` | string | REQUIRED. From 1 to 64 bytes, the same for every push of one session from one server |
| `ciphertext` | string | OPTIONAL. [The sealed detail](#the-sealed-detail), only to a binding with a `key` |

- **A push service shows the latest push of a `collapseId`** in place of the one
  before it. The id MUST say nothing of the session to a party that does not
  hold a secret of the server's: a hash of the session's id keyed by one does.
- **No session text is in the clear.** A server MUST NOT send the session's id,
  title or text in any other member.
- A push service MUST ignore a member it does not know, and hands the event, and
  `ciphertext` where there is one, to the client the token names.

### The sealed detail

`ciphertext` seals a JSON object, in UTF-8, that says what the push is about:

| Member | Type | |
| --- | --- | --- |
| `sessionId` | string | REQUIRED. The session |
| `title` | string | REQUIRED. The session's title |
| `body` | string | REQUIRED. What to tell the person, or empty |
| `agent` | string | OPTIONAL. The session's agent, as its row's `agent` names it |
| `ask` | object | `needsUser` only. [The ask the session waits on](#what-needsuser-waits-on) |
| `takesPrompt` | `true` | `needsUser` only. No ask waits, and a prompt reaches the agent |

`body` is what the session waits on for `needsUser`, the row's `headline` for
`finished`, and the error for `failed`, each empty where the server has no words
for it, and empty for `lost`. A client shows its own words for an event whose
`body` is empty, ignores a member it does not know, and shows the event alone
when the detail does not open.

What `needsUser` waits on is the oldest pending permission or question, and
otherwise the row's `needsUser`. A permission's words are the command `ask`
describes, and its title where there is none. A question's are its `message`, or,
where that is blank, the title of the first property it asks.

The object is encrypted as
[RFC 8291](https://rfc-editor.org/rfc/rfc8291) has it, to the binding's
`p256dh` and `auth`, into one `aes128gcm` record
([RFC 8188](https://rfc-editor.org/rfc/rfc8188)):

| Part | Bytes | |
| --- | --- | --- |
| `salt` | 16 | Random, new for each push |
| `rs` | 4 | 4096, big-endian |
| `idlen` | 1 | 65 |
| `keyid` | 65 | The server's uncompressed P-256 public key, from a key pair new for each push |
| Sealed | the rest | The object and the delimiter `0x02`, with no padding, then the 16-byte tag |

`ciphertext` is that record in base64url without padding. A server MUST keep it
within 3400 characters, so an object of at most 2447 bytes, for a push service
whose own payload is small. To fit it, a server sends `ask` as `{}`, and only then
shortens `title` and `body`, and SHOULD end what it cut with `…`. It MUST NOT cut
`sessionId` or `agent`, nor any member of `ask`. An
object that cannot fit, or a key that fails to seal, sends the push without
`ciphertext`.

### What `needsUser` waits on

A `needsUser` detail says whether a client can answer from the notification, and
what it would answer. It MUST carry `ask` when a permission or a question waits,
`takesPrompt: true` when none does, and never both. The detail of any other event
carries neither. A client MUST NOT offer to send a prompt on a `needsUser` that
carries neither, since the server does not say whether an ask waits: a prompt waits
behind the turn an ask holds, so it would answer nothing.

`ask` describes the oldest ask waiting, in one of these shapes:

| `ask` | For |
| --- | --- |
| `{permissionId, command, options}` | A permission to run one shell command |
| `{elicitationId, property, choices, textProperty?}` | A question of one single choice |
| `{elicitationId, textProperty}` | A question of one text field |
| `{}` | Any other ask, which is answered in the session alone |

| Member | Type | |
| --- | --- | --- |
| `permissionId`, `elicitationId` | string | The id an answer names |
| `command` | string | The command, whole |
| `options` | array of `{optionId, kind}` | Every option the agent offers, in its order, with ACP's `kind` |
| `property` | string | The property a pick answers |
| `choices` | array of `{value, title}` | Every option, in the form's order: the `value` an answer holds and the `title` a person reads |
| `textProperty` | string | The property typed text answers: a choice's ["type your own" field](./elicitation.md#pairing-a-typed-answer-with-options), or the question's only field |

- **`command`** is a `command` subject's, or the `rawInput.command` of the
  request's own call, where that call runs in a shell and the member is a string.
  A server MUST NOT send a request's title in its place: some agents title every
  request `Run command`.
- **The notification says all that an answer grants.** A server sends `{}` for a
  request that asks for more than running its command, such as access to the
  network or a way out of a sandbox, and for a question whose words `body` does not
  hold: a property's `description` that the `message` leaves out.
- **A question is `{}`** too when it asks several things, takes several picks, a
  number, a yes or no or a secret, opens a page, or has an option with a
  [preview](./elicitation.md#an-options-preview).
- **A server that does not know which ask waits** sends `{}`, as a
  [hub](#a-hub) does for a relayed session.
- A client reads an `ask` it does not understand as `{}`.

### The answer

A server decides from the status alone, and MUST NOT act on the answer's body:

| Status | Means | The server |
| --- | --- | --- |
| `2xx` | The push service took it | Does nothing more |
| `410` | The token is gone for good | MUST drop the binding, and MUST NOT send the push again |
| Any other `4xx` | It refused this push: `400` for one it cannot read, `413` for one too large, `429` for too many | Drops the push, keeps the binding, and MUST NOT send it again |
| `3xx` | Not an answer | Drops the push, and MUST NOT follow it: the token would go to a host the client did not name |
| `5xx`, or no answer in the time the server allows | The push service failed | Sends the push once more, then drops it |

- A push service MUST answer `410` only for a token it will never take again,
  such as one the client gave up.
- Delivery is best effort. A server keeps no queue, pushes arrive in no order,
  and a push sent again may be shown twice if the first had arrived after all,
  with the same `collapseId`. What a client draws comes from the session list.

## `_sh.uniji/client/presence`

| `_sh.uniji/client/presence` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `visible` | params | boolean | required | |
| `sinceActivity` | params | integer | required | milliseconds, 0 or more |

`_sh.uniji/client/presence` is a notification that
says whether a person is in front of the client. `visible` is whether the client
is on screen. `sinceActivity` is the time since a person last did something in
it, in milliseconds, as the client sends it. It is a duration, so the two sides'
clocks never need to agree.

A client that never sends one reads as absent. One that does:

- MUST send it when it becomes visible or hidden, and, on a new connection, when
  it is visible.
- While it is visible, MUST send another within 60 seconds of the last, whether
  or not a person did anything since, and SHOULD leave a margin. It SHOULD send
  one at once when a person comes back to it, and SHOULD NOT send one for each
  thing they do.

A server that receives them:

- Counts on from `sinceActivity` as of when the notification arrives, and MUST
  read a connection as absent when it has sent none, when its last says hidden,
  when none has arrived for 60 seconds, or once it is closed.
- Changes nothing on a notification that does not decode.

A server suppresses a push while any connection of a client reads as visible
with recent activity. How recent is the server's to choose. A suppressed push is
dropped rather than deferred.

## `notify`

`session/new`'s `_meta["sh.uniji/sessionNew"].notify`, default true, says
whether the session pushes at all. False silences it, and the server keeps the
setting for as long as it keeps the session.

## Unattended

A session started [unattended](./session-state.md#unattended) pushes what
needs a person and nothing else. A server MUST NOT post `finished` for it, and
posts `needsUser`, `failed` and `lost` as for any session. `notify` false still
silences it whole.

## A hub

A server that relays other servers ([servers.md](./servers.md)) pushes for their
sessions to the clients registered with it, reading each relayed server's session
list on a link of its own, held whether or not a client is connected. It MUST NOT
push for a relayed server whose `initialize` answer advertises `sh.uniji/push`,
since that server pushes to the clients registered with it: another Uniji daemon,
or a server whose push companion answers. It posts for a relayed session as for one
of its own with `notify` true and not unattended, set aside as the relayed server
lists it, and leaves out a session it does not list itself. What a relayed session already
waits on when the hub first reads that server's list is not news, and is not posted. What a
relayed session's agent asks of a person through the hub's own tools is posted as the row's
`needsUser` is, and under the same exception. A hub reads no relayed ask: it sends `ask` as `{}`
for a row that waits on one, and `takesPrompt` for an idle row that carries `attention`.
