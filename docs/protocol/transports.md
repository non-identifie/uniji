# Transports

The Uniji protocol's messages are ACP's: [JSON-RPC 2.0](https://www.jsonrpc.org/specification)
encoded as UTF-8 JSON text, as
[ACP's transports page](https://agentclientprotocol.com/protocol/v2/transports)
specifies, with ACP's casing: members are `camelCase`, discriminator values
`snake_case`, and the envelope's own members are JSON-RPC's. What Uniji adds
takes ACP's extension form throughout
([extensibility.md](./extensibility.md#acps-extension-points-as-uniji-uses-them)).
There is no binary encoding.

ACP's standard transport is the stdio of a spawned agent, which a peer on
another device cannot use. The Uniji protocol runs over two transports of its own,
which ACP admits as
[custom transports](https://agentclientprotocol.com/protocol/v2/transports#custom-transports):

| Transport | Carries | Framing | Served by |
| --- | --- | --- | --- |
| [WebSocket](#websocket) | Every client, local or remote | One message per text message | Every server that listens on the network |
| [Unix domain socket](#unix-domain-socket) | Local clients | One message per line | OPTIONAL |

Both transports carry the same messages under the same rules. Framing is the
only thing a transport decides: the [envelope](#the-envelope), the
[connection lifecycle](#connection-lifecycle) and everything above them are
identical on both, and a server serving both MUST answer the same request
sequence with the same bytes on either.

## WebSocket

A server that listens on the network serves the protocol over WebSocket.
Its framing follows ACP's
draft remote transport, the
[Streamable HTTP & WebSocket RFD](https://agentclientprotocol.com/rfds/streamable-http-websocket-transport),
in its WebSocket profile: one text message per JSON-RPC message, binary
messages ignored. The deltas:

- The server accepts the upgrade on any request target, not only `/acp`.
- One text message carries exactly one protocol message, with no
  delimiter. A trailing newline is neither required nor sent.
- The server ignores binary messages, and the connection survives them.
- Ping and pong are WebSocket's own and carry no protocol meaning. The server
  answers a ping even while requests wait behind a slow one.
- Any byte received, a pong included, is a sign of life; a completed send is
  not. A client MAY end a connection silent past its deadline, and sends a large
  message in fragments so that a pong can arrive between them.
- The server sends an unsolicited pong for every 64 KiB it reads, so a client
  that is uploading sees the server still reading.
- Either side ends the connection with a Close frame. The server completes the
  closing handshake rather than dropping the TCP connection.
- Closing a connection ends nothing but the connection: a session outlives
  every connection ([Connection lifecycle](#connection-lifecycle)). The RFD
  says both: its WebSocket profile cleans up a connection's sessions on
  disconnect, and its durability section has sessions survive one. Uniji
  follows the second.

A failed upgrade is not answered in protocol terms: no protocol connection
exists yet to answer on. A server MAY answer a plain HTTP request on the same
port, and a client MUST NOT depend on what it gets.

### Authentication

A listener that serves the protocol over WebSocket MUST refuse an upgrade that
does not carry a token it admits, whatever address it comes from, loopback
included. The client sends it as a header of the upgrade request, never in the
URL, which proxies and logs record:

```http
Authorization: Bearer <token>
```

The scheme and the header's name are read without case. A missing, malformed
or wrong token is answered `401 Unauthorized` before the upgrade, and the
connection is closed: a refused peer never holds a protocol connection. A
client MUST treat a `401` or `403` answer to its upgrade as a refusal, not as a
server that is down, and MUST NOT retry it until the person does.

How a client comes by its token is the server's to decide, and outside the
protocol.

## Unix domain socket

A server MAY also listen on a Unix domain socket.

The socket carries no authentication: any process that can open it can drive
every session. Its file permissions are the only access control, and the
server SHOULD create it so that no other user can connect to it.

The framing is
[ACP's stdio framing](https://agentclientprotocol.com/protocol/v2/transports#stdio)
over the socket: one message per line, terminated by `\n`, with no embedded
newline, and nothing written that is not a protocol message. The deltas:

- The server ignores a line that is empty or whitespace only.
- A line that is not valid UTF-8 is a malformed message; see
  [Malformed messages](#malformed-messages).

## Message size

A peer MUST NOT send a message larger than 64 MiB (67,108,864 bytes), and MUST
accept any message up to that size. **This number is the contract**: it is not
negotiated, no capability moves it, and a server advertises no size of its own
that would need a larger message ([files.md](./files.md)). A message over the
limit is a transport failure: the receiver MAY close the connection. The limit
binds the server's own messages too. A `_sh.uniji/session/open` result carries a whole transcript, and is
the message most likely to approach it. ACP sets no limit.

A response of the server's own that would exceed the limit SHOULD be replaced
by a `-32603` error for the same request, so the request is still answered.
Any other message of its own over the limit closes the connection instead of
being sent.

## The envelope

The envelope is JSON-RPC 2.0's, as ACP's schema defines it: a request carries
an `id` and a `method`, a response the request's `id` and exactly one of
`result` or `error`, and a notification a `method` and no `id`.

```json
{"jsonrpc": "2.0", "id": 1, "method": "session/prompt",
 "params": {"sessionId": "s-1", "prompt": [{"type": "text", "text": "hello"}]}}
{"jsonrpc": "2.0", "id": 1, "result": {"messageId": "m-7"}}
{"jsonrpc": "2.0", "id": 2, "error": {"code": -32002, "message": "unknown session s-1",
 "data": {"sessionId": "s-1"}}}
{"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "s-1"}}
```

A request `id` is ACP's `RequestId`, a string or a signed 64-bit integer. A
server answers every request it serves, and echoes the `id` unchanged. A request
whose `id` is anything else, `null` included as
[in ACP](https://agentclientprotocol.com/protocol/v2/migration), is
[malformed](#malformed-messages).

What the Uniji protocol adds to the envelope:

- `params`, when present, is an object. A method that takes no parameters is
  sent with `params` omitted; an explicit `"params": null` means the same.
- A result that only acknowledges is the empty object `{}`, never `null`, so it
  can gain members without changing its JSON type.
- A receiver MUST ignore envelope members it does not recognise.

### Batches

Batches are refused,
[as in ACP](https://agentclientprotocol.com/protocol/v2/transports#no-batches):
a sender MUST NOT send a JSON array of messages, and a server MUST answer one
with a single `-32600` carrying `"id": null` and keep the connection open.

### Direction

A server sends a peer two requests, ACP's `session/request_permission` and
`elicitation/create`, for a session active on the peer's connection, and
withdraws one another peer answered first with `$/cancel_request`
([permissions.md](./permissions.md#asking-every-connection)). Otherwise it
sends responses and notifications only.

A peer sends requests, and three notifications:

- `session/cancel`, which stops the running turn and is never answered
  ([cancellation.md](./cancellation.md)).
- [`$/cancel_request`](https://agentclientprotocol.com/protocol/v2/cancellation),
  which withdraws a `session/prompt` still queued, answered `-32800`. On any
  other request it is ignored, as ACP allows.
- `_sh.uniji/client/presence`, which says whether a person is in front of the client
  ([push.md](./push.md#_shunijiclientpresence)).

A server ignores any other notification a peer sends, and any response but one
to a request it sent and has not withdrawn.

### Malformed messages

A malformed message is answered as JSON-RPC requires: an error response
carrying `"id": null`, `-32700` for bytes that are not JSON and `-32600` for
JSON that is not a request, response or notification. The server MUST keep the
connection open.

A Unix socket line that is not valid UTF-8 is malformed too, and the server
MUST answer it `-32700`. On WebSocket the same bytes are a WebSocket protocol
violation, which fails the connection below the protocol.

Every code is described in [errors.md](./errors.md).

## Ordering

ACP requires a transport to deliver messages in the order they were sent, a
receiver to apply a session's `session/update` notifications in the order it
receives them
([Message order](https://agentclientprotocol.com/protocol/v2/transports#message-order)),
and a client to take a message from the agent at any time after `initialize`,
whether or not a response is pending
([Message timing](https://agentclientprotocol.com/protocol/v2/transports#message-timing)).
It does not say in what order a peer's requests are served. The Uniji protocol
addresses that:

- The requests on one connection take effect in the order the server received
  them. A request takes effect after every earlier request that names the same
  session, and after every earlier request that names none. A server MAY serve
  requests naming different sessions alongside each other, in which case they
  take effect in either order; a client that needs one before the other waits
  for its answer. A client MAY send a request before an earlier one is
  answered.
- A `session/prompt` takes effect once it is inserted: queued behind a running
  turn, taken by a turn as a steer, or starting a turn
  ([prompt-turn.md](./prompt-turn.md), [steering.md](./steering.md)). Any other
  request takes effect when it is answered. So a `session/set_config_option`
  sent before a `session/prompt` on the same session applies to the turn that
  prompt runs in, and a request sent behind a prompt that waits for a turn does
  not wait for that turn.
- The `_sh.uniji/auth/*` methods wait on an agent, and a login on a person, so the
  server serves each alongside every other request on the connection, and no later
  one waits for it ([accounts.md](./accounts.md#an-agents-sign-in)).
- The server writes each response when its request finishes, in whatever order
  they finish. A client matches responses by `id`.
- A notification a peer sends is acted on when it is read, ahead of requests
  still waiting behind an unanswered one, so a `$/cancel_request` reaches the
  prompt it names.
- The server MUST keep delivering notifications while a request on the same
  connection is unanswered, except the ones it holds until a reply is written,
  which are the next two rules.
- A notification that a request causes MAY otherwise reach the client before
  that request's response, as ACP's message timing allows.
- A topic's events published after a `_sh.uniji/subscribe` read the topic's `seq` are
  written after its response. See [subscriptions.md](./subscriptions.md#_shunijisubscribe).
- A session's events published after a `_sh.uniji/session/open` or a
  `_sh.uniji/session/page` read its snapshot are written after its response. See
  [subscriptions.md](./subscriptions.md#reconciling-a-snapshot-with-the-live-stream).

## Connection lifecycle

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Unpromoted: WebSocket or socket opened
    Unpromoted --> Unpromoted: any request but initialize → INVALID_REQUEST
    Unpromoted --> Unpromoted: initialize refused
    Unpromoted --> Promoted: initialize accepted
    Promoted --> Promoted: requests · notifications
    Promoted --> Promoted: initialize before any other request → repeated
    Promoted --> Promoted: initialize after another request → INVALID_REQUEST
    Unpromoted --> [*]: either side closes
    Promoted --> [*]: either side closes, or the server closes a connection that fell behind
    Promoted --> [*]: server stops · _sh.uniji/server/stopping, then closes
```

A connection opens with ACP's `initialize`, as on any ACP connection
([initialization.md](./initialization.md)). Until it succeeds the connection
is **unpromoted**:

- The server serves `initialize` and nothing else. Every other request,
  including one naming a method this server does not know, is answered
  `INVALID_REQUEST` (`-32600`), and a notification is ignored, both as ACP has
  it; the error's reason, `initializeRequired`, is Uniji's
  ([Before initialization completes](https://agentclientprotocol.com/protocol/v2/initialization#before-initialization-completes)).
- The server MUST NOT send any notification.
- A refused `initialize` leaves the connection unpromoted and open.

A successful `initialize` **promotes** the connection. Its result is the first
message the server sends on it after promotion; the server MUST NOT stream a
notification ahead of it.

On a promoted connection the server serves its methods, and streams notifications.
Until the first other request, `initialize`
[may be repeated](./initialization.md#repeating-initialize). A connection whose latest
`initialize` declared `sh.uniji/initialize` receives the events of the sessions active on it
and the `sessions` topic's. One that did not, an ACP client, receives the events of the
sessions active on it, and the `sessions` topic's once it names it. A session is active
on the connection that creates, forks or resumes it, until it closes it there. See
[subscriptions.md](./subscriptions.md#what-a-connection-receives).

Either side MAY close a connection at any time. Closing a connection ends
nothing but the connection: its sessions, and any turn running on them,
continue, and another connection can open them. A client that reconnects MUST
call `initialize` again.

## A server that stops

```json
{"jsonrpc": "2.0", "method": "_sh.uniji/server/stopping", "params": {}}
```

| `_sh.uniji/server/stopping` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| (none) | params | `{}` | | |

A server that is about to stop, for whatever reason, SHOULD tell its clients
before it closes their connections, so that a client can tell a restart from an
outage. One that does:

- Sends `_sh.uniji/server/stopping` to every promoted connection that declared
  `sh.uniji/initialize`, whatever it subscribed to. It belongs to no topic and
  carries no `seq`, so an ACP client is closed without it, as an unpromoted
  connection is.
- Serves no request it has not started, and MAY drop the answer to one in
  flight. It bounds how long it waits, so a slow answer or a peer that has
  stopped reading does not hold its exit. A dropped answer is a failed request
  that may still have taken effect, as on any connection that ends
  ([ACP](https://agentclientprotocol.com/protocol/v2/transports#shutdown)).
- Sends nothing after the notification on that connection, and closes it: with
  a Close frame on WebSocket, with the end of the stream on the Unix socket.

The params are an empty object, which MAY gain members. The notification does
not say that the server comes back: the signal that stops a server for a restart
is the one that stops it for good. A client SHOULD dial again soon and at a
steady interval for a bounded time, and after that treat the connection as any
lost one. It MUST NOT count on the notification: a server that crashes, is
killed or loses its network sends none.

## A connection that falls behind

Each connection has an outbound queue between the server and the transport,
fed from a server-wide event channel, both of a size the server chooses. A
peer that stops reading fills its queue first, then falls behind the channel.

- A connection that falls behind the event channel has lost events, and the
  server MUST close it rather than keep it open with a hole in its stream.
- The server does not bound how long a write to a `client` connection may
  take: a client is closed for having lost events, never for being slow.

The close is the only signal that events were lost: a stream with a silent
hole would leave a client showing a session that no longer exists. A client
MUST treat a closed connection as *reconnect, then re-read*: `initialize`,
`session/list`, and `_sh.uniji/session/open` for whatever it shows. See
[subscriptions.md](./subscriptions.md).
