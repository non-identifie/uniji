# Files

A file reaches an agent, and a file an agent made reaches a person, by
reference: an ACP v2
[`resource_link`](https://agentclientprotocol.com/protocol/v2/content#resource-link)
whose `uri` the server minted. Two Uniji methods move the bytes behind such a
link: `_sh.uniji/file/upload` stores what a client sends, and `_sh.uniji/file/fetch`
returns what a link names, or a text file in a browsable root. ACP has
neither, because an ACP client hands an agent a path it can already read, and
a client on another machine has no such path.

Each is served only by a server that advertises its capability in
`capabilities._meta` ([initialization.md](./initialization.md#the-servers-capabilities)):
`sh.uniji/upload` for the first, `sh.uniji/fetch` for the second. A server that
does not answers the method `METHOD_NOT_FOUND` (-32601).

| Member | In | Type | |
| --- | --- | --- | --- |
| `maxSize` | both | integer | REQUIRED. The largest file, in bytes before base64, the server stores or returns whole |
| `paths` | `sh.uniji/fetch` | object | OPTIONAL. `{}` when `_sh.uniji/file/fetch` [reads a file in a browsable root](#reading-a-file-in-a-browsable-root) by its path. Absent, it resolves only the links the server issued |

A file travels base64-encoded inside one message, four bytes for every three, so
a server MUST advertise a `maxSize` whose file fits the
[64 MiB a message may be](./transports.md#message-size) with its envelope: less
than 48 MiB.

## The addresses a server issues

| `uri` | Issued in | Names | Resolves |
| --- | --- | --- | --- |
| `uniji://upload/<id>` | `_sh.uniji/file/upload`'s result, and the transcript of the prompt that carried it | What a client uploaded | While the server holds it ([What an upload link promises](#what-an-upload-link-promises)), with or without `sessionId` |
| `uniji://media/<id>` | A transcript's [`resource_link`](./transcript.md#media), an agent's `icons` | A file the server holds, or one on its host an agent linked | A file it holds, with or without `sessionId`; a file on the host, only in the session whose transcript links it ([below](#fetching-a-file)) |
| `uniji://file/<path>` | A [file link](./transcript.md#file-links), a location's [address](./tool-calls.md#a-locations-address) | A text file in a browsable root | On a server whose `sh.uniji/fetch` has `paths`. A client MAY [build one too](#reading-a-file-in-a-browsable-root) |

An address under any other scheme is not the server's: a person sent it, and
nothing here resolves it. A client tells the two apart by these three
prefixes, MUST treat what follows `uniji://upload/` and `uniji://media/` as
opaque, and MUST NOT take an address from one server to another.

## Uploading a file

A client uploads a file, then sends the `resource_link` it gets back in a
[`session/prompt`](./prompt-turn.md#sending-a-prompt). ACP requires every
agent to accept a `resource_link`, so this reaches any agent the session runs.

```json
{
  "jsonrpc": "2.0",
  "id": 21,
  "method": "_sh.uniji/file/upload",
  "params": { "sessionId": "s_7f3a", "name": "trace.log", "mimeType": "text/plain", "data": "MjAyNi0xMC0wMyAx…" }
}
```

| Param | Type | |
| --- | --- | --- |
| `sessionId` | string | REQUIRED. The session whose agent will be handed the file |
| `name` | string | REQUIRED. The file's name, as a person would read it |
| `mimeType` | string | REQUIRED. The file's media type |
| `data` | string | REQUIRED. The file's bytes, base64-encoded |

```json
{ "jsonrpc": "2.0", "id": 21, "result": { "type": "resource_link", "name": "trace.log", "uri": "uniji://upload/u7", "mimeType": "text/plain", "size": 4211 } }
```

The result is an ACP `resource_link` content block, ready to go into a prompt
as it is.

- A server whose sessions' agents could not be handed the file advertises no
  `sh.uniji/upload`.
- `uri` is the server's own, and a client MUST treat it as opaque. When it
  comes back in a `session/prompt`, the server MUST hand the agent the file in
  a form the agent can read, never `uri` itself.
- **An upload belongs to the session `sessionId` names.** A client MUST send its
  link only in a prompt or a steer of that session, or in the `prompt` of a
  [fork](./fork.md) of it. A server MUST refuse a prompt or a steer of any other
  session naming it with `INVALID_PARAMS` and reason `uploadGone`, as for a link
  it does not hold; a fork's `prompt` naming its source's uploads is the one
  exception. This does not bind [`_sh.uniji/file/fetch`](#fetching-a-file): a
  fork's transcript carries its source's links.
- `data` that is not base64 is refused with `INVALID_PARAMS` (-32602). `data`
  that decodes to more than the capability's `maxSize` is refused with
  `INVALID_PARAMS` and reason `tooLarge` ([errors.md](./errors.md)). Either
  way nothing is stored.
- A `mimeType` that is not a bare `type/subtype`, each part an
  [RFC 6838](https://www.rfc-editor.org/rfc/rfc6838#section-4.2) restricted
  name, is refused with `INVALID_PARAMS`, and nothing is stored.
- A server that bounds what it holds of uploads refuses one it has no room
  for with `INVALID_PARAMS` and reason `tooLarge`, `limit` the room it has left.

### What an upload link promises

- A server holds an upload at least until a `session/prompt` carrying its link
  is accepted, or until its session is closed or deleted or the server restarts, if one of those comes first.
- After that it MAY release it. A server that bounds what it holds MAY release
  one earlier, those already sent first.
- A prompt naming a link the server no longer holds is refused
  with `INVALID_PARAMS` and reason `uploadGone`. The client uploads the file
  again.
- `_sh.uniji/file/fetch` of a link the server no longer holds answers `-32002`,
  as for [any link that resolves to nothing](#fetching-a-file).

## Fetching a file

A client resolves a transcript's [`resource_link`](./transcript.md#media)
block, or an upload's, with `_sh.uniji/file/fetch`, and reads a text file in a
browsable root the same way ([below](#reading-a-file-in-a-browsable-root)).

```json
{ "jsonrpc": "2.0", "id": 22, "method": "_sh.uniji/file/fetch", "params": { "uri": "uniji://media/L3QvYS5wbmc", "sessionId": "s_7f3a", "preview": { "width": 132, "height": 132 } } }
```

```json
{ "jsonrpc": "2.0", "id": 22, "result": { "uri": "uniji://media/L3QvYS5wbmc", "mimeType": "image/png", "blob": "iVBORw0K…" } }
```

| Param | Type | Meaning |
| --- | --- | --- |
| `uri` | string | A `uri` this server put in a transcript, one `_sh.uniji/file/upload` answered, or a [`uniji://file/` path](#reading-a-file-in-a-browsable-root) |
| `preview` | `{width, height}`, optional | In pixels. With it, the server returns a still no larger than this; without it, the whole file |
| `sessionId` | string, optional | The session whose transcript holds the link. A client sends it with every link it read in a transcript |

The result is an ACP
[`BlobResourceContents`](https://agentclientprotocol.com/protocol/v2/content#embedded-resource):
the requested `uri`, the bytes base64 in `blob`, and their `mimeType`.

- With `preview`, the still fits inside both bounds and keeps its aspect. An
  image that already fits is returned as it is. A file the server cannot draw
  a still of is refused with `INVALID_PARAMS` and reason `noPreview`, and a
  client shows its type instead.
- Without it, the server returns the whole file, and MUST refuse a file over
  the capability's `maxSize` with `INVALID_PARAMS` and reason `tooLarge`.
- A `uri` outside the schemes the server issues is refused with
  `INVALID_PARAMS`, before anything is read. Such a link is one a person sent
  to somewhere else, passed through as they sent it: a client draws it by its
  `name` and `uri` and fetches nothing more.
- A `uri` in those schemes that resolves to nothing (its file deleted from
  the host, no longer held, or never held) answers ACP's resource-not-found
  code, **`-32002`**, and never another error, so a client can say the file
  is not on the host rather than report a failure. It carries no
  `data.sessionId`, which would say that a session is missing
  ([errors.md](./errors.md#-32002-resource_not_found)). A server cannot always
  tell an id it never issued from one it issued before a restart, so it does
  not try.
- A link a server mints for a file on the host, rather than for bytes it
  holds, resolves only in the session `sessionId` names, and only once that
  session's transcript holds it as a `resource_link` block the agent sent or a
  tool call returned, or as an `agent_message`'s
  [file link](./transcript.md#file-links). A `uri` that only appears inside a tool
  call's raw input, a form's answer or a user message does not count. Without `sessionId`,
  from another session, or from one that does not exist, it answers `-32002` as
  above. The server reads only a regular file there: a directory, a pipe or a
  device answers `-32002` and is never opened.

### Reading a file in a browsable root

A client reads a text file on the host, at read time, when it sits inside a
[browsable root](./directories.md#browsable-roots). The `uri` is `uniji://file`
followed by the file's absolute path, percent-encoded as in a URI path
(everything but `/` and the unreserved characters `A-Z a-z 0-9 - . _ ~`), for
example `uniji://file/home/u/My%20Notes/todo.md`. The path is the `path` of a
[`_sh.uniji/directory/list`](./directories.md) entry. A server sends such a `uri`
in a file link, and it is the one a client MAY also build.

- It is served only by a server whose `sh.uniji/fetch` has `paths`. A client MUST
  NOT build a `uniji://file/` address for any other, which answers one `-32002`
  or, when it issues none, `INVALID_PARAMS`.
- Nothing in a root is held back for its name. A dotfile such as `.env`, a
  credentials file and a repository's `.git/config` are read like any text
  file, by every connection the server admits
  ([Browsable roots](./directories.md#browsable-roots)).
- A `uniji://file/` path that does not decode to an absolute UTF-8 path is
  refused with `INVALID_PARAMS`, as any `uri` outside the server's schemes is.
- The server canonicalizes the path, resolving `..` and symbolic links, and
  reads it only when the result is a text file inside a root. Any other path
  answers `-32002`, whether it is outside every root, absent, a directory, or
  a file that is not text, so the answer does not say which.
- A text file is one whose first 8 KiB reads as UTF-8 without a NUL byte,
  whatever its name or the signatures those bytes hold
  ([file-links.md](./file-links.md#resolving-a-candidate)). `mimeType` is
  `text/markdown` for `.md`, and `text/plain` for any other text file.
- The file is returned whole, as above: over the capability's `maxSize` it is
  refused with `INVALID_PARAMS` and reason `tooLarge`.
- A `text/markdown` file fetched whole carries
  [`_meta["sh.uniji/resource"].links`](./transcript.md#file-links) on the result,
  as an `agent_message` does: every [candidate](./file-links.md#candidates) the
  server reads but a code span, and only those naming a text file. Offsets are
  UTF-8 bytes into the file's decoded text, and a path resolves against the
  file's own directory where a transcript's resolves against the session's.
  A file that is not UTF-8 and a preview carry none, and a server whose
  filesystem does not answer promptly MAY send none.
- A `uniji://media/` link to a host file is not widened: it still resolves only
  once the named session's transcript holds it, inside a root or not.
