# Session references

`_sh.uniji/session/references` answers what a session's transcript names or holds, as one
list with one entry for each thing: a link to another system, another session, a file, a file
the agent handed over. A client holds only the pages of a transcript it loaded, so the
server, which has the whole of it, builds the list. Every client then lists the same things.

ACP has no counterpart.

## Capability

A server that serves `_sh.uniji/session/references` MUST advertise `sh.uniji/references` in
`capabilities.session._meta`
([initialization.md](./initialization.md#the-servers-capabilities)). A client that finds it
absent MUST NOT call the method, and offers no list. A server that cannot read a session's
whole transcript MUST NOT advertise it.

A server that relays others passes the request to the server that holds the session, whose
own capability decides ([servers.md](./servers.md#capabilities)).

## `_sh.uniji/session/references`

```json
{"jsonrpc": "2.0", "id": 22, "method": "_sh.uniji/session/references",
 "params": {"sessionId": "7"}}
```

```json
{"jsonrpc": "2.0", "id": 22, "result": {
  "revision": "r1",
  "references": [
    {"kind": "external_link", "label": "app#7", "glyph": "github",
     "uri": "https://github.com/acme/app/pull/7", "entryId": 41, "at": 1765000004000},
    {"kind": "attached_file", "label": "chart.png", "uri": "uniji://media/3f9a…",
     "path": "/work/app/out/chart.png", "mimeType": "image/png", "size": 2048,
     "entryId": 38, "at": 1765000003000},
    {"kind": "file", "label": "lib.rs", "uri": "uniji://file/work/app/src/lib.rs",
     "path": "/work/app/src/lib.rs", "line": 12, "entryId": 30, "at": 1765000002000},
    {"kind": "session", "label": "Release notes", "sessionId": "9",
     "entryId": 12, "at": 1765000001000}
  ]
}}
```

| `_sh.uniji/session/references` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | | The session whose references are listed |
| `check` | params | string | absent: send the list | a `revision` | [Whether an earlier answer is out of date](#an-answer-out-of-date) |
| `revision` | result | string | required | opaque | Names this answer, for a later `check` |
| `outdated` | result | boolean | absent: no `check` was sent | | Whether the list has changed since the `check` |
| `references` | result | array of objects | absent: a `check` was sent | [500](#bounds) | [The references](#a-reference), the last named first; one whose time is not known comes last |
| `truncated` | result | boolean | `false` | | The oldest mentions [were left out](#bounds) |

A session that names nothing answers an empty `references`. A request naming a session the
server does not list is refused with `RESOURCE_NOT_FOUND` ([errors.md](./errors.md)), and one whose transcript cannot be read with
`INTERNAL_ERROR` (-32603), never answered as empty. A
[sub-agent's session](./session-state.md) is answered from its own transcript.

A server MUST NOT hold up the connection's other requests while it reads a transcript, so its
answer MAY come after those of later requests.

## A reference

| Member | Type | Absent | |
| --- | --- | --- | --- |
| `kind` | string | never | [What it is](#kinds) |
| `label` | string | never | The words to draw it by |
| `glyph` | string | none is known | The name of the mark to draw beside it, as an [external link](./transcript.md#external-links)'s |
| `uri` | string | it has no address | Its address: of a web page, or of a file as a [file link](./transcript.md#file-links) or a [`resource_link`](./transcript.md#media) has it |
| `sessionId` | string | not a session | The session it is |
| `path` | string | not a file, or not known | A file's absolute path |
| `line` | integer | none was named | The 1-based line a file was last named at |
| `mimeType` | string | not read | A file's type |
| `size` | integer | not known | An attached file's bytes |
| `entryId` | integer | no entry names it | The transcript entry that last named it or that holds it |
| `at` | integer | no entry names it, or not known | When that was, in milliseconds since the epoch |
| `_meta` | object | nothing more is said | What an extension of the server says of it |

### Kinds

| `kind` | What it is | Its `label` |
| --- | --- | --- |
| `external_link` | A web address in a prompt or an agent's message, or what a [rule](./external-links.md#rules) makes an address from | The rule's label, or [the address's host](#an-address-no-rule-knows) |
| `session` | A session an agent's message [names](./transcript.md#session-mentions) | Its title, or its id once it is gone |
| `file` | A file an agent's message [names](./transcript.md#file-links) | Its name |
| `attached_file` | A file an agent's message holds as a [`resource_link`](./transcript.md#media) | Its name |

A server's extension MAY add a kind of its own, which its own documentation specifies, as the
plugin surface does [an item](../plugin-protocol.md#among-a-sessions-references). A client
MUST leave out a reference whose `kind` it does not know.

## What is read

A server reads the prompts and the agent's messages, and nothing else: no thought, no tool
call, no message another session sent, and no sub-agent's message, which its own session has.

- **What a message is marked with is listed**, so each kind follows the rules it is marked by:
  a path or a session in a code span is listed ([file-links.md](./file-links.md),
  [session-links.md](./session-links.md)), and an address or a key in one is not
  ([external-links.md](./external-links.md#what-is-read)). Nothing in a code block is.
- **An address the message carries no mark for is listed too**, read by the same rules. The
  [bounds](./external-links.md#bounds) of one message hold for these addresses by themselves. The server tries the rules every message of
  its own is marked with, so a message older than a rule is listed as that rule draws it. It
  MAY leave out rules that could keep the answer waiting. The list never changes a message.
- **An address in a message still being written** MAY be left out until the turn ends, since
  its end may be missing.

### An address no rule knows

It is listed under its host and port, without the user name or password an address may
hold, and with no `glyph`. So is one that a rule claims and draws as nothing. One whose port is no
number is left out: that may be part of a password.

## One entry for each thing

An entry is where a thing was last named: `entryId`, `at` and `line` are that mention's.

- **Two addresses are one** when they are the same with the part after `#` set aside, and the
  case of their scheme and host. The `uri` is the last mention's, whole. A mention no rule
  knows takes the label and glyph of an earlier one that has them.
- **Two mentions of a file are one**, whatever their lines, by the file's path.
- **An attached file stands for the mentions of the same file**, and keeps its own `uri`. A
  server that does not know where an attached file was copied from lists both.
- **What an extension adds stands for a link with its address**, and takes the link's last
  mention. When the extension no longer adds it, the link is listed again.

## Bounds

A server lists at most 500 entries. Past them it leaves out the oldest mentions first, and
`truncated` is `true`. What an extension adds and attached files are never left out, even
where they are more than 500 alone.

## An answer out of date

The server sends no event when the list changes. A client that shows one sends its `revision`
back as `check` when it has reason to, such as the end of a turn. The answer carries
`outdated` and the `revision` as it is now, and no `references`.

A `revision` is good for as long as the client keeps it, a restart of the server included. One
the server never issued is out of date.
