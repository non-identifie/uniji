# File links

This page is optional. It says which paths and URLs in an agent's message a
server that marks file links marks, and when. The shape of a link, and what a
client does with one, are [transcript.md § File links](./transcript.md#file-links).
No capability announces it: a link is an addition a client that reads none can
ignore ([extensibility.md](./extensibility.md)). A server that marks none
writes no links, and a client detects none itself.

## When links are written

- A server MUST write a message's links once, when the turn that holds the
  message ends, before it records the `_sh.uniji/turn_end`. A message still streaming
  carries none, because a chunk can end in the middle of a path.
- A turn a restart cut off is ended without links.
- A server bounds how long it waits for its filesystem. Past that, it records
  the `_sh.uniji/turn_end` with the links it has resolved by then.
- Links hold as of the end of the turn: a file removed later still links, and
  a `_sh.uniji/file/fetch` of it is refused as for any other absent file.
- Only an `agent_message` is linked.
- A tool call's locations are resolved by the same rules, when the same turn
  ends ([tool-calls.md § A location's address](./tool-calls.md#a-locations-address)).

## Candidates

A **candidate** is a piece of the message's text that may name a file. Two
forms are read, anywhere in the text outside a fenced code block:

- **A code span.** The whole content of an inline code span, opened and closed
  by backtick runs of the same length, with the spaces at either end of its
  content trimmed. The span the link covers is the token, read below.
- **A Markdown link.** `[label](destination)`, where the label is not empty
  and holds no `[`, and the destination holds no whitespace and no `(`. The destination
  is the token; the span the link covers is the label. An image,
  `![label](destination)`, is not a candidate. Nor is any other link form, such
  as a link with a title or a reference link, and nothing in any link's text is
  read as a candidate of its own. A `[` escaped
  by a backslash opens no link.

A server MAY read other forms, which its own documentation states: a link syntax
its files use among themselves, or a URL that names a file on its host
([A span on a URL](#a-span-on-a-url)). A bare path in prose is not a candidate.

A **fenced code block** opens on a line that, once leading whitespace and any
`>` quote markers are set aside, starts with a run of at least three
backticks, whose rest holds no backtick, or at least three tildes. It closes on
a line holding nothing but a run of the same character at least as long as the
opening one. Nothing inside it is a candidate.

### Reading a token

A code span's content and a Markdown link's destination are read the same
way, in order:

1. **A fragment.** A Markdown link's destination is cut at its first `#`. What
   follows, percent-decoded and trimmed, is the link's `heading` when it is not
   empty; the rest is read below. A code span keeps a `#` it holds.
2. **Trailing punctuation.** Any run of `.`, `,`, `;`, `!`, `?` and `…` at the
   end is stripped, and is not part of the span.
3. **Suffixes.** Up to two suffixes of the form `:N`, where `N` is one or more
   ASCII digits, are taken off the end. The first after the path is its
   `line`; the second, a column, is dropped. A suffix of `:0` names no line.
   The suffixes stay inside the span.
4. **The path.** What remains is a candidate if it is a path or a file name,
   and nothing otherwise:
   - a **path** splits on `/` into at least two parts, its first part empty
     (an absolute path), `~`, or a segment, and every later part a segment;
   - a **segment** is one or more ASCII letters, digits, `.`, `_`, `@`, `+`
     and `-`;
   - a **file name** is a stem of one or more ASCII letters, digits, `.`, `_`
     and `-`, ending in a letter, a digit, `_` or `-`, then a `.`, then an
     extension of 1 to 10 ASCII letters and digits whose first is a letter.

So `crates/x/fold.rs:42:7.` reads as the path `crates/x/fold.rs` at line 42,
its span covering `crates/x/fold.rs:42:7`; `README.md` is a file name; and
`v1.2` and `a/` are not candidates. `[setup](notes/setup.md#install-steps)` reads as
the path `notes/setup.md` with the heading `install-steps`, its span covering `setup`.

## Resolving a candidate

A server MUST keep only a candidate that resolves, against the directory
the session's agent runs in when relative and the server host's home directory when it
starts with `~/`, to a regular file inside a
[browsable root](./directories.md#browsable-roots), whatever its size: a file over
the fetch limit links, and a `_sh.uniji/file/fetch` of it is refused as too large. Any
other candidate gets no link, and nothing says why.

The file's type is read from its first bytes, never from its name:

- a text type, when the bytes read as UTF-8 without a NUL byte, whatever
  signature they start with or hold: `text/markdown` for a `.md` file,
  `text/plain` for any other;
- else a type a known signature names, such as `image/png`, `video/mp4`,
  `audio/mp4` or `application/pdf`;
- else `application/octet-stream`.

A text file's link `uri` is its `uniji://file/` address, of its canonical
path ([files.md](./files.md#reading-a-file-in-a-browsable-root)), and it carries no
`mimeType`. Any other file's link `uri` is a `uniji://media/` address for the file
on the host, and its `mimeType` is the type read. That address resolves only in the
session whose transcript links it ([files.md](./files.md#fetching-a-file)), as an
agent's `resource_link` to a host file does.

A form a server reads beyond the two above MAY resolve the name it holds by a rule
of its own, such as a lookup by name below a directory. The file it comes to MUST
pass the same test.

## A span on a URL

```json
{
  "sessionUpdate": "agent_message",
  "messageId": "msg_6",
  "content": [{ "type": "text", "text": "See [the setup](notes://open?note=Setup)." }],
  "_meta": { "sh.uniji/message": { "links": [
    { "start": 16, "end": 39, "uri": "uniji://file/srv/notes/Setup.md" }
  ] } }
}
```

An agent can link a file by a URL that a client cannot resolve, because the file is
on the server's host. A server that can resolve it MAY set a link on the URL.

- The span covers the URL as the text spells it and nothing around it: the
  destination of an inline Markdown link or of a link reference definition, or an
  autolink's URL, without the `<` and `>` around either.
- The file MUST pass the test of any other candidate. A URL that resolves to no
  such file gets no link and stays as it is.
- A client draws the link the Markdown holds, with its label. Where a person follows
  a URL a span sits on, the client MUST open the link's `uri` in its place, unless
  the person chose to open such URLs elsewhere.
- A client MUST compare the URLs as Markdown reads a destination, a backslash escape
  or an entity standing for the character it names.
- Which URLs a server resolves is for its own documentation to state.
