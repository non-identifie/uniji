# Session links

This page is optional. It says which spans of an agent's message a server that
writes [session mentions](./transcript.md#session-mentions) marks as naming
another session, and when. A server that writes none is conforming.

## When they are written

- A server MUST write a message's mentions once, when the turn that holds the
  message ends, before it records the `_sh.uniji/turn_end`. A message still
  streaming carries none.
- A turn a restart cut off is ended without them.
- A mention holds as of the end of the turn: a session deleted later stays
  marked.

## Candidates

A **candidate** is a token in the message's text that spells a session's id:

- **whole**, as the server lists it (`agent:1:6929db03-c47b-4edf-9952-186432e45a0c`);
- as its **UUID**, the part after the last `:`, when that part is a UUID;
- as the UUID's **first eight** hexadecimal digits, alone or after what the id
  holds before its UUID (`agent:1:`).

Letters are read in either case. Each MAY follow `uniji:`, and a short one MAY be
followed by `…` that no letter or digit follows. Both are inside the span.

A token is a whole run of ASCII letters, digits and `_-.:/#@%?=&~+`, less any
`.`, `:` and `?` at its end. A URL or a path is one run, so an id inside one is
not a candidate.

The text is read as CommonMark with tables and strikethrough. A candidate is read
in prose, or as the whole content of an inline code span on one line, spaces at
either end set aside. It is not read in a code block, a code span that holds more, HTML, a link's
or an image's text or destination, or another
[form the server reads as a file link](./file-links.md#candidates). So a mention and
a link [on a URL](./file-links.md#a-span-on-a-url) never cover the same text.

## Matching

A candidate is marked when exactly one session the server lists, active or
archived, has that id, UUID or first eight digits, and it is not the session the
message is in. Any other candidate is left as text.

The span is the token. In a code span it is the content without the spaces.
