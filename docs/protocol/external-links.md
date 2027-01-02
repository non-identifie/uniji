# External links

This page is optional. It says which spans of a message a server that writes
[external links](./transcript.md#external-links) marks as referring to another system,
and when. A server that writes none is conforming.

## When they are written

- A server MUST write an agent's message's external links once, when the turn that holds
  the message ends, before it records the `_sh.uniji/turn_end`, whether or not the turn
  names a file. A message still streaming carries none.
- A server MUST write a person's prompt's with the `user_message` it records. A client
  that drew the prompt before draws it again as that message says.
- A message another session sent, a thought and a tool call carry none.
- A server that stores its transcript ends a turn a restart cut off without them, and marks
  a message once: a rule it gains later marks the messages that follow.
- A server that reads its transcript back from another server's history MAY mark it again
  from its text each time, by the rules it has then. It marks the replies of a turn that has ended,
  and every prompt.

## Rules

A **rule** has a name, a pattern, and what a match is drawn as: a label and the name of a
mark. It recognises either or both of:

- **an address**: a whole `http` or `https` URL its pattern matches. The link's `url` is that
  address;
- **a key**: text such as `ABC-123`, which the rule makes a `url` from.

A server tries its rules in an order of its own. The first that matches a span has it, and
text one rule has is matched by no other. A rule whose label comes out empty has the span and
marks nothing. Which rules a server has is for its own
documentation to state. A `label` made from part of an address is percent-decoded, unless
that would put a control character or a change of direction in it. A server MUST NOT write
either in a `url` or a `label`: a reference that would hold one is not marked.

## What is read

The text is read as CommonMark with tables and strikethrough.

- **An address in prose** runs from its scheme to the first space or character no URL holds,
  less the punctuation that ends a sentence and any closing bracket it did not open.
  Emphasis that opens inside it, as in `/__init__.py`, is part of its spelling. An address
  part of which Markdown spells another way, by a backslash escape or an entity, is not marked.
- **An autolink**, `<https://…>`, is read without its `<` and `>`.
- **An inline link**, `[label](https://…)`, is read at its destination: the span covers the
  URL as the text spells it, and `url` is what Markdown reads there. Nothing in its label is read.
- **A key** is read in prose, and never inside an address, whether or not a rule matched it.

Nothing is read in a code span, a code block, HTML, an image, a reference link or the
definition it names.

A span that shares a byte with a [file link](./file-links.md) or a
[session mention](./session-links.md) the message carries is not marked.

## Bounds

A server reads at most the first 65,536 bytes of a message's text, and writes at most
256 external links on it, the first in its order. The rest of the message stays unmarked,
as does a span that runs past the bytes read.
