# uniji-tui

The Uniji terminal client: a full-screen client of a Uniji daemon, drawn with
Ratatui on crossterm. It is being built in slices: so far its shell (the screen,
the keys and the terminal's floor), the session list, the new session's picker,
the open session's transcript, the composer that sends a prompt into it, steers
it into a running turn or queues it behind one, the cancel that stops a turn,
the card that answers a permission or a question, and the menus of the agent's
commands and skills.

`run` takes the terminal, reaches the instance's own daemon over its Unix socket,
starting one when nothing listens, and every backend the configuration file
declares, and draws until the person leaves.

- **The screen.** The alternate screen in raw mode, given back on exit, on an
  error, on a panic and on a signal that ends the process. Mouse capture stays
  off until the palette turns it on, so the terminal selects what is on screen.
- **The floor.** The client draws from 60 columns by 16 rows, and under that
  says the window is too small.
- **Probes.** What the terminal can do is asked of the terminal and never read
  from `TERM`: 24-bit colour, then the 256-colour palette, then the sixteen ANSI
  colours; synchronized output; the kitty keyboard protocol; clipboard access
  over OSC 52; OSC 8 hyperlinks. `NO_COLOR` is honoured, and every state is
  still a word.
- **Keys.** `keymap::KEYMAP` is the one table of chords. Each is a shortcut to an
  action the palette lists by name, so a chord a terminal cannot send costs only
  the shortcut, and is left out of the footer's hints. The table is provisional.
- **Several backends.** `Client` holds `uniji-client`'s merge of backends: the
  instance's own daemon, as `local`, then each declared backend that is neither
  off nor without a credential. The binary hands in a connector per backend
  kind, and a backend of a kind none serves is a down link naming the kind. A
  down link is named under the list's header, the backends left out are named in
  the new session's picker, and `Backends::narrowed_to` narrows the list to one
  backend without changing what is connected to.
- **The session list.** `sessions` files what the merge reads into
  the list's sections: *Pinned*, *Needs you*, *Working*, *Unread*, *Idle* and
  *Parked*, each most recent first. A search narrows it by title and working
  directory, and the archive is a last section, listed when asked for.
- **The panes.** The list and one transcript sit side by side from 107 columns,
  and one of them takes the window under that.
- **A new session.** `new_session` is the picker a session's choices are made
  in: the backend, the backend's agents, the directory, started in the one the
  client was started in, and a worktree where the backend advertises one. Enter
  takes them to a draft, and the first prompt sent from it is a start: a
  `Starting` row of the session list until `session/new` is answered, which
  then opens as the session it made, or stays as `not started` with its reason.
- **The composer.** A `Draft` per session, written under the transcript. A
  letter typed is the draft's wherever the list or the transcript has the
  front, Enter sends it as a prompt, and `@` completes a path from the
  session's directory, as its backend lists it. One action hands the draft to
  `$VISUAL` or `$EDITOR`, and a pasted line end is text and never a send.
  While a turn runs, Enter steers the draft into it where the session serves
  steering, and queues it until the turn ends otherwise. Cancelling the turn
  leaves the draft and takes a queued prompt back into it. A `/` lists the
  agent's commands, and a `$` its skills, each written into the draft as
  prompt text.
- **The transcript.** Opening a session asks the merge for its transcript, which
  is decoded one entry at a time: an entry the client cannot read is a row that
  says so. `transcript::Level` sets how much of each turn shows, from a closed
  fold to every call opened. Prose holds to a measure of 88 cells once the pane
  is 100 wide, and a code block, a file read, a diff and a table take the pane's
  width. A call's row leads with a plain mark of one cell. The window scrolls by
  key, and holds its place while a turn streams under it. A search moves the
  window from hit to hit, a cursor rests on a prompt or a block, a block is
  copied over OSC 52 with the pager offered where the clipboard is out of reach,
  one key hands the whole transcript to `$PAGER`, and a file a call names is an
  OSC 8 link where the terminal draws one.
- **Fork and rewind.** With the cursor on a prompt, one action stages a rewind
  to before it and another a fork from it, each on a session whose backend
  advertises it. The prompt's text waits in the composer: Enter rewinds and
  sends it again, edited or not, and a fork opens as a new session holding it.
- **The render recipe.** The `snapshots` example draws every session of a
  backend as text, at each level and at 80, 120 and 160 columns, for review.

`Shell` is the state a key changes and a frame draws. It holds no terminal and no
connection, so it draws into any Ratatui backend.

## Stability

The Rust API carries no stability promise: a release may change a type, a
function or a module.

## Licence

Licensed under either of the Apache License, Version 2.0 or the MIT licence,
at your option.
