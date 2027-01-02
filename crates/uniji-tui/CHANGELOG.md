# Changelog

## Unreleased

- A question's answer the form does not take is held with the reason: out of its bounds, too long or
  short, of the wrong format, or too few or too many choices. `nan` is no number.
- A turn a restart cut off reads `cancelled`; the `interrupted` stop line is gone.
- `run`: takes the terminal, reaches the instance's own daemon over its Unix
  socket link and draws the shell until the person leaves. The terminal is given
  back on exit, on an error, on a panic and on a signal that ends the process.
- `Shell`: the state a key changes and a frame draws. Under 60 columns by 16 rows
  it says the window is too small.
- `Capabilities`: what the terminal answered to the probes for colour depth,
  synchronized output and the kitty keyboard protocol, with `NO_COLOR` honoured.
  A key typed while the probes wait reaches the shell.
- `keymap::KEYMAP`: the one table of chords, provisional, each a shortcut to an
  `Action` the palette lists by name. The footer hints only the chords the
  terminal can send.
- `Client::reaching_only` reaches one server and no local daemon, and `run` takes the future
  that connects its `Client`. `Backends::narrowed_to` and `Reading::narrowed` are gone
  (**breaking**).
- A local daemon running other agents than the configuration declares is reached, and the list
  says so: `Reading::unapplied`.
- `Client`: a shell and the merge of the backends it reads, which so far holds
  the local daemon alone, as `LOCAL`. `Client::changed` returns once the merge
  has changed.
- `sessions`: what the merge reads, filed into the session list's sections and
  narrowed by a query. `Shell::read` takes a `sessions::Reading`, and
  `Shell::sections`, `selected` and `open` say what the list draws.
- The session list: every section in Recency's order, a search, and the archive
  as a last section. The list and one transcript sit side by side from 107
  columns, and one pane takes the window under that. A down link is named under
  the list's header, and its rows stay as last known.
- `new_session`: the picker `Action::NewSession` opens, on a provisional chord, with the backend, its agents by
  label, the directory the client was started in and a worktree where the backend
  advertises one. `Client::press` sends the `session/new` it asks for, and the
  session it makes opens. The footer hints as many chords as fit whole.
- `keymap::Action` gains `Search`, `Archive` and `Sessions`, each with a
  provisional chord.
- `Shell::link`, `Shell::link_down`, `LinkState` and `Client::link_closed` are
  gone: the shell reads its links' state from the merge.
- Archive, restore, delete and rename on a row of the session list:
  `keymap::Action` gains `RenameSession`, `ArchiveSession`, `RestoreSession` and
  `DeleteSession`, palette-only and offered by `Shell::offers` where the row's
  backend serves them. Delete is offered on an archived row only. The shell
  queues a `Request` that `Client::press` sends to the row's backend.
- `Palette::matches` and `Palette::selected` take the actions the shell offers.
- `sessions::Reading` carries which rows their backend archives and deletes.
- Several backends: `Client::reaching` and `run` take a `Backends`, the declared
  backends and the connectors the binary hands in, and merge each one that is
  neither off nor without a credential after the local daemon. A backend is
  dialled once the local daemon is reached, so a slow one holds back nothing, and
  a kind no connector serves is a down link naming the kind. `Client::connect`
  still reaches the local daemon alone.
- `Backends::narrowed_to` narrows what the shell reads to one backend, through
  `sessions::Reading::narrowed`, and `Backends::start_on` is where the new
  session's picker opens. `Shell::starting_on`, `Shell::leaving_out` and
  `Shell::left_out` carry them, and the picker names the backends left out.
- The transcript: an opened session is read through the merge, one entry at a
  time, and an entry the client cannot read is a row that says so. Prose holds
  to a measure of 88 cells once the pane is 100 wide, and a code block, a file
  read, a diff and a table take the pane's width. A call's row leads with a
  plain mark. The window scrolls by key and holds its place while a turn
  streams, and a transcript read at the front is marked read.
- `transcript::Level`: how much of each turn shows, *Minimal*, *Extended*,
  *Detailed* and *Full*. `keymap::Action` gains `Level`, with a provisional
  chord, and `Action::pane`: the footer hints an action that acts on one pane
  only while that pane is at the front.
- `Client::over`: a client of backends already reached, whatever links carry
  them. `Shell` gains `read_open`, `transcript`, `level`, `follows`, `resize`,
  `ticking`, `transcript_window` and `transcript_text`.
- The session list's headline is read as inline Markdown: a code span is drawn
  without its backticks.
- The `snapshots` example draws every session of a backend as text, at each
  level and at 80, 120 and 160 columns.
- Usage: `Action::Usage`, offered only while a backend reports an account worth
  drawing, opens a view of a card per account with its windows, pace, resets and
  balances. `sessions::Reading::accounts` carries what the merge reads, and
  `Shell::showing_usage` says whether the view is open.
- The composer: `Draft` is what is written and not sent yet, kept per session
  and drawn under the transcript. A letter typed is the draft's, with the list
  or the transcript at the front; Enter sends it as `session/prompt`, echoed
  until the transcript holds it, and a refused prompt comes back into the
  draft. While a turn runs the draft is kept: nothing is queued or steered yet.
  `Shell` gains `draft`, `said`, `sending`, `sent` and `paste`, and `Request`
  gains `Prompt`.
- `@` paths: an `@` that starts a word lists the session's directory with
  `_sh.uniji/directory/list`, on a backend that advertises it. `Completion` is the
  list, `Shell::completion` and `Shell::listed` carry it, `Request` gains
  `List`, and `sessions::Reading` gains `browsable`.
- `keymap::Action` gains `EditDraft`, on Control with `G`: the draft is handed
  to `$VISUAL`, else `$EDITOR`, else `vi`, and what it saves is the draft.
  `Shell::take_edit` and `Client::edited` carry it. The terminal is asked to
  bracket a paste, and `Client::paste` takes one.
- **Changed**: the picker's Enter no longer sends `session/new`. It takes the
  choices to the new session's draft, and the first prompt sent from it makes a
  start: `Starting`, a row of the session list reading `starting · <prompt>` or
  `not started · <reason>`, listed by `Shell::starts`. `Action::RecoverStart`
  takes a refused one back into the draft. `new_session::NewSession::starting`
  is gone, and `Shell::drafting_a_session` says a new session is drafted.
- Marks: `Marks`, the set a frame draws, plain or extended Nerd Font symbols, one
  cell each in either set. `Capabilities::marks` holds what the terminal's
  XTVERSION reply makes `auto` pick, Ghostty and WezTerm alone taking the
  extended set, and `Capabilities::picking` applies `[terminal] glyphs`. `run`
  takes the `Glyphs` the file sets.
- Reading the transcript: `keymap::Action` gains `SearchTranscript` (Control
  with `S`), whose field moves the window from hit to hit, read with
  `Shell::finding` and `Shell::found`; `BlockAbove` and `BlockBelow` (Control
  with `U` and `D`), a cursor resting on a prompt, a message or a marked row,
  read with `Shell::under_cursor`; `CopyBlock` (Control with `Y`), written over
  OSC 52 and handed back with `Shell::take_copy` and `Shell::copied`; `Pager`
  (Control with `E`), the whole transcript handed to `$PAGER`, else `less`,
  through `Shell::take_page` and `Shell::paged`; and `MouseCapture`, from the
  palette, after which `Shell::wheel` scrolls. A file a call names is an OSC 8
  link on the local daemon's sessions.
- **Changed**: `Capabilities` gains `clipboard`, read from the device
  attributes, and `hyperlinks`, read from two cursor position reports either
  side of an OSC 8 link. The terminal report says both.
- References: a prompt's or a reply's external link is drawn by its label, an OSC 8 link to
  its address, or the label then the address where the terminal takes none.
  `Shell::hyperlinking` says which, so a scroll counts the lines a frame draws.
- Permissions and questions: the open session's pending asks dock as a card over
  the composer, oldest first. Tab and Shift-Tab choose one of its items and Enter
  picks it, so the draft keeps the keyboard. A permission is answered with the
  option picked; a question pages one property at a time, takes the draft as a
  typed answer, and is answered by Submit or Dismiss. A send under a pending
  question declines it, and the prompt goes once the turn ends. `Shell` gains
  `read_asks`, `asks`, `docked` and `replied`, `Request` gains `AnswerPermission`
  and `AnswerQuestion`, and `Reply` is how a question is answered.
- Reconnect: `Client::reaching` dials each backend again on its own once its link
  is lost, the local daemon included, and starts a local daemon only in place of
  one it started. The list's header reads `Reconnecting to desk…` in the
  secondary role, and a refused link keeps its failure line. No backend is asked
  to shut down. `sessions::Down` is gone, and `Reading::down` holds
  `uniji_client::merge::Missing` (**breaking**).
- Cancel, steer and queue: a send while a turn runs is steered into it where the
  session serves steering, and queued behind it otherwise, one queued prompt
  drawn over the draft and sent once the turn ends. A reply under a question is
  steered once its decline is answered. `keymap::Action` gains `CancelTurn`
  (Control with `X`), which leaves the draft and takes a queued prompt back into
  it, and `TakeBackQueued` (Control with `B`). The footer hints only the actions
  the shell offers. `Request` gains `Steer` and `Cancel`, and `Shell` gains
  `queued`, `steered` and `cancelled`.
- Mode, model and thinking level: `Action::Mode`, `Action::Model` and
  `Action::ThinkingLevel`, offered in the palette while the open session declares
  a select of that category with a choice to make, each open a chooser of the
  option's choices and send `session/set_config_option` for the one picked. The
  footer ends with the open session's three names, which claim their room before
  the hints. `Shell` gains `read_options`, `controls`, `choosing` and
  `option_set`, and `Request` gains `SetOption`.
- Agent commands and skills: a `/` that starts a word opens a menu of the open
  session's commands over the composer, and a `$` a menu of its skills, each
  narrowed as it is typed. Tab or Enter writes the selected one into the draft
  as prompt text. `Shell` gains `read_commands` and `menu`, and `Menu` and
  `Offered` say what the menu lists.
- Background work: `Action::Background`, offered in the palette while the open
  session has background work to list, opens a view of each call that ran past
  its turn's end, running work first with its clock, then paused work, then
  finished work saying how it ended and how long it ran, under the server's
  count. A closed turn's fold ends in `N running` while the server counts work.
  `Shell` gains `showing_background`, and ticks while background work runs.
- Being told: the window is titled with the open session's title and how many
  sessions need their reader, through `Shell::window_title`, and its title is
  put back on leaving. A session that starts to need its reader rings the bell
  and raises an OSC 9 notification once per request, only while the terminal
  lacks focus: `Focus` is read from the terminal's focus reports, and one that
  sends none is told as though unfocused. `Client` gains `focus`, `notifying` and
  `take_rings`, and a `Ring` is what the terminal raises.
- **Changed**: `run` takes the `[terminal]` table rather than its `Glyphs`, and
  honours its `notifications`.
- Fork and rewind: `Action::Rewind` (Control with `R`) and `Action::Fork`
  (Control with `K`), each offered while the transcript's cursor rests on a
  typed prompt of a session that advertises it. Either puts the prompt's text in
  the composer over the draft, which Escape puts back. A rewind is sent on
  Enter, with the files where the session takes them back and the action again
  keeps them, and the text Enter took follows as a prompt. A fork that copies or
  summarises the chat is asked for at once and opens holding the text; one that
  carries the chat as text is made on Enter, with the text as its first prompt.
  `Request` gains `Rewind` and `Fork`, and `Shell` gains `rewound` and `forked`.
- `Capabilities` gains `background`, the `Ground` the terminal reported over
  OSC 11. A light ground draws a light scheme that reads at 4.5:1 or better;
  a terminal that does not answer, or reports a mid grey, is drawn in the
  sixteen ANSI colours.
- The Rust API carries no stability promise.
- A read-only mode, model or level is named and not offered.
- `Shell::steered` takes what refused a steer, as `NotSteered` (**breaking**). A steer pending
  when its turn is cancelled is the server's to run, and no longer comes back into the draft.
- A secret answer to a question is hidden: drawn as `*` while typed, `Answered, and hidden` once
  taken, and never sent as a prompt or handed to an editor. The draft waits aside meanwhile.
- A question that leaves while its secret is typed holds the session's composer until Esc, so the
  secret's last keys no longer land in the draft.
