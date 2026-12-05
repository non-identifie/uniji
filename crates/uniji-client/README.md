# uniji-client

Reaching a Uniji daemon from a client: finding or starting one, checking that a
daemon already listening runs the adapters the client asked for, completing the
`initialize` handshake, and writing requests onto the connection. The crate has
no interface of its own, so every client shares it.

`daemon::connect_or_spawn` is the entry point. It returns a `Connection` whose
handshake is done, with its reader, its `DaemonWriter` and the daemon's answer
to `initialize`. A daemon running other adapters than the client wants is
refused and left running, never stopped. The caller names what the handshake announces it as, so a binary reports
its own release rather than the crate's.

`merge::Merge` holds several backends' connections and merges their session
lists, by the rules every client follows: loaded once any backend has answered,
failed only when every one has, a down link's rows kept as last known, and a
capability offered only where its backend advertises it. A backend may be handed
to it still being dialled: it holds back no other, and a dial that fails is a
down link from the start. It also holds the one session a client has open:
`Merge::open` asks that session's backend for its transcript, and the merge
folds in what the backend pushes for it. `transcript::Transcript` reads a
transcript one entry at a time, so an entry that does not decode costs that
entry only.

`backends::Connectors` is how a client reaches the backends the configuration
file declares. The crate knows no translator: the binary hands in one connector
per backend kind, a function from a declared backend to a link, and a kind none
serves fails when it is dialled, naming the kind. `backends::uniji` is the
connector for `uniji` backends, and `backends::Declarations` sorts what the file
declares into what is connected to and what is left out.

## Stability

The Rust API carries no stability promise: a release may change a type, a
function or a module. The protocol it speaks is versioned on its own.

## Licence

Licensed under either of the Apache License, Version 2.0 or the MIT licence,
at your option.
