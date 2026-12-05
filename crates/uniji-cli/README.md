# uniji-cli

The Uniji command line as a library: what the arguments of `uniji` mean, and which
client each one reaches. The `uniji` binary is this crate's `run` behind an async
runtime.

- **The verbs.** Bare `uniji` opens the terminal client, `uniji run` sends one prompt
  and prints the reply, `uniji daemon` runs the daemon, and the `session`, `device`,
  `config`, `adapter`, `backend` and `adapter-host` groups act on what the daemon
  holds. `uniji docs` prints every verb, its output and its exit codes as Markdown.
- **The exit codes.** `exit` names each kind of failure a script acts on and the code
  it ends the program with.
- **The seam.** `run_with` takes `Extras`: daemon extensions a build links and the
  verbs that serve them. `run` is the public build, with none.
- **The translators.** They are a binary of their own, `uniji-translator`, which the
  public build leaves out. A build that registers a translator's server kind reaches it: the terminal client starts
  it, found beside the running executable first and on `PATH` second.

## Stability

The Rust API carries no stability promise: a release may change a type, a
function or a module. What a release promises is the command line, as
`uniji docs` prints it.

## Licence

Licensed under either of the Apache License, Version 2.0 or the MIT licence,
at your option.
