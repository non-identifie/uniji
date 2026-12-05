# uniji

The `uniji` binary: the daemon, the terminal client and the command line in one.
Nothing but the async runtime lives here; what the arguments mean is `uniji-cli`'s.

It links no daemon extension, and the translators that serve the Uniji protocol from
another backend are a binary of their own, which the public build leaves out.

## Stability

The Rust API carries no stability promise: the package is a binary, and a release
may change anything in it. What a release promises is the command line, as
`uniji docs` prints it.

## Licence

Licensed under either of the Apache License, Version 2.0 or the MIT licence,
at your option.
