# Changelog

## Unreleased

- The adapter host leaves `uniji-daemon` for a crate of its own: the host's stages
  (`run`), its handshake (`attach`), and the daemon's side of reaching a host (`hosted`,
  `host_ack`). `hosted::launch_host` takes the redaction a failed launch's stderr passes
  through, and
  `hosted::stop_host_taking_log` stops a host and returns its log's last lines.
- `hosted::live_pid` is gone (**breaking**).
