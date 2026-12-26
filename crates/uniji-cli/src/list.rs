//! `uniji agent-host list`: the sessions each adapter host holds, read from the hosts
//! themselves, so it answers while the daemon is down.

use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, bail};
use tokio::io::{AsyncWrite, AsyncWriteExt as _};
use uniji_adapter_host::attach::HostStatus;
use uniji_adapter_host::hosted;

use crate::document;

pub(crate) enum Reading {
    Answered {
        host: HostStatus,
        /// The program its command starts was replaced after it started.
        upgraded: bool,
    },
    Silent {
        socket: PathBuf,
    },
    /// A live host with no status socket: one started on another host wire version.
    Older {
        socket: PathBuf,
        pid: u32,
    },
}

/// The resident memory of `root` and every process below it, in KiB, from
/// `(pid, ppid, rss)` rows.
pub(crate) fn tree_rss_kib(table: &[(u32, u32, u64)], root: u32) -> u64 {
    let mut total = 0;
    let mut frontier = vec![root];
    while let Some(pid) = frontier.pop() {
        for &(child, parent, rss) in table {
            if child == pid {
                total += rss;
            }
            if parent == pid && child != pid {
                frontier.push(child);
            }
        }
    }
    total
}

pub(crate) fn render(readings: &[Reading], rss: &dyn Fn(u32) -> Option<u64>) -> String {
    if readings.is_empty() {
        return "No agent host is running.\n".to_string();
    }
    let mut rows: Vec<[String; 5]> = Vec::new();
    let mut hints = Vec::new();
    for reading in readings {
        match reading {
            Reading::Answered { host, upgraded } => {
                let name = format!("{}.{}", host.adapter, host.generation);
                let memory = rss(host.pid).map_or_else(
                    || "?".to_string(),
                    |kib| format!("{} MB", (kib + 512) / 1024),
                );
                let mut state = host_state(host);
                if *upgraded {
                    state.push_str(", agent upgraded");
                    hints.push(format!(
                        "{name} runs {} as it was before an upgrade: the next session to \
                         start or wake retires it, and it ends once the work it holds does.",
                        host.adapter
                    ));
                }
                let mut sessions = host.sessions.clone();
                if sessions.is_empty() {
                    sessions.push("(no session)".to_string());
                }
                for session in sessions {
                    rows.push([
                        session,
                        name.clone(),
                        format!("pid {}", host.pid),
                        memory.clone(),
                        state.clone(),
                    ]);
                }
                if !host.attached {
                    hints.push(format!(
                        "{name} is orphaned: start the daemon to re-attach it, \
                         or run `uniji agent-host stop {name}` to end it."
                    ));
                }
            }
            Reading::Older { socket, pid } => {
                let memory = rss(*pid).map_or_else(
                    || "?".to_string(),
                    |kib| format!("{} MB", (kib + 512) / 1024),
                );
                hints.push(format!(
                    "{}  pid {pid}  {memory}  speaks another host wire version; \
                     starting the daemon drains it",
                    stem(socket)
                ));
            }
            Reading::Silent { socket } => {
                let name = stem(socket);
                hints.push(format!("{name}  not answering"));
                hints.push(format!(
                    "{name} does not answer: run `uniji agent-host stop {name}` to clear it."
                ));
            }
        }
    }
    let mut widths = [0; 5];
    for row in &rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let mut out = String::new();
    for row in &rows {
        let cells: Vec<String> = row
            .iter()
            .zip(widths)
            .map(|(cell, width)| format!("{cell:width$}"))
            .collect();
        out.push_str(cells.join("  ").trim_end());
        out.push('\n');
    }
    for hint in hints {
        out.push_str(&hint);
        out.push('\n');
    }
    out
}

pub(crate) fn hosts_document(
    readings: &[Reading],
    rss: &dyn Fn(u32) -> Option<u64>,
) -> document::AdapterHostList {
    let hosts = readings
        .iter()
        .map(|reading| match reading {
            Reading::Answered { host, upgraded } => document::AdapterHost::Answered {
                name: format!("{}.{}", host.adapter, host.generation),
                adapter: host.adapter.clone(),
                generation: host.generation,
                pid: host.pid,
                attached: host.attached,
                idle_exit_in_secs: host.idle_exit_in_secs,
                sessions: host.sessions.clone(),
                memory_kib: rss(host.pid),
                agent_upgraded: *upgraded,
            },
            Reading::Silent { socket } => document::AdapterHost::Silent { name: stem(socket) },
            Reading::Older { socket, pid } => document::AdapterHost::Older {
                name: stem(socket),
                pid: *pid,
                memory_kib: rss(*pid),
            },
        })
        .collect();
    document::AdapterHostList { hosts }
}

fn host_state(host: &HostStatus) -> String {
    if host.attached {
        return "attached".to_string();
    }
    match host.idle_exit_in_secs {
        Some(secs) => format!("orphan, exits in {}", minutes(secs)),
        None => "orphan, waiting on a turn".to_string(),
    }
}

fn minutes(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else {
        format!("{}m{:02}s", secs / 60, secs % 60)
    }
}

/// The name `uniji agent-host list` prints and `uniji agent-host stop` takes.
pub(crate) fn stem(socket: &Path) -> String {
    socket
        .file_stem()
        .map(|stem| stem.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// `uniji agent-host list` over the hosts whose sockets sit in `hosts_dir`.
///
/// # Errors
///
/// When `hosts_dir` exists but cannot be read, or `out` cannot be written.
pub async fn run(hosts_dir: &Path, json: bool, out: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
    let readings = read_hosts(hosts_dir).await?;
    let table = process_table().await;
    let rss = |pid| table.as_ref().map(|table| tree_rss_kib(table, pid));
    let text = if json {
        document::render(&hosts_document(&readings, &rss))?
    } else {
        render(&readings, &rss)
    };
    out.write_all(text.as_bytes()).await?;
    out.flush().await?;
    Ok(())
}

/// `uniji agent-host stop`: ends every host under `hosts_dir`, or the one
/// whose socket stem is `name`.
pub(crate) async fn stop(
    hosts_dir: &Path,
    name: Option<&str>,
    out: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let sockets: Vec<PathBuf> = sockets_in(hosts_dir)?
        .into_iter()
        .filter(|socket| name.is_none_or(|name| stem(socket) == name))
        .collect();
    if let Some(name) = name
        && sockets.is_empty()
    {
        return Err(crate::exit::no_adapter_host(name));
    }
    let mut survivors = Vec::new();
    for socket in sockets {
        let name = stem(&socket);
        if hosted::stop_and_wait(&socket, hosted::STOP_GRACE).await {
            out.write_all(format!("stopped {name}\n").as_bytes())
                .await?;
        } else {
            survivors.push(name);
        }
    }
    out.flush().await?;
    if !survivors.is_empty() {
        bail!("still running: {}", survivors.join(", "));
    }
    Ok(())
}

fn sockets_in(hosts_dir: &Path) -> Result<Vec<PathBuf>> {
    hosted::host_sockets(hosts_dir)
        .with_context(|| format!("reading the adapter hosts in {}", hosts_dir.display()))
}

pub(crate) async fn read_hosts(hosts_dir: &Path) -> Result<Vec<Reading>> {
    let mut probes = tokio::task::JoinSet::new();
    for (order, socket) in sockets_in(hosts_dir)?.into_iter().enumerate() {
        probes.spawn(async move {
            let reading = match hosted::status(&socket).await {
                Ok(host) => Reading::Answered {
                    upgraded: uniji_daemon::adapter_upgrade::runs_an_older_adapter(
                        &host.command,
                        &socket,
                    ),
                    host,
                },
                Err(hosted::Unreachable::NoListener) => match hosted::live_pid(&socket) {
                    Some(pid) if !uniji_adapter_host::status_path(&socket).exists() => {
                        Reading::Older { socket, pid }
                    }
                    _ => Reading::Silent { socket },
                },
                Err(hosted::Unreachable::NoAnswer(_) | hosted::Unreachable::CannotConnect(_)) => {
                    Reading::Silent { socket }
                }
            };
            (order, reading)
        });
    }
    let mut readings: Vec<(usize, Reading)> = probes.join_all().await;
    readings.sort_by_key(|(order, _)| *order);
    Ok(readings.into_iter().map(|(_, reading)| reading).collect())
}

/// `None` when `ps` gives no table, so every memory reads as unknown.
async fn process_table() -> Option<Vec<(u32, u32, u64)>> {
    let output = tokio::process::Command::new("ps")
        .args(["-A", "-o", "pid=,ppid=,rss="])
        .output()
        .await
        .ok()
        .filter(|output| output.status.success())?;
    Some(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| {
                let mut fields = line.split_whitespace().map(str::parse::<u64>);
                let (Some(Ok(pid)), Some(Ok(parent)), Some(Ok(rss))) =
                    (fields.next(), fields.next(), fields.next())
                else {
                    return None;
                };
                Some((u32::try_from(pid).ok()?, u32::try_from(parent).ok()?, rss))
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host(adapter: &str, generation: u64, sessions: &[&str]) -> HostStatus {
        HostStatus {
            wire_version: 3,
            adapter: adapter.to_string(),
            generation,
            command: vec!["npx".to_string()],
            pid: 4242,
            attached: true,
            idle_exit_in_secs: None,
            sessions: sessions.iter().map(ToString::to_string).collect(),
            turns: Vec::new(),
            asking: Vec::new(),
        }
    }

    fn rss_312_mb() -> impl Fn(u32) -> Option<u64> {
        |_| Some(312 * 1024)
    }

    #[test]
    fn tree_rss_sums_descendants_only() {
        let table = [(10, 1, 100), (11, 10, 50), (12, 11, 25), (13, 1, 999)];
        assert_eq!(tree_rss_kib(&table, 10), 175);
    }

    #[test]
    fn an_orphan_row_names_both_ways_out() {
        let orphan = HostStatus {
            attached: false,
            idle_exit_in_secs: Some(552),
            ..host("claude", 2, &["abc"])
        };
        let out = render(
            &[Reading::Answered {
                host: orphan,
                upgraded: false,
            }],
            &rss_312_mb(),
        );
        assert!(
            !out.contains("claude:2:abc"),
            "a rebound session keeps another id:
{out}"
        );
        for expected in [
            "abc  ",
            "claude.2",
            "pid 4242",
            "312 MB",
            "orphan, exits in 9m12s",
            "start the daemon to re-attach it",
            "uniji agent-host stop claude.2",
        ] {
            assert!(out.contains(expected), "{expected:?} missing from:\n{out}");
        }
    }

    #[test]
    fn an_orphan_holding_a_turn_waits_on_it() {
        let orphan = HostStatus {
            attached: false,
            ..host("claude", 2, &["abc"])
        };
        let out = render(
            &[Reading::Answered {
                host: orphan,
                upgraded: false,
            }],
            &rss_312_mb(),
        );
        assert!(out.contains("orphan, waiting on a turn"), "{out}");
    }

    #[test]
    fn an_attached_host_gets_no_hint() {
        let out = render(
            &[Reading::Answered {
                host: host("claude", 4, &["a", "b"]),
                upgraded: false,
            }],
            &rss_312_mb(),
        );
        assert!(out.starts_with("a  "), "{out}");
        assert!(
            out.contains(
                "
b  "
            ),
            "{out}"
        );
        assert!(out.contains("attached"), "{out}");
        assert!(!out.contains("agent-host stop"), "{out}");
    }

    #[test]
    fn an_empty_host_gets_one_row() {
        let out = render(
            &[Reading::Answered {
                host: host("codex", 1, &[]),
                upgraded: false,
            }],
            &|_| None,
        );
        assert_eq!(out.lines().count(), 1, "{out}");
        assert!(out.contains("(no session)"), "{out}");
        assert!(out.contains("codex.1"), "{out}");
        assert!(out.contains(" ? "), "{out}");
    }

    #[test]
    fn a_host_whose_agent_was_upgraded_says_so() {
        let upgraded = Reading::Answered {
            host: host("claude-acp", 250, &["a"]),
            upgraded: true,
        };
        let out = render(&[upgraded], &rss_312_mb());
        assert!(out.contains("attached, agent upgraded"), "{out}");
        assert!(
            out.contains("claude-acp.250 runs claude-acp as it was before an upgrade"),
            "{out}"
        );
        let unchanged = render(
            &[Reading::Answered {
                host: host("claude-acp", 251, &["b"]),
                upgraded: false,
            }],
            &rss_312_mb(),
        );
        assert!(!unchanged.contains("upgrade"), "{unchanged}");
    }

    #[test]
    fn a_silent_socket_reads_not_answering() {
        let silent = Reading::Silent {
            socket: PathBuf::from("/h/claude.7.sock"),
        };
        let out = render(&[silent], &rss_312_mb());
        assert!(out.contains("claude.7  not answering"), "{out}");
        assert!(out.contains("uniji agent-host stop claude.7"), "{out}");
    }

    #[test]
    fn a_host_without_a_status_socket_reads_as_another_version() {
        let older = Reading::Older {
            socket: PathBuf::from("/h/claude-acp.244.sock"),
            pid: 977,
        };
        let out = render(&[older], &rss_312_mb());
        assert!(out.contains("claude-acp.244"), "{out}");
        assert!(out.contains("pid 977"), "{out}");
        assert!(out.contains("312 MB"), "{out}");
        assert!(out.contains("another host wire version"), "{out}");
        assert!(out.contains("starting the daemon drains it"), "{out}");
        assert!(!out.contains("not answering"), "{out}");
    }

    #[test]
    fn no_socket_says_none_is_running() {
        assert_eq!(render(&[], &rss_312_mb()), "No agent host is running.\n");
    }

    #[tokio::test]
    async fn a_hosts_directory_that_does_not_exist_holds_no_host() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        stop(&hosts, None, &mut Vec::new())
            .await
            .expect("nothing to stop");
        let mut out = Vec::new();
        run(&hosts, false, &mut out).await.expect("nothing to list");
        assert_eq!(out, b"No agent host is running.\n");
    }

    #[tokio::test]
    async fn an_unreadable_hosts_directory_fails_rather_than_reading_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hosts = dir.path().join("hosts");
        std::fs::write(&hosts, "").expect("a file where the directory goes");

        let stopped = stop(&hosts, None, &mut Vec::new())
            .await
            .expect_err("nothing was stopped");
        assert!(
            format!("{stopped:#}").contains("reading the adapter hosts"),
            "{stopped:#}"
        );
        let listed = run(&hosts, false, &mut Vec::new())
            .await
            .expect_err("nothing was read");
        assert!(
            format!("{listed:#}").contains("reading the adapter hosts"),
            "{listed:#}"
        );
    }
}
