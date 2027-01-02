//! Each backend's link redialled on its own: a lost one is said and its rows
//! stay as last known, the others read on, and nothing is shut down.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::bail;
use ratatui::layout::Size;
use tokio::net::UnixStream;
use tokio::sync::watch;

use uniji_client::backends::{Connectors, uniji};
use uniji_client::merge::LinkState;
use uniji_client::{Incoming, LineSink, LineSource, Link};
use uniji_config::BackendKind;
use uniji_protocol::daemon::method::SHUTDOWN;
use uniji_tui::{Backends, LOCAL, Shell};

use crate::backends::{Declared, listed, reaching, remote, remote_session};
use crate::daemon::{PLAIN, start_daemon};
use crate::support::{frame, settle};

/// A backend's links, taken down and brought back by the test: while it is
/// down a dial fails as a refused connection does, and every link made is cut.
#[derive(Clone)]
struct Switch {
    up: Arc<watch::Sender<bool>>,
    dials: Arc<AtomicUsize>,
    sent: Arc<Mutex<Vec<String>>>,
}

impl Switch {
    fn new() -> Self {
        Self {
            up: Arc::new(watch::channel(true).0),
            dials: Arc::default(),
            sent: Arc::default(),
        }
    }

    /// The `uniji` connector, through the switch.
    fn connectors(&self) -> Connectors {
        let switch = self.clone();
        Connectors::new().with(BackendKind::UNIJI, move |declared| {
            let switch = switch.clone();
            async move {
                switch.dials.fetch_add(1, Ordering::Relaxed);
                if !*switch.up.borrow() {
                    bail!("connection refused");
                }
                let link = uniji(declared).await?;
                Ok(Box::new(Switched {
                    link,
                    up: switch.up.subscribe(),
                    sent: Arc::clone(&switch.sent),
                }) as Box<dyn Link>)
            }
        })
    }

    fn down(&self) {
        self.up.send_replace(false);
    }

    fn up(&self) {
        self.up.send_replace(true);
    }

    fn dials(&self) -> usize {
        self.dials.load(Ordering::Relaxed)
    }

    fn sent(&self) -> Vec<String> {
        self.sent.lock().expect("the log is not poisoned").clone()
    }
}

struct Switched {
    link: Box<dyn Link>,
    up: watch::Receiver<bool>,
    sent: Arc<Mutex<Vec<String>>>,
}

impl Link for Switched {
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
        let (sink, source) = self.link.split();
        (
            Box::new(Noted {
                sink,
                sent: self.sent,
            }),
            Box::new(Cut {
                source,
                up: self.up,
            }),
        )
    }
}

#[derive(Debug)]
struct Noted {
    sink: Box<dyn LineSink>,
    sent: Arc<Mutex<Vec<String>>>,
}

impl LineSink for Noted {
    fn send_line<'a>(
        &'a mut self,
        line: &'a str,
    ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
        self.sent
            .lock()
            .expect("the log is not poisoned")
            .push(line.to_string());
        self.sink.send_line(line)
    }
}

#[derive(Debug)]
struct Cut {
    source: Box<dyn LineSource>,
    up: watch::Receiver<bool>,
}

impl LineSource for Cut {
    fn next_incoming(&mut self) -> Pin<Box<dyn Future<Output = Incoming> + Send + '_>> {
        Box::pin(async move {
            let mut up = self.up.clone();
            tokio::select! {
                incoming = self.source.next_incoming() => incoming,
                _ = up.wait_for(|up| !*up) => Incoming::Closed {
                    reason: Some("the backend restarted".to_string()),
                },
            }
        })
    }
}

fn reconnecting(shell: &Shell) -> Vec<String> {
    shell
        .reading()
        .down
        .iter()
        .filter(|down| down.link.is_redialled())
        .map(|down| down.backend.0.clone())
        .collect()
}

fn last_known(shell: &Shell) -> Vec<String> {
    shell
        .reading()
        .rows()
        .iter()
        .filter(|row| row.last_known)
        .map(|row| row.key.backend.0.clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_backend_comes_back() {
    let local = start_daemon().await;
    let desk = remote().await;
    let first = remote_session(&desk).await;
    let declared = Declared::new().uniji("desk", &desk);
    let switch = Switch::new();

    let mut client = reaching(
        &local,
        Backends {
            connectors: switch.connectors(),
            ..declared.backends()
        },
    )
    .await;
    settle(&mut client, |shell| shell.reading().rows().len() == 1).await;

    switch.down();
    settle(&mut client, |shell| reconnecting(shell) == ["desk"]).await;
    let second = remote_session(&desk).await;
    switch.up();
    settle(&mut client, |shell| {
        shell.reading().down.is_empty() && shell.reading().rows().len() == 2
    })
    .await;

    let shell = client.shell();
    assert_eq!(
        listed(shell),
        [("desk".to_string(), second), ("desk".to_string(), first)],
        "the list is read again on the new link, with what began while it was down"
    );
    assert_eq!(last_known(shell), [] as [&str; 0]);
    assert!(switch.dials() >= 2, "the backend was dialled again");
}

#[tokio::test(flavor = "multi_thread")]
async fn its_rows_stay_while_it_is_down() {
    let local = start_daemon().await;
    let here = local.session(PLAIN, "notes").await;
    let desk = remote().await;
    let there = remote_session(&desk).await;
    let declared = Declared::new().uniji("desk", &desk);
    let switch = Switch::new();

    let mut client = reaching(
        &local,
        Backends {
            connectors: switch.connectors(),
            ..declared.backends()
        },
    )
    .await;
    settle(&mut client, |shell| shell.reading().rows().len() == 2).await;

    switch.down();
    settle(&mut client, |shell| reconnecting(shell) == ["desk"]).await;
    let shell = client.shell();
    assert_eq!(
        listed(shell),
        [
            (LOCAL.to_string(), here.clone()),
            ("desk".to_string(), there.clone())
        ]
    );
    assert_eq!(
        last_known(shell),
        ["desk"],
        "only the lost link's rows are what was last known"
    );
    let [down] = shell.reading().down.as_slice() else {
        panic!("one link is down: {:?}", shell.reading().down);
    };
    assert!(down.link.is_redialled(), "a lost link is dialled again");
    let drawn = frame(shell, Size::new(80, 24));
    assert_eq!(drawn[1].trim_end(), " Reconnecting to desk…");

    let later = local.session(PLAIN, "later").await;
    settle(&mut client, |shell| shell.reading().rows().len() == 3).await;
    let shell = client.shell();
    assert!(
        listed(shell).contains(&(LOCAL.to_string(), later)),
        "a backend that is down holds no other's sessions"
    );
    assert_eq!(reconnecting(shell), ["desk"]);
    assert_eq!(last_known(shell), ["desk"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_is_said() {
    let local = start_daemon().await;
    let desk = remote().await;
    remote_session(&desk).await;
    let declared = Declared::new().uniji("desk", &desk);
    let mut client = reaching(&local, declared.backends()).await;
    settle(&mut client, |shell| shell.reading().rows().len() == 1).await;

    desk.stop();
    settle(&mut client, |shell| !shell.reading().down.is_empty()).await;
    let shell = client.shell();
    assert!(matches!(
        shell.reading().down[0].link,
        LinkState::Restarting { .. }
    ));
    assert_eq!(last_known(shell), ["desk"]);
    let drawn = frame(shell, Size::new(80, 24));
    assert_eq!(drawn[1].trim_end(), " Restarting desk…");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remote_backend_is_never_shut_down() {
    let local = start_daemon().await;
    let desk = remote().await;
    remote_session(&desk).await;
    let declared = Declared::new().uniji("desk", &desk);
    let switch = Switch::new();

    let mut client = reaching(
        &local,
        Backends {
            connectors: switch.connectors(),
            ..declared.backends()
        },
    )
    .await;
    settle(&mut client, |shell| shell.reading().rows().len() == 1).await;
    switch.down();
    settle(&mut client, |shell| reconnecting(shell) == ["desk"]).await;
    switch.up();
    settle(&mut client, |shell| {
        shell.reading().down.is_empty() && last_known(shell).is_empty()
    })
    .await;
    drop(client);

    let sent = switch.sent();
    assert!(!sent.is_empty(), "the client spoke to the backend");
    assert!(
        sent.iter().all(|line| !line.contains(SHUTDOWN)),
        "no backend is asked to shut down: {sent:?}"
    );
    remote_session(&desk).await;
    assert!(
        UnixStream::connect(local.served.instance.socket())
            .await
            .is_ok(),
        "the local daemon this client did not start is left running"
    );
}
