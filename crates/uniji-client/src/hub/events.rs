//! What the hub's one loop wakes for: a line or an end of a link, and its own deadlines.

use tokio::sync::mpsc;

use crate::link::{Incoming, LineSource};

#[derive(Debug, Clone, Copy)]
pub(super) enum From {
    Client,
    Server(usize),
    /// A server whose dial found it [`Away`](crate::Away).
    Away {
        server: usize,
        closed: bool,
    },
    Deadline(u64),
    /// Past it, a lookup waits for no more lists.
    Lookup(u64),
    /// Time to dial a lost relayed server again.
    Redial(usize),
    /// Past it, a client that closed its input waits no longer on the relayed servers.
    Drain,
}

pub(super) type Events = mpsc::Sender<(From, Incoming)>;

/// How a server's link ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Ended {
    /// It is dialled again.
    Lost,
    /// It is down until the client connects again.
    Refused,
    /// It is down, and dialled again.
    Away {
        /// Nothing is wrong: the program it runs in is closed.
        closed: bool,
    },
}

pub(super) async fn read(mut source: Box<dyn LineSource>, from: From, events: Events) {
    loop {
        let incoming = source.next_incoming().await;
        let ended = !matches!(incoming, Incoming::Line(_));
        if events.send((from, incoming)).await.is_err() || ended {
            return;
        }
    }
}
