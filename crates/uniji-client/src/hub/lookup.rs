//! Which server holds a session that no list, row or answer on this connection has named.
//!
//! A request naming one waits while every connected server is asked for its list, with what the
//! client sends for that session after it. A session none of them lists goes to the core.

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};

use uniji_protocol::envelope::{Envelope, RequestId, ResponsePayload, RpcError};
use uniji_protocol::method;

use super::frames::is_partial;
use super::{From, Hub, Pending, WITHIN, routing};

/// A frame of the client's that waits for its session's server.
#[derive(Debug)]
pub(super) enum Held {
    Request {
        id: RequestId,
        method: String,
        params: Option<Value>,
    },
    Notification {
        method: String,
        params: Option<Value>,
    },
}

#[derive(Debug)]
struct Lookup {
    session: String,
    /// The servers whose list is not answered yet.
    waiting: HashSet<usize>,
    /// A server's whole list was not read.
    missed: bool,
    held: Vec<Held>,
}

#[derive(Debug, Default)]
pub(super) struct Lookups {
    next: u64,
    running: HashMap<u64, Lookup>,
    /// The sessions no server listed, and whether a server was missed.
    unlisted: HashMap<String, bool>,
}

impl Lookups {
    pub(super) fn is_empty(&self) -> bool {
        self.running.is_empty()
    }

    pub(super) fn is_running(&self, session: &str) -> bool {
        self.running
            .values()
            .any(|lookup| lookup.session == session)
    }

    /// Adds `held` to the lookup running for `session`, giving it back when none is.
    fn join(&mut self, session: &str, held: Held) -> Option<Held> {
        let running = self.running.values_mut();
        match running.into_iter().find(|lookup| lookup.session == session) {
            Some(lookup) => {
                lookup.held.push(held);
                None
            }
            None => Some(held),
        }
    }

    /// Drops the held request `id`. Whether there was one.
    pub(super) fn withdraw(&mut self, id: &RequestId) -> bool {
        self.running.values_mut().any(|lookup| {
            let held = lookup.held.len();
            lookup
                .held
                .retain(|held| !matches!(held, Held::Request { id: at, .. } if at == id));
            lookup.held.len() < held
        })
    }

    /// The core does not hold `session` either, so a server that was missed may.
    pub(super) fn refused(&mut self, session: &str) {
        if self.unlisted.get(session) == Some(&true) {
            self.unlisted.remove(session);
        }
    }
}

impl Hub {
    /// The session a request names, or the parent a relayed start does, when its server has to
    /// be looked up first.
    pub(super) fn unplaced(&self, method: &str, params: Option<&Value>) -> Option<String> {
        let session =
            routing::session_of(method, params).or_else(|| self.relayed_parent(method, params))?;
        let is_placed = self.reached().len() == 1
            || self.routes.contains_key(session)
            || self.lookups.unlisted.contains_key(session);
        (self.lookups.is_running(session) || !is_placed).then(|| session.to_string())
    }

    /// Holds `held` until the server of `session` is known.
    pub(super) async fn hold(&mut self, session: String, held: Held) -> bool {
        let Some(held) = self.lookups.join(&session, held) else {
            return true;
        };
        let number = self.lookups.next;
        self.lookups.next += 1;
        let mut waiting = HashSet::new();
        for server in self.reached() {
            let asked = self.request(
                server,
                method::LIST_SESSIONS,
                Some(every_session()),
                Pending::Lookup(number),
            );
            if asked.is_some() {
                waiting.insert(server);
            }
        }
        let lookup = Lookup {
            session,
            missed: waiting.len() < self.reached().len(),
            waiting,
            held: vec![held],
        };
        self.lookups.running.insert(number, lookup);
        self.after(WITHIN, From::Lookup(number));
        self.settle_lookup(number).await
    }

    /// A list that arrives past the lookup's wait still says where its sessions are.
    pub(super) async fn lookup_answered(
        &mut self,
        number: u64,
        server: usize,
        payload: ResponsePayload,
    ) -> bool {
        let is_whole = match payload {
            ResponsePayload::Result(listed) => {
                self.keep_listed(server, Some(&every_session()), &listed);
                for row in listed["sessions"].as_array().into_iter().flatten() {
                    if let Some(session) = row["sessionId"].as_str() {
                        self.claims(server, session);
                    }
                }
                listed["sessions"].is_array() && !is_partial(&listed)
            }
            _ => false,
        };
        self.lookup_heard(number, server, is_whole).await
    }

    pub(super) async fn lookup_heard(
        &mut self,
        number: u64,
        server: usize,
        is_whole: bool,
    ) -> bool {
        if let Some(lookup) = self.lookups.running.get_mut(&number) {
            lookup.waiting.remove(&server);
            lookup.missed |= !is_whole;
        }
        self.settle_lookup(number).await
    }

    pub(super) async fn lookup_deadline(&mut self, number: u64) -> bool {
        if let Some(lookup) = self.lookups.running.get_mut(&number) {
            lookup.missed |= !lookup.waiting.is_empty();
            lookup.waiting.clear();
        }
        self.settle_lookup(number).await
    }

    /// Sends what waited once a server is known to hold the session, or none is left to say so.
    async fn settle_lookup(&mut self, number: u64) -> bool {
        let is_settled = self.lookups.running.get(&number).is_some_and(|lookup| {
            lookup.waiting.is_empty() || self.routes.contains_key(&lookup.session)
        });
        if !is_settled {
            return true;
        }
        let Some(lookup) = self.lookups.running.remove(&number) else {
            return true;
        };
        if !self.routes.contains_key(&lookup.session) {
            self.lookups.unlisted.insert(lookup.session, lookup.missed);
        }
        for held in lookup.held {
            match held {
                Held::Request { id, method, params } => {
                    if !self.forward(id, &method, params).await {
                        return false;
                    }
                }
                Held::Notification { method, params } => self.client_notification(&method, params),
            }
        }
        if self.ending && self.lookups.is_empty() {
            self.hang_up();
        }
        true
    }

    /// Answers a request the client withdrew before any server was sent it.
    pub(super) async fn withdrawn(&mut self, id: RequestId) -> bool {
        let withdrawn = RpcError::request_cancelled("the request was withdrawn before it was sent");
        self.tell_client(&Envelope::error(id, withdrawn)).await
    }
}

fn every_session() -> Value {
    json!({"archived": "include"})
}
