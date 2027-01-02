//! The session list a server retains for a backend that keeps its own: its rows, the count of
//! their changes, and the one way a change is sent.

use std::collections::HashMap;
use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::sync::broadcast;
use uniji_protocol::event::Event;
use uniji_protocol::sequence::Seq;
use uniji_protocol::session::{
    SessionChangedNotification, SessionDeletedNotification, SessionInfo,
};

use crate::backend::Emitted;

/// The rows `T` and the `sessions` topic's count of their changes, under one lock. A change is
/// numbered and sent before the lock is free again, so changes leave in the order they are
/// numbered: a client drops one numbered below what it has.
pub struct ListFeed<T> {
    held: Mutex<Counted<T>>,
    events: broadcast::Sender<Emitted>,
}

struct Counted<T> {
    rows: T,
    seq: Seq,
}

impl<T> ListFeed<T> {
    /// A list that starts at `rows` and sends its changes to `events`.
    pub fn new(rows: T, events: broadcast::Sender<Emitted>) -> Self {
        Self {
            held: Mutex::new(Counted { rows, seq: 0 }),
            events,
        }
    }

    /// The list, nobody else reading or changing it until the answer is dropped.
    pub fn lock(&self) -> Listed<'_, T> {
        Listed {
            held: self.held.lock().unwrap_or_else(PoisonError::into_inner),
            events: &self.events,
        }
    }
}

impl<T> fmt::Debug for ListFeed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListFeed").finish_non_exhaustive()
    }
}

/// A [`ListFeed`]'s rows while they are locked.
pub struct Listed<'a, T> {
    held: MutexGuard<'a, Counted<T>>,
    events: &'a broadcast::Sender<Emitted>,
}

impl<T> Listed<'_, T> {
    /// The number of the last change sent, which the rows reflect.
    pub fn seq(&self) -> Seq {
        self.held.seq
    }

    /// Sends `session` as a row's new reading.
    pub fn send_changed(&mut self, session: SessionInfo) {
        self.send(Event::SessionChanged(SessionChangedNotification {
            session,
        }));
    }

    /// Sends that the row of `session_id` is gone.
    pub fn send_deleted(&mut self, session_id: String) {
        self.send(Event::SessionDeleted(SessionDeletedNotification {
            session_id,
        }));
    }

    fn send(&mut self, event: Event) {
        self.held.seq += 1;
        let _ = self.events.send((event, Some(self.held.seq)));
    }
}

impl<T> Deref for Listed<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.held.rows
    }
}

impl<T> DerefMut for Listed<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.held.rows
    }
}

impl<T> fmt::Debug for Listed<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Listed")
            .field("seq", &self.held.seq)
            .finish_non_exhaustive()
    }
}

/// Rows by session id, for a backend whose list is read by request. A change made while a read
/// runs is remembered until the read ends, since the page read may be older than the change.
pub struct Rows<R> {
    held: HashMap<String, R>,
    reads: usize,
    begun: u64,
    heard: Vec<Change<R>>,
    /// The latest read sent of each row, kept while any read runs.
    sent: HashMap<String, ReadOrder>,
}

struct Change<R> {
    id: String,
    heard: Heard<R>,
    /// The read that brought it, `None` for a push.
    read: Option<ReadOrder>,
}

/// When a [`Reading`] began, among the others of its list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReadOrder(u64);

enum Heard<R> {
    Put(R),
    Altered(Box<dyn Fn(&mut R) + Send + Sync>),
    Removed,
}

impl<R> Default for Rows<R> {
    fn default() -> Self {
        Self {
            held: HashMap::new(),
            reads: 0,
            begun: 0,
            heard: Vec::new(),
            sent: HashMap::new(),
        }
    }
}

impl<R> Deref for Rows<R> {
    type Target = HashMap<String, R>;

    fn deref(&self) -> &HashMap<String, R> {
        &self.held
    }
}

impl<R> fmt::Debug for Rows<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rows")
            .field("held", &self.held.len())
            .field("reads", &self.reads)
            .finish_non_exhaustive()
    }
}

impl<R: Clone> Rows<R> {
    /// Holds `row` as the one of `id`.
    pub fn put(&mut self, id: &str, row: R) {
        self.hear(id, None, || Heard::Put(row.clone()));
        self.held.insert(id.to_string(), row);
    }

    /// Holds `row`, which the read `read` brought, as the one of `id`. A read that began after it
    /// keeps its own, which is newer.
    pub fn put_read(&mut self, read: ReadOrder, id: &str, row: R) {
        self.hear(id, Some(read), || Heard::Put(row.clone()));
        self.held.insert(id.to_string(), row);
    }

    /// Changes the row of `id` and answers it, `None` when none is held. A read that runs has
    /// `change` made to its own row of `id`, held here or not.
    pub fn alter(
        &mut self,
        id: &str,
        change: impl Fn(&mut R) + Send + Sync + 'static,
    ) -> Option<&R> {
        if let Some(row) = self.held.get_mut(id) {
            change(row);
        }
        self.hear(id, None, || Heard::Altered(Box::new(change)));
        self.held.get(id)
    }

    /// Drops the row of `id`, and answers it.
    pub fn remove(&mut self, id: &str) -> Option<R> {
        self.hear(id, None, || Heard::Removed);
        self.held.remove(id)
    }

    /// Drops the row of `id`, which the read `read` did not bring. A read that began after it
    /// keeps its own.
    pub fn remove_read(&mut self, read: ReadOrder, id: &str) {
        self.hear(id, Some(read), || Heard::Removed);
        self.held.remove(id);
    }

    /// Holds the rows of a [`Reading`] and no other.
    pub fn replace(&mut self, page: &[(String, R)]) {
        self.held.clear();
        self.extend(page);
    }

    /// Holds the rows of a [`Reading`] beside those already held.
    pub fn extend(&mut self, page: &[(String, R)]) {
        self.held.extend(page.iter().cloned());
    }

    fn hear(&mut self, id: &str, read: Option<ReadOrder>, heard: impl FnOnce() -> Heard<R>) {
        if self.reads > 0 {
            self.heard.push(Change {
                id: id.to_string(),
                heard: heard(),
                read,
            });
        }
    }

    fn lay_over(&self, page: Vec<(String, R)>, since: usize, order: ReadOrder) -> Vec<(String, R)> {
        let mut at: HashMap<String, usize> = page
            .iter()
            .enumerate()
            .map(|(at, (id, _))| (id.clone(), at))
            .collect();
        let mut page: Vec<_> = page.into_iter().map(Some).collect();
        let newer = self.heard[since..]
            .iter()
            .filter(|change| change.read.is_none_or(|read| read > order));
        for Change { id, heard, .. } in newer {
            match (heard, at.get(id).copied()) {
                (Heard::Put(row), Some(at)) => page[at] = Some((id.clone(), row.clone())),
                (Heard::Put(row), None) => {
                    at.insert(id.clone(), page.len());
                    page.push(Some((id.clone(), row.clone())));
                }
                (Heard::Altered(change), Some(at)) => {
                    if let Some((_, row)) = &mut page[at] {
                        change(row);
                    }
                }
                (Heard::Removed, Some(at)) => page[at] = None,
                (Heard::Altered(_) | Heard::Removed, None) => {}
            }
        }
        page.into_iter().flatten().collect()
    }
}

impl<R> Rows<R> {
    fn end_read(&mut self) {
        self.reads -= 1;
        if self.reads == 0 {
            self.heard.clear();
            self.sent.clear();
        }
    }

    /// Whether no read of `id` that began after `read` was sent, `read` being the one sent now.
    fn send_read(&mut self, read: ReadOrder, id: &str) -> bool {
        if self.sent.get(id).is_some_and(|sent| *sent > read) {
            return false;
        }
        self.sent.insert(id.to_string(), read);
        true
    }
}

impl<R: Clone> ListFeed<Rows<R>> {
    /// Starts a read of the backend's own list. Call it before the first request.
    pub fn read(&self) -> Reading<'_, R> {
        let mut listed = self.lock();
        listed.reads += 1;
        listed.begun += 1;
        Reading {
            feed: self,
            seq: listed.seq(),
            since: listed.heard.len(),
            order: ReadOrder(listed.begun),
            running: true,
        }
    }
}

/// A read of the backend's list that is still running.
pub struct Reading<'a, R> {
    feed: &'a ListFeed<Rows<R>>,
    seq: Seq,
    since: usize,
    order: ReadOrder,
    running: bool,
}

impl<'a, R: Clone> Reading<'a, R> {
    /// The number of the last change sent before the read began. A list answers it with the
    /// read's rows: each later change is in them already, and does no harm applied again.
    pub fn seq(&self) -> Seq {
        self.seq
    }

    /// What names this read to [`Rows::put_read`] and [`Rows::remove_read`].
    pub fn order(&self) -> ReadOrder {
        self.order
    }

    /// Ends the read. Answers `page` with every change made since the read began laid over it, in
    /// order, and the list, still locked so that no change comes before the caller took the rows.
    /// A read that began before this one and still runs takes these rows over its own.
    pub fn finish(mut self, page: Vec<(String, R)>) -> (Listed<'a, Rows<R>>, Vec<(String, R)>) {
        let mut listed = self.feed.lock();
        let page = listed.lay_over(page, self.since, self.order);
        listed.end_read();
        self.running = false;
        for (id, row) in &page {
            listed.hear(id, Some(self.order), || Heard::Put(row.clone()));
        }
        (listed, page)
    }

    /// Ends a read of what the caller sends of `id` beside its row. Answers the list to send it
    /// on, or `None` when a read of `id` that began later was sent: a change is made before its
    /// read begins, so that one has everything this one has.
    pub fn finish_row(mut self, id: &str) -> Option<Listed<'a, Rows<R>>> {
        let mut listed = self.feed.lock();
        let newest = listed.send_read(self.order, id);
        listed.end_read();
        self.running = false;
        newest.then_some(listed)
    }

    /// Ends a read that brought the `row` of `id`, as [`Self::finish_row`] does. Holds the row,
    /// every change made since the read began laid over it, and answers it. `complete` then adds
    /// what the caller knows beside the row. `None` too when the row was removed meanwhile.
    pub fn finish_put(
        mut self,
        id: &str,
        row: R,
        complete: impl FnOnce(&mut R),
    ) -> Option<(Listed<'a, Rows<R>>, R)> {
        let mut listed = self.feed.lock();
        let newest = listed.send_read(self.order, id);
        let page = listed.lay_over(vec![(id.to_string(), row)], self.since, self.order);
        listed.end_read();
        self.running = false;
        let (_, mut row) = page.into_iter().find(|(read, _)| newest && read == id)?;
        complete(&mut row);
        listed.put_read(self.order, id, row.clone());
        Some((listed, row))
    }
}

impl<R> Drop for Reading<'_, R> {
    fn drop(&mut self) {
        if self.running {
            self.feed.lock().end_read();
        }
    }
}

impl<R> fmt::Debug for Reading<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reading")
            .field("seq", &self.seq)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn feed() -> (ListFeed<Rows<&'static str>>, broadcast::Receiver<Emitted>) {
        let (events, heard) = broadcast::channel(4096);
        (ListFeed::new(Rows::default(), events), heard)
    }

    fn page(rows: &[(&str, &'static str)]) -> Vec<(String, &'static str)> {
        rows.iter()
            .map(|(id, row)| ((*id).to_string(), *row))
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn changes_from_many_tasks_are_sent_in_the_order_they_are_numbered() {
        let (feed, mut heard) = feed();
        let feed = Arc::new(feed);
        let tasks: Vec<_> = (0..16)
            .map(|task| {
                let feed = Arc::clone(&feed);
                tokio::spawn(async move {
                    for _ in 0..200 {
                        feed.lock().send_deleted(task.to_string());
                        tokio::task::yield_now().await;
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("joined");
        }

        let numbers: Vec<_> = std::iter::from_fn(|| heard.try_recv().ok())
            .map(|(_, seq)| seq.expect("numbered"))
            .collect();
        assert_eq!(numbers, (1..=3200).collect::<Vec<Seq>>());
        assert_eq!(feed.lock().seq(), 3200);
    }

    #[test]
    fn a_change_made_during_a_read_is_laid_over_its_page() {
        let (feed, _heard) = feed();
        feed.lock()
            .replace(&page(&[("altered", "old"), ("gone", "old")]));
        let reading = feed.read();
        let mut rows = feed.lock();
        rows.put("put", "new");
        rows.alter("altered", |row| *row = "new");
        assert_eq!(rows.alter("unheld", |row| *row = "new"), None);
        rows.alter("nowhere", |row| *row = "new");
        rows.remove("gone");
        rows.send_deleted("gone".to_string());
        drop(rows);

        assert_eq!(reading.seq(), 0);
        let (mut rows, read) = reading.finish(page(&[
            ("gone", "old"),
            ("altered", "old"),
            ("unheld", "old"),
            ("untouched", "old"),
        ]));

        let expected = page(&[
            ("altered", "new"),
            ("unheld", "new"),
            ("untouched", "old"),
            ("put", "new"),
        ]);
        assert_eq!(read, expected);
        rows.replace(&read);
        assert_eq!(**rows, expected.into_iter().collect::<HashMap<_, _>>());
    }

    #[test]
    fn a_row_removed_then_put_again_during_a_read_is_listed_once() {
        let (feed, _heard) = feed();
        let reading = feed.read();
        feed.lock().remove("a");
        feed.lock().put("a", "again");

        let (_rows, read) = reading.finish(page(&[("a", "old")]));

        assert_eq!(read, page(&[("a", "again")]));
    }

    #[test]
    fn a_change_made_before_a_read_began_is_not_laid_over_it() {
        let (feed, _heard) = feed();
        let earlier = feed.read();
        feed.lock().put("a", "pushed");
        let later = feed.read();

        let (rows, read) = later.finish(page(&[("a", "newer")]));
        assert_eq!(read, page(&[("a", "newer")]));
        drop(rows);
        let (_rows, read) = earlier.finish(page(&[]));
        assert_eq!(read, page(&[("a", "newer")]));
    }

    #[test]
    fn rows_a_read_brought_are_laid_over_the_reads_that_began_before_it_alone() {
        let (feed, _heard) = feed();
        let before = feed.read();
        let relisting = feed.read();
        let after = feed.read();
        let order = relisting.order();
        let (mut rows, _) = relisting.finish(Vec::new());
        rows.put_read(order, "a", "relisted");
        rows.remove_read(order, "b");
        drop(rows);

        let (rows, read) = before.finish(page(&[("a", "older"), ("b", "older")]));
        assert_eq!(read, page(&[("a", "relisted")]));
        drop(rows);
        let (_rows, read) = after.finish(page(&[("a", "newer"), ("b", "newer")]));
        assert_eq!(read, page(&[("a", "newer"), ("b", "newer")]));
    }

    #[test]
    fn a_row_read_before_the_one_sent_last_is_not_sent() {
        let (feed, _heard) = feed();
        let older = feed.read();
        let newer = feed.read();
        let other = feed.read();

        assert!(newer.finish_row("a").is_some());

        assert!(older.finish_row("a").is_none());
        assert!(other.finish_row("b").is_some());
        assert!(feed.lock().sent.is_empty());
    }

    #[test]
    fn rows_read_in_order_are_each_sent() {
        let (feed, _heard) = feed();
        let older = feed.read();
        let newer = feed.read();

        assert!(older.finish_row("a").is_some());
        assert!(newer.finish_row("a").is_some());
    }

    #[test]
    fn a_row_put_by_the_later_read_outlasts_the_earlier_one() {
        let (feed, _heard) = feed();
        let older = feed.read();
        let newer = feed.read();

        let sent = newer
            .finish_put("a", "both changes", |_| ())
            .map(|(_, row)| row);
        assert_eq!(sent, Some("both changes"));

        assert!(older.finish_put("a", "first change", |_| ()).is_none());
        assert_eq!(feed.lock().get("a"), Some(&"both changes"));
    }

    #[test]
    fn a_change_made_while_a_row_is_read_is_laid_over_it() {
        let (events, _heard) = broadcast::channel(8);
        let feed = ListFeed::new(Rows::default(), events);
        feed.lock().put("a", (false, false));
        let reading = feed.read();
        feed.lock()
            .alter("a", |row: &mut (bool, bool)| row.1 = true);

        let sent = reading
            .finish_put("a", (true, false), |_| ())
            .map(|(_, row)| row);

        assert_eq!(sent, Some((true, true)));
        assert_eq!(feed.lock().get("a"), Some(&(true, true)));
    }

    #[test]
    fn a_row_read_before_a_whole_list_takes_the_row_of_that_list() {
        let (events, _heard) = broadcast::channel(8);
        let feed = ListFeed::new(Rows::default(), events);
        let older = feed.read();
        let listing = feed.read();
        let (mut rows, page) = listing.finish(vec![("a".to_string(), ("listed", "asleep"))]);
        rows.replace(&page);
        drop(rows);

        let sent = older.finish_put("a", ("read", "asleep"), |row| row.1 = "running");

        assert_eq!(sent.map(|(_, row)| row), Some(("listed", "running")));
        assert_eq!(feed.lock().get("a"), Some(&("listed", "running")));
    }

    #[test]
    fn a_row_removed_while_it_is_read_stays_removed() {
        let (feed, _heard) = feed();
        feed.lock().put("a", "held");
        let reading = feed.read();
        feed.lock().remove("a");

        assert!(reading.finish_put("a", "read", |_| ()).is_none());
        assert!(!feed.lock().contains_key("a"));
    }

    #[test]
    fn nothing_is_remembered_once_every_read_ended() {
        let (feed, _heard) = feed();
        feed.lock().put("a", "x");
        assert!(feed.lock().heard.is_empty());
        let given_up = feed.read();
        let finished = feed.read();
        feed.lock().put("a", "y");
        drop(finished.finish(Vec::new()));
        assert!(!feed.lock().heard.is_empty());

        drop(given_up);

        assert!(feed.lock().heard.is_empty());
    }
}
