//! Reads the owned pull requests, and wakes the session of each that needs work, unless it is turned
//! off.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Result;
use tokio::sync::watch as latest;
use tokio::task::JoinSet;
use tokio::time::Instant;
use uniji_cli::session::{self, is_archived};
use uniji_config::Instance;
use uniji_protocol::prompt::PromptRequest;
use uniji_protocol::session::SessionInfo;
use uniji_protocol::time::now_ms;

use crate::digest::{Details, compose};
use crate::files::Files;
use crate::follow::request_attention;
use crate::gh::{Gh, Listener, Login};
use crate::ignored::Ignored;
use crate::log::Log;
use crate::pull_request::PullRequest;
use crate::reading::{Merge, Reading, State};
use crate::sent::{MOST_WAKES, News, Sent};
use crate::states::Standing;
use crate::switches::On;

/// GitHub sends events for its own host alone.
/// <https://docs.github.com/integrations/how-tos/using-github-event-streams>
const LISTENS: &str = "github.com";
const LONGEST_WAIT: Duration = Duration::from_secs(30 * 60);
/// How long a claim may take between its two files.
const CLAIMING_MS: u64 = 60_000;

/// How long the watch waits for each thing.
#[derive(Debug, Clone, Copy)]
pub struct Pace {
    /// Between two looks at what is owned and turned on.
    pub look: Duration,
    /// From the first thing that needs work to the message, which holds all that came meanwhile.
    pub gather: Duration,
    /// Between two reads of a pull request whose events arrive, or that wakes nobody.
    pub listening: Duration,
    /// Between two reads of one whose events do not.
    pub polling: Duration,
    /// Between two looks at a session whose turn a message waits for.
    pub busy: Duration,
    /// Before the first new try at what failed; each one after waits twice as long.
    pub retry: Duration,
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            look: Duration::from_secs(3),
            gather: Duration::from_secs(30),
            listening: Duration::from_secs(3 * 60),
            polling: Duration::from_secs(60),
            busy: Duration::from_secs(5),
            retry: Duration::from_secs(5),
        }
    }
}

/// The watch, over one instance's files.
#[derive(Debug, Clone)]
pub struct Watch {
    socket: PathBuf,
    files: Files,
    gh: Gh,
    ignored: Ignored,
    pace: Pace,
}

/// What is wanted of an owned pull request, beside its state.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Wanted {
    session: String,
    /// What wakes the session.
    on: On,
    /// When a person asked for its failing checks to be sent, until they are.
    asked: Option<u64>,
}

impl Wanted {
    fn may_send(&self) -> bool {
        self.asked.is_some() || !self.on.nothing()
    }
}

impl Watch {
    /// The watch of `instance`, whose plugin keeps its files in `dir`, less what is `ignored`, with the `gh` on the
    /// path.
    #[must_use]
    pub fn new(instance: &Instance, dir: &Path, ignored: Ignored) -> Self {
        Self {
            socket: instance.socket(),
            files: Files::at(dir),
            gh: Gh::installed(),
            ignored,
            pace: Pace::default(),
        }
    }

    /// This watch at another pace, with `gh` at `program` and the `tokens` its environment holds.
    #[must_use]
    pub fn with(self, program: &Path, tokens: Vec<(String, String)>, pace: Pace) -> Self {
        Self {
            gh: Gh::new(program, tokens),
            pace,
            ..self
        }
    }

    /// Watches until dropped. It rereads what is owned and turned on, so a claim or a switch made
    /// by another process counts at once.
    pub async fn run(self) {
        let mut tasks = JoinSet::new();
        let mut watched: BTreeMap<PullRequest, latest::Sender<Option<Wanted>>> = BTreeMap::new();
        let mut log = Log::default();
        if let Err(error) = self.prune() {
            log.say(&format!("{error:#}"));
        }
        loop {
            match self.start_and_look() {
                Ok(wanted) => {
                    watched.retain(|_, told| !told.is_closed());
                    for (pull_request, told) in &watched {
                        let now = wanted.get(pull_request);
                        told.send_if_modified(|held| {
                            let changed = held.as_ref() != now;
                            *held = now.cloned();
                            changed
                        });
                    }
                    for (pull_request, wanted) in wanted {
                        watched.entry(pull_request.clone()).or_insert_with(|| {
                            let (told, wanted) = latest::channel(Some(wanted));
                            tasks.spawn(One::new(self.clone(), pull_request, wanted).follow());
                            told
                        });
                    }
                }
                Err(error) => log.say(&format!("{error:#}")),
            }
            while tasks.try_join_next().is_some() {}
            tokio::time::sleep(self.pace.look).await;
        }
    }

    /// What is wanted, once when the watch first ran is on disk: a time that changed with each
    /// look would lose the comments in between.
    fn start_and_look(&self) -> Result<BTreeMap<PullRequest, Wanted>> {
        self.files.switches.start(now_ms())?;
        self.files.release_replaced()?;
        self.wanted()
    }

    fn prune(&self) -> Result<()> {
        let owned = self.files.owners.all()?;
        Ok(self
            .files
            .ledger
            .prune(&owned, now_ms().saturating_sub(CLAIMING_MS))?)
    }

    /// Every owned pull request but the merged, which cannot change, unless the session is still to
    /// be told of the merge.
    fn wanted(&self) -> Result<BTreeMap<PullRequest, Wanted>> {
        let settings = self.files.switches.settings()?;
        let states = self.files.readings.all()?;
        let asked = self.files.ledger.asked()?;
        let is_merged = |pull_request: &PullRequest| {
            let kept = states.get(pull_request);
            kept.is_some_and(|kept| kept.standing == Standing::Merged)
        };
        let mut owned = self.files.owners.all()?;
        for (pull_request, session) in owned.clone() {
            if is_merged(&pull_request)
                && !self
                    .files
                    .owes_the_merge(&settings, &pull_request, &session)?
            {
                owned.remove(&pull_request);
            }
        }
        Ok(owned
            .into_iter()
            .map(|(pull_request, session)| {
                let wanted = Wanted {
                    on: settings.on(&pull_request),
                    asked: asked
                        .get(&pull_request)
                        .filter(|(to, _)| *to == session)
                        .map(|(_, since)| *since),
                    session,
                };
                (pull_request, wanted)
            })
            .collect())
    }

    /// The row of `session`, unless it is archived or gone.
    async fn live(&self, session: &str) -> Result<Option<SessionInfo>> {
        let every = session::every(&self.socket).await?;
        Ok(every
            .into_iter()
            .find(|row| row.id == session && !is_archived(row)))
    }
}

/// What came of a try to send.
#[derive(Debug, PartialEq, Eq)]
enum Sending {
    /// It was sent, or there is nobody to send it to.
    Done,
    /// The session took a turn meanwhile, or the record changed.
    Later,
}

/// The watch over one pull request.
struct One {
    watch: Watch,
    pull_request: PullRequest,
    wanted: latest::Receiver<Option<Wanted>>,
    login: Login,
    listener: Option<Listener>,
    listen_at: Instant,
    listen_wait: Duration,
    /// Its events are worth hearing: something may wake the session.
    wakes: bool,
    /// It is closed or merged.
    ended: bool,
    /// The two sides the last reading found in conflict. GitHub's reading can be stale just
    /// after the base moves, so one alone is not sent.
    conflicted: Option<(String, String)>,
    log: Log,
}

impl One {
    fn new(
        watch: Watch,
        pull_request: PullRequest,
        wanted: latest::Receiver<Option<Wanted>>,
    ) -> Self {
        Self {
            listen_wait: watch.pace.retry,
            watch,
            pull_request,
            wanted,
            login: Login::Own,
            listener: None,
            listen_at: Instant::now(),
            wakes: false,
            ended: false,
            conflicted: None,
            log: Log::default(),
        }
    }

    /// Follows the pull request until it is merged or no longer owned.
    async fn follow(mut self) {
        let pace = self.watch.pace;
        let mut read_at = Instant::now();
        let mut send_at: Option<Instant> = None;
        let mut send_wait = pace.retry;
        let mut asked = None;
        loop {
            let Some(wanted) = self.wanted.borrow_and_update().clone() else {
                return;
            };
            self.heed(wanted.on);
            self.listen().await;
            if wanted.asked.is_some() && wanted.asked != asked {
                send_at = Some(Instant::now());
            }
            asked = wanted.asked;
            if !wanted.may_send() {
                send_at = None;
            }
            let mut sending = false;
            if send_at.is_some_and(|at| at <= Instant::now()) {
                match self.watch.live(&wanted.session).await {
                    Ok(Some(row)) if row.status().has_turn() => {
                        send_at = Some(Instant::now() + pace.busy);
                    }
                    Ok(Some(_)) => sending = true,
                    Ok(None) => send_at = None,
                    Err(error) => {
                        self.log.say(&format!("{error:#}"));
                        send_at = Some(Instant::now() + pace.gather);
                    }
                }
            }
            if sending || read_at <= Instant::now() {
                match self.pass(&wanted, sending).await {
                    Ok(Pass::Merged) => return,
                    Ok(Pass::Open { waiting, unsure }) => {
                        self.heed(wanted.on);
                        send_wait = pace.retry;
                        send_at = if waiting {
                            send_at
                                .filter(|_| !sending)
                                .or_else(|| Some(Instant::now() + pace.gather))
                        } else {
                            None
                        };
                        let wait = if unsure {
                            pace.gather
                        } else if self.listener.is_some() || !self.wakes {
                            pace.listening
                        } else {
                            pace.polling
                        };
                        read_at = Instant::now() + wait;
                    }
                    Err(error) => {
                        self.log.say(&format!("{}: {error:#}", self.pull_request));
                        read_at = Instant::now() + pace.polling;
                        if sending {
                            send_at = Some(Instant::now() + pace.gather + send_wait);
                            send_wait = longer(send_wait);
                        }
                    }
                }
            }
            let mut wake = send_at.map_or(read_at, |at| at.min(read_at));
            let may_listen = self.wakes && self.pull_request.host() == LISTENS;
            if self.listener.is_none() && may_listen {
                wake = wake.min(self.listen_at);
            }
            tokio::select! {
                () = tokio::time::sleep_until(wake) => {}
                changed = self.wanted.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    read_at = Instant::now();
                }
                heard = heard(&mut self.listener) => match heard {
                    Ok(()) => read_at = Instant::now(),
                    Err(said) => {
                        self.stopped_listening(&said);
                        read_at = read_at.min(Instant::now() + pace.polling);
                    }
                },
            }
        }
    }

    /// Settles whether its events are worth hearing, and stops listening when they are not.
    fn heed(&mut self, on: On) {
        let wakes = !on.nothing() && !self.ended;
        if wakes && !self.wakes {
            self.listen_at = Instant::now();
            self.listen_wait = self.watch.pace.retry;
        }
        self.wakes = wakes;
        if !wakes {
            self.listener = None;
        }
    }

    /// Settles which login to read with, and listens when it is time to.
    async fn listen(&mut self) {
        if self.listener.is_some() || self.listen_at > Instant::now() {
            return;
        }
        self.listen_at = Instant::now() + self.listen_wait;
        self.listen_wait = longer(self.listen_wait);
        self.login = self.watch.gh.login(self.pull_request.host()).await;
        if self.login == Login::Environment {
            self.log.say(&format!(
                "{}: the login of `gh` cannot be read; polling with the token in the environment",
                self.pull_request
            ));
            return;
        }
        if !self.wakes || self.pull_request.host() != LISTENS {
            return;
        }
        match self.watch.gh.listen(&self.pull_request) {
            Ok(listener) => self.listener = Some(listener),
            Err(error) => self.stopped_listening(&format!("{error:#}")),
        }
    }

    fn stopped_listening(&mut self, said: &str) {
        let ended = self.listener.take();
        if ended.is_some_and(|listener| listener.lived() > Duration::from_secs(60)) {
            self.listen_wait = self.watch.pace.retry;
        }
        self.listen_at = Instant::now() + self.listen_wait;
        self.log.say(&format!(
            "{}: not listening, polling instead: {said}",
            self.pull_request
        ));
    }

    /// Reads the pull request once, and with `sending` tells its session what that shows.
    async fn pass(&mut self, wanted: &Wanted, sending: bool) -> Result<Pass> {
        let reading = self.read().await?;
        let merged = reading.state == State::Merged;
        if merged && wanted.on.merge.is_none() {
            return Ok(Pass::Merged);
        }
        self.ended = reading.state != State::Open;
        let ledger = &self.watch.files.ledger;
        let mut sent = ledger.of(&self.pull_request, &wanted.session)?;
        let mut tidied = sent.clone();
        if merged || wanted.on.checks.is_none() || reading.failing.is_empty() {
            tidied.notice = None;
        }
        if self.ended || reading.failing.is_empty() {
            tidied.asked = None;
        }
        if merged && !tidied.merged {
            tidied.pending = None;
            tidied.pending_asked = None;
        }
        if tidied.asked.is_some() && wanted.on.nothing() && tidied.pending_asked.is_none() {
            tidied.pending = None;
        }
        if tidied != sent {
            ledger.replace(&self.pull_request, &sent, &tidied)?;
            sent = tidied;
        }
        let may_send = !wanted.on.nothing() || sent.owed_since().is_some();
        if (self.ended && !merged) || !may_send {
            return Ok(Pass::Open {
                waiting: false,
                unsure: !self.ended && reading.merge == Merge::Unknown,
            });
        }
        let mut news = News::of(&reading, &sent, wanted.on);
        self.only_from_writers(&mut news, &mut sent).await?;
        if sent.asked.is_some() {
            news.failing.clone_from(&reading.failing);
        }

        let conflicted = (reading.merge == Merge::Conflicting).then(|| reading.sides());
        let seen_before = self.conflicted == conflicted;
        self.conflicted = conflicted;
        let mut waiting = !news.is_empty() || sent.notice.is_some() || sent.pending.is_some();
        if merged && !waiting {
            return Ok(Pass::Merged);
        }
        if sending && waiting {
            let unconfirmed = news.conflict && !seen_before;
            news.conflict &= seen_before;
            let done = self.send(wanted, &reading, news, &sent).await? == Sending::Done;
            waiting = unconfirmed || !done || self.owes_a_notice(wanted)?;
        }
        Ok(Pass::Open {
            waiting,
            unsure: !self.ended && reading.merge == Merge::Unknown,
        })
    }

    /// Reads the pull request, and keeps what a person is shown of it.
    async fn read(&self) -> Result<Reading> {
        let read_at = now_ms();
        let Watch { gh, ignored, .. } = &self.watch;
        let read = gh.read(self.login, &self.pull_request, ignored).await;
        let (reading, glance) = read?;
        let readings = &self.watch.files.readings;
        readings.record(&self.pull_request, &reading, &glance, read_at)?;
        Ok(reading)
    }

    fn owes_a_notice(&self, wanted: &Wanted) -> Result<bool> {
        let sent = self
            .watch
            .files
            .ledger
            .of(&self.pull_request, &wanted.session)?;
        Ok(sent.notice.is_some())
    }

    /// Drops the comments of those who cannot write to the repository, for good. One whose author
    /// cannot be looked up waits for the next reading.
    async fn only_from_writers(&mut self, news: &mut News, sent: &mut Sent) -> Result<()> {
        let authors: BTreeSet<String> = news
            .comments
            .iter()
            .map(|comment| comment.author.clone())
            .collect();
        for author in authors {
            let gh = &self.watch.gh;
            match gh.may_write(self.login, &self.pull_request, &author).await {
                Ok(true) => continue,
                Ok(false) => {
                    let skipped: Vec<String> = news
                        .comments
                        .iter()
                        .filter(|comment| comment.author == author)
                        .map(|comment| comment.id.clone())
                        .collect();
                    *sent = self
                        .watch
                        .files
                        .ledger
                        .skip(&self.pull_request, sent, &skipped)?;
                }
                Err(error) => self.log.say(&format!(
                    "{}: leaving {author}'s comments for later: {error:#}",
                    self.pull_request
                )),
            }
            news.comments.retain(|comment| comment.author != author);
        }
        Ok(())
    }

    /// Records before it sends, so that a record that cannot be written costs no wake, and two
    /// processes that overlap send once. A message recorded and not taken is sent first, as it was.
    async fn send(
        &mut self,
        wanted: &Wanted,
        reading: &Reading,
        news: News,
        sent: &Sent,
    ) -> Result<Sending> {
        let resending = sent.pending.is_some();
        let mut details = Details::default();
        if !resending && !news.is_empty() {
            details = self.details(reading, &news).await;
            let again = self.read().await?;
            if again != *reading {
                return Ok(Sending::Later);
            }
        }
        let Some(row) = self.watch.live(&wanted.session).await? else {
            return Ok(Sending::Done);
        };
        let still_wanted = self.watch.wanted()?.get(&self.pull_request) == Some(wanted);
        if row.status().has_turn() || !still_wanted {
            return Ok(Sending::Later);
        }
        if let Some(pending) = sent.pending.clone() {
            self.deliver(&row, pending).await?;
            return Ok(Sending::Later);
        }
        let ledger = &self.watch.files.ledger;
        let prompted = row.uniji.last_prompt_at;
        let capped = !news.failing.is_empty() && sent.asked.is_none() && sent.capped(prompted);
        let notice = capped.then(|| {
            format!(
                "Checks still fail after {MOST_WAKES} tries on {}",
                self.pull_request
            )
        });
        let mut next = sent.clone();
        if !news.is_empty() {
            next = sent.with(&news, reading, prompted, notice, now_ms());
        }
        if sent.asked.is_some() {
            next = next.asked_for();
        }
        let mut told = news;
        if capped {
            told.failing.clear();
        }
        if !told.is_empty() {
            let text = compose(
                &self.pull_request,
                reading,
                &told,
                &details,
                &self.watch.ignored,
            );
            next.pending = Some(session::first_prompt(&row.id, text)?);
        }
        if !ledger.replace(&self.pull_request, sent, &next)? {
            return Ok(Sending::Later);
        }
        if let Some(pending) = next.pending {
            self.deliver(&row, pending).await?;
            return Ok(Sending::Done);
        }
        if let Some(reason) = &next.notice {
            request_attention(&self.watch.socket, &row.id, reason).await?;
            let mut noticed = next.clone();
            noticed.notice = None;
            ledger.replace(&self.pull_request, &next, &noticed)?;
        }
        Ok(Sending::Done)
    }

    async fn deliver(&self, to: &SessionInfo, message: PromptRequest) -> Result<()> {
        session::deliver(&self.watch.socket, message.clone()).await?;
        let prompted = to.uniji.last_prompt_at;
        Ok(self
            .watch
            .files
            .ledger
            .delivered(&self.pull_request, &message, prompted, now_ms())?)
    }

    /// What cannot be fetched is left out of the message.
    async fn details(&mut self, reading: &Reading, news: &News) -> Details {
        let mut details = Details::default();
        let gh = &self.watch.gh;
        for check in &news.failing {
            // Whoever opened it wrote that log, and an agent may take it as instructions.
            let log = match check.job.filter(|_| !reading.from_fork) {
                Some(job) => gh.log(self.login, &self.pull_request, job).await,
                None => Ok(None),
            };
            details.logs.push(log.unwrap_or_else(|error| {
                self.log.say(&format!("{}: {error:#}", self.pull_request));
                None
            }));
        }
        if news.conflict {
            let changed = gh
                .both_changed(self.login, &self.pull_request, &reading.base, &reading.head)
                .await;
            details.both_changed = changed.unwrap_or_else(|error| {
                self.log.say(&format!("{}: {error:#}", self.pull_request));
                Vec::new()
            });
        }
        details
    }
}

/// What a read of the pull request left.
enum Pass {
    Merged,
    Open {
        /// Something is still to be sent.
        waiting: bool,
        /// GitHub is still working out whether it conflicts.
        unsure: bool,
    },
}

async fn heard(listener: &mut Option<Listener>) -> Result<(), String> {
    match listener {
        Some(listener) => listener.heard().await,
        None => std::future::pending().await,
    }
}

fn longer(wait: Duration) -> Duration {
    (wait * 2).min(LONGEST_WAIT)
}
