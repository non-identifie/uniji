//! The seam test fixtures reach the daemon's state through. A build without the
//! `testing` feature carries an empty [`Fixtures`] whose every hook is a no-op, so
//! the shipped state and its callers read no feature gate.

#[cfg(any(test, feature = "testing"))]
pub use armed::Fixtures;
#[cfg(not(any(test, feature = "testing")))]
pub use unarmed::Fixtures;

#[cfg(any(test, feature = "testing"))]
mod armed {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use serde_json::Value;
    use uniji_protocol::RpcError;
    use uniji_protocol::session::{ForkSessionRequest, RewindRequest, SessionInfoCapabilities};

    use crate::fork_fixture::ForkFixture;
    use crate::held_fixture::Held;
    use crate::rewind_fixture::{FixtureRewind, RewindFixture};
    use crate::state::SharedState;
    use crate::turn_end_fixture::HeldTurnEnd;
    use crate::withheld_fixture::Withheld;

    /// What a test arms against one daemon. A field of the state rather than a
    /// `static`, so tests sharing a process cannot reach each other's.
    #[derive(Debug, Default)]
    pub struct Fixtures {
        /// Answers `session/rewind` in place of the daemon once served.
        pub rewind: RewindFixture,
        /// Answers `session/fork` in place of the daemon once granted.
        pub fork: ForkFixture,
        /// Capabilities later handshakes leave out.
        pub withheld: Withheld,
        /// Stops a turn's end short of being persisted.
        pub turn_end: HeldTurnEnd,
        /// Stops a bind after its agent answered.
        pub bind: Held,
        /// Holds an adapter's exit with its sessions still bound to it.
        pub connection_end: Held,
        /// Fails a worktree removal after its snapshot, as a restart would.
        pub removal_cut_short: AtomicBool,
        /// Stops a worktree removal between its snapshot and the recheck.
        pub removal_held: Held,
    }

    /// A rewind a fixture answers in place of the daemon.
    #[derive(Debug)]
    pub(crate) struct ArmedRewind(FixtureRewind);

    /// A fork a fixture answers in place of the daemon.
    #[derive(Debug)]
    pub(crate) struct ArmedFork;

    impl Fixtures {
        pub(crate) fn serves_worktree(&self) -> bool {
            !self.withheld.worktree()
        }

        pub(crate) fn serves_upload(&self) -> bool {
            !self.withheld.upload()
        }

        pub(crate) fn advertise(&self, capabilities: &mut SessionInfoCapabilities) {
            if let Some(rewind) = self.rewind.capability() {
                capabilities.rewind = Some(rewind);
            }
            if let Some(fork) = self.fork.capability() {
                capabilities.fork = Some(fork);
            }
        }

        pub(crate) fn rewind(&self) -> Option<ArmedRewind> {
            self.rewind.take().map(ArmedRewind)
        }

        pub(crate) fn fork(&self) -> Option<ArmedFork> {
            self.fork.is_serving().then_some(ArmedFork)
        }

        pub(crate) async fn hold_turn_end(&self) {
            self.turn_end.hold().await;
        }

        pub(crate) async fn hold_bind(&self) {
            self.bind.hold().await;
        }

        pub(crate) async fn hold_connection_end(&self) {
            self.connection_end.hold().await;
        }

        pub(crate) async fn hold_removal(&self) {
            self.removal_held.hold().await;
        }

        pub(crate) fn removal_cut_short(&self) -> bool {
            self.removal_cut_short.load(Ordering::SeqCst)
        }
    }

    impl ArmedRewind {
        pub(crate) async fn serve(
            self,
            params: RewindRequest,
            state: &Arc<SharedState>,
        ) -> Result<Value, RpcError> {
            crate::rewind_fixture::serve(params, state, self.0).await
        }
    }

    impl ArmedFork {
        pub(crate) async fn serve(
            self,
            params: ForkSessionRequest,
            title: Option<String>,
            state: &Arc<SharedState>,
        ) -> Result<Value, RpcError> {
            Box::pin(crate::fork_fixture::serve(params, title, state)).await
        }
    }
}

#[cfg(not(any(test, feature = "testing")))]
mod unarmed {
    use std::sync::Arc;

    use serde_json::Value;
    use uniji_protocol::RpcError;
    use uniji_protocol::session::{ForkSessionRequest, RewindRequest, SessionInfoCapabilities};

    use crate::state::SharedState;

    /// Nothing a shipped daemon lets a test arm.
    #[derive(Debug, Default)]
    pub struct Fixtures {}

    /// Uninhabited: a shipped daemon answers every rewind itself.
    #[derive(Debug)]
    pub(crate) enum ArmedRewind {}

    /// Uninhabited: a shipped daemon answers every fork itself.
    #[derive(Debug)]
    pub(crate) enum ArmedFork {}

    #[expect(
        clippy::unused_self,
        clippy::unused_async,
        reason = "the armed build reads its fixtures and awaits its holds"
    )]
    impl Fixtures {
        pub(crate) fn serves_worktree(&self) -> bool {
            true
        }

        pub(crate) fn serves_upload(&self) -> bool {
            true
        }

        pub(crate) fn advertise(&self, _capabilities: &mut SessionInfoCapabilities) {}

        pub(crate) fn rewind(&self) -> Option<ArmedRewind> {
            None
        }

        pub(crate) fn fork(&self) -> Option<ArmedFork> {
            None
        }

        pub(crate) async fn hold_turn_end(&self) {}

        pub(crate) async fn hold_bind(&self) {}

        pub(crate) async fn hold_connection_end(&self) {}

        pub(crate) async fn hold_removal(&self) {}

        pub(crate) fn removal_cut_short(&self) -> bool {
            false
        }
    }

    #[expect(clippy::unused_async, reason = "the armed build awaits its fixture")]
    impl ArmedRewind {
        pub(crate) async fn serve(
            self,
            _params: RewindRequest,
            _state: &Arc<SharedState>,
        ) -> Result<Value, RpcError> {
            match self {}
        }
    }

    #[expect(clippy::unused_async, reason = "the armed build awaits its fixture")]
    impl ArmedFork {
        pub(crate) async fn serve(
            self,
            _params: ForkSessionRequest,
            _title: Option<String>,
            _state: &Arc<SharedState>,
        ) -> Result<Value, RpcError> {
            match self {}
        }
    }
}
