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
    use crate::rewind_fixture::RewindFixture;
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

    impl Fixtures {
        pub(crate) fn serves_worktree(&self) -> bool {
            !self.withheld.worktree()
        }

        pub(crate) fn serves_upload(&self) -> bool {
            !self.withheld.upload()
        }

        pub(crate) fn advertise(
            &self,
            capabilities: &mut SessionInfoCapabilities,
            is_a_side_chat: bool,
        ) {
            if let Some(rewind) = self.rewind.capability() {
                capabilities.rewind = Some(rewind);
            }
            if let Some(fork) = self.fork.capability(is_a_side_chat) {
                capabilities.fork = Some(fork);
            }
        }

        pub(crate) async fn rewind(
            &self,
            params: &RewindRequest,
            state: &Arc<SharedState>,
        ) -> Option<Result<Value, RpcError>> {
            let outcome = self.rewind.take()?;
            Some(crate::rewind_fixture::serve(params.clone(), state, outcome).await)
        }

        pub(crate) async fn fork(
            &self,
            params: &ForkSessionRequest,
            title: Option<&str>,
            state: &Arc<SharedState>,
        ) -> Option<Result<Value, RpcError>> {
            if !self.fork.is_serving() {
                return None;
            }
            let title = title.map(str::to_owned);
            Some(Box::pin(crate::fork_fixture::serve(params.clone(), title, state)).await)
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

    #[expect(
        clippy::unused_self,
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "the armed build reads its fixtures and awaits its holds"
    )]
    impl Fixtures {
        pub(crate) fn serves_worktree(&self) -> bool {
            true
        }

        pub(crate) fn serves_upload(&self) -> bool {
            true
        }

        pub(crate) fn advertise(
            &self,
            _capabilities: &mut SessionInfoCapabilities,
            _is_a_side_chat: bool,
        ) {
        }

        pub(crate) async fn rewind(
            &self,
            _params: &RewindRequest,
            _state: &Arc<SharedState>,
        ) -> Option<Result<Value, RpcError>> {
            None
        }

        pub(crate) async fn fork(
            &self,
            _params: &ForkSessionRequest,
            _title: Option<&str>,
            _state: &Arc<SharedState>,
        ) -> Option<Result<Value, RpcError>> {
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
}
