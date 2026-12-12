//! The usage sources a Uniji server reads provider accounts from, beside its
//! backends.
//!
//! A provider account reports how much of its plan's rolling and weekly allowance is
//! used, in the [`Account`] type of `uniji-protocol`. An [`AccountSource`] is
//! anything that can read some of them: [`OpenUsage`] runs the command of the
//! `OpenUsage` app, which prints its last reading. A server reads each of its
//! sources and keeps, for each provider, the accounts of the first source to report
//! it ([`first_reported`]).
//!
//! It only reads: when to read, and sending the accounts to a client, are the
//! server's, and the account types are `uniji-protocol`'s. The `testing` feature adds
//! a fake source for a test to answer for.
//!
//! This crate's Rust API carries no stability promise: a release may change a
//! type, a constant or a module while the accounts a server sends stay the same.
//!
//! ```
//! use uniji_protocol::account::{Account, AccountReport};
//! use uniji_usage::first_reported;
//!
//! let account = |id: &str, provider: &str| Account {
//!     account_id: id.into(),
//!     provider: provider.into(),
//!     provider_name: provider.into(),
//!     adapters: vec![provider.into()],
//!     login: None,
//!     plan: None,
//!     observed_at: 1,
//!     report: AccountReport::Available {
//!         windows: Vec::new(),
//!         balances: Vec::new(),
//!     },
//! };
//! let reads = [
//!     vec![account("claude:first", "claude")],
//!     vec![account("claude:second", "claude"), account("codex:second", "codex")],
//! ];
//! let ids: Vec<String> = first_reported(&reads).into_iter().map(|a| a.account_id).collect();
//! assert_eq!(ids, ["claude:first", "codex:second"]);
//! ```
//!
//! [`Account`]: uniji_protocol::account::Account

pub mod openusage;
pub mod source;

pub use openusage::OpenUsage;
pub use source::{AccountSource, REFRESH, first_reported};
