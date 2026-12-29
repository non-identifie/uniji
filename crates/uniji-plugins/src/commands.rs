//! The command registry.
//!
//! Keyed by **connection**, not by plugin name: a plugin's contribution lives
//! exactly as long as its socket does, which is what makes "a command whose
//! plugin has exited is no longer offered" fall out of the connection ending
//! rather than depend on anything noticing that it did.
//!
//! Guarded by a `std::sync` mutex rather than tokio's, and every operation here
//! is a short map update with no await inside it. That is what lets the
//! connection's `Drop` deregister — an async mutex could not be locked from
//! there, and a deregistration that could only run on a graceful path would
//! leave a dead plugin's commands on offer after every other kind of exit.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use uniji_daemon::extension::ConnectionId;

use crate::wire::{COMMAND_SEPARATOR, CommandInvokedNotification, CommandSpec, RegisteredCommand};

/// Hands a plugin connection one of its own invocations, `false` once the
/// connection has ended. Never waits, so dispatching an invocation cannot stall
/// the client that asked for it on a plugin that has stopped reading — the
/// daemon's write bound is what eventually disconnects that plugin.
#[derive(Clone)]
pub(crate) struct Invoker(Arc<dyn Fn(CommandInvokedNotification) -> bool + Send + Sync>);

impl Invoker {
    pub(crate) fn new(
        hand_over: impl Fn(CommandInvokedNotification) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(hand_over))
    }

    pub(crate) fn invoke(&self, invocation: CommandInvokedNotification) -> bool {
        (self.0)(invocation)
    }
}

impl std::fmt::Debug for Invoker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Invoker").finish()
    }
}

/// The most commands one registration may carry.
pub const MAX_COMMANDS: usize = 64;
/// The longest plugin or command name, in characters.
pub const MAX_NAME_CHARS: usize = 64;
/// The longest command description, in characters.
pub const MAX_DESCRIPTION_CHARS: usize = 256;

/// A registration this build will not record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RegisterError {
    EmptyPluginName,
    EmptyCommandName,
    /// A name carrying [`COMMAND_SEPARATOR`], which would make the qualified
    /// form ambiguous — plugin `a:b` command `c` and plugin `a` command `b:c`
    /// would be one name.
    NameCarriesSeparator {
        name: String,
    },
    /// A name carrying whitespace, which no composer can round-trip: a
    /// slash-command line ends the name at the first space and calls the rest
    /// arguments, so `foo bar` would be advertised and then never invocable.
    NameCarriesWhitespace {
        name: String,
    },
    /// A plugin name another live connection registered under. Two holders
    /// would list the same qualified name twice, and it would resolve to
    /// neither.
    PluginNameHeld {
        plugin: String,
    },
    TooManyCommands {
        count: usize,
    },
    NameTooLong {
        name: String,
    },
    DescriptionTooLong {
        command: String,
    },
}

impl std::fmt::Display for RegisterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyPluginName => f.write_str("a plugin must name itself to register"),
            Self::EmptyCommandName => f.write_str("a command name must not be empty"),
            Self::NameCarriesSeparator { name } => write!(
                f,
                "plugin and command names must not contain {COMMAND_SEPARATOR:?} (in {name:?})"
            ),
            Self::NameCarriesWhitespace { name } => write!(
                f,
                "plugin and command names must not contain whitespace — a composer ends \
                 the name there and calls the rest arguments (in {name:?})"
            ),
            Self::PluginNameHeld { plugin } => write!(
                f,
                "another connection is registered as plugin {plugin:?}; a plugin name \
                 is held until that connection ends"
            ),
            Self::TooManyCommands { count } => write!(
                f,
                "a registration carries at most {MAX_COMMANDS} commands, not {count}"
            ),
            Self::NameTooLong { name } => write!(
                f,
                "plugin and command names are at most {MAX_NAME_CHARS} characters (in {name:?})"
            ),
            Self::DescriptionTooLong { command } => write!(
                f,
                "a description is at most {MAX_DESCRIPTION_CHARS} characters (for {command:?})"
            ),
        }
    }
}

impl std::error::Error for RegisterError {}

/// What one name resolved to.
#[derive(Debug)]
pub(crate) enum Resolved {
    Found {
        invoke: Invoker,
        /// The **bare** name the owning plugin registered — never the qualified
        /// form, which is the daemon's way of addressing it and not the plugin's.
        command: String,
    },
    Unknown,
    /// The qualified names the caller could have meant.
    Ambiguous(Vec<String>),
}

struct Entry {
    plugin: String,
    commands: Vec<CommandSpec>,
    invoke: Invoker,
}

/// The commands each connected plugin has registered, and the channel to reach
/// each plugin on when one is invoked.
#[derive(Default)]
pub struct CommandRegistry {
    entries: Mutex<BTreeMap<ConnectionId, Entry>>,
}

impl std::fmt::Debug for CommandRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommandRegistry").finish_non_exhaustive()
    }
}

fn qualified(plugin: &str, command: &str) -> String {
    format!("{plugin}{COMMAND_SEPARATOR}{command}")
}

/// Refuses the two shapes that would make a name unusable rather than merely
/// unusual. Both are rejected at *registration*, where the plugin author can
/// still act on it, instead of surfacing as a command that lists but never runs.
fn check_name(name: &str) -> Result<(), RegisterError> {
    if name.chars().count() > MAX_NAME_CHARS {
        let name: String = name.chars().take(MAX_NAME_CHARS).collect();
        return Err(RegisterError::NameTooLong { name });
    }
    if name.contains(COMMAND_SEPARATOR) {
        return Err(RegisterError::NameCarriesSeparator {
            name: name.to_string(),
        });
    }
    if name.chars().any(char::is_whitespace) {
        return Err(RegisterError::NameCarriesWhitespace {
            name: name.to_string(),
        });
    }
    Ok(())
}

pub(crate) fn check_plugin_name(name: &str) -> Result<(), RegisterError> {
    if name.is_empty() {
        return Err(RegisterError::EmptyPluginName);
    }
    check_name(name)
}

impl CommandRegistry {
    fn entries(&self) -> std::sync::MutexGuard<'_, BTreeMap<ConnectionId, Entry>> {
        // A panic under this lock would leave a map, not a half-written
        // invariant — every operation is a single replace or remove. Refusing
        // to serve commands ever again over a poisoned lock would be a worse
        // outcome than continuing with the map as it stands.
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records `commands` as this connection's whole contribution, replacing
    /// whatever it registered before.
    ///
    /// Duplicate names *within one registration* collapse to the first: like a
    /// hook subscription, registering twice is not registering harder. Names
    /// duplicated across *plugins* are a different thing entirely — see
    /// [`Self::snapshot`]. A plugin name another connection holds is refused
    /// until that connection ends.
    pub(crate) fn register(
        &self,
        id: ConnectionId,
        plugin: String,
        commands: Vec<CommandSpec>,
        invoke: Invoker,
    ) -> Result<(), RegisterError> {
        check_plugin_name(&plugin)?;
        if commands.len() > MAX_COMMANDS {
            return Err(RegisterError::TooManyCommands {
                count: commands.len(),
            });
        }

        let mut deduplicated: Vec<CommandSpec> = Vec::with_capacity(commands.len());
        for command in commands {
            if command.name.is_empty() {
                return Err(RegisterError::EmptyCommandName);
            }
            check_name(&command.name)?;
            if command.description.chars().count() > MAX_DESCRIPTION_CHARS {
                return Err(RegisterError::DescriptionTooLong {
                    command: command.name,
                });
            }
            if deduplicated
                .iter()
                .any(|existing| existing.name == command.name)
            {
                continue;
            }
            deduplicated.push(command);
        }

        let mut entries = self.entries();
        if entries
            .iter()
            .any(|(holder, entry)| *holder != id && entry.plugin == plugin)
        {
            return Err(RegisterError::PluginNameHeld { plugin });
        }
        entries.insert(
            id,
            Entry {
                plugin,
                commands: deduplicated,
                invoke,
            },
        );
        Ok(())
    }

    /// Drops this connection's contribution. `true` when there was one, so a
    /// connection that never registered does not announce a change on its way
    /// out.
    pub(crate) fn unregister(&self, id: ConnectionId) -> bool {
        self.entries().remove(&id).is_some()
    }

    /// The whole registry, with the collision rule applied.
    ///
    /// **A bare name is offered only while exactly one plugin claims it.** Two
    /// plugins registering `recap` withdraws the bare alias from *both*, each
    /// staying reachable as `a:recap` and `b:recap`; when one exits, the
    /// survivor gets the short name back.
    ///
    /// Order-independent on purpose. "First registrant wins" would hang on
    /// connect order, which is a race between processes the daemon spawned;
    /// "alphabetically-first wins" would quietly hand a user's `recap` to a
    /// plugin they did not mean. Withdrawing the ambiguous alias is the only
    /// resolution that cannot mis-dispatch, and it is a pure function of what
    /// is registered right now.
    ///
    /// Sorted by `(plugin, command)` for the same reason: the listing every
    /// client renders must not depend on which plugin connected first.
    pub(crate) fn snapshot(&self) -> Vec<RegisteredCommand> {
        listing(&self.entries())
    }

    /// Hands the current registry to `send` **while still holding the lock**.
    ///
    /// Publication has to be serialised, not merely correct at the moment it is
    /// computed: two publishers that each snapshot and then send can interleave
    /// so the *older* snapshot lands last, and a client applies a snapshot
    /// verbatim — it would stay regressed until some later change happened to
    /// correct it. Sharing the registry's own lock orders publications against
    /// each other *and* against the mutations they announce, so the last event
    /// on the wire is never older than the last mutation.
    ///
    /// `send` must not block or await, which the one caller — a broadcast that
    /// never waits on a receiver — satisfies by construction.
    pub(crate) fn publish<R>(&self, send: impl FnOnce(Vec<RegisteredCommand>) -> R) -> R {
        let entries = self.entries();
        send(listing(&entries))
    }
}

/// The registry as clients see it, with the collision rule applied.
///
/// Takes the entries rather than the lock, so both [`CommandRegistry::snapshot`]
/// and [`CommandRegistry::publish`] can compute it inside whichever critical
/// section they already hold.
fn listing(entries: &BTreeMap<ConnectionId, Entry>) -> Vec<RegisteredCommand> {
    let mut claims: BTreeMap<&str, usize> = BTreeMap::new();
    for entry in entries.values() {
        for command in &entry.commands {
            *claims.entry(command.name.as_str()).or_default() += 1;
        }
    }

    let mut listed: Vec<RegisteredCommand> = entries
        .values()
        .flat_map(|entry| {
            entry.commands.iter().map(|command| {
                let contested = claims.get(command.name.as_str()).is_some_and(|n| *n > 1);
                RegisteredCommand {
                    plugin: entry.plugin.clone(),
                    command: command.name.clone(),
                    invoke_as: if contested {
                        qualified(&entry.plugin, &command.name)
                    } else {
                        command.name.clone()
                    },
                    description: command.description.clone(),
                }
            })
        })
        .collect();
    listed.sort_by(|a, b| (&a.plugin, &a.command).cmp(&(&b.plugin, &b.command)));
    listed
}

impl CommandRegistry {
    /// Finds the plugin that owns `name`.
    ///
    /// Bare and qualified names live in disjoint spaces — neither half may
    /// contain the separator — so which one was meant is readable off the name
    /// rather than guessed at. Both arms then fall to the same count: nothing
    /// matched is [`Resolved::Unknown`], more than one is
    /// [`Resolved::Ambiguous`]. Only the bare arm can match twice, since
    /// [`Self::register`] keeps a plugin name to one connection.
    pub(crate) fn resolve(&self, name: &str) -> Resolved {
        let entries = self.entries();
        let qualified_name = name.contains(COMMAND_SEPARATOR);

        let matched: Vec<(&Entry, &CommandSpec)> = entries
            .values()
            .flat_map(|entry| {
                entry.commands.iter().filter_map(move |command| {
                    let hit = if qualified_name {
                        qualified(&entry.plugin, &command.name) == name
                    } else {
                        command.name == name
                    };
                    hit.then_some((entry, command))
                })
            })
            .collect();

        match matched.as_slice() {
            [] => Resolved::Unknown,
            [(entry, command)] => Resolved::Found {
                invoke: entry.invoke.clone(),
                command: command.name.clone(),
            },
            several => Resolved::Ambiguous(
                several
                    .iter()
                    .map(|(entry, command)| qualified(&entry.plugin, &command.name))
                    .collect(),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::mpsc;

    use super::*;

    fn spec(name: &str) -> CommandSpec {
        CommandSpec {
            name: name.to_string(),
            description: format!("does {name}"),
        }
    }

    fn into(tx: mpsc::UnboundedSender<CommandInvokedNotification>) -> Invoker {
        Invoker::new(move |invocation| tx.send(invocation).is_ok())
    }

    /// Registers `commands` for `plugin`, keeping the receiver alive — dropping
    /// it would close the channel a dispatch test needs to send on.
    fn register(
        registry: &CommandRegistry,
        id: ConnectionId,
        plugin: &str,
        commands: &[&str],
    ) -> mpsc::UnboundedReceiver<CommandInvokedNotification> {
        let (tx, rx) = mpsc::unbounded_channel();
        let invoke = into(tx);
        registry
            .register(
                id,
                plugin.to_string(),
                commands.iter().map(|name| spec(name)).collect(),
                invoke,
            )
            .expect("registers");
        rx
    }

    fn invoke_names(registry: &CommandRegistry) -> Vec<String> {
        registry
            .snapshot()
            .into_iter()
            .map(|command| command.invoke_as)
            .collect()
    }

    #[test]
    fn an_uncontested_command_is_offered_under_its_bare_name() {
        let registry = CommandRegistry::default();
        let _recap = register(&registry, 1, "recap", &["summarize"]);

        let listed = registry.snapshot();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].plugin, "recap");
        assert_eq!(listed[0].command, "summarize");
        assert_eq!(listed[0].invoke_as, "summarize");
        assert_eq!(listed[0].description, "does summarize");
    }

    /// The collision rule. Neither plugin keeps the bare alias, because any
    /// bare `recap` would have to mis-dispatch for one of them.
    #[test]
    fn a_contested_name_is_withdrawn_from_both_and_offered_qualified() {
        let registry = CommandRegistry::default();
        let _first = register(&registry, 1, "alpha", &["recap", "only-mine"]);
        let _second = register(&registry, 2, "beta", &["recap"]);

        assert_eq!(
            invoke_names(&registry),
            ["only-mine", "alpha:recap", "beta:recap"],
            "the contested name goes qualified; the uncontested one stays bare"
        );
    }

    /// ...and the withdrawal is not permanent: it is a fact about who is
    /// registered *now*, so the survivor gets the short name back.
    #[test]
    fn the_survivor_regains_the_bare_name_when_the_other_plugin_exits() {
        let registry = CommandRegistry::default();
        let _first = register(&registry, 1, "alpha", &["recap"]);
        let _second = register(&registry, 2, "beta", &["recap"]);
        assert_eq!(invoke_names(&registry), ["alpha:recap", "beta:recap"]);

        assert!(registry.unregister(2));
        assert_eq!(invoke_names(&registry), ["recap"]);
    }

    /// The listing must not depend on which plugin connected first — a client
    /// renders it, and a composer whose order changed between daemons would be
    /// reporting the spawn race.
    #[test]
    fn the_listing_is_ordered_by_plugin_and_command_not_by_arrival() {
        let registry = CommandRegistry::default();
        let _late = register(&registry, 1, "zeta", &["b", "a"]);
        let _early = register(&registry, 2, "alpha", &["z"]);

        assert_eq!(
            registry
                .snapshot()
                .into_iter()
                .map(|command| qualified(&command.plugin, &command.command))
                .collect::<Vec<_>>(),
            ["alpha:z", "zeta:a", "zeta:b"]
        );
    }

    #[test]
    fn re_registering_replaces_the_whole_set_rather_than_adding_to_it() {
        let registry = CommandRegistry::default();
        let _first = register(&registry, 1, "recap", &["summarize", "clear"]);
        let _second = register(&registry, 1, "recap", &["summarize"]);

        assert_eq!(invoke_names(&registry), ["summarize"]);
    }

    #[test]
    fn registering_one_name_twice_is_not_registering_it_harder() {
        let registry = CommandRegistry::default();
        let _plugin = register(&registry, 1, "recap", &["summarize", "summarize"]);

        assert_eq!(invoke_names(&registry), ["summarize"]);
    }

    #[test]
    fn a_bare_name_resolves_to_the_only_plugin_claiming_it() {
        let registry = CommandRegistry::default();
        let _other = register(&registry, 1, "other", &["elsewhere"]);
        let mut rx = register(&registry, 2, "recap", &["summarize"]);

        let Resolved::Found { invoke, command } = registry.resolve("summarize") else {
            panic!("an uncontested name resolves");
        };
        assert_eq!(command, "summarize");

        assert!(invoke.invoke(CommandInvokedNotification {
            command: command.clone(),
            session_id: None,
            args: String::new(),
        }));
        assert_eq!(
            rx.try_recv().expect("reaches the owner").command,
            "summarize"
        );
    }

    /// The qualified form addresses a command whether or not it is contested —
    /// which is what makes it safe for a client to always send `invoke_as` back.
    #[test]
    fn the_qualified_name_resolves_even_when_the_bare_one_is_contested() {
        let registry = CommandRegistry::default();
        let _first = register(&registry, 1, "alpha", &["recap"]);
        let _second = register(&registry, 2, "beta", &["recap"]);

        let Resolved::Found { command, .. } = registry.resolve("beta:recap") else {
            panic!("a qualified name is never ambiguous between two plugins");
        };
        assert_eq!(
            command, "recap",
            "the plugin is handed the name it registered, not the daemon's way of addressing it"
        );
    }

    #[test]
    fn a_contested_bare_name_is_ambiguous_and_says_what_it_could_have_meant() {
        let registry = CommandRegistry::default();
        let _first = register(&registry, 1, "alpha", &["recap"]);
        let _second = register(&registry, 2, "beta", &["recap"]);

        let Resolved::Ambiguous(candidates) = registry.resolve("recap") else {
            panic!("a contested bare name must not pick a winner");
        };
        assert_eq!(candidates, ["alpha:recap", "beta:recap"]);
    }

    #[test]
    fn a_command_nobody_registered_is_unknown() {
        let registry = CommandRegistry::default();
        let _plugin = register(&registry, 1, "recap", &["summarize"]);

        assert!(matches!(registry.resolve("nope"), Resolved::Unknown));
        assert!(matches!(registry.resolve("recap:nope"), Resolved::Unknown));
        assert!(
            matches!(registry.resolve("summarize:x"), Resolved::Unknown),
            "a qualified name is never matched against a bare one"
        );
    }

    /// A plugin that exited is not offered, which is the whole reason the
    /// registry is keyed by connection.
    #[test]
    fn an_exited_plugin_leaves_nothing_behind() {
        let registry = CommandRegistry::default();
        let _plugin = register(&registry, 1, "recap", &["summarize"]);

        assert!(registry.unregister(1));
        assert_eq!(registry.snapshot(), [] as [RegisteredCommand; 0]);
        assert!(matches!(registry.resolve("summarize"), Resolved::Unknown));
        assert!(
            !registry.unregister(1),
            "a connection that contributed nothing must not announce a change"
        );
    }

    #[test]
    fn a_name_carrying_the_separator_is_refused_at_registration() {
        let registry = CommandRegistry::default();
        let (tx, _rx) = mpsc::unbounded_channel();
        let invoke = into(tx);

        assert_eq!(
            registry.register(1, "re:cap".to_string(), vec![spec("x")], invoke.clone()),
            Err(RegisterError::NameCarriesSeparator {
                name: "re:cap".to_string()
            })
        );
        assert_eq!(
            registry.register(1, "recap".to_string(), vec![spec("a:b")], invoke.clone()),
            Err(RegisterError::NameCarriesSeparator {
                name: "a:b".to_string()
            })
        );
        assert_eq!(
            registry.register(1, String::new(), vec![spec("x")], invoke.clone()),
            Err(RegisterError::EmptyPluginName)
        );
        assert_eq!(
            registry.register(1, "recap".to_string(), vec![spec("")], invoke),
            Err(RegisterError::EmptyCommandName)
        );
        assert!(
            registry.snapshot().is_empty(),
            "a refused registration records nothing"
        );
    }

    /// A composer ends a slash-command name at the first space, so a name with
    /// one in it would list and then never be invocable. Refused where the
    /// author can still see it.
    #[test]
    fn a_name_the_composer_could_not_invoke_is_refused_at_registration() {
        let registry = CommandRegistry::default();
        let (tx, _rx) = mpsc::unbounded_channel();
        let invoke = into(tx);

        assert_eq!(
            registry.register(
                1,
                "recap".to_string(),
                vec![spec("two words")],
                invoke.clone()
            ),
            Err(RegisterError::NameCarriesWhitespace {
                name: "two words".to_string()
            })
        );
        assert_eq!(
            registry.register(1, "two words".to_string(), vec![spec("x")], invoke),
            Err(RegisterError::NameCarriesWhitespace {
                name: "two words".to_string()
            }),
            "a plugin name with a space breaks the qualified form the same way"
        );
        assert_eq!(registry.snapshot(), [] as [RegisteredCommand; 0]);
    }

    /// `publish` computes the listing inside the registry's own lock, which is
    /// what stops an older snapshot being sent after a newer one. Pinned by the
    /// property the ordering rests on: a mutation cannot land *while* a
    /// publication is reading.
    #[test]
    fn a_publication_sees_a_registry_no_mutation_can_change_under_it() {
        let registry = Arc::new(CommandRegistry::default());
        let _first = register(&registry, 1, "alpha", &["one"]);

        let during = registry.publish(|listed| {
            let racer = Arc::clone(&registry);
            let mutating = std::thread::spawn(move || {
                let (tx, rx) = mpsc::unbounded_channel();
                let invoke = into(tx);
                racer
                    .register(2, "beta".to_string(), vec![spec("two")], invoke)
                    .expect("registers");
                rx
            });
            // The mutation cannot complete while this closure holds the lock, so
            // what was handed in is still what the registry holds.
            assert!(!mutating.is_finished());
            listed
        });

        assert_eq!(during.len(), 1, "the publication saw a consistent registry");
    }

    #[test]
    fn a_plugin_name_held_by_another_connection_is_refused() {
        let registry = CommandRegistry::default();
        let _first = register(&registry, 1, "recap", &["summarize"]);
        let (tx, _rx) = mpsc::unbounded_channel();
        let invoke = into(tx);

        let refused = registry.register(2, "recap".to_string(), vec![spec("summarize")], invoke);

        assert_eq!(
            refused,
            Err(RegisterError::PluginNameHeld {
                plugin: "recap".to_string()
            })
        );
        assert_eq!(invoke_names(&registry), ["summarize"], "nothing recorded");
        assert!(matches!(
            registry.resolve("recap:summarize"),
            Resolved::Found { .. }
        ));
    }

    #[test]
    fn a_plugin_name_frees_when_its_holder_disconnects() {
        let registry = CommandRegistry::default();
        let _first = register(&registry, 1, "recap", &["summarize"]);
        let _same_connection = register(&registry, 1, "recap", &["summarize", "digest"]);

        registry.unregister(1);
        let _successor = register(&registry, 2, "recap", &["summarize"]);

        assert_eq!(invoke_names(&registry), ["summarize"]);
    }
}
