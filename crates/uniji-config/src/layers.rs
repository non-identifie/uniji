//! Where each key's value comes from. From lowest to highest, the last one
//! setting a key wins: its default, `config.toml`, the environment's
//! allow-list, `--config <key>=<value>`, and a dedicated flag.

use std::fmt;
use std::path::Path;
use std::sync::OnceLock;

use crate::config_keys::{ConfigKey, config_keys};
use crate::{UserConfig, UserConfigError};

/// The layer a key's value was read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Origin {
    /// `config.toml`.
    File,
    /// The environment's allow-list.
    Environment,
    /// `--config <key>=<value>`.
    CommandLine,
    /// A dedicated flag.
    Flag,
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::File => "file",
            Self::Environment => "environment",
            Self::CommandLine => "--config",
            Self::Flag => "flag",
        })
    }
}

/// The variables that set a key, as `(variable, key)`: an allow-list, never a
/// `UNIJI_<TABLE>_<KEY>` mapping. `UNIJI_INSTANCE` names the instance, which is
/// not a key, so no variable sets one yet.
pub(crate) const ENVIRONMENT: &[(&str, &str)] = &[];

/// A key's path as TOML key segments, so an id holding a dot stays one segment.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key(Vec<String>);

impl Key {
    /// Reads a TOML dotted key, as `adapters."foo.bar".command`.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        if text.contains(['\n', '\r']) {
            return None;
        }
        let mut table = format!("{text} = 0").parse::<toml::Table>().ok()?;
        let mut segments = Vec::new();
        loop {
            if table.len() != 1 {
                return None;
            }
            let (name, value) = table.into_iter().next()?;
            segments.push(name);
            match value {
                toml::Value::Table(inner) => table = inner,
                toml::Value::Integer(0) => return Some(Self(segments)),
                _ => return None,
            }
        }
    }

    fn child(&self, name: &str) -> Self {
        let mut segments = self.0.clone();
        segments.push(name.to_string());
        Self(segments)
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, segment) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str(".")?;
            }
            let bare = !segment.is_empty()
                && segment
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
            if bare {
                f.write_str(segment)?;
            } else {
                write!(f, "{}", toml::Value::String(segment.clone()))?;
            }
        }
        Ok(())
    }
}

/// One key set above the file: by the environment, `--config` or a flag.
#[derive(Debug, Clone, PartialEq)]
pub struct Setting {
    /// The key set.
    pub key: Key,
    /// The value it is set to, or `None` to put the key back to its default.
    pub value: Option<toml::Value>,
}

/// A `--config` argument Uniji refuses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SettingError {
    /// The argument has no `=`.
    #[error("expected KEY=VALUE, got {0:?}")]
    NoValue(String),
    /// The key is not one `config.toml` accepts.
    #[error("no key {0:?}; `uniji config docs` lists every key")]
    UnknownKey(String),
}

impl Setting {
    /// The setting of `key` to `value`.
    ///
    /// # Errors
    ///
    /// Fails when `key` is not a key `config.toml` accepts.
    pub fn new(key: &str, value: impl Into<toml::Value>) -> Result<Self, SettingError> {
        let (key, _) = known_key(&config_keys(), key)?;
        Ok(Self {
            key,
            value: Some(value.into()),
        })
    }

    /// Reads `KEY=VALUE`. The value reads as TOML, and as a plain string when
    /// it is not valid TOML or the key holds a string, so neither
    /// `listener.address=0.0.0.0:8420` nor `listener.address=8420` needs quotes.
    /// KEY is a TOML dotted key, so the `=` ending it is the first outside quotes.
    /// An empty VALUE puts the key back to its default.
    ///
    /// # Errors
    ///
    /// Fails when the argument has no `=`, or its key is not one `config.toml` accepts.
    pub fn parse(arg: &str) -> Result<Self, SettingError> {
        let (text, raw) = arg
            .match_indices('=')
            .map(|(at, _)| (&arg[..at], &arg[at + 1..]))
            .find(|(text, _)| Key::parse(text).is_some())
            .or_else(|| arg.split_once('='))
            .ok_or_else(|| SettingError::NoValue(arg.to_string()))?;
        let keys = config_keys();
        let (key, schema) = known_key(&keys, text)?;
        Ok(Self {
            key,
            value: (!raw.is_empty()).then(|| read_value(raw, schema.kind == "string")),
        })
    }
}

impl fmt::Display for Setting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}=", self.key)?;
        match &self.value {
            Some(value) => write!(f, "{value}"),
            None => Ok(()),
        }
    }
}

fn read_value(raw: &str, holds_a_string: bool) -> toml::Value {
    let parsed = format!("value = {raw}")
        .parse::<toml::Table>()
        .ok()
        .filter(|table| table.len() == 1)
        .and_then(|mut table| table.remove("value"));
    match parsed {
        Some(value) if value.is_str() || !holds_a_string => value,
        _ => toml::Value::String(raw.to_string()),
    }
}

pub(crate) fn environment(lookup: impl Fn(&str) -> Option<String>) -> Vec<Setting> {
    let keys = config_keys();
    ENVIRONMENT
        .iter()
        .filter_map(|(variable, text)| {
            let (key, schema) = known_key(&keys, text).ok()?;
            Some(Setting {
                value: Some(read_value(&lookup(variable)?, schema.kind == "string")),
                key,
            })
        })
        .collect()
}

static COMMAND_LINE: OnceLock<Vec<Setting>> = OnceLock::new();

/// Records this process's `--config` settings, for every later
/// [`UserConfig::load`]. Only the first call counts.
pub fn set_command_line(settings: Vec<Setting>) {
    let _ = COMMAND_LINE.set(settings);
}

/// This process's `--config` settings, which a client forwards to a daemon it
/// starts so both read the same configuration.
#[must_use]
pub fn command_line() -> &'static [Setting] {
    COMMAND_LINE.get().map_or(&[], Vec::as_slice)
}

/// What sits above the file, by layer.
#[derive(Debug, Clone, Copy, Default)]
pub struct Layers<'a> {
    /// Settings read from the environment.
    pub environment: &'a [Setting],
    /// Settings given with `--config`.
    pub command_line: &'a [Setting],
    /// Settings given with dedicated flags.
    pub flags: &'a [Setting],
}

/// A key whose value is not its default, and the layer that set it.
#[derive(Debug, Clone, PartialEq)]
pub struct Changed {
    /// The key.
    pub key: Key,
    /// Its value.
    pub value: toml::Value,
    /// The layer that set it.
    pub origin: Origin,
}

/// The configuration with every layer applied, and where each value came from.
#[derive(Debug, Clone)]
pub struct Layered {
    /// The configuration, every layer applied.
    pub config: UserConfig,
    table: toml::Table,
    origins: Vec<(Key, Origin)>,
}

impl Layered {
    /// A platform with no config directory reads as an absent file; see
    /// [`UserConfig::load`].
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read, or the configuration is refused with
    /// every layer applied.
    pub fn load(flags: &[Setting]) -> Result<Self, UserConfigError> {
        match crate::config_path() {
            Some(path) => Self::load_from(&path, flags),
            None => Self::resolve_above("", Path::new("uniji/config.toml"), flags),
        }
    }

    /// The file at `path`, absent meaning empty, under the environment, this
    /// process's `--config` and `flags`.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::load`] does.
    pub fn load_from(path: &Path, flags: &[Setting]) -> Result<Self, UserConfigError> {
        let source = match std::fs::read_to_string(path) {
            Ok(source) => source,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(err) => {
                return Err(UserConfigError::Unreadable {
                    path: path.to_path_buf(),
                    detail: err.to_string(),
                });
            }
        };
        Self::resolve_above(&source, path, flags)
    }

    fn resolve_above(
        source: &str,
        path: &Path,
        flags: &[Setting],
    ) -> Result<Self, UserConfigError> {
        let environment = environment(|name| std::env::var(name).ok());
        Self::resolve(
            source,
            path,
            Layers {
                environment: &environment,
                command_line: command_line(),
                flags,
            },
        )
    }

    /// The file is validated alone first, adapter set included, so an error in
    /// it names the file rather than a layer above it.
    ///
    /// # Errors
    ///
    /// Fails when `source` is not a valid configuration, or the configuration is
    /// refused with `layers` applied over it.
    pub fn resolve(source: &str, path: &Path, layers: Layers<'_>) -> Result<Self, UserConfigError> {
        let file = UserConfig::parse(source, path)?;
        let mut table: toml::Table =
            source
                .parse()
                .map_err(|err: toml::de::Error| UserConfigError::Malformed {
                    path: path.to_path_buf(),
                    detail: err.to_string(),
                })?;
        let keys = config_keys();
        let mut origins = Vec::new();
        record_file(&table, &Key(Vec::new()), &keys, &mut origins);
        let above = [
            (Origin::Environment, layers.environment),
            (Origin::CommandLine, layers.command_line),
            (Origin::Flag, layers.flags),
        ];
        let mut overridden = false;
        for (origin, settings) in above {
            for setting in settings {
                origins.retain(|(key, _)| *key != setting.key);
                match &setting.value {
                    Some(value) => {
                        set(&mut table, &setting.key.0, value.clone());
                        origins.push((setting.key.clone(), origin));
                    }
                    None => remove(&mut table, &setting.key.0),
                }
                overridden = true;
            }
        }
        file.resolve(path)?;
        let config = if overridden {
            let config = UserConfig::from_table(table.clone(), path)
                .map_err(|err| UserConfigError::Overridden(Box::new(err)))?;
            config
                .resolve(path)
                .map_err(|err| UserConfigError::Overridden(Box::new(err)))?;
            config
        } else {
            file
        };
        origins.sort_by(|(left, _), (right, _)| left.cmp(right));
        Ok(Self {
            config,
            table,
            origins,
        })
    }

    /// Every key whose value is not its default, by path, with its origin.
    #[must_use]
    pub fn changed(&self) -> Vec<Changed> {
        let keys = config_keys();
        self.origins
            .iter()
            .filter_map(|(key, origin)| {
                let value = get(&self.table, &key.0)?;
                let schema = key_for(&keys, key)?;
                (!is_default(schema, value)).then(|| Changed {
                    key: key.clone(),
                    value: shown(key, value),
                    origin: *origin,
                })
            })
            .collect()
    }
}

/// `value`, without what a plugin's settings hold: a secret may be among them.
fn shown(key: &Key, value: &toml::Value) -> toml::Value {
    let hidden = || toml::Value::from("(not shown)");
    match (key.0.as_slice(), value) {
        ([table, _, settings], toml::Value::Table(set))
            if table == "plugins" && settings == "settings" =>
        {
            let names = set.keys().map(|name| (name.clone(), hidden()));
            toml::Value::Table(names.collect())
        }
        ([table, _, settings], _) if table == "plugins" && settings == "settings" => hidden(),
        _ => value.clone(),
    }
}

fn known_key<'a>(keys: &'a [ConfigKey], text: &str) -> Result<(Key, &'a ConfigKey), SettingError> {
    Key::parse(text)
        .and_then(|key| Some((key.clone(), key_for(keys, &key)?)))
        .ok_or_else(|| SettingError::UnknownKey(text.to_string()))
}

fn key_for<'a>(keys: &'a [ConfigKey], key: &Key) -> Option<&'a ConfigKey> {
    keys.iter()
        .filter(|schema| !schema.is_table())
        .find(|schema| names(&schema.name, key))
}

/// Whether `key` is an instance of the key `pattern`, where a `<placeholder>`
/// segment (`<id>`, `<server>`) stands for any one segment.
fn names(pattern: &str, key: &Key) -> bool {
    let pattern: Vec<_> = pattern.split('.').collect();
    pattern.len() == key.0.len()
        && pattern.iter().zip(&key.0).all(|(expected, segment)| {
            if expected.starts_with('<') && expected.ends_with('>') {
                !segment.is_empty()
            } else {
                expected == segment
            }
        })
}

fn record_file(
    table: &toml::Table,
    prefix: &Key,
    keys: &[ConfigKey],
    origins: &mut Vec<(Key, Origin)>,
) {
    for (name, value) in table {
        let key = prefix.child(name);
        if key_for(keys, &key).is_some() {
            origins.push((key, Origin::File));
        } else if let toml::Value::Table(inner) = value {
            record_file(inner, &key, keys, origins);
        }
    }
}

fn set(table: &mut toml::Table, key: &[String], value: toml::Value) {
    let [head, rest @ ..] = key else {
        return;
    };
    if rest.is_empty() {
        table.insert(head.clone(), value);
        return;
    }
    let entry = table
        .entry(head.as_str())
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
    if !entry.is_table() {
        *entry = toml::Value::Table(toml::Table::new());
    }
    if let toml::Value::Table(inner) = entry {
        set(inner, rest, value);
    }
}

fn remove(table: &mut toml::Table, key: &[String]) {
    match key {
        [] => {}
        [leaf] => {
            table.remove(leaf);
        }
        [head, rest @ ..] => {
            if let Some(toml::Value::Table(inner)) = table.get_mut(head) {
                remove(inner, rest);
            }
        }
    }
}

fn get<'a>(table: &'a toml::Table, key: &[String]) -> Option<&'a toml::Value> {
    match key {
        [] => None,
        [leaf] => table.get(leaf),
        [head, rest @ ..] => get(table.get(head)?.as_table()?, rest),
    }
}

fn is_default(key: &ConfigKey, value: &toml::Value) -> bool {
    let Some(default) = key.default.as_deref() else {
        return false;
    };
    let Ok(default) = serde_json::from_str::<serde_json::Value>(default) else {
        return false;
    };
    serde_json::to_value(value).is_ok_and(|value| value == default)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATH: &str = "/home/u/.config/uniji/config.toml";

    fn setting(arg: &str) -> Setting {
        Setting::parse(arg).unwrap_or_else(|err| panic!("{err}"))
    }

    fn resolve(source: &str, layers: Layers<'_>) -> Layered {
        Layered::resolve(source, Path::new(PATH), layers).unwrap_or_else(|err| panic!("{err}"))
    }

    fn command_line(settings: &[Setting]) -> Layers<'_> {
        Layers {
            command_line: settings,
            ..Layers::default()
        }
    }

    fn refused(source: &str, settings: &[Setting]) -> UserConfigError {
        Layered::resolve(source, Path::new(PATH), command_line(settings)).expect_err("refuses")
    }

    fn address(layered: &Layered) -> (Option<String>, Option<Origin>) {
        let origin = layered
            .changed()
            .into_iter()
            .find(|changed| changed.key.to_string() == "listener.address")
            .map(|changed| changed.origin);
        (layered.config.listener.address.clone(), origin)
    }

    #[test]
    fn each_layer_wins_over_the_one_below_it() {
        let file = "[listener]\naddress = \"1\"\n";
        let environment = [Setting::new("listener.address", "2").expect("a key")];
        let command_line = [setting("listener.address=3")];
        let flags = [Setting::new("listener.address", "4").expect("a key")];
        let every = Layers {
            environment: &environment,
            command_line: &command_line,
            flags: &flags,
        };
        let cases = [
            (every, "4", Origin::Flag),
            (
                Layers {
                    flags: &[],
                    ..every
                },
                "3",
                Origin::CommandLine,
            ),
            (
                Layers {
                    command_line: &[],
                    flags: &[],
                    ..every
                },
                "2",
                Origin::Environment,
            ),
            (Layers::default(), "1", Origin::File),
        ];
        for (layers, value, origin) in cases {
            assert_eq!(
                address(&resolve(file, layers)),
                (Some(value.to_string()), Some(origin))
            );
        }
        assert_eq!(address(&resolve("", Layers::default())), (None, None));
    }

    #[test]
    fn a_value_reads_as_toml_and_otherwise_as_a_string() {
        assert_eq!(
            setting("worktrees.exclude-from-backups=true").value,
            Some(toml::Value::Boolean(true))
        );
        assert_eq!(
            setting(r#"files.roots=["/srv", "/home/u"]"#).value,
            Some(toml::Value::Array(vec!["/srv".into(), "/home/u".into()]))
        );
        assert_eq!(
            setting("listener.address=0.0.0.0:8420").value,
            Some(toml::Value::String("0.0.0.0:8420".into()))
        );
        assert_eq!(
            setting(r#"agents.claude.command="claude --acp""#).value,
            Some(toml::Value::String("claude --acp".into()))
        );
        assert_eq!(
            setting("agents.claude.command=claude --acp").value,
            Some(toml::Value::String("claude --acp".into()))
        );
    }

    #[test]
    fn a_key_that_takes_a_path_or_false_reads_both_unquoted() {
        assert_eq!(
            setting("plugins.folder=false").value,
            Some(toml::Value::Boolean(false))
        );
        assert_eq!(
            setting("plugins.folder=/srv/plugins").value,
            Some(toml::Value::String("/srv/plugins".into()))
        );
    }

    #[test]
    fn a_string_key_takes_a_bare_number_as_written() {
        assert_eq!(
            setting("listener.address=8420").value,
            Some(toml::Value::String("8420".into()))
        );
    }

    #[test]
    fn a_value_is_one_toml_value_not_a_document() {
        assert_eq!(
            setting("sessions.agent=a\nlistener = 1").value,
            Some(toml::Value::String("a\nlistener = 1".into()))
        );
    }

    #[test]
    fn an_unknown_key_is_an_error() {
        for key in ["listener.port", "adapters", "agents.claude", "backend"] {
            assert_eq!(
                Setting::parse(&format!("{key}=x")),
                Err(SettingError::UnknownKey(key.to_string()))
            );
        }
        assert!(matches!(
            Setting::parse("listener.address"),
            Err(SettingError::NoValue(_))
        ));
    }

    #[test]
    fn an_id_segment_takes_any_name() {
        let layered = resolve(
            "",
            command_line(&[setting("agents.mine.command=my-agent acp")]),
        );
        assert_eq!(layered.config.adapters["mine"].command, "my-agent acp");
    }

    #[test]
    fn a_setting_turns_a_hyphenated_tool_server_off() {
        let layered = resolve("", command_line(&[setting("tools.some-server.off=true")]));
        assert!(layered.config.tools_off().contains("some-server"));
    }

    #[test]
    fn a_setting_prints_back_as_an_argument_that_reads_the_same() {
        for arg in [
            "listener.address=0.0.0.0:8420",
            r#"files.roots=["/srv", "/home/u"]"#,
            "worktrees.exclude-from-backups=true",
            "agents.a.session-meta={ x = { y = 1 } }",
        ] {
            let once = setting(arg);
            assert_eq!(setting(&once.to_string()), once, "{once}");
        }
    }

    #[test]
    fn no_variable_maps_onto_a_key_by_its_name() {
        let lookup = |name: &str| {
            [
                "UNIJI_LISTENER_ADDRESS",
                "UNIJI_SESSIONS_ADAPTER",
                "UNIJI_WORKTREES_EXCLUDE_FROM_BACKUPS",
                "UNIJI_INSTANCE",
            ]
            .contains(&name)
            .then(|| "x".to_string())
        };
        assert_eq!(environment(lookup), []);
    }

    #[test]
    fn only_keys_off_their_default_are_listed() {
        let layered = resolve(
            r#"
            [worktrees]
            exclude-from-backups = false

            [files]
            roots = ["/srv"]

            [agents.claude]
            command = "c"
            session-meta = { a = 1 }

            [sessions]
            surprise = 1
            "#,
            command_line(&[setting("listener.address=8420")]),
        );
        let listed: Vec<_> = layered
            .changed()
            .into_iter()
            .map(|changed| format!("{} = {} ({})", changed.key, changed.value, changed.origin))
            .collect();
        assert_eq!(
            listed,
            [
                r#"agents.claude.command = "c" (file)"#,
                "agents.claude.session-meta = { a = 1 } (file)",
                r#"files.roots = ["/srv"] (file)"#,
                r#"listener.address = "8420" (--config)"#,
            ]
        );
    }

    #[test]
    fn a_setting_set_back_to_its_default_is_not_listed() {
        let layered = resolve(
            "[worktrees]\nexclude-from-backups = true\n",
            command_line(&[setting("worktrees.exclude-from-backups=false")]),
        );
        assert!(!layered.config.worktrees.exclude_from_backups);
        assert_eq!(layered.changed(), []);
    }

    #[test]
    fn empty_roots_are_not_listed_as_changed() {
        let layered = resolve("[files]\nroots = []\n", Layers::default());
        assert_eq!(layered.changed(), []);
    }

    #[test]
    fn an_override_the_file_would_refuse_is_refused_naming_the_layers() {
        let err = refused("", &[setting("files.roots=[\"relative\"]")]);
        assert!(
            matches!(&err, UserConfigError::Overridden(inner) if matches!(**inner, UserConfigError::RelativeRoot { .. })),
            "{err:?}"
        );
        assert!(err.to_string().contains("--config"), "{err}");
    }

    #[test]
    fn a_default_adapter_set_by_config_that_names_no_adapter_blames_the_layers() {
        let err = refused(
            "[agents.a]\ncommand = \"x\"\n",
            &[setting("sessions.agent=nonexistent")],
        );
        assert!(
            matches!(&err, UserConfigError::Overridden(inner) if matches!(**inner, UserConfigError::UnknownDefault { .. })),
            "{err:?}"
        );
        assert!(err.to_string().contains("--config"), "{err}");
    }

    #[test]
    fn a_default_adapter_the_file_names_wrongly_blames_the_file() {
        let err = refused(
            "[sessions]\nagent = \"nonexistent\"\n\n[agents.a]\ncommand = \"x\"\n",
            &[setting("listener.address=8420")],
        );
        assert!(
            matches!(err, UserConfigError::UnknownDefault { .. }),
            "{err:?}"
        );
        assert!(err.to_string().contains(PATH), "{err}");
        assert!(!err.to_string().contains("--config"), "{err}");
    }

    #[test]
    fn an_error_in_the_file_names_the_file_not_a_layer() {
        let err = refused(
            "[files]\nroots = [\"relative\"]\n",
            &[setting("files.roots=[\"/srv\"]")],
        );
        assert!(
            matches!(err, UserConfigError::RelativeRoot { .. }),
            "{err:?}"
        );
    }

    #[test]
    fn an_id_holding_a_dot_stays_one_segment() {
        let set = setting(r#"agents."foo.bar".command=my acp"#);
        assert_eq!(
            set.key,
            Key(vec!["agents".into(), "foo.bar".into(), "command".into()])
        );
        assert_eq!(set.to_string(), r#"agents."foo.bar".command="my acp""#);
        assert_eq!(setting(&set.to_string()), set);

        let quoted_equals = setting(r#"agents."a=b".command=x"#);
        assert_eq!(quoted_equals.key.to_string(), r#"agents."a=b".command"#);

        let layered = resolve(
            "[sessions]\nagent = \"x.y\"\n\n[agents.\"foo.bar\"]\ncommand = \"from-file\"\n\n[agents.\"x.y\"]\ncommand = \"kept\"\n",
            command_line(&[set]),
        );
        assert_eq!(layered.config.adapters["foo.bar"].command, "my acp");
        assert_eq!(layered.config.adapters["x.y"].command, "kept");
        let listed: Vec<_> = layered
            .changed()
            .into_iter()
            .map(|changed| format!("{} = {} ({})", changed.key, changed.value, changed.origin))
            .collect();
        assert_eq!(
            listed,
            [
                r#"agents."foo.bar".command = "my acp" (--config)"#,
                r#"agents."x.y".command = "kept" (file)"#,
                r#"sessions.agent = "x.y" (file)"#,
            ]
        );
    }

    #[test]
    fn an_empty_value_puts_the_key_back_to_its_default() {
        let reset = setting("worktrees.exclude-from-backups=");
        assert_eq!(reset.value, None);
        assert_eq!(setting(&reset.to_string()), reset);
        let layered = resolve(
            "[worktrees]\nexclude-from-backups = true\n\n[listener]\naddress = \"1\"\n",
            command_line(&[reset, setting("listener.address=")]),
        );
        assert!(!layered.config.worktrees.exclude_from_backups);
        assert_eq!(layered.config.listener.address, None);
        assert_eq!(layered.changed(), []);
    }

    #[test]
    fn a_reset_gives_way_to_a_layer_above_it() {
        let layered = resolve(
            "[listener]\naddress = \"1\"\n",
            Layers {
                command_line: &[setting("listener.address=")],
                flags: &[Setting::new("listener.address", "4").expect("a key")],
                ..Layers::default()
            },
        );
        assert_eq!(address(&layered), (Some("4".into()), Some(Origin::Flag)));
    }

    #[test]
    fn an_array_value_replaces_the_files_array() {
        let layered = resolve(
            "[files]\nroots = [\"/a\", \"/b\"]\n",
            command_line(&[setting(r#"files.roots=["/c"]"#)]),
        );
        assert_eq!(layered.config.files.roots, [std::path::PathBuf::from("/c")]);
    }

    #[test]
    fn a_key_is_one_dotted_key_and_nothing_else() {
        for text in ["", "a.", "listener = { address", "listener.address\nfiles"] {
            assert_eq!(Key::parse(text), None, "{text:?}");
        }
        assert!(Setting::parse(r#"agents."unclosed.command=x"#).is_err());
    }
}
