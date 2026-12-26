//! The MCP servers under `[tools.<name>]`: the built-in ones a person turns
//! off, and the ones they declare.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{Handler, UserConfig, UserConfigError};

/// The servers Uniji brings itself, whose names no declared server takes.
const BUILT_IN: [&str; 2] = ["uniji", "uniji-review"];

/// One of the MCP servers the daemon hands a session, under `[tools.<server>]`,
/// keyed by the server's name: `uniji` and `uniji-review` are built in, and any
/// other name declares one, with `command` or `url`.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub struct UserTool {
    /// The full command line that starts the server over stdio, split as a POSIX
    /// shell splits words. The program is an absolute path. Refused beside `url`
    /// and under a built-in server's name.
    #[schemars(extend("x-read-by" = "daemon"))]
    pub command: Option<String>,
    /// The `http://` or `https://` address of a server reached over HTTP. An
    /// agent that takes no HTTP server is not handed it. Refused beside `command`
    /// and under a built-in server's name.
    #[schemars(extend("x-read-by" = "daemon"))]
    pub url: Option<String>,
    /// The environment variables `command` is started with, by name. A value is a
    /// string, or `{ secret = "<name>" }` for one `uniji tool secret set <name>`
    /// keeps. A server naming a secret that is not kept is left out.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub env: BTreeMap<String, ToolValue>,
    /// The HTTP headers sent to `url`, by name. A value is a string or
    /// `{ secret = "<name>" }`, as in `env`; the secret is the whole header value.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub headers: BTreeMap<String, ToolValue>,
    /// Turns the server off: no session is handed it, and the daemon does not
    /// advertise what it serves.
    #[serde(default)]
    #[schemars(extend("x-read-by" = "daemon"))]
    pub off: bool,
    #[serde(flatten, skip_serializing)]
    #[schemars(skip)]
    pub(crate) unknown: BTreeMap<String, toml::Value>,
}

/// What an `env` or `headers` entry holds.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(
    untagged,
    deny_unknown_fields,
    expecting = "expected a string or `{ secret = \"<name>\" }`"
)]
#[schemars(inline)]
// A form a reader does not know must fail its build: skipped, the server would start without it.
#[allow(clippy::exhaustive_enums)]
pub enum ToolValue {
    /// The value itself.
    Plain(String),
    /// A value kept in the instance's `secrets.json`.
    Secret {
        /// The name it is kept under.
        secret: String,
    },
}

/// An MCP server a `[tools.<name>]` table declares.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ToolServer {
    /// A process the agent starts.
    Stdio {
        /// The program, an absolute path.
        program: PathBuf,
        /// Its arguments.
        args: Vec<String>,
        /// Its environment, beside the agent's own.
        env: BTreeMap<String, ToolValue>,
    },
    /// An address the agent connects to.
    Http {
        /// The address.
        url: String,
        /// The headers sent with each request.
        headers: BTreeMap<String, ToolValue>,
    },
}

/// Why a `[tools.<name>]` table declares no server an agent can be handed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ToolServerError {
    /// A key that declares a server, under a built-in server's name.
    #[error("is built in, so `{0}` cannot declare it: give the server another name")]
    BuiltIn(&'static str),
    /// The table's name is blank.
    #[error("needs a name")]
    NoName,
    /// Both `command` and `url`.
    #[error("has both `command` and `url`: a server is reached by one")]
    TwoTransports,
    /// A key that only means something beside another.
    #[error("has `{key}` without `{beside}`, which it is read with")]
    Unread {
        /// The key given.
        key: &'static str,
        /// The key it goes with.
        beside: &'static str,
    },
    /// `command` does not split into words.
    #[error("has a `command` that does not read as a command line: {0}")]
    Unsplittable(String),
    /// `command` names no absolute program.
    #[error("has a `command` whose program is not an absolute path; its variables go in `env`")]
    RelativeProgram,
    /// `url` is not an HTTP address.
    #[error("has a `url` that is not an `http://` or `https://` address")]
    NotHttp,
}

impl UserTool {
    /// The server this table, named `name`, declares; `None` when it only says
    /// whether a server is off.
    fn server(&self, name: &str) -> Result<Option<ToolServer>, ToolServerError> {
        let declaring = [
            ("command", self.command.is_some()),
            ("url", self.url.is_some()),
            ("env", !self.env.is_empty()),
            ("headers", !self.headers.is_empty()),
        ];
        if let Some((key, _)) = declaring.into_iter().find(|(_, given)| *given) {
            if BUILT_IN.contains(&name) {
                return Err(ToolServerError::BuiltIn(key));
            }
            if name.trim().is_empty() {
                return Err(ToolServerError::NoName);
            }
        }
        if self.command.is_some() && self.url.is_some() {
            return Err(ToolServerError::TwoTransports);
        }
        for (key, given, beside, read) in [
            ("env", &self.env, "command", self.command.is_some()),
            ("headers", &self.headers, "url", self.url.is_some()),
        ] {
            if !given.is_empty() && !read {
                return Err(ToolServerError::Unread { key, beside });
            }
        }
        if let Some(command) = &self.command {
            return self.stdio(command).map(Some);
        }
        self.url.as_ref().map(|url| self.http(url)).transpose()
    }

    fn stdio(&self, command: &str) -> Result<ToolServer, ToolServerError> {
        let mut words = shell_words::split(command)
            .map_err(|err| ToolServerError::Unsplittable(err.to_string()))?
            .into_iter();
        let program = words.next().unwrap_or_default();
        if !Path::new(&program).is_absolute() {
            return Err(ToolServerError::RelativeProgram);
        }
        Ok(ToolServer::Stdio {
            program: program.into(),
            args: words.collect(),
            env: self.env.clone(),
        })
    }

    fn http(&self, url: &str) -> Result<ToolServer, ToolServerError> {
        let http = url.starts_with("http://") || url.starts_with("https://");
        if !http || url::Url::parse(url).is_err() {
            return Err(ToolServerError::NotHttp);
        }
        Ok(ToolServer::Http {
            url: url.to_string(),
            headers: self.headers.clone(),
        })
    }
}

impl UserConfig {
    /// The names of the servers the file turns off and does not declare. A
    /// declared server that is off is left out of [`Self::declared_servers`] instead.
    #[must_use]
    pub fn tools_off(&self) -> BTreeSet<String> {
        self.tools
            .iter()
            .filter(|(_, tool)| tool.off && tool.command.is_none() && tool.url.is_none())
            .map(|(server, _)| server.clone())
            .collect()
    }

    /// The MCP servers the file declares and leaves on, by name.
    #[must_use]
    pub fn declared_servers(&self) -> Vec<(String, ToolServer)> {
        self.tools
            .iter()
            .filter(|(_, tool)| !tool.off)
            .filter_map(|(name, tool)| Some((name.clone(), tool.server(name).ok()??)))
            .collect()
    }

    /// Why a hook cannot call a tool of the server `name`.
    fn uncallable(&self, name: &str) -> Option<String> {
        if BUILT_IN.contains(&name) {
            return Some(format!(
                "`mcp-tool.server` {name:?} is built in, and a hook calls a declared server only"
            ));
        }
        match self.tools.get(name) {
            Some(tool) if tool.off => Some(format!("`mcp-tool.server` {name:?} is turned `off`")),
            Some(tool) if tool.command.is_some() || tool.url.is_some() => None,
            _ => Some(format!(
                "`mcp-tool.server` {name:?} is declared by no `[tools.<name>]` table"
            )),
        }
    }

    pub(crate) fn validate_tools(&self, path: &Path) -> Result<(), UserConfigError> {
        for (name, tool) in &self.tools {
            tool.server(name)
                .map_err(|problem| UserConfigError::ToolServer {
                    path: path.to_path_buf(),
                    name: name.clone(),
                    problem,
                })?;
        }
        for (index, hook) in self.hooks.iter().enumerate() {
            if let Some(Handler::McpTool(call)) = hook.handler()
                && let Some(problem) = self.uncallable(&call.server)
            {
                return Err(UserConfigError::Hook {
                    path: path.to_path_buf(),
                    index,
                    problem,
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(source: &str) -> Result<UserConfig, UserConfigError> {
        UserConfig::parse(source, Path::new("/home/u/.config/uniji/config.toml"))
    }

    fn refused(source: &str) -> ToolServerError {
        match parse(source) {
            Err(UserConfigError::ToolServer { problem, .. }) => problem,
            other => panic!("{source}: {other:?}"),
        }
    }

    fn pairs(entries: &[(&str, &str)]) -> BTreeMap<String, ToolValue> {
        entries
            .iter()
            .map(|(name, value)| ((*name).to_string(), ToolValue::Plain((*value).into())))
            .collect()
    }

    #[test]
    fn a_tools_table_turns_off_only_the_servers_that_say_so() {
        let config =
            parse("[tools.uniji]\noff = true\n[tools.other]\noff = false\n[tools.third]\n")
                .expect("parses");
        assert_eq!(
            config.tools_off().into_iter().collect::<Vec<_>>(),
            ["uniji"]
        );
        assert_eq!(config.declared_servers(), Vec::new());
        assert!(!config.is_empty());
        assert!(parse("").expect("parses").tools_off().is_empty());
    }

    #[test]
    fn an_unknown_key_in_a_tools_table_is_reported() {
        let config = parse("[tools.uniji]\nenabled = false\n").expect("parses");
        assert!(config.tools_off().is_empty());
        assert_eq!(config.unknown_keys(), ["tools.uniji.enabled"]);
    }

    #[test]
    fn a_tools_table_declares_a_server_by_command_or_by_url() {
        let config = parse(
            "[tools.fs]\ncommand = \"/opt/mcp-fs --root '/a b'\"\nenv = { FS_MODE = \"ro\" }\n\
             [tools.docs]\nurl = \"https://mcp.example/x\"\n\
             [tools.docs.headers]\nAuthorization = \"Bearer t\"\n",
        )
        .expect("parses");
        assert_eq!(
            config.declared_servers(),
            [
                (
                    "docs".to_string(),
                    ToolServer::Http {
                        url: "https://mcp.example/x".into(),
                        headers: pairs(&[("Authorization", "Bearer t")]),
                    }
                ),
                (
                    "fs".to_string(),
                    ToolServer::Stdio {
                        program: "/opt/mcp-fs".into(),
                        args: vec!["--root".into(), "/a b".into()],
                        env: pairs(&[("FS_MODE", "ro")]),
                    }
                ),
            ]
        );
        assert_eq!(config.unknown_keys(), Vec::<String>::new());
    }

    #[test]
    fn an_env_or_headers_value_names_a_secret_beside_a_plain_string() {
        let config = parse(
            "[tools.fs]\ncommand = \"/opt/mcp-fs\"\n\
             env = { FS_MODE = \"ro\", FS_TOKEN = { secret = \"fs\" } }\n\
             [tools.docs]\nurl = \"https://mcp.example/x\"\n\
             [tools.docs.headers]\nAuthorization = { secret = \"docs\" }\n",
        )
        .expect("parses");
        let secret = |name: &str| ToolValue::Secret {
            secret: name.into(),
        };
        let mut env = pairs(&[("FS_MODE", "ro")]);
        env.insert("FS_TOKEN".into(), secret("fs"));
        assert_eq!(
            config.declared_servers(),
            [
                (
                    "docs".to_string(),
                    ToolServer::Http {
                        url: "https://mcp.example/x".into(),
                        headers: BTreeMap::from([("Authorization".into(), secret("docs"))]),
                    }
                ),
                (
                    "fs".to_string(),
                    ToolServer::Stdio {
                        program: "/opt/mcp-fs".into(),
                        args: Vec::new(),
                        env,
                    }
                ),
            ]
        );
        assert_eq!(config.unknown_keys(), Vec::<String>::new());
    }

    #[test]
    fn a_value_that_is_neither_a_string_nor_a_secrets_name_is_refused() {
        for value in [
            "{ secert = \"fs\" }",
            "{ secret = \"fs\", prefix = \"Bearer \" }",
            "{ secret = 482913 }",
            "482913",
            "{}",
        ] {
            let refusal = parse(&format!(
                "[tools.fs]\ncommand = \"/opt/mcp-fs\"\nenv = {{ A = {value} }}\n"
            ))
            .expect_err(value)
            .to_string();
            assert!(
                refusal.contains("a string or `{ secret = \"<name>\" }`"),
                "{refusal}"
            );
        }
    }

    #[test]
    fn off_withdraws_a_declared_server() {
        let config = parse("[tools.fs]\ncommand = \"/opt/mcp-fs\"\noff = true\n").expect("parses");
        assert_eq!(config.declared_servers(), Vec::new());
        assert!(config.tools_off().is_empty());
    }

    #[test]
    fn a_built_in_server_cannot_be_declared() {
        for name in BUILT_IN {
            assert_eq!(
                refused(&format!("[tools.{name}]\ncommand = \"/opt/mcp\"\n")),
                ToolServerError::BuiltIn("command")
            );
            assert_eq!(
                refused(&format!(
                    "[tools.{name}]\nurl = \"https://x\"\noff = true\n"
                )),
                ToolServerError::BuiltIn("url")
            );
        }
        assert_eq!(
            refused("[tools.uniji]\nenv = { A = \"b\" }\n"),
            ToolServerError::BuiltIn("env")
        );
        let refusal = parse("[tools.uniji]\ncommand = \"/opt/mcp\"\n").expect_err("refused");
        assert_eq!(
            refusal.to_string(),
            "/home/u/.config/uniji/config.toml: tool server \"uniji\" is built in, so `command` \
             cannot declare it: give the server another name"
        );
    }

    #[test]
    fn a_refused_command_is_not_repeated_in_the_message() {
        let refusal =
            parse("[tools.a]\ncommand = \"API_TOKEN=hidden /opt/mcp\"\n").expect_err("refused");
        assert!(!refusal.to_string().contains("hidden"), "{refusal}");
    }

    #[test]
    fn a_server_no_agent_could_be_handed_is_refused() {
        for (source, problem) in [
            (
                "[tools.a]\ncommand = \"/a\"\nurl = \"https://x\"\n",
                ToolServerError::TwoTransports,
            ),
            (
                "[tools.a]\nurl = \"https://x\"\nenv = { A = \"b\" }\n",
                ToolServerError::Unread {
                    key: "env",
                    beside: "command",
                },
            ),
            (
                "[tools.a]\nheaders = { A = \"b\" }\n",
                ToolServerError::Unread {
                    key: "headers",
                    beside: "url",
                },
            ),
            (
                "[tools.a]\ncommand = \"npx -y mcp\"\n",
                ToolServerError::RelativeProgram,
            ),
            (
                "[tools.a]\ncommand = \" \"\n",
                ToolServerError::RelativeProgram,
            ),
            (
                "[tools.a]\nurl = \"mcp.example\"\n",
                ToolServerError::NotHttp,
            ),
            ("[tools.a]\nurl = \"https://\"\n", ToolServerError::NotHttp),
            (
                "[tools.a]\nurl = \"https://?x=1\"\n",
                ToolServerError::NotHttp,
            ),
            (
                "[tools.a]\nurl = \"https://[broken\"\n",
                ToolServerError::NotHttp,
            ),
            (
                "[tools.\" \"]\nurl = \"https://x\"\n",
                ToolServerError::NoName,
            ),
        ] {
            assert_eq!(refused(source), problem, "{source}");
        }
        assert!(matches!(
            refused("[tools.a]\ncommand = \"/a 'b\"\n"),
            ToolServerError::Unsplittable(_)
        ));
    }

    #[test]
    fn an_mcp_tool_goes_wherever_a_command_does() {
        let server = "[tools.gate]\ncommand = \"/opt/gate\"\n";
        let hook = |event: crate::HookEvent, handler: &str| {
            parse(&format!(
                "{server}[[hooks]]\nevent = \"{event}\"\n{handler}\n"
            ))
        };
        for event in crate::HookEvent::ALL {
            let called = hook(event, "mcp-tool = { server = \"gate\", tool = \"check\" }");
            let run = hook(event, "command = \"b\"");
            assert_eq!(called.is_ok(), run.is_ok(), "{event}: {called:?}");
            let Ok(config) = called else { continue };
            assert_eq!(
                config.hooks[0].handler(),
                Some(Handler::McpTool(&crate::McpTool {
                    server: "gate".into(),
                    tool: "check".into(),
                }))
            );
        }
    }

    #[test]
    fn an_mcp_tool_of_a_server_the_daemon_cannot_reach_refuses_the_file() {
        for (tables, server, tool, said) in [
            ("", "gate", "check", "declared by no"),
            ("[tools.gate]\n", "gate", "check", "declared by no"),
            (
                "[tools.gate]\noff = true\n",
                "gate",
                "check",
                "turned `off`",
            ),
            (
                "[tools.gate]\ncommand = \"/opt/gate\"\noff = true\n",
                "gate",
                "check",
                "turned `off`",
            ),
            ("", "uniji", "check", "is built in"),
            (
                "[tools.uniji-review]\n",
                "uniji-review",
                "get",
                "is built in",
            ),
            (
                "[tools.gate]\ncommand = \"/opt/gate\"\n",
                "gate",
                " ",
                "`mcp-tool.tool` is empty",
            ),
        ] {
            let err = parse(&format!(
                "{tables}[[hooks]]\nevent = \"Stop\"\n\
                 mcp-tool = {{ server = \"{server}\", tool = \"{tool}\" }}\n"
            ))
            .expect_err("refuses");
            assert!(
                matches!(err, UserConfigError::Hook { index: 0, .. }),
                "{err:?}"
            );
            assert!(err.to_string().contains(said), "{tables}: {err}");
        }
        for handler in [
            "mcp-tool = { server = \"gate\" }",
            "mcp-tool = { server = \"gate\", tool = \"a\", command = \"/opt/gate\" }",
        ] {
            let source = format!("[[hooks]]\nevent = \"Stop\"\n{handler}\n");
            let err = parse(&source).expect_err("refuses");
            assert!(matches!(err, UserConfigError::Malformed { .. }), "{err:?}");
        }
    }
}
