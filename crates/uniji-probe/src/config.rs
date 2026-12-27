//! Manual, configuration-only scenarios against real agents.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;
use uniji_protocol::initialize::AgentCapabilitiesExt;
use uniji_protocol::initialize::InitializeRequestExt;

use serde::Serialize;
use serde_json::{Value, json};

use crate::{Reading, Wire};

/// The cases every run must read, in the order they run.
pub const CASES: &[&str] = &[
    "initialize",
    "preview",
    "create",
    "starting",
    "open",
    "model",
    "effort",
    "updates",
    "reopen",
    "cleanup",
];
const TIMEOUT: Duration = Duration::from_secs(90);

/// Files a run shares with the process that started it.
#[derive(Debug, Default)]
pub struct Control {
    /// Its presence asks the run to stop and clean up.
    pub cancel_file: Option<PathBuf>,
    /// Where the session to delete is written as soon as it exists.
    pub session_file: Option<PathBuf>,
}

impl Control {
    fn remember(&self, id: &str) -> Result<(), String> {
        if let Some(path) = &self.session_file {
            let bytes = serde_json::to_vec(id).map_err(|error| error.to_string())?;
            std::fs::write(path, bytes)
                .map_err(|error| format!("journaling owned session: {error}"))?;
        }
        Ok(())
    }
}

/// Everything a run read.
#[derive(Debug, Default, Serialize)]
pub struct Report {
    /// One reading per case that ran.
    pub readings: Vec<Reading>,
    /// Each configuration the session was seen in.
    pub configurations: Vec<Value>,
    /// The upstream `initialize` named.
    pub upstream: Option<Value>,
}

impl Report {
    /// Whether every one of [`CASES`] was read and passed.
    pub fn passed(&self) -> bool {
        CASES.iter().all(|case| {
            self.readings
                .iter()
                .any(|reading| reading.case == *case && reading.ok)
        }) && self.readings.iter().all(|reading| reading.ok)
    }
}

/// Refuses config options a client could not draw: no id, a repeated one, or a value that is not offered.
///
/// # Errors
///
/// Names the first option that is malformed.
pub fn validate(options: &Value) -> Result<(), String> {
    let options = options.as_array().ok_or("missing configOptions array")?;
    let mut ids = HashSet::new();
    for option in options {
        let id = option["configId"].as_str().ok_or("missing configId")?;
        if !ids.insert(id) {
            return Err(format!("duplicate configId {id}"));
        }
        if option["type"] != "select" {
            continue;
        }
        let choices = choices(option)?;
        let mut values = HashSet::new();
        for choice in &choices {
            let value = choice["value"].as_str().ok_or("missing choice value")?;
            if !values.insert(value) {
                return Err(format!("duplicate choice {id}/{value}"));
            }
        }
        let current = option["currentValue"]
            .as_str()
            .ok_or("missing currentValue")?;
        if !values.contains(current) {
            return Err(format!("{id} current value {current} is not listed"));
        }
    }
    let model = options
        .iter()
        .find(|option| option["category"] == "model")
        .ok_or("no model control")?;
    if let Some(effort) = options
        .iter()
        .find(|option| option["category"] == "thought_level")
    {
        let levels = choices(effort)?;
        for choice in choices(model)? {
            let id = choice["value"].as_str().unwrap_or_default();
            if levels.iter().any(|level| {
                id.ends_with(&format!(
                    "[{}]",
                    level["value"].as_str().unwrap_or_default()
                ))
            }) {
                return Err(format!("combined model/effort choice leaked: {id}"));
            }
        }
    }
    let models = choices(model)?;
    for choice in &models {
        if let Some((_, bare)) = choice["name"]
            .as_str()
            .and_then(|name| name.split_once(" · "))
            && choice["value"]
                .as_str()
                .is_some_and(|id| id.ends_with(&format!(":{bare}")))
            && models
                .iter()
                .filter(|other| {
                    other["value"]
                        .as_str()
                        .is_some_and(|id| id.ends_with(&format!(":{bare}")))
                })
                .count()
                == 1
            && !models.iter().any(|other| other["name"] == bare)
        {
            return Err(format!("redundant provider label: {}", choice["name"]));
        }
    }
    Ok(())
}

fn choices(option: &Value) -> Result<Vec<&Value>, String> {
    let listed = option["options"]
        .as_array()
        .ok_or("missing select options")?;
    let mut out = Vec::new();
    for choice in listed {
        if let Some(group) = choice["options"].as_array() {
            out.extend(group);
        } else {
            out.push(choice);
        }
    }
    Ok(out)
}

fn record(
    report: &mut Report,
    case: &'static str,
    result: Result<String, String>,
) -> Result<(), String> {
    let ok = result.is_ok();
    let detail = result.clone().unwrap_or_else(|error| error);
    report.readings.push(Reading { case, ok, detail });
    result.map(|_| ())
}

struct Client<W> {
    wire: W,
    id: u64,
    events: Vec<Value>,
    control: std::sync::Arc<Control>,
}

impl<W: Wire> Client<W> {
    fn new(wire: W, control: std::sync::Arc<Control>) -> Self {
        Self {
            wire,
            id: 0,
            events: Vec::new(),
            control,
        }
    }

    async fn frame(&mut self, deadline: tokio::time::Instant) -> Result<Value, String> {
        let text = tokio::time::timeout_at(deadline, self.wire.next())
            .await
            .map_err(|_| "configuration request timed out".to_string())?
            .ok_or("translator closed")?;
        serde_json::from_str(&text).map_err(|error| error.to_string())
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value, String> {
        if method != "session/delete"
            && self
                .control
                .cancel_file
                .as_ref()
                .is_some_and(|path| path.exists())
        {
            return Err("configuration run cancelled".into());
        }
        self.id += 1;
        self.wire
            .send(
                json!({"jsonrpc":"2.0", "id":self.id, "method":method, "params":params})
                    .to_string(),
            )
            .await
            .map_err(|error| error.to_string())?;
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            let frame = self.frame(deadline).await?;
            if frame["id"] == self.id {
                if !frame["error"].is_null() {
                    if method == "session/options"
                        && let Some(id) = frame
                            .pointer("/error/data/cleanupSessionId")
                            .and_then(Value::as_str)
                    {
                        self.control.remember(id)?;
                    }
                    return Err(format!("{method}: {}", frame["error"]));
                }
                return frame
                    .get("result")
                    .cloned()
                    .ok_or_else(|| format!("{method}: no result"));
            }
            if let Some(changed) = config_changed(&frame) {
                self.events.push(changed);
            }
        }
    }

    async fn initialize(&mut self) -> Result<Value, String> {
        let params = uniji_protocol::initialize::InitializeRequest::uniji_client(
            uniji_protocol::initialize::Implementation::new(
                "uniji-agent-check",
                env!("CARGO_PKG_VERSION"),
            ),
        );
        self.call(
            "initialize",
            serde_json::to_value(params).map_err(|error| error.to_string())?,
        )
        .await
    }

    async fn updated(&mut self, session: &str, expected: &Value) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            if self
                .events
                .iter()
                .any(|event| event["sessionId"] == session && event["configOptions"] == *expected)
            {
                return Ok(());
            }
            let frame = self.frame(deadline).await?;
            if let Some(changed) = config_changed(&frame) {
                self.events.push(changed);
            }
        }
    }
}

/// A `config_option_update`, as `{sessionId, configOptions}`.
fn config_changed(frame: &Value) -> Option<Value> {
    let params = &frame["params"];
    (frame["method"] == "session/update"
        && params["update"]["sessionUpdate"] == "config_option_update")
        .then(|| json!({"sessionId": params["sessionId"], "configOptions": params["update"]["configOptions"]}))
}

fn snapshot(report: &mut Report, case: &str, result: &Value) -> Result<Value, String> {
    let options = result
        .get("configOptions")
        .cloned()
        .ok_or("no configOptions")?;
    report
        .configurations
        .push(json!({"case":case,"configOptions":options}));
    validate(&options)?;
    Ok(options)
}

/// Creates only disposable sessions; every known session id is deleted even
/// after a failed case. No prompt operation exists in this scenario.
pub async fn run<W: Wire>(
    mut open: impl AsyncFnMut() -> anyhow::Result<W>,
    adapter: &str,
    cwd: &Path,
    control: Control,
) -> Report {
    let mut report = Report::default();
    let control = std::sync::Arc::new(control);
    let mut client = match open().await {
        Ok(wire) => Client::new(wire, std::sync::Arc::clone(&control)),
        Err(error) => {
            let _ = record(&mut report, "initialize", Err(error.to_string()));
            return report;
        }
    };
    let mut created = None;
    if let Err(error) = scenario(
        &mut client,
        &mut open,
        adapter,
        cwd,
        &mut created,
        &mut report,
    )
    .await
    {
        let _ = record(&mut report, "scenario", Err(error));
    }
    if let Some(id) = created {
        let result = client
            .call("session/delete", json!({"sessionId":id}))
            .await
            .and_then(|_| {
                if let Some(path) = &control.session_file {
                    std::fs::remove_file(path)
                        .map_err(|error| format!("clearing owned-session journal: {error}"))?;
                }
                Ok("deleted probe session".into())
            });
        let _ = record(&mut report, "cleanup", result);
    }
    report
}

async fn scenario<W: Wire>(
    client: &mut Client<W>,
    open: &mut impl AsyncFnMut() -> anyhow::Result<W>,
    adapter: &str,
    cwd: &Path,
    created: &mut Option<String>,
    report: &mut Report,
) -> Result<(), String> {
    initialize(client, adapter, report).await?;
    let preview = client
        .call(
            "session/options",
            json!({"cwd":cwd,"_meta":{"sh.uniji/sessionOptions":{"agent":adapter}}}),
        )
        .await;
    let preview = preview.and_then(|value| snapshot(report, "preview", &value));
    record(
        report,
        "preview",
        preview
            .as_ref()
            .map(|_| "declaration valid".into())
            .map_err(Clone::clone),
    )?;
    let starting = change(&preview?, "model")?;
    let config: Vec<Value> = starting
        .iter()
        .map(|(id, value)| json!({"configId":id,"type":"id","value":value}))
        .collect();
    let new = client
        .call(
            "session/new",
            json!({"cwd":cwd,"configOptions":config,"_meta":{"sh.uniji/sessionNew":{"agent":adapter}}}),
        )
        .await;
    let mut options = match new {
        Ok(value) => {
            *created = value["sessionId"].as_str().map(str::to_string);
            if let Some(id) = created.as_deref() {
                client.control.remember(id)?;
            }
            record(
                report,
                "create",
                created
                    .clone()
                    .ok_or_else(|| "new session has no id".to_string()),
            )?;
            snapshot(report, "create", &value)?
        }
        Err(error) => return record(report, "create", Err(error)),
    };
    let check_starting = match &starting {
        Some((id, value)) if current(&options, id) != Some(value.as_str()) => {
            Err(format!("starting {id} did not become {value}"))
        }
        Some((id, value)) => Ok(format!("starting {id} → {value}")),
        None => Ok("not applicable: no alternative model declared".into()),
    };
    record(report, "starting", check_starting)?;
    let id = created.as_deref().ok_or("new session has no id")?;
    let mut observer = Client::new(
        open().await.map_err(|error| error.to_string())?,
        std::sync::Arc::clone(&client.control),
    );
    observer.initialize().await?;
    // Opening only reads: a connection hears a session's updates once it resumed it.
    // docs/protocol/subscriptions.md
    let opened = match observer
        .call("session/resume", json!({"sessionId":id}))
        .await
    {
        Ok(_) => {
            observer
                .call("_sh.uniji/session/open", json!({"sessionId":id}))
                .await
        }
        Err(error) => Err(error),
    };
    let opened = opened.and_then(|value| {
        let read = snapshot(report, "open", &value)?;
        if read == options {
            Ok("observer sees creation config".into())
        } else {
            Err("open differs from creation config".into())
        }
    });
    record(report, "open", opened)?;
    options = changes(client, &mut observer, id, options, report).await?;
    let mut reopened = Client::new(
        open().await.map_err(|error| error.to_string())?,
        std::sync::Arc::clone(&client.control),
    );
    reopened.initialize().await?;
    let result = reopened
        .call("_sh.uniji/session/open", json!({"sessionId":id}))
        .await;
    let result = result.and_then(|value| {
        if snapshot(report, "reopen", &value)? == options {
            Ok("fresh connection sees changed config".into())
        } else {
            Err("reopen lost configuration changes".into())
        }
    });
    record(report, "reopen", result)
}

async fn initialize<W: Wire>(
    client: &mut Client<W>,
    adapter: &str,
    report: &mut Report,
) -> Result<(), String> {
    let initialized = client.initialize().await;
    if let Ok(value) = &initialized {
        report.upstream = value
            .pointer("/capabilities/_meta/sh.uniji~1upstream")
            .cloned();
    }
    record(
        report,
        "initialize",
        initialized.and_then(|value| {
            let capabilities: uniji_protocol::initialize::AgentCapabilities =
                serde_json::from_value(value["capabilities"].clone())
                    .map_err(|_| "no capabilities")?;
            let adapters = capabilities.adapters();
            if adapters
                .iter()
                .any(|entry| entry.name == adapter && entry.available)
            {
                Ok(format!("{adapter} available"))
            } else {
                Err(format!(
                    "{adapter} unavailable or unsupported by this backend"
                ))
            }
        }),
    )
}

async fn changes<W: Wire>(
    client: &mut Client<W>,
    observer: &mut Client<W>,
    id: &str,
    mut options: Value,
    report: &mut Report,
) -> Result<Value, String> {
    let mut updates = 0;
    for (case, category) in [("model", "model"), ("effort", "thought_level")] {
        let change = change(&options, category)?;
        let Some((config_id, value)) = change else {
            record(
                report,
                case,
                Ok("not applicable: no alternative declared".into()),
            )?;
            continue;
        };
        let changed = client
            .call(
                "session/set_config_option",
                json!({"sessionId":id,"configId":config_id,"type":"id","value":value}),
            )
            .await;
        let checked = changed.and_then(|value| snapshot(report, case, &value));
        let checked = checked.and_then(|next| {
            if category == "thought_level" && selected_model(&next) != selected_model(&options) {
                return Err("changing effort changed the selected model".into());
            }
            if current(&next, &config_id) == Some(value.as_str()) {
                Ok(next)
            } else {
                Err(format!("{config_id} did not change to {value}"))
            }
        });
        match checked {
            Ok(next) => {
                options = next;
                record(report, case, Ok(format!("{config_id} → {value}")))?;
            }
            Err(error) => {
                record(report, case, Err(error))?;
                return Err("configuration change failed".into());
            }
        }
        record(
            report,
            "updates",
            observer
                .updated(id, &options)
                .await
                .map(|()| "observer received changed config".into()),
        )?;
        updates += 1;
    }
    if updates == 0 {
        record(
            report,
            "updates",
            Ok("not applicable: no mutable model/effort alternatives".into()),
        )?;
    }
    Ok(options)
}

fn selected_model(options: &Value) -> Option<&str> {
    options
        .as_array()?
        .iter()
        .find(|option| option["category"] == "model")?["currentValue"]
        .as_str()
}

fn current<'a>(options: &'a Value, id: &str) -> Option<&'a str> {
    options
        .as_array()?
        .iter()
        .find(|option| option["configId"] == id)?["currentValue"]
        .as_str()
}

fn change(options: &Value, category: &str) -> Result<Option<(String, String)>, String> {
    let Some(option) = options
        .as_array()
        .and_then(|options| options.iter().find(|option| option["category"] == category))
    else {
        return Ok(None);
    };
    let id = option["configId"].as_str().ok_or("control has no id")?;
    let mut available = choices(option)?;
    if category == "model" {
        available.reverse();
    }
    let alternative = available
        .into_iter()
        .find(|choice| choice["value"] != option["currentValue"]);
    Ok(alternative.and_then(|choice| {
        choice["value"]
            .as_str()
            .map(|value| (id.to_string(), value.to_string()))
    }))
}

#[cfg(test)]
mod tests {
    use uniji_protocol::sequence::Topic;
    use uniji_server::delivery::{Delivery, SetUpVerb};

    use super::*;
    fn declaration() -> Value {
        json!([{"configId":"model","category":"model","type":"select","currentValue":"m","options":[{"value":"m","name":"M"},{"value":"n","name":"N"}]}])
    }
    #[test]
    fn missing_and_invalid_choices_are_failures() {
        assert!(validate(&Value::Null).is_err());
        assert!(validate(&json!([])).is_err());
        let mut options = declaration();
        options[0]["currentValue"] = json!("absent");
        assert!(validate(&options).is_err());
        options = declaration();
        options[0]["options"][1]["value"] = json!("m");
        assert!(validate(&options).is_err());
    }
    #[test]
    fn bounded_changes_use_declared_alternatives() {
        assert_eq!(
            change(&declaration(), "model").unwrap(),
            Some(("model".into(), "n".into()))
        );
        assert_eq!(change(&declaration(), "thought_level").unwrap(), None);
    }
    #[test]
    fn absent_readings_and_cleanup_failures_cannot_pass() {
        let mut report = Report::default();
        assert!(!report.passed());
        report.readings = CASES
            .iter()
            .map(|case| Reading {
                case,
                ok: true,
                detail: String::new(),
            })
            .collect();
        assert!(report.passed());
        report.readings.push(Reading {
            case: "cleanup",
            ok: false,
            detail: "refused".into(),
        });
        assert!(!report.passed());
    }
    struct Fake {
        state: std::sync::Arc<std::sync::Mutex<State>>,
        receive: tokio::sync::mpsc::UnboundedReceiver<String>,
        connection: usize,
    }
    struct Connection {
        send: tokio::sync::mpsc::UnboundedSender<String>,
        delivery: Delivery,
    }
    struct State {
        options: Value,
        connections: Vec<Connection>,
        methods: Vec<String>,
        fault: Fault,
        cancel_file: PathBuf,
    }
    impl Fake {
        fn open(state: &std::sync::Arc<std::sync::Mutex<State>>) -> Self {
            let (send, receive) = tokio::sync::mpsc::unbounded_channel();
            let mut held = state.lock().unwrap();
            held.connections.push(Connection {
                send,
                delivery: Delivery::promoted(true),
            });
            Self {
                state: state.clone(),
                receive,
                connection: held.connections.len() - 1,
            }
        }
    }
    impl Wire for Fake {
        fn send(&mut self, frame: String) -> impl Future<Output = anyhow::Result<()>> {
            std::future::ready(self.respond(&frame))
        }
        async fn next(&mut self) -> Option<String> {
            self.receive.recv().await
        }
    }
    impl Fake {
        fn respond(&mut self, frame: &str) -> anyhow::Result<()> {
            let request: Value = serde_json::from_str(frame)?;
            let method = request["method"].as_str().unwrap();
            let mut state = self.state.lock().unwrap();
            state.methods.push(method.into());
            let mut error = None;
            let result = match method {
                "initialize" => {
                    let _: uniji_protocol::initialize::InitializeRequest =
                        serde_json::from_value(request["params"].clone())?;
                    json!({"capabilities":{"_meta":{"sh.uniji/agents":[{"name":"test","command":"test","available":true}],"sh.uniji/upstream":{"name":"test","version":"1"}}}})
                }
                "session/options" | "session/resume" => json!({"configOptions":state.options}),
                "session/new" => {
                    if !matches!(state.fault, Fault::IgnoredStarting)
                        && let Some(config) = request["params"]["configOptions"].as_array()
                    {
                        for starting in config {
                            if let Some(option) = state
                                .options
                                .as_array_mut()
                                .unwrap()
                                .iter_mut()
                                .find(|option| option["configId"] == starting["configId"])
                            {
                                option["currentValue"] = starting["value"].clone();
                            }
                        }
                    }
                    if matches!(state.fault, Fault::CancelAfterCreate) {
                        std::fs::write(&state.cancel_file, "cancel")?;
                    }
                    json!({"sessionId":"owned","configOptions":state.options})
                }
                "_sh.uniji/session/open" => {
                    json!({"configOptions":if matches!(state.fault, Fault::InvalidOpenAndCleanup) { json!([]) } else { state.options.clone() }})
                }
                "session/set_config_option" => {
                    let id = &request["params"]["configId"];
                    if let Some(option) = state
                        .options
                        .as_array_mut()
                        .unwrap()
                        .iter_mut()
                        .find(|option| option["configId"] == *id)
                    {
                        option["currentValue"] = request["params"]["value"].clone();
                    }
                    if matches!(state.fault, Fault::EffortResetsModel) && id == "effort" {
                        state.options[0]["currentValue"] = json!("n");
                    }
                    if !matches!(state.fault, Fault::MissingUpdate) {
                        let event = json!({"method":"session/update","params":{"sessionId":"owned","update":{"sessionUpdate":"config_option_update","configOptions":state.options}}}).to_string();
                        let topic = Topic::Session("owned".into());
                        for connection in &state.connections {
                            if connection.delivery.wants(Some(&topic), None) {
                                let _ = connection.send.send(event.clone());
                            }
                        }
                    }
                    json!({"configOptions":state.options})
                }
                "session/delete" => {
                    if matches!(state.fault, Fault::InvalidOpenAndCleanup) {
                        error = Some(json!({"code":-1,"message":"cleanup refused"}));
                    }
                    json!({})
                }
                _ => anyhow::bail!("unexpected method {method}"),
            };
            let connection = &mut state.connections[self.connection];
            if error.is_none()
                && let Some(verb) = SetUpVerb::of(method, &request["params"])
            {
                connection.delivery.answered(&verb, Some(&result));
            }
            connection.send.send(
                if let Some(error) = error {
                    json!({"id":request["id"],"error":error})
                } else {
                    json!({"id":request["id"],"result":result})
                }
                .to_string(),
            )?;
            Ok(())
        }
    }
    #[derive(Clone, Copy)]
    enum Fault {
        Healthy,
        MissingUpdate,
        InvalidOpenAndCleanup,
        IgnoredStarting,
        EffortResetsModel,
        CancelAfterCreate,
    }
    async fn exercise(fault: Fault) -> (Report, Vec<String>) {
        let temp = tempfile::tempdir().unwrap();
        let cancel_file = temp.path().join("cancel");
        let session_file = temp.path().join("session");
        let state = std::sync::Arc::new(std::sync::Mutex::new(State {
            options: {
                let mut options = declaration();
                options.as_array_mut().unwrap().push(json!({"configId":"effort","type":"select","category":"thought_level","currentValue":"low","options":[{"value":"low","name":"Low"},{"value":"high","name":"High"}]}));
                options
            },
            connections: Vec::new(),
            methods: Vec::new(),
            fault,
            cancel_file: cancel_file.clone(),
        }));
        let report = run(
            async || Ok(Fake::open(&state)),
            "test",
            Path::new("/tmp"),
            Control {
                cancel_file: Some(cancel_file),
                session_file: Some(session_file.clone()),
            },
        )
        .await;
        if matches!(fault, Fault::InvalidOpenAndCleanup) {
            assert_eq!(std::fs::read_to_string(session_file).unwrap(), "\"owned\"");
        } else {
            assert!(!session_file.exists());
        }
        let methods = state.lock().unwrap().methods.clone();
        (report, methods)
    }
    #[tokio::test(start_paused = true)]
    async fn scenario_checks_changes_and_reopen_without_sending_prompts() {
        let (report, methods) = exercise(Fault::Healthy).await;
        assert!(report.passed(), "{:?}", report.readings);
        assert!(methods.iter().all(|method| {
            [
                "initialize",
                "session/options",
                "session/new",
                "session/resume",
                "_sh.uniji/session/open",
                "session/set_config_option",
                "session/delete",
            ]
            .contains(&method.as_str())
        }));
        assert_eq!(methods.last().map(String::as_str), Some("session/delete"));
    }
    #[tokio::test(start_paused = true)]
    async fn a_missing_update_fails_and_still_deletes_the_owned_session() {
        let (report, methods) = exercise(Fault::MissingUpdate).await;
        assert!(!report.passed());
        assert!(
            report
                .readings
                .iter()
                .any(|reading| reading.case == "updates" && !reading.ok)
        );
        assert_eq!(methods.last().map(String::as_str), Some("session/delete"));
    }
    #[tokio::test(start_paused = true)]
    async fn malformed_open_and_refused_cleanup_are_both_reported() {
        let (report, methods) = exercise(Fault::InvalidOpenAndCleanup).await;
        assert!(!report.passed());
        assert!(
            report
                .readings
                .iter()
                .any(|reading| reading.case == "open" && !reading.ok)
        );
        assert!(
            report
                .readings
                .iter()
                .any(|reading| reading.case == "cleanup" && !reading.ok)
        );
        assert!(
            !methods
                .iter()
                .any(|method| method == "session/set_config_option")
        );
    }
    #[tokio::test(start_paused = true)]
    async fn an_ignored_starting_model_is_detected() {
        let (report, methods) = exercise(Fault::IgnoredStarting).await;
        assert!(!report.passed());
        assert!(
            report
                .readings
                .iter()
                .any(|reading| reading.case == "starting" && !reading.ok)
        );
        assert_eq!(methods.last().map(String::as_str), Some("session/delete"));
    }
    #[tokio::test(start_paused = true)]
    async fn an_effort_change_that_resets_the_model_fails() {
        let (report, _) = exercise(Fault::EffortResetsModel).await;
        assert!(!report.passed());
        assert!(
            report
                .readings
                .iter()
                .any(|reading| reading.case == "effort" && !reading.ok)
        );
    }
    #[test]
    fn a_provider_prefix_kept_to_avoid_a_bare_label_collision_is_valid() {
        let mut options = declaration();
        options[0]["currentValue"] = json!("a:m");
        options[0]["options"] = json!([{"value":"a:m","name":"A · m"},{"value":"x","name":"m"}]);
        assert!(validate(&options).is_ok());
    }
    #[tokio::test(start_paused = true)]
    async fn cancellation_after_creation_still_deletes_the_journaled_session() {
        let (report, methods) = exercise(Fault::CancelAfterCreate).await;
        assert!(!report.passed());
        assert_eq!(methods.last().map(String::as_str), Some("session/delete"));
        assert!(
            report
                .readings
                .iter()
                .any(|reading| reading.case == "cleanup" && reading.ok)
        );
        assert!(
            !methods
                .iter()
                .any(|method| method == "session/set_config_option")
        );
    }
}
