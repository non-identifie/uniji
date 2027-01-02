//! The cases the translators share, over a scripted Paseo.

use tempfile::TempDir;
use uniji_server::testing::cases::{Known, Stage, Subject};

use super::*;

const AGENT: &str = "a1";

struct Paseo {
    hub: Arc<Hub>,
    requests: Arc<std::sync::Mutex<Vec<Value>>>,
    _uploads: TempDir,
}

fn agent_at(stage: Stage) -> Value {
    let mut agent = paseo_agent(AGENT, "claude");
    let asking = match stage {
        Stage::Idle => return agent,
        Stage::TurnRunning => json!([]),
        Stage::AskingPermission => json!([
            {"id": "permission-1", "provider": "claude", "name": "Bash", "kind": "tool"},
        ]),
        Stage::AskingQuestion => json!([
            {"id": "permission-1", "provider": "claude", "name": "AskUserQuestion", "kind": "question",
             "input": {"questions": [
                {"question": "Which store?", "header": "Store", "multiSelect": false,
                 "options": [{"label": "Postgres"}, {"label": "SQLite"}]},
             ]}},
        ]),
    };
    agent["status"] = json!("running");
    agent["pendingPermissions"] = asking;
    agent
}

fn providers() -> Value {
    let ready = |provider: &str, model: &str| {
        json!({"provider": provider, "status": "ready",
            "models": [{"id": model, "label": model, "isDefault": true}]})
    };
    json!([ready("claude", "opus"), ready("codex", "gpt")])
}

fn upserted(agent: &Value) -> Value {
    json!({"type": "agent_update", "payload": {"kind": "upsert", "agent": agent}})
}

fn changed(agent: &Value, changes: &[(&str, Value)]) -> Value {
    let mut agent = agent.clone();
    agent["updatedAt"] = json!(jiff::Timestamp::now().to_string());
    for (key, value) in changes {
        agent[*key] = value.clone();
    }
    agent
}

fn stored(uploads: &Path, request: &Value) -> Value {
    let path = uploads.join(request["fileName"].as_str().expect("a name"));
    std::fs::write(&path, "stored").expect("written");
    json!({"id": "upload_1", "path": path, "fileName": request["fileName"],
        "mimeType": request["mimeType"], "size": request["size"]})
}

/// What Paseo pushes ahead of its answer to `request`, in the order `agent-manager.ts` emits it.
fn pushed_by(request: &Value, agent: &Value) -> Vec<Value> {
    match request["type"].as_str().unwrap_or_default() {
        "archive_agent_request" => {
            let at = json!(jiff::Timestamp::now().to_string());
            vec![upserted(&changed(
                agent,
                &[("status", json!("closed")), ("archivedAt", at)],
            ))]
        }
        "delete_agent_request" => vec![json!({"type": "agent_update", "payload": {
            "kind": "remove", "agentId": request["agentId"],
        }})],
        "agent_permission_response" => vec![
            upserted(&changed(agent, &[("pendingPermissions", json!([]))])),
            json!({"type": "agent_permission_resolved", "payload": {
                "agentId": request["agentId"], "requestId": request["requestId"],
                "resolution": request["response"],
            }}),
        ],
        _ => Vec::new(),
    }
}

impl Subject for Paseo {
    type Hub = Hub;

    const KNOWN: &'static [Known] = &[];

    async fn at(stage: Stage) -> Self {
        let uploads = tempfile::tempdir().expect("a directory");
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (push, pushes) = mpsc::unbounded_channel();
        let agent = agent_at(stage);
        let otherwise = paseo_idle(vec![agent.clone()]);
        let (heard, upload_dir) = (Arc::clone(&requests), uploads.path().to_path_buf());
        let (upstream, _) = crate::upstream::fake(move |request| {
            locked(&heard).push(request.clone());
            for frame in pushed_by(request, &agent) {
                push.send(frame).expect("pump alive");
            }
            let payload = match request["type"].as_str().unwrap_or_default() {
                "get_providers_snapshot_request" => json!({"entries": providers()}),
                "fetch_agent_request" => json!({"agent": agent}),
                "create_agent_request" => {
                    let provider = request["config"]["provider"].as_str().expect("a provider");
                    json!({"agent": paseo_agent(&format!("new-{provider}"), provider)})
                }
                "file.upload.request" => json!({"file": stored(&upload_dir, request)}),
                "agent_permission_response" => return Vec::new(),
                _ => return otherwise(request),
            };
            vec![json!({"type": "reply", "payload": payload})]
        });
        let hub = started(upstream).await;
        tokio::spawn(Arc::clone(&hub).pump(pushes));
        Self {
            hub,
            requests,
            _uploads: uploads,
        }
    }

    fn hub(&self) -> Arc<Hub> {
        Arc::clone(&self.hub)
    }

    fn session(&self) -> String {
        AGENT.to_string()
    }

    fn cwd(&self) -> String {
        "/tmp".to_string()
    }

    fn started_on(&self) -> Vec<String> {
        self.sent("create_agent_request")
            .iter()
            .filter_map(|create| create["config"]["provider"].as_str().map(String::from))
            .collect()
    }

    fn answers_sent(&self) -> usize {
        self.sent("agent_permission_response").len()
    }

    /// Paseo cancels an agent's turn and frees it as it archives it.
    fn told_to_stop(&self) -> bool {
        ["cancel_agent_request", "archive_agent_request"]
            .into_iter()
            .any(|kind| !self.sent(kind).is_empty())
    }
}

impl Paseo {
    fn sent(&self, kind: &str) -> Vec<Value> {
        locked(&self.requests)
            .iter()
            .filter(|request| request["type"] == kind)
            .cloned()
            .collect()
    }
}

uniji_server::shared_cases!(Paseo);
