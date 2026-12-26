//! What the hub reads from and writes into the frames it passes on: a handshake's members, a
//! list answer's `_meta`, and what a relayed server is greeted and resumed with.

use serde::Deserialize as _;
use serde_json::{Value, json};

use uniji_protocol::backend::AdvertisedBackend;
use uniji_protocol::initialize::{AgentCapabilities, InitializeRequestMeta};
use uniji_protocol::meta::key;

/// The members of `_meta["sh.uniji/initialize"]` a relayed server is handed; the rest, a
/// credential the daemon issued among them, stay with the core.
const GREETING_MEMBERS: &[&str] = &["profile", "version"];

/// Sets `member` of a list answer's `_meta["sh.uniji/sessionList"]`, making each level an
/// object whatever a server put there.
pub(super) fn set_list_meta(answer: &mut Value, member: &str, value: Value) {
    if !answer.is_object() {
        *answer = json!({});
    }
    if !answer["_meta"].is_object() {
        answer["_meta"] = json!({});
    }
    if !answer["_meta"][key::SESSION_LIST].is_object() {
        answer["_meta"][key::SESSION_LIST] = json!({});
    }
    answer["_meta"][key::SESSION_LIST][member] = value;
}

pub(super) fn unavailable(mut agents: Value) -> Value {
    for agent in agents.as_array_mut().into_iter().flatten() {
        if let Some(agent) = agent.as_object_mut() {
            agent.insert("available".to_string(), false.into());
        }
    }
    agents
}

/// Whether any of `agents` can run, so the first of them is the server's default.
pub(super) fn offers_one(agents: &Value) -> bool {
    agents.as_array().is_some_and(|agents| {
        agents
            .iter()
            .any(|agent| agent.get("available") != Some(&Value::Bool(false)))
    })
}

pub(super) fn agents_of(handshake: &mut Value) -> Option<&mut Value> {
    handshake
        .get_mut("capabilities")?
        .get_mut("_meta")?
        .get_mut(key::AGENTS)
}

/// What a handshake lists under `sh.uniji/backends`, itself first; none when it is undecodable.
pub(super) fn listed_backends(handshake: &Value) -> Vec<AdvertisedBackend> {
    handshake
        .pointer(&format!(
            "/capabilities/_meta/{}",
            key::BACKENDS.replace('/', "~1")
        ))
        .and_then(|listed| Vec::<AdvertisedBackend>::deserialize(listed).ok())
        .unwrap_or_default()
}

/// Whether a peer listing `listed` already reaches the hub listing itself as `own`, which a peer
/// relaying it nests under `nested`.
pub(super) fn lists_hub(listed: &[AdvertisedBackend], own: &str, nested: &str) -> bool {
    listed.iter().enumerate().any(|(index, backend)| {
        let id = backend.id.rsplit('/').next();
        backend.kind == "uniji" && (id == Some(own) || index > 0 && id == Some(nested))
    })
}

pub(super) fn declares_capabilities(handshake: &Value) -> bool {
    handshake
        .get("capabilities")
        .is_some_and(|declared| AgentCapabilities::deserialize(declared).is_ok())
}

pub(super) fn declares_uniji(greeting: &Value) -> bool {
    greeting
        .get("_meta")
        .and_then(|meta| meta.get(key::INITIALIZE))
        .is_some_and(|members| InitializeRequestMeta::deserialize(members).is_ok())
}

/// What resumes a session a request made or resumed, replaying nothing: the request's MCP
/// servers, roots and instructions.
pub(super) fn resuming(params: Option<&Value>) -> Value {
    let mut resumes = json!({});
    for member in ["mcpServers", "additionalDirectories", "systemPrompt"] {
        if let Some(value) = params.and_then(|params| params.get(member)) {
            resumes[member] = value.clone();
        }
    }
    resumes
}

/// What the relayed servers are greeted with: the client's handshake, for the client profile
/// only, its Uniji members cut to [`GREETING_MEMBERS`].
pub(super) fn greeting(params: Option<&Value>) -> Option<Value> {
    let mut greeting = params?.clone();
    if let Some(members) = greeting
        .get_mut("_meta")
        .and_then(|meta| meta.get_mut(key::INITIALIZE))
        .and_then(Value::as_object_mut)
    {
        if members
            .get("profile")
            .is_some_and(|profile| profile != "client")
        {
            return None;
        }
        members.retain(|member, _| GREETING_MEMBERS.contains(&member.as_str()));
    }
    Some(greeting)
}
