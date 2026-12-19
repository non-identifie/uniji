//! The serialized wire shape of every client-facing type, pinned against a
//! checked-in golden.
//!
//! **What this buys.** A client not built from this crate writes its wire types
//! by hand, which leaves nothing to notice when a field is added here and that
//! client is not told. Each gap is a window where a client is silently wrong
//! about the wire. This test closes it at commit one — changing a covered type
//! reddens the tests without any client file being touched.
//!
//! **What it is not.** Not a schema, and not a generator. A regenerate-and-diff
//! gate fails when somebody forgets to run a generator; this fails when the
//! wire actually changes. It also says nothing about behaviour — that is the
//! fixture daemon the client suites drive, which this sits beside rather than
//! replaces.
//!
//! **Updating it.** When a shape change is intended, `UPDATE_WIRE_GOLDEN=1
//! cargo test -p uniji-protocol --test wire_shape` rewrites the golden. The diff it
//! produces is the thing to read: every line in it is a client that now has to
//! be told.

// allow-expect-in-tests covers only `#[test]` functions, and a helper panicking
// is how a test reports a broken fixture.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use agent_client_protocol_schema::IndexMap;
use std::path::PathBuf;

use golden::{Snapshot, render_shape};
use serde::Serialize;
use serde_json::{Value, json};
use uniji_protocol::account::*;
use uniji_protocol::auth::*;
use uniji_protocol::backend::{AdvertisedBackend, BackendChangedNotification, BackendLink};
use uniji_protocol::directory::*;
use uniji_protocol::elicitation::*;
use uniji_protocol::entry::*;
use uniji_protocol::envelope::*;
use uniji_protocol::event::*;
use uniji_protocol::file::*;
use uniji_protocol::initialize::*;
use uniji_protocol::permission::*;
use uniji_protocol::prompt::*;
use uniji_protocol::push::*;
use uniji_protocol::sequence::*;
use uniji_protocol::session::*;
use uniji_protocol::session_options::*;
use uniji_protocol::update::EntryOp;
use uniji_protocol::{method, notification};

#[path = "support/golden.rs"]
mod golden;

#[path = "wire_shape/frames.rs"]
mod frames;

#[path = "wire_shape/rewind.rs"]
mod rewind;

use rewind::{cursor, rewind_specimens};

#[path = "wire_shape/frame_rules.rs"]
mod frame_rules;

#[path = "support/frames.rs"]
mod frame_files;

const GOLDEN_FILE: &str = "tests/wire-shape.golden";

const REGENERATE: &str = "UPDATE_WIRE_GOLDEN=1 cargo test -p uniji-protocol --test wire_shape";

/// The floor under how much this guard covers.
///
/// Every other check here compares the snapshot to the golden, which means a
/// snapshot that stopped registering specimens agrees with a golden regenerated
/// from it — permanently green, with nothing being compared. The answer is an
/// absolute floor that a regeneration cannot launder.
///
/// Set just under the current specimen count rather than comfortably below it.
/// A slack floor is barely a floor: at half the real count, a guard gutted to
/// a handful of specimens still clears it. Raise it when coverage genuinely
/// grows. Lowering it is a decision to cover less, and should read like one in
/// the diff.
const MIN_SPECIMENS: usize = 88;

const GOLDEN_HEADER: &str = "\
# The serialized wire shape of the Uniji protocol's client-facing types.
#
# Generated — see crates/uniji-protocol/tests/wire_shape.rs, which is also where
# the specimens live. Regenerate with:
#
#   UPDATE_WIRE_GOLDEN=1 cargo test -p uniji-protocol --test wire_shape
#
# A line moving here means a client has to be told. That is the whole point of
# the file: read the diff before regenerating it.

";

/// Build one representative value of every client-facing type.
///
/// Two rules hold throughout, and both are load-bearing:
///
/// **Struct literals are exhaustive** — no `..Default::default()`. A field
/// added to a covered struct must fail to compile here, which is an even
/// earlier signal than the golden diff; `..Default::default()` would absorb it
/// silently and hand the new field to the clients unannounced.
///
/// **Every optional field is populated.** A `None` under
/// `skip_serializing_if` leaves no key on the wire, so a specimen that left one
/// unset would pin a shape no daemon ever sends and stay green when that key's
/// spelling changed.
///
/// Transcript types are the one deliberate gap. `TranscriptEntry` and
/// `EntryBody` are a large surface of their own, and the specimens that reach
/// them carry empty vectors so the boundary is visible here rather than implied
/// — see the `transcript`-shaped tasks for closing it.
fn specimens() -> Snapshot {
    let mut snap = Snapshot::default();
    envelope_specimens(&mut snap);
    handshake_specimens(&mut snap);
    session_list_specimens(&mut snap);
    account_specimens(&mut snap);
    permission_specimens(&mut snap);
    elicitation_specimens(&mut snap);
    media_specimens(&mut snap);
    config_specimens(&mut snap);
    subscription_specimens(&mut snap);
    verb_specimens(&mut snap);
    notification_specimens(&mut snap);
    name_specimens(&mut snap);
    snap
}

/// The frame every message travels in.
fn envelope_specimens(snap: &mut Snapshot) {
    // The null-id response is a specimen of its own: JSON-RPC requires it for a request whose
    // id cannot be read.
    snap.shape(
        "Envelope::Request",
        &Envelope::request(1i64, method::INITIALIZE, json!({})),
    );
    snap.shape(
        "Envelope::Response::Result",
        &Envelope::result(RequestId::Number(1), json!({})),
    );
    snap.shape(
        "Envelope::Response::Error",
        &Envelope::error(RequestId::Number(1), RpcError::new(-32600, "no")),
    );
    snap.shape(
        "Envelope::Response::Error::NullId",
        &Envelope::error_without_id(RpcError::new(-32700, "no")),
    );
    snap.shape(
        "Envelope::Notification",
        &Envelope::notification(notification::SESSION_UPDATE, json!({})),
    );

    // Both arms are keyless scalars, which a key-set-only snapshot would record as nothing:
    // `render_shape` reduces to a JSON type for this.
    snap.shape("RequestId::Number", &RequestId::Number(1));
    snap.shape("RequestId::Text", &RequestId::Text("a".to_string()));

    snap.shape(
        "RpcError",
        &RpcError::new(-32600, "no").with_data(json!({})),
    );
}

/// The handshake, and the capability keys read out of its open map.
fn handshake_specimens(snap: &mut Snapshot) {
    snap.shape("AdvertisedAgent", &advertised_adapter());
    snap.shape("AdvertisedAgent (unavailable)", &unavailable_adapter());
    snap.shape("AdvertisedAgent (labelled)", &labelled_adapter());
    snap.shape("AdvertisedAgent (pictured)", &pictured_adapter());
    snap.shape(
        "AdvertisedBackend",
        &AdvertisedBackend::new("example-server", "Example", "example"),
    );
    snap.shape("SubscriptionsCapability", &subscriptions());
    snap.shape(
        "UploadCapability",
        &UploadCapability {
            max_size: 33_554_432,
        },
    );
    snap.shape(
        "SessionCapabilities",
        &SessionCapabilities::new()
            .prompt(
                PromptCapabilities::new()
                    .image(PromptImageCapabilities::new())
                    .audio(PromptAudioCapabilities::new())
                    .embedded_context(PromptEmbeddedContextCapabilities::new()),
            )
            .delete(SessionDeleteCapabilities::new())
            .archive(SessionArchiveCapabilities::new())
            .title(SessionTitleCapabilities::new())
            .options(SessionOptionsCapabilities::new())
            .fork(SessionForkCapabilities::new())
            .with(uniji_protocol::meta::key::WORKTREE)
            .with(uniji_protocol::meta::key::START_KEY)
            .with(uniji_protocol::meta::key::PAGE)
            .with(uniji_protocol::meta::key::SESSION_OPTIONS)
            .with_marks(&[MarkKind::Pinned, MarkKind::Parked]),
    );
    snap.shape("SessionOptionsRequest", &preview_params());
    snap.shape("InitializeRequest", &initialize_params());
    snap.shape("InitializeResponse", &initialize_result());

    // A client reads capability keys by name out of an open map, so a rename is invisible to
    // the type system on both sides.
    snap.literal("capability_key::agents", &uniji_protocol::meta::key::AGENTS);
    snap.literal(
        "capability_key::agentList",
        &uniji_protocol::meta::key::AGENT_LIST,
    );
    snap.literal(
        "capability_key::backends",
        &uniji_protocol::meta::key::BACKENDS,
    );
    snap.literal("capability_key::home", &uniji_protocol::meta::key::HOME);
    snap.literal(
        "capability_key::defaultCwd",
        &uniji_protocol::meta::key::DEFAULT_CWD,
    );
    snap.literal(
        "capability_key::subscriptions",
        &uniji_protocol::meta::key::SUBSCRIPTIONS,
    );
    snap.literal("capability_key::upload", &uniji_protocol::meta::key::UPLOAD);
    snap.literal("capability_key::push", &uniji_protocol::meta::key::PUSH);
    snap.literal("capability_key::mark", &uniji_protocol::meta::key::MARK);
    snap.literal("capability_key::auth", &uniji_protocol::meta::key::AUTH);
    snap.literal(
        "capability_key::accounts",
        &uniji_protocol::meta::key::ACCOUNTS,
    );
}

/// The session list.
fn session_list_specimens(snap: &mut Snapshot) {
    snap.shape("SessionInfo", &session_summary());
    snap.literal("SessionState::Running", &SessionState::Running);
    snap.literal(
        "SessionState::RequiresAction",
        &SessionState::RequiresAction,
    );
    snap.literal("SessionState::Idle", &SessionState::Idle);
    snap.literal("SessionState::Asleep", &SessionState::Asleep);
    snap.literal("SessionState::Lost", &SessionState::Lost);
    snap.literal(
        "SessionState::Other",
        &SessionState::Other("_queued".to_string()),
    );
}

/// An account and its usage report.
fn account_specimens(snap: &mut Snapshot) {
    snap.shape("Account", &account());
    snap.shape(
        "AccountReport::Unavailable",
        &AccountReport::Unavailable {
            reason: UnavailableReason::NoQuota,
        },
    );
    snap.shape(
        "AccountReport::Error",
        &AccountReport::Error {
            message: "timed out".to_string(),
        },
    );
    snap.literal("UnavailableReason::Expired", &UnavailableReason::Expired);
    snap.literal("UnavailableReason::Rejected", &UnavailableReason::Rejected);
    snap.literal("UnavailableReason::NoQuota", &UnavailableReason::NoQuota);
    snap.literal("UsageLevel::Normal", &UsageLevel::Normal);
    snap.literal("UsageLevel::Warning", &UsageLevel::Warning);
    snap.literal("UsageLevel::Critical", &UsageLevel::Critical);
    snap.literal("UsageLevel::Unknown", &UsageLevel::Unknown);
    snap.literal("BalanceUnit::Usd", &BalanceUnit::Usd);
    snap.literal("BalanceUnit::Credits", &BalanceUnit::Credits);
    snap.literal("BalanceUnit::Requests", &BalanceUnit::Requests);
    snap.literal("BalanceUnit::Tokens", &BalanceUnit::Tokens);
}

/// Permission requests and how they resolve.
fn permission_specimens(snap: &mut Snapshot) {
    snap.shape("PermissionOption", &permission_option());
    snap.literal(
        "PermissionOptionKind::AllowOnce",
        &v2::PermissionOptionKind::AllowOnce,
    );
    snap.literal(
        "PermissionOptionKind::AllowAlways",
        &v2::PermissionOptionKind::AllowAlways,
    );
    snap.literal(
        "PermissionOptionKind::RejectOnce",
        &v2::PermissionOptionKind::RejectOnce,
    );
    snap.literal(
        "PermissionOptionKind::RejectAlways",
        &v2::PermissionOptionKind::RejectAlways,
    );
    snap.shape(
        "RequestPermissionOutcome::Selected",
        &v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new("allow")),
    );
    snap.shape(
        "RequestPermissionOutcome::Cancelled",
        &v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new()),
    );
    snap.shape(
        "RequestPermissionSubject::Command",
        &v2::RequestPermissionSubject::Command(v2::CommandPermissionSubject::new(
            "ls",
            PathBuf::from("/repo"),
        )),
    );
}

/// Form elicitations and how they resolve.
fn elicitation_specimens(snap: &mut Snapshot) {
    snap.shape("ElicitationSchema", &elicitation_schema());
    snap.shape("CreateElicitationResponse::Accept", &accepted());
    snap.shape("CreateElicitationResponse::Decline", &declined());
    snap.shape("CreateElicitationResponse::Cancel", &cancelled());
    snap.shape(
        "ElicitationRequestedNotification",
        &elicitation_requested_params(),
    );
    snap.shape(
        "RespondElicitationRequest::Accept",
        &respond_elicitation_params(accepted()),
    );
    snap.shape(
        "RespondElicitationRequest::Decline",
        &respond_elicitation_params(declined()),
    );
    snap.shape(
        "RespondElicitationRequest::Cancel",
        &respond_elicitation_params(cancelled()),
    );
    snap.shape("RespondElicitationResponse", &RespondElicitationResponse {});
    snap.shape(
        "ElicitationResolvedNotification",
        &elicitation_resolved_params(),
    );
    snap.shape("EntryBody::Elicitation", &elicitation_entry());
}

fn media_specimens(snap: &mut Snapshot) {
    snap.shape(
        "FetchFileRequest",
        &FetchFileRequest {
            agent: Some("agent-a".to_string()),
            uri: "uniji://media/m1".to_string(),
            session_id: None,
            preview: Some(PreviewSize {
                width: 64,
                height: 64,
            }),
        },
    );
    snap.shape(
        "FetchFileResult",
        &BlobResourceContents::new("aGk=", "uniji://media/m1").mime_type("image/png".to_string()),
    );
    snap.shape(
        "PushCapability",
        &PushCapability {
            version: Some("0.3.1".to_string()),
            max_bindings: Some(1),
            max_push_url: Some(1),
            max_send_token: Some(1),
        },
    );
    snap.shape("FetchCapability", &FetchCapability::links(1).with_paths());
    snap.shape(
        "EntryBody::AgentMessage",
        &serde_json::from_value::<EntryBody>(json!({
            "sessionUpdate": "agent_message",
            "messageId": "m1",
            "content": [{
                "type": "resource_link",
                "name": "a.png",
                "uri": "uniji://media/m1",
                "title": "Image",
                "mimeType": "image/png",
                "size": 42,
                "_meta": {"sh.uniji/media": {"width": 3, "height": 2}},
            }],
        }))
        .expect("an agent message holding a resource link"),
    );
}

/// The agent-declared config options, and the `flatten` shapes they take.
fn config_specimens(snap: &mut Snapshot) {
    // `#[serde(flatten)]` makes the key set turn on the variant, so each variant needs its own
    // specimen.
    snap.shape(
        "SessionConfigOption::Select::Ungrouped",
        &config_option(SessionConfigKind::Select(SessionConfigSelect::new(
            "opus",
            vec![config_choice()],
        ))),
    );
    snap.shape(
        "SessionConfigOption::Select::Grouped",
        &config_option(SessionConfigKind::Select(SessionConfigSelect::new(
            "opus",
            vec![SessionConfigSelectGroup::new(
                "anthropic",
                "Anthropic",
                vec![config_choice()],
            )],
        ))),
    );
    snap.shape(
        "SessionConfigOption::Boolean",
        &config_option(SessionConfigKind::Boolean(SessionConfigBoolean::new(true))),
    );
    snap.shape("SessionConfigOption::Other", &other_config_option());

    // A set's value is tagged by `type`, so each variant has its own key set
    // only once the scalar beside the tag is reduced to its JSON type.
    snap.shape(
        "SessionConfigOptionValue::Id",
        &SessionConfigOptionValue::id("opus"),
    );
    snap.shape(
        "SessionConfigOptionValue::Boolean",
        &SessionConfigOptionValue::boolean(true),
    );
}

/// Subscriptions, topics, and where a sequenced notification says it sits.
fn subscription_specimens(snap: &mut Snapshot) {
    snap.shape("SubscribeRequest", &subscribe_params());
    snap.shape("SubscribeResponse", &subscription_result());
    snap.shape("Topic::Session", &Topic::Session("s1".to_string()));
    snap.literal("Topic::Sessions", &Topic::Sessions);
    snap.literal("meta::key::SEQ", &uniji_protocol::meta::key::SEQ);
    snap.literal("EntryOp::Add", &EntryOp::Add);
    snap.literal("EntryOp::Append", &EntryOp::Append);
    snap.literal("EntryOp::Patch", &EntryOp::Patch);
}

fn fork_specimens(snap: &mut Snapshot) {
    snap.shape(
        "ForkSessionRequest",
        &ForkSessionRequest {
            system_prompt: None,
            session_id: sid(),
            cursor_id: None,
            cwd: Some("/work".to_string()),
            config_options: vec![fast_model()],
            mcp_servers: None,
            additional_directories: None,
            meta: None,
        }
        .with_message_id("m1".to_string())
        .with_prompt(vec![ContentBlock::from("go on")])
        .with_history(ForkHistory::Verbatim),
    );
    snap.shape(
        "ForkSessionResponse",
        &forked("s2".to_string(), ForkHistory::Verbatim),
    );
    snap.literal("ForkHistory::Verbatim", &ForkHistory::Verbatim);
    snap.literal("ForkHistory::Summary", &ForkHistory::Summary);
    snap.literal("ForkHistory::Context", &ForkHistory::Context);
    snap.shape(
        "ForkCapability",
        &ForkCapability {
            history: vec![ForkHistory::Verbatim, ForkHistory::Context],
        },
    );
}

/// Verb params and results.
fn mark_specimens(snap: &mut Snapshot) {
    snap.shape(
        "SetMarkRequest",
        &SetMarkRequest {
            session_id: sid(),
            mark: SessionMark::Parked,
        },
    );
    snap.shape("SetMarkResponse", &SetMarkResponse {});
    snap.shape(
        "PushRegisterRequest",
        &PushRegisterRequest {
            push_url: "https://push.example".to_string(),
            send_token: "token".to_string(),
            events: vec![
                PushEvent::NeedsUser,
                PushEvent::Finished,
                PushEvent::Failed,
                PushEvent::Lost,
            ],
            key: Some(PushKey {
                p256dh: "p256dh".to_string(),
                auth: "auth".to_string(),
            }),
        },
    );
    snap.shape(
        "PushRegisterResponse",
        &PushRegisterResponse {
            events: vec![PushEvent::NeedsUser],
        },
    );
    snap.shape(
        "ClientPresenceNotification",
        &ClientPresenceNotification {
            visible: true,
            since_activity: 1,
        },
    );
    snap.literal("SessionMark::Pinned", &SessionMark::Pinned);
    snap.literal("SessionMark::Unmarked", &SessionMark::Unmarked);
    snap.literal("SessionMark::Parked", &SessionMark::Parked);
}

fn verb_specimens(snap: &mut Snapshot) {
    snap.shape("NewSessionRequest", &new_session_params());
    snap.shape("NewSessionResponse", &session_created_result());
    snap.shape("OpenSessionRequest", &open_session_params());
    snap.shape("OpenSessionResponse", &session_opened_result());
    snap.shape("PageRequest", &page_params());
    snap.shape("PageResponse", &page_result());
    snap.shape("ListSessionsResponse", &sessions_result());
    snap.shape("PromptRequest", &prompt_params());
    for (index, block) in prompt_params().prompt.iter().enumerate() {
        snap.shape(&format!("PromptRequest.prompt[{index}]"), block);
    }
    snap.shape("UploadFileRequest", &upload_file_params());
    snap.shape(
        "UploadFileResult",
        &ContentBlock::ResourceLink(uploaded_link()),
    );
    snap.shape("PromptResponse", &PromptResponse::new("msg-1"));
    snap.shape(
        "CancelSessionNotification",
        &CancelSessionNotification::new(sid()),
    );
    snap.shape(
        "PromptRequest(steer)",
        &PromptRequest::text(sid(), "and the tests").steering(),
    );
    snap.literal("PromptDelivery::Steer", &PromptDelivery::Steer);
    rewind_specimens(snap);
    fork_specimens(snap);
    snap.shape("ListSessionsRequest", &list_sessions_params());
    snap.literal(
        "SessionArchiveFilter::Exclude",
        &SessionArchiveFilter::Exclude,
    );
    snap.literal("SessionArchiveFilter::Only", &SessionArchiveFilter::Only);
    snap.literal(
        "SessionArchiveFilter::Include",
        &SessionArchiveFilter::Include,
    );
    snap.shape("CloseSessionRequest", &CloseSessionRequest::new(sid()));
    snap.shape("CloseSessionResponse", &CloseSessionResponse::new());
    snap.shape("MarkReadRequest", &MarkReadRequest { session_id: sid() });
    snap.shape("MarkReadResponse", &MarkReadResponse {});
    mark_specimens(snap);
    snap.shape(
        "ResumeSessionRequest",
        &ResumeSessionRequest {
            system_prompt: None,
            mcp_servers: None,
            additional_directories: None,
            session_id: sid(),
            replay_from: Some(serde_json::from_value(json!({"type": "start"})).expect("decodes")),
            config_options: Vec::new(),
        },
    );
    snap.shape(
        "ResumeSessionResponse",
        &ResumeSessionResponse::new().config_options(session_created_result().config_options),
    );
    snap.shape("DeleteSessionRequest", &DeleteSessionRequest::new(sid()));
    snap.shape("DeleteSessionResponse", &DeleteSessionResponse::new());
    snap.shape("SetSessionTitleRequest", &rename_params());
    snap.shape("SetSessionTitleResponse", &set_title_result());
    snap.shape("ListDirectoryRequest", &list_directory_params());
    snap.shape("DirectoryEntry", &directory_entry());
    snap.shape("DirectoryListing", &directory_listing());
    snap.shape(
        "AgentList",
        &AgentList {
            agents: vec![advertised_adapter()],
        },
    );
    snap.shape(
        "AccountListResponse",
        &AccountListResponse {
            accounts: vec![account()],
            seq: 1,
        },
    );
    snap.shape("AgentAuthStatusRequest", &auth_status_params());
    snap.shape("AgentAuthStatusResponse", &auth_status_result());
    snap.shape("AgentLoginRequest", &login_params());
    snap.shape("AgentLoginResponse", &AgentLoginResponse {});
    snap.shape("AgentLogoutRequest", &logout_params());
    snap.shape("AgentLogoutResponse", &AgentLogoutResponse {});
    snap.shape("SetSessionConfigOptionRequest", &set_config_option_params());
    snap.shape(
        "SetSessionConfigOptionResponse",
        &set_config_option_result(),
    );
    snap.shape("RespondPermissionRequest", &respond_permission_params());
    snap.shape("RespondPermissionResponse", &RespondPermissionResponse {});
}

fn accounts_seq() -> SeqMeta {
    SeqMeta {
        seq: 1,
        topic: "accounts".to_string(),
    }
}

fn auth_status_params() -> AgentAuthStatusRequest {
    AgentAuthStatusRequest {
        agent: "agent-a".to_string(),
    }
}

fn login_params() -> AgentLoginRequest {
    AgentLoginRequest {
        agent: "agent-a".to_string(),
        method_id: "browser".to_string(),
    }
}

fn logout_params() -> AgentLogoutRequest {
    AgentLogoutRequest {
        agent: "agent-a".to_string(),
    }
}

fn auth_accounts() -> Vec<v2::AuthAccount> {
    vec![
        v2::AuthAccount::new("Example Pro")
            .description("Signed in with a browser")
            .active(true)
            .name("Sam Doe")
            .email("sam@example.com")
            .organization("Example Org"),
    ]
}

fn auth_status_result() -> AgentAuthStatusResponse {
    let method = |id: &str, name: &str, description: Option<&str>, kind| AgentAuthMethod {
        method_id: id.to_string(),
        name: name.to_string(),
        description: description.map(str::to_string),
        kind,
    };
    AgentAuthStatusResponse {
        state: v2::AuthState::Authenticated,
        accounts: Some(auth_accounts()),
        methods: vec![
            method(
                "browser",
                "Browser",
                Some("Opens a sign-in page"),
                AuthMethodKind::Agent,
            ),
            method("cli", "Terminal", None, AuthMethodKind::Terminal),
        ],
        sign_out: true,
        seq: 31,
    }
}

fn auth_changed_params() -> AgentAuthChangedNotification {
    AgentAuthChangedNotification {
        agent: "agent-a".to_string(),
        state: v2::AuthState::Authenticated,
        accounts: Some(auth_accounts()),
    }
}

/// Notification params.
fn notification_specimens(snap: &mut Snapshot) {
    snap.shape("StateUpdateNotification", &state_update_params());
    snap.shape(
        "ReplayCompleteNotification",
        &ReplayCompleteNotification {
            session_id: "sess-1".into(),
        },
    );
    snap.shape(
        "SessionChangedNotification",
        &Sequenced::new(session_changed_params(), Some(list_seq())),
    );
    snap.shape(
        "SessionDeletedNotification",
        &Sequenced::new(
            SessionDeletedNotification { session_id: sid() },
            Some(list_seq()),
        ),
    );
    snap.shape(
        "SessionConfigChangedNotification",
        &session_config_changed_params(),
    );
    snap.shape(
        "SessionUsageChangedNotification",
        &SessionUsageChangedNotification {
            session_id: sid(),
            usage: session_usage(),
        },
    );
    snap.shape(
        "TranscriptReplacedNotification",
        &TranscriptReplacedNotification { session_id: sid() },
    );
    snap.shape(
        "AccountChangedNotification",
        &Sequenced::new(
            AccountChangedNotification { account: account() },
            Some(accounts_seq()),
        ),
    );
    snap.shape(
        "BackendChangedNotification",
        &BackendChangedNotification {
            backend: lost_backend(),
        },
    );
    snap.shape(
        "AccountRemovedNotification",
        &Sequenced::new(
            AccountRemovedNotification {
                account_id: "agent-a:3f1c2e7a".to_string(),
            },
            Some(accounts_seq()),
        ),
    );
    snap.shape(
        "AgentAuthChangedNotification",
        &Sequenced::new(
            auth_changed_params(),
            Some(SeqMeta {
                seq: 1,
                topic: "auth".to_string(),
            }),
        ),
    );
    snap.shape("ServerStoppingNotification", &ServerStoppingNotification {});
    snap.shape(
        "PermissionRequestedNotification",
        &permission_requested_params(),
    );
    snap.shape(
        "PermissionResolvedNotification",
        &permission_resolved_params(),
    );
    snap.shape("TranscriptAppendNotification", &transcript_append_params());
}

/// The method and notification strings a client dispatches on.
fn name_specimens(snap: &mut Snapshot) {
    // A rename here is a wire break no struct shape would show: the name lives in the
    // envelope's `method`.
    for (name, value) in [
        ("initialize", method::INITIALIZE),
        ("list_sessions", method::LIST_SESSIONS),
        ("new_session", method::NEW_SESSION),
        ("session_options", method::SESSION_OPTIONS),
        ("open_session", method::OPEN_SESSION),
        ("page", method::PAGE),
        ("prompt", method::PROMPT),
        ("file_upload", method::FILE_UPLOAD),
        ("_sh.uniji/permission/respond", method::PERMISSION_RESPOND),
        ("_sh.uniji/elicitation/respond", method::ELICITATION_RESPOND),
        ("rename", method::SET_TITLE),
        ("tool_call/cancel", method::TOOL_CALL_CANCEL),
        ("terminal/cancel", method::TERMINAL_CANCEL),
        ("_sh.uniji/session/rewind", method::REWIND),
        ("session/rewind", method::SESSION_REWIND),
        ("session/fork", method::FORK),
        ("close", method::CLOSE),
        ("resume", method::RESUME),
        ("delete", method::DELETE),
        ("mark_read", method::MARK_READ),
        ("set_mark", method::SET_MARK),
        ("_sh.uniji/push/register", method::PUSH_REGISTER),
        ("set_config_option", method::SET_CONFIG_OPTION),
        ("_sh.uniji/directory/list", method::LIST_DIRECTORY),
        ("agent/list", method::LIST_AGENTS),
        ("account/list", method::LIST_ACCOUNTS),
        ("auth/status", method::AUTH_STATUS),
        ("auth/login", method::AUTH_LOGIN),
        ("auth/logout", method::AUTH_LOGOUT),
        ("subscribe", method::SUBSCRIBE),
    ] {
        snap.literal(&format!("method::{name}"), &value);
    }
    for (name, value) in [
        ("_sh.uniji/client/presence", notification::CLIENT_PRESENCE),
        ("session/cancel", notification::CANCEL),
        ("session/update", notification::SESSION_UPDATE),
        ("session/changed", notification::SESSION_CHANGED),
        ("session/deleted", notification::SESSION_DELETED),
        (
            "session_transcript_replaced",
            notification::SESSION_TRANSCRIPT_REPLACED,
        ),
        ("account_changed", notification::ACCOUNT_CHANGED),
        ("account_removed", notification::ACCOUNT_REMOVED),
        ("auth_changed", notification::AUTH_CHANGED),
        ("backend_changed", notification::BACKEND_CHANGED),
        ("_sh.uniji/server/stopping", notification::SERVER_STOPPING),
        (
            "_sh.uniji/permission/requested",
            notification::PERMISSION_REQUESTED,
        ),
        (
            "_sh.uniji/permission/resolved",
            notification::PERMISSION_RESOLVED,
        ),
        (
            "_sh.uniji/elicitation/requested",
            notification::ELICITATION_REQUESTED,
        ),
        (
            "_sh.uniji/elicitation/resolved",
            notification::ELICITATION_RESOLVED,
        ),
    ] {
        snap.literal(&format!("notification::{name}"), &value);
    }
}

fn sid() -> SessionId {
    "s1".to_string()
}

fn subscriptions() -> SubscriptionsCapability {
    SubscriptionsCapability {
        topics: ["sessions", "accounts", "auth"].map(String::from).to_vec(),
    }
}

fn advertised_adapter() -> AdvertisedAgent {
    AdvertisedAgent {
        backend: Some("example-server".to_string()),
        ..AdvertisedAgent::new("agent-a", "agent-a-acp")
    }
}

/// The backend [`lost_backend`] is reached through.
fn build_host() -> AdvertisedBackend {
    AdvertisedBackend {
        link: BackendLink::Reconnecting,
        since: Some(1_758_870_200_000),
        ..AdvertisedBackend::new("build-host", "Build host", "example")
    }
}

fn relayed_capabilities() -> AgentCapabilities {
    let mut capabilities = AgentCapabilities::new()
        .session(SessionCapabilities::new().delete(SessionDeleteCapabilities::new()));
    capabilities.declare(uniji_protocol::meta::key::HOME, json!("/home/u"));
    capabilities.declare(
        uniji_protocol::meta::key::UPLOAD,
        json!({"maxSize": 8_388_608}),
    );
    capabilities
}

/// A backend with every member.
fn lost_backend() -> AdvertisedBackend {
    AdvertisedBackend {
        link: BackendLink::Reconnecting,
        since: Some(1_758_870_200_000),
        reason: Some("the connection closed".to_string()),
        via: Some("build-host".to_string()),
        capabilities: Some(Box::new(relayed_capabilities())),
        ..AdvertisedBackend::new("build-host/relay", "Relay", "example")
    }
}

fn unavailable_adapter() -> AdvertisedAgent {
    AdvertisedAgent {
        backend: Some("example-server".to_string()),
        ..AdvertisedAgent::unavailable(
            "agent-b",
            "relay:agent-b",
            Some("Install agent-b on the relay host".to_string()),
        )
    }
}

fn labelled_adapter() -> AdvertisedAgent {
    AdvertisedAgent {
        label: Some("Agent A".to_string()),
        backend: Some("example-server".to_string()),
        ..AdvertisedAgent::new("agent-a", "relay:agent-a")
    }
}

fn pictured_adapter() -> AdvertisedAgent {
    AdvertisedAgent {
        label: Some("Yuzu".to_string()),
        backend: Some("example-server".to_string()),
        icons: vec![uniji_protocol::initialize::Icon::new(
            "uniji://media/bot-avatar/yuzu",
        )],
        ..AdvertisedAgent::new("bots:yuzu", "bots")
    }
}

fn initialize_params() -> InitializeRequest {
    InitializeRequest::uniji_client(Implementation::new("uniji-client", "0.4.0"))
}

fn initialize_result() -> InitializeResponse {
    InitializeResponse::uniji_server(
        Implementation::new("example-server", "0.4.0"),
        AgentCapabilities::new(),
        &InitializeResponseMeta {
            version: protocol_version(),
        },
    )
}

fn session_summary() -> SessionInfo {
    SessionInfo {
        id: sid(),
        title: "a session".to_string(),
        cwd: Some(PathBuf::from("/tmp")),
        updated_at: Some("1970-01-01T00:00:00.001Z".to_string()),
        additional_directories: Vec::new(),
        archived: Some(true),
        uniji: SessionInfoMeta {
            adapter: "default".to_string(),
            created_at: 1,
            state: Some(SessionState::Idle),
            last_error: Some("boom".to_string()),
            headline: Some("cargo build".to_string()),
            capabilities: SessionInfoCapabilities::bound(true),
            prompt_capabilities: Box::new(
                PromptCapabilities::new()
                    .image(PromptImageCapabilities::new())
                    .audio(PromptAudioCapabilities::new())
                    .embedded_context(PromptEmbeddedContextCapabilities::new()),
            ),
            archived_at: Some(1_758_870_200_000),
            usage: Some(session_usage()),
            account: Some("agent-a:3f1c2e7a".to_string()),
            settings: Some(vec![
                SettingReading {
                    config_id: SessionConfigId::new("model"),
                    name: "Model".to_string(),
                    category: Some(SessionConfigOptionCategory::Model),
                    value: SettingValue::Label("Opus 5.5".to_string()),
                },
                SettingReading {
                    config_id: SessionConfigId::new("feature:fast"),
                    name: "Fast mode".to_string(),
                    category: None,
                    value: SettingValue::Toggle(true),
                },
            ]),
            checkout: Some(Box::new(Checkout {
                is_git: true,
                repo: Some("app".to_string()),
                branch: Some("feat/x".to_string()),
                dirty: Some(false),
                worktree: Some(WorktreeKind::Managed),
                main_checkout: Some("/home/u/Code/app".to_string()),
                base: Some(Tracking {
                    reference: "main".to_string(),
                    ahead: Some(3),
                    behind: Some(0),
                }),
                upstream: Some(Tracking {
                    reference: "origin/feat/x".to_string(),
                    ahead: Some(0),
                    behind: None,
                }),
                kept: Some("a process works in it (pid 4242, Xcode)".to_string()),
            })),
            last_prompt_at: Some(1_758_870_100_000),
            turn_started_at: Some(1_758_870_150_000),
            agent_session_id: Some("9c3f6a7d".to_string()),
            background: Some(2),
            background_paused: Some(1),
            unread_since: Some(1_758_870_200_000),
            mark: SessionMark::Pinned,
            needs_user: Some("The draft is ready for a read".to_string()),
            unattended: true,
            parent: Some("s0".to_string()),
            subagent: true,
        },
        extensions: serde_json::Map::new(),
    }
}

fn account() -> Account {
    Account {
        account_id: "provider-a:3f1c2e7a".to_string(),
        provider: "provider-a".to_string(),
        provider_name: "Provider A".to_string(),
        adapters: vec!["agent-a".to_string()],
        login: Some("someone@example.com".to_string()),
        plan: Some("Tier 3".to_string()),
        observed_at: 1_759_740_000_000,
        report: AccountReport::Available {
            windows: vec![UsageWindow {
                id: "weekly".to_string(),
                label: "Weekly".to_string(),
                short_label: Some("wk".to_string()),
                primary: true,
                used_pct: Some(78.0),
                duration: Some(604_800_000),
                resets_at: Some(1_760_054_400_000),
                runs_out_at: None,
                level: UsageLevel::Warning,
            }],
            balances: vec![UsageBalance {
                id: "extra_usage".to_string(),
                label: "Extra usage".to_string(),
                unit: BalanceUnit::Usd,
                used: Some(3.2),
                remaining: Some(46.8),
                limit: Some(50.0),
                resets_at: None,
                level: UsageLevel::Normal,
            }],
        },
    }
}

fn session_usage() -> SessionUsage {
    SessionUsage {
        used: 83_769,
        size: 1_000_000,
        measured_at: 1_758_870_200_000,
        cost: Some(SessionCost {
            amount: 1.25,
            currency: "USD".to_string(),
        }),
    }
}

fn permission_option() -> v2::PermissionOption {
    v2::PermissionOption::new("allow", "Allow", v2::PermissionOptionKind::AllowOnce)
}

fn config_choice() -> SessionConfigSelectOption {
    SessionConfigSelectOption::new("opus", "Opus").description("the big one".to_string())
}

fn config_option(kind: SessionConfigKind) -> SessionConfigOption {
    SessionConfigOption::new("model", "Model", kind)
        .description("which model".to_string())
        .category(SessionConfigOptionCategory::Model)
}

/// Built by decoding rather than by construction: `OtherSessionConfigKind`'s
/// whole job is absorbing a shape this build does not model, and the only
/// honest way to produce one is to hand it a payload it has never seen.
fn other_config_option() -> SessionConfigOption {
    serde_json::from_value(json!({
        "configId": "temperature",
        "name": "Temperature",
        "description": "how loose",
        "category": "sampling",
        "type": "slider",
        "currentValue": 0.7,
        "min": 0.0,
        "max": 1.0,
    }))
    .expect("an unmodelled option shape must decode into `Other`")
}

fn subscribe_params() -> SubscribeRequest {
    SubscribeRequest {
        topic: Topic::Sessions,
    }
}

fn subscription_result() -> SubscribeResponse {
    SubscribeResponse {
        topic: Topic::Sessions,
        seq: 1,
    }
}

fn list_seq() -> SeqMeta {
    SeqMeta {
        seq: 1,
        topic: Topic::Sessions.to_string(),
    }
}

fn list_sessions_params() -> ListSessionsRequest {
    ListSessionsRequest::new()
        .cwd(PathBuf::from("/work/app"))
        .archived(SessionArchiveFilter::Only)
        .with_reread(true)
}

fn new_session_params() -> NewSessionRequest {
    NewSessionRequest {
        system_prompt: None,
        cwd: Some(PathBuf::from("/tmp")),
        config_options: vec![InitialSessionConfigOption::new(
            "model",
            SessionConfigOptionValue::id("sonnet"),
        )],
        mcp_servers: Vec::new(),
        additional_directories: Vec::new(),
        meta: None,
    }
    .with_worktree(NewWorktree {})
    .with_notify(false)
    .with_unattended(true)
    .with_start_key(uniji_protocol::prompt::IdempotencyKey::new("press-1").expect("a key"))
    .with_adapter("agent-a".to_string())
}

fn session_created_result() -> NewSessionResponse {
    NewSessionResponse::new(sid()).config_options(vec![config_option(SessionConfigKind::Boolean(
        SessionConfigBoolean::new(true),
    ))])
}

fn open_session_params() -> OpenSessionRequest {
    OpenSessionRequest {
        session_id: sid(),
        limit: Some(200),
    }
}

fn page_params() -> PageRequest {
    PageRequest {
        session_id: sid(),
        before: 41,
        limit: 200,
    }
}

fn page_result() -> PageResponse {
    PageResponse {
        session_id: sid(),
        // Empty for the reason `session_opened_result`'s is.
        transcript: vec![],
        earlier: Some(12),
        cursors: Vec::new(),
        seq: 1,
    }
}

fn session_opened_result() -> OpenSessionResponse {
    OpenSessionResponse {
        session_id: sid(),
        // Empty: the transcript entry shape is out of scope here, and an empty
        // vector says so on the face of the golden.
        transcript: vec![],
        pending_permissions: vec![permission_requested_params()],
        pending_elicitations: vec![elicitation_requested_params()],
        state: SessionState::RequiresAction,
        seq: 1,
        config_options: vec![config_option(SessionConfigKind::Boolean(
            SessionConfigBoolean::new(true),
        ))],
        available_commands: Vec::new(),
        prompt_suggestions: vec![PromptSuggestion::new(vec!["Run the tests again".into()])],
        cursors: Vec::new(),
        earlier: Some(41),
    }
}

fn sessions_result() -> ListSessionsResponse {
    ListSessionsResponse::new(vec![session_summary()], 1)
}

fn prompt_params() -> PromptRequest {
    PromptRequest::new(
        sid(),
        vec![
            ContentBlock::from("hello"),
            ContentBlock::Image(ImageContent::new("AAAA", "image/webp")),
            ContentBlock::ResourceLink(
                ResourceLink::new("a.txt", upload_uri("u1"))
                    .mime_type("text/plain".to_string())
                    .size(2),
            ),
        ],
    )
}

fn upload_file_params() -> UploadFileRequest {
    UploadFileRequest {
        session_id: sid(),
        name: "a.txt".to_string(),
        mime_type: "text/plain".to_string(),
        data: "aGk=".to_string(),
    }
}

fn uploaded_link() -> ResourceLink {
    ResourceLink::new("a.txt", upload_uri("u1"))
        .mime_type("text/plain".to_string())
        .size(2)
}

fn set_title_result() -> SetSessionTitleResponse {
    SetSessionTitleResponse::new(rename_params().title)
}

fn rename_params() -> SetSessionTitleRequest {
    uniji_protocol::session::generated_title(SetSessionTitleRequest::new(
        sid(),
        "renamed".to_string(),
    ))
}

fn list_directory_params() -> ListDirectoryRequest {
    ListDirectoryRequest {
        agent: Some("agent-a".to_string()),
        path: Some(PathBuf::from("/tmp")),
    }
}

fn directory_entry() -> DirectoryEntry {
    DirectoryEntry {
        name: "src".to_string(),
        path: PathBuf::from("/tmp/src"),
        browsable: true,
        is_repo_root: Some(true),
    }
}

fn directory_listing() -> DirectoryListing {
    DirectoryListing {
        path: Some(PathBuf::from("/tmp")),
        parent: Some(PathBuf::from("/")),
        entries: vec![directory_entry()],
        is_git: Some(true),
        truncated: Some(true),
    }
}

fn set_config_option_params() -> SetSessionConfigOptionRequest {
    SetSessionConfigOptionRequest::new(sid(), "model", "opus")
}

fn set_config_option_result() -> SetSessionConfigOptionResponse {
    SetSessionConfigOptionResponse::new(vec![config_option(SessionConfigKind::Boolean(
        SessionConfigBoolean::new(true),
    ))])
}

fn respond_permission_params() -> RespondPermissionRequest {
    RespondPermissionRequest {
        permission_id: "s1/p1".to_string(),
        outcome: v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(
            "allow",
        )),
    }
}

fn state_update_params() -> StateUpdateNotification {
    StateUpdateNotification {
        session_id: sid(),
        state: TurnState::Idle,
        stop_reason: Some(STOP_ERROR.to_string()),
        error: Some(RpcError::agent_unavailable("adapter process exited")),
    }
}

fn session_changed_params() -> SessionChangedNotification {
    SessionChangedNotification {
        session: session_summary(),
    }
}

fn session_config_changed_params() -> SessionConfigChangedNotification {
    SessionConfigChangedNotification {
        session_id: sid(),
        config_options: vec![config_option(SessionConfigKind::Boolean(
            SessionConfigBoolean::new(true),
        ))],
    }
}

fn permission_requested_params() -> PermissionRequestedNotification {
    PermissionRequestedNotification {
        session_id: sid(),
        permission_id: "s1/p1".to_string(),
        title: "Write file".to_string(),
        description: Some("a".to_string()),
        subject: None,
        options: vec![permission_option()],
        meta: Some(agent_meta()),
    }
}

/// An agent's own `_meta`, relayed untouched on what the server raises.
fn agent_meta() -> uniji_protocol::elicitation::Meta {
    let Value::Object(meta) = json!({"vendor": {"trace": "t-1"}}) else {
        unreachable!("an object literal");
    };
    meta
}

fn permission_resolved_params() -> PermissionResolvedNotification {
    PermissionResolvedNotification {
        session_id: sid(),
        permission_id: "s1/p1".to_string(),
        outcome: v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new()),
    }
}

fn elicitation_id() -> ElicitationId {
    ElicitationId::new("s1/elicitation-1")
}

fn elicitation_schema() -> ElicitationSchema {
    let mut other = StringPropertySchema::new()
        .title("Other".to_string())
        .description("Type your own".to_string());
    mark_free_text_for(&mut other, "mode");
    let mut schema = ElicitationSchema::new()
        .title("Before I continue".to_string())
        .description("A few questions".to_string())
        .property(
            "mode",
            StringPropertySchema::new()
                .title("Mode".to_string())
                .description("Which mode?".to_string())
                .one_of(vec![
                    EnumOption::new("fast", "Fast").description("Skip the checks".to_string()),
                ])
                .default_value("fast".to_string()),
            true,
        )
        .property("mode_other", other, false)
        .property(
            "n",
            NumberPropertySchema::new()
                .title("How many".to_string())
                .description("Any number".to_string())
                .minimum(0.0)
                .maximum(9.5)
                .default_value(1.5),
            false,
        )
        .property(
            "count",
            IntegerPropertySchema::new()
                .title("Retries".to_string())
                .description("Whole retries".to_string())
                .minimum(0)
                .maximum(9)
                .default_value(3),
            false,
        )
        .property(
            "ok",
            BooleanPropertySchema::new()
                .title("Proceed".to_string())
                .description("Carry on?".to_string())
                .default_value(true),
            false,
        )
        .property(
            "targets",
            MultiSelectPropertySchema::titled(vec![EnumOption::new("ios", "iOS")])
                .title("Targets".to_string())
                .description("Which targets?".to_string())
                .min_items(1)
                .max_items(2)
                .default_value(vec!["ios".to_string()]),
            false,
        );
    mark_order(&mut schema, []);
    schema
}

fn accepted() -> CreateElicitationResponse {
    let content = IndexMap::from([
        ("count".to_string(), ElicitationContentValue::from(3i64)),
        ("mode".to_string(), "fast".into()),
        ("mode_other".to_string(), "and quickly".into()),
        ("n".to_string(), 2.5.into()),
        ("ok".to_string(), true.into()),
        ("targets".to_string(), vec!["ios"].into()),
    ]);
    CreateElicitationResponse::new(ElicitationAcceptAction::new().content(content))
}

fn declined() -> CreateElicitationResponse {
    CreateElicitationResponse::new(ElicitationAction::Decline)
}

fn cancelled() -> CreateElicitationResponse {
    CreateElicitationResponse::new(ElicitationAction::Cancel)
}

fn elicitation_requested_params() -> ElicitationRequestedNotification {
    ElicitationRequestedNotification {
        session_id: sid(),
        elicitation_id: elicitation_id(),
        tool_call_id: Some("t1".to_string()),
        mode: RaisedMode::Form,
        message: "A few questions".to_string(),
        requested_schema: elicitation_schema(),
        url: None,
        deadline_at: Some(1_700_000_060_000),
        meta: Some(agent_meta()),
    }
}

fn page_requested_params() -> ElicitationRequestedNotification {
    ElicitationRequestedNotification {
        mode: RaisedMode::Url,
        message: "Sign in to continue".to_string(),
        requested_schema: ElicitationSchema::default(),
        url: Some("https://example.com/device".to_string()),
        deadline_at: None,
        meta: None,
        ..elicitation_requested_params()
    }
}

fn respond_elicitation_params(response: CreateElicitationResponse) -> RespondElicitationRequest {
    RespondElicitationRequest {
        elicitation_id: elicitation_id(),
        response,
    }
}

fn elicitation_resolved_params() -> ElicitationResolvedNotification {
    ElicitationResolvedNotification {
        session_id: sid(),
        elicitation_id: elicitation_id(),
        response: accepted(),
    }
}

fn elicitation_entry() -> EntryBody {
    EntryBody::Elicitation(ElicitationBody {
        elicitation_id: elicitation_id(),
        tool_call_id: Some("t1".to_string()),
        mode: RaisedMode::Form,
        message: "A few questions".to_string(),
        requested_schema: elicitation_schema(),
        url: None,
        meta: Some(agent_meta()),
        response: Some(accepted()),
        requested_at: 1_700_000_000_000,
        decided_at: Some(1_700_000_004_000),
    })
}

fn transcript_append_params() -> TranscriptAppendNotification {
    TranscriptAppendNotification {
        session_id: sid(),
        entry_id: 1,
        target: uniji_protocol::entry::ChunkTarget {
            session_update: "agent_message_chunk".to_string(),
            id_key: "messageId".to_string(),
            id: "m1".to_string(),
        },
        content: json!({"type": "text", "text": "more"}),
        at: 1_700_000_000_123,
    }
}

#[test]
fn wire_shape_matches_golden() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(GOLDEN_FILE);
    golden::check_golden(
        &specimens(),
        &path,
        GOLDEN_HEADER,
        MIN_SPECIMENS,
        REGENERATE,
    );
}

#[test]
fn an_acp_response_round_trips_verbatim() {
    let raw = r#"{"action":"accept","content":{"mode":"fast","n":3,"ok":true,"targets":["ios"]}}"#;
    let response: CreateElicitationResponse = serde_json::from_str(raw).expect("decodes");
    assert_eq!(serde_json::to_string(&response).expect("encodes"), raw);
}

fn round_trips<T: serde::de::DeserializeOwned + Serialize>(raw: &Value) {
    let decoded: T = serde_json::from_value(raw.clone()).expect("decodes");
    assert_eq!(&serde_json::to_value(&decoded).expect("encodes"), raw);
}

#[test]
fn a_config_option_is_acp_v2s() {
    round_trips::<SessionConfigOption>(&json!({
        "configId": "model",
        "name": "Model",
        "category": "model",
        "type": "select",
        "currentValue": "opus",
        "options": [{
            "groupId": "anthropic",
            "name": "Anthropic",
            "options": [{"value": "opus", "name": "Opus"}],
        }],
    }));
}

#[test]
fn an_unknown_option_shape_round_trips() {
    round_trips::<SessionConfigOption>(&json!({
        "configId": "budget",
        "name": "Token budget",
        "type": "_vendor_slider",
        "currentValue": 42,
        "max": 100,
    }));
}

#[test]
fn a_set_carries_acps_tagged_value() {
    round_trips::<SetSessionConfigOptionRequest>(&json!({
        "sessionId": "s",
        "configId": "mode",
        "type": "id",
        "value": "plan",
    }));
    round_trips::<SetSessionConfigOptionResponse>(&json!({"configOptions": []}));
}

#[test]
fn config_changed_is_slash_named() {
    assert_eq!(method::SET_CONFIG_OPTION, "session/set_config_option");
}

fn preview_params() -> SessionOptionsRequest {
    SessionOptionsRequest {
        cwd: Some(PathBuf::from("/tmp")),
        additional_directories: vec![PathBuf::from("/srv")],
        session_id: Some(sid()),
        meta: None,
    }
    .with_adapter("agent-a".to_string())
    .with_starting_values(vec![fast_model()])
}

fn fast_model() -> InitialSessionConfigOption {
    InitialSessionConfigOption::new("model", SessionConfigOptionValue::id("fast"))
}

#[test]
fn a_preview_is_acps_session_options() {
    let params = SessionOptionsRequest {
        cwd: Some(PathBuf::from("/work/project")),
        ..Default::default()
    }
    .with_adapter("agent-a".to_string())
    .with_starting_values(vec![fast_model()]);
    assert_eq!(
        serde_json::to_value(&params).expect("encodes"),
        json!({
            "cwd": "/work/project",
            "_meta": {"sh.uniji/sessionOptions": {
                "agent": "agent-a",
                "configOptions": [{"configId": "model", "type": "id", "value": "fast"}],
            }},
        })
    );
    let uniji = params.uniji();
    assert_eq!(uniji.adapter.as_deref(), Some("agent-a"));
    assert_eq!(uniji.config_options, vec![fast_model()]);
    round_trips::<SessionOptionsResponse>(&json!({}));
    assert_eq!(method::SESSION_OPTIONS, "session/options");
}

#[test]
fn a_preview_decodes_from_acps_params() {
    let params: SessionOptionsRequest = serde_json::from_value(json!({
        "cwd": "/w",
        "additionalDirectories": ["/x"],
        "sessionId": "s1",
    }))
    .expect("decodes");
    assert_eq!(params.session_id.as_deref(), Some("s1"));
    assert_eq!(params.uniji(), SessionOptionsMeta::default());
}

#[test]
fn an_undecodable_preview_meta_refuses_the_request() {
    let wire = json!({"_meta": {"sh.uniji/sessionOptions": "nope"}});
    assert!(serde_json::from_value::<SessionOptionsRequest>(wire).is_err());
}

#[test]
fn a_new_session_carries_acps_config_options_and_its_adapter_in_meta() {
    let params = NewSessionRequest {
        config_options: vec![fast_model()],
        ..Default::default()
    }
    .with_adapter("agent-a".to_string());
    assert_eq!(
        serde_json::to_value(&params).expect("encodes"),
        json!({
            "configOptions": [{"configId": "model", "type": "id", "value": "fast"}],
            "_meta": {"sh.uniji/sessionNew": {"agent": "agent-a"}},
        })
    );
    round_trips::<NewSessionRequest>(&json!({}));
}

#[test]
fn a_new_sessions_adapter_reads_beside_other_meta_keys() {
    let params: NewSessionRequest = serde_json::from_value(json!({
        "_meta": {"other/key": 1, "sh.uniji/sessionNew": {"agent": "agent-a"}},
    }))
    .expect("decodes");
    assert_eq!(params.uniji().adapter.as_deref(), Some("agent-a"));
}

#[test]
fn session_options_reads_acps_capability_and_the_starting_values_mark() {
    let caps = |value: Value| -> AgentCapabilities {
        serde_json::from_value(value).expect("capabilities")
    };
    assert_eq!(
        caps(json!({"session": {
            "options": {},
            "_meta": {"sh.uniji/sessionOptions": {}},
        }}))
        .session_options(),
        SessionOptionsSupport {
            preview: true,
            starting_values: true
        }
    );
    assert_eq!(
        caps(json!({"session": {"options": {}}})).session_options(),
        SessionOptionsSupport {
            preview: true,
            starting_values: false
        }
    );
    assert_eq!(
        caps(json!({})).session_options(),
        SessionOptionsSupport::default()
    );
}

#[test]
fn elicitation_members_are_camel_case() {
    let params = serde_json::to_value(elicitation_requested_params()).expect("encodes");
    let keys: Vec<&str> = params
        .as_object()
        .expect("an object")
        .keys()
        .map(String::as_str)
        .collect();
    for key in [
        "sessionId",
        "elicitationId",
        "toolCallId",
        "message",
        "requestedSchema",
        "deadlineAt",
        "mode",
        "_meta",
    ] {
        assert!(keys.contains(&key), "{key} is missing from {keys:?}");
    }
    assert!(
        keys.iter().all(|key| *key == "_meta" || !key.contains('_')),
        "a snake_case key remains: {keys:?}"
    );
}

#[test]
fn an_unknown_action_still_decodes() {
    let resolved: ElicitationResolvedNotification = serde_json::from_value(json!({
        "sessionId": "s",
        "elicitationId": "s/elicitation-1",
        "response": {"action": "defer"}
    }))
    .expect("an action this build does not know still decodes");
    assert!(matches!(
        resolved.response.action,
        ElicitationAction::Other(_)
    ));
}

#[test]
fn free_text_for_reads_the_uniji_meta_key() {
    let marked: ElicitationPropertySchema = serde_json::from_value(json!({
        "type": "string",
        "_meta": {"sh.uniji/property": {"freeTextFor": "mode"}}
    }))
    .expect("decodes");
    let plain: ElicitationPropertySchema =
        serde_json::from_value(json!({"type": "string"})).expect("decodes");
    assert_eq!(free_text_for(&marked), Some("mode"));
    assert_eq!(free_text_for(&plain), None);
}

// A comparison that finds nothing to compare reports agreement forever: each test below is one
// way this guard could stop comparing anything.

#[cfg(test)]
mod guard {
    use super::*;

    fn verify(snapshot: &Snapshot, golden: &str) -> Result<(), String> {
        golden::verify(snapshot, golden, MIN_SPECIMENS, REGENERATE)
    }

    /// A snapshot big enough to clear the floor, so these tests exercise the
    /// check they are aimed at rather than tripping the floor first.
    fn padded(entries: &[(&str, &str)]) -> Snapshot {
        let mut snap = Snapshot::default();
        for (name, shape) in entries {
            snap.insert(name, (*shape).to_string());
        }
        for i in 0..MIN_SPECIMENS {
            snap.insert(&format!("pad{i}"), "{}".to_string());
        }
        snap
    }

    fn golden_of(snapshot: &Snapshot) -> String {
        snapshot.render(GOLDEN_HEADER)
    }

    #[test]
    fn a_matching_snapshot_passes() {
        let snapshot = padded(&[("A", "{a:string}")]);
        verify(&snapshot, &golden_of(&snapshot)).expect("identical shapes must agree");
    }

    #[test]
    fn an_empty_golden_fails() {
        let snapshot = padded(&[("A", "{a:string}")]);
        let problem = verify(&snapshot, "").expect_err("an empty golden pins nothing");
        assert!(problem.contains("pins no shapes"), "{problem}");
    }

    /// The nastiest case: a golden that *has* content, all of it commentary.
    /// A parser that only checked for a non-empty file would call this fine.
    #[test]
    fn a_comments_only_golden_fails() {
        let snapshot = padded(&[("A", "{a:string}")]);
        let problem = verify(&snapshot, "# just a header\n\n# and a note\n")
            .expect_err("a golden of pure commentary pins nothing");
        assert!(problem.contains("pins no shapes"), "{problem}");
    }

    #[test]
    fn an_empty_snapshot_fails() {
        let snapshot = Snapshot::default();
        let problem = verify(&snapshot, "A = {a:string}\n")
            .expect_err("a snapshot of nothing compares nothing");
        assert!(problem.contains("recorded no specimens"), "{problem}");
    }

    /// Both sides empty is the exact permanently-green trap: the sets agree,
    /// and nothing was compared to reach that agreement.
    #[test]
    fn an_empty_snapshot_against_an_empty_golden_fails() {
        let problem =
            verify(&Snapshot::default(), "").expect_err("two empty sides agree about nothing");
        assert!(problem.contains("pins no shapes"), "{problem}");
    }

    /// A snapshot gutted down to a handful of specimens, with a golden
    /// regenerated from it, agrees perfectly. Only the floor catches it.
    #[test]
    fn a_gutted_snapshot_fails_even_against_its_own_golden() {
        let mut snapshot = Snapshot::default();
        snapshot.insert("A", "{a:string}".to_string());
        let golden = golden_of(&snapshot);
        let problem =
            verify(&snapshot, &golden).expect_err("a gutted guard must not launder itself");
        assert!(problem.contains("below the floor"), "{problem}");
    }

    #[test]
    fn an_unparsable_golden_line_fails() {
        let snapshot = padded(&[("A", "{a:string}")]);
        let problem = verify(&snapshot, "A = {a:string}\nthis line is not a pin\n")
            .expect_err("an unparsable line is a pin that stopped being compared");
        assert!(problem.contains("does not parse"), "{problem}");
    }

    #[test]
    fn a_repeated_golden_name_fails() {
        let snapshot = padded(&[("A", "{a:string}")]);
        let problem = verify(&snapshot, "A = {a:string}\nA = {b:string}\n")
            .expect_err("a repeated name leaves one pin uncompared");
        assert!(problem.contains("repeats"), "{problem}");
    }

    #[test]
    fn an_added_field_fails() {
        let before = padded(&[("A", "{a:string}")]);
        let after = padded(&[("A", "{a:string,b:number}")]);
        let problem = verify(&after, &golden_of(&before)).expect_err("an added key must redden");
        assert!(problem.contains("~ A"), "{problem}");
    }

    #[test]
    fn a_renamed_field_fails() {
        let before = padded(&[("A", "{a:string}")]);
        let after = padded(&[("A", "{renamed:string}")]);
        let problem = verify(&after, &golden_of(&before)).expect_err("a rename must redden");
        assert!(problem.contains("~ A"), "{problem}");
    }

    #[test]
    fn a_removed_specimen_fails() {
        let before = padded(&[("A", "{a:string}"), ("B", "{b:string}")]);
        let after = padded(&[("A", "{a:string}")]);
        let problem =
            verify(&after, &golden_of(&before)).expect_err("a dropped specimen must redden");
        assert!(problem.contains("- B"), "{problem}");
    }

    /// The reduction that makes the golden stable: a specimen's filler values
    /// are not part of the wire shape, so changing them must not move it.
    #[test]
    fn changing_a_scalar_value_does_not_move_the_shape() {
        assert_eq!(
            render_shape(&json!({"a": "one", "b": 1})),
            render_shape(&json!({"a": "two", "b": 2})),
        );
    }

    /// The spike this guard was designed around: `#[serde(flatten)]` makes one
    /// type's key set depend on its variant, so the four `SessionConfigKind`
    /// shapes must be four distinct pins rather than one.
    #[test]
    fn the_flattened_config_variants_are_distinguishable() {
        let snap = specimens();
        let shapes = [
            &snap.0["SessionConfigOption::Select::Ungrouped"],
            &snap.0["SessionConfigOption::Select::Grouped"],
            &snap.0["SessionConfigOption::Boolean"],
            &snap.0["SessionConfigOption::Other"],
        ];
        for (i, a) in shapes.iter().enumerate() {
            for b in &shapes[i + 1..] {
                assert_ne!(a, b, "two flattened variants pinned the same shape");
            }
        }
    }

    /// The other half of the spike: untagged variants that serialize as bare
    /// scalars carry no keys at all, so a key-set-only guard would pin nothing
    /// for them. Reducing to a JSON type is what keeps them covered.
    #[test]
    fn untagged_scalar_variants_are_distinguishable() {
        let snap = specimens();
        assert_ne!(snap.0["RequestId::Number"], snap.0["RequestId::Text"]);
        assert_ne!(
            snap.0["SessionConfigOptionValue::Id"],
            snap.0["SessionConfigOptionValue::Boolean"]
        );
    }

    /// The variant set `SessionState` is pinned on, spelled out here so adding
    /// one fails in two places: this list, and the golden.
    #[test]
    fn every_session_status_variant_is_pinned() {
        let snap = specimens();
        for variant in [
            "Running",
            "RequiresAction",
            "Idle",
            "Asleep",
            "Lost",
            "Other",
        ] {
            assert!(
                snap.0.contains_key(&format!("SessionState::{variant}")),
                "SessionState::{variant} is not pinned"
            );
        }
        let pinned = snap
            .0
            .keys()
            .filter(|k| k.starts_with("SessionState::"))
            .count();
        assert_eq!(
            pinned, 6,
            "SessionState gained or lost a variant — every client switches on \
             this set, so decide what each of them does with the new one \
             before regenerating the golden"
        );
    }
}

fn meta_keys_in<'a>(value: &'a Value, found: &mut Vec<&'a str>) {
    match value {
        Value::Object(object) => {
            for (key, member) in object {
                if key == "_meta"
                    && let Some(meta) = member.as_object()
                {
                    found.extend(meta.keys().map(String::as_str));
                }
                meta_keys_in(member, found);
            }
        }
        Value::Array(items) => items.iter().for_each(|item| meta_keys_in(item, found)),
        _ => {}
    }
}

/// `vendor` is the key of the agent's own `_meta` these frames relay.
#[test]
fn every_meta_key_in_a_frame_is_unijis_or_the_agents() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("frames");
    let mut read = 0;
    for entry in std::fs::read_dir(&dir).expect("the frames directory") {
        let path = entry.expect("an entry").path();
        let text = std::fs::read_to_string(&path).expect("a frame");
        let frame: Value = serde_json::from_str(&text).expect("JSON");
        let mut found = Vec::new();
        meta_keys_in(&frame, &mut found);
        found.retain(|key| !key.starts_with("sh.uniji/") && *key != "vendor");
        assert_eq!(found, [] as [&str; 0], "{}", path.display());
        read += 1;
    }
    assert!(read >= 50, "read only {read} frames");
}

#[test]
fn slice_four_methods_take_the_extension_form() {
    for (value, wire) in [
        (method::LIST_AGENTS, "_sh.uniji/agent/list"),
        (method::LIST_ACCOUNTS, "_sh.uniji/account/list"),
        (method::AUTH_STATUS, "_sh.uniji/auth/status"),
        (method::AUTH_LOGIN, "_sh.uniji/auth/login"),
        (method::AUTH_LOGOUT, "_sh.uniji/auth/logout"),
        (method::OPEN_SESSION, "_sh.uniji/session/open"),
        (method::SET_TITLE, "session/set_title"),
        (method::MARK_READ, "_sh.uniji/session/mark_read"),
        (method::SET_MARK, "_sh.uniji/session/set_mark"),
        (notification::SESSION_CHANGED, "_sh.uniji/session/changed"),
        (notification::SESSION_DELETED, "_sh.uniji/session/deleted"),
        (notification::SESSION_UPDATE, "session/update"),
    ] {
        assert_eq!(value, wire);
    }
}

#[test]
fn set_title_answers_the_persisted_title() {
    let result: SetSessionTitleResponse =
        serde_json::from_value(json!({"title": "Fix the parser"})).expect("decodes");
    assert_eq!(result.title, "Fix the parser");
    assert_eq!(
        serde_json::to_value(&result).expect("encodes"),
        json!({"title": "Fix the parser"})
    );
}

#[test]
fn usage_takes_acp_member_names() {
    let reading: SessionUsage = serde_json::from_value(json!({
        "used": 1200, "size": 200_000, "measuredAt": 1_758_870_000_000_u64
    }))
    .expect("decodes under ACP's names");
    let encoded = serde_json::to_value(&reading).expect("encodes");
    assert_eq!(encoded["used"], 1200);
    assert_eq!(encoded["size"], 200_000);
    assert_eq!(encoded["measuredAt"], 1_758_870_000_000_u64);
    assert!(encoded.get("contextUsed").is_none() && encoded.get("contextSize").is_none());
}
