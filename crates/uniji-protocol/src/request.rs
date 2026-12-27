//! [`ClientRequest`]: a request a client sends, typed by its method. A method outside
//! [`crate::method`], such as a linked extension's, is sent by name with [`Envelope::request`].

use serde_json::Value;

use crate::auth::{AgentAuthStatusRequest, AgentLoginRequest, AgentLogoutRequest};
use crate::directory::ListDirectoryRequest;
use crate::elicitation::RespondElicitationRequest;
use crate::envelope::{Envelope, RequestId};
use crate::file::{FetchFileRequest, UploadFileRequest};
use crate::initialize::InitializeRequest;
use crate::method;
use crate::permission::RespondPermissionRequest;
use crate::prompt::{CancelTerminalRequest, CancelToolCallRequest, PromptRequest};
use crate::push::PushRegisterRequest;
use crate::sequence::SubscribeRequest;
use crate::session::{
    ArchiveSessionRequest, CloseSessionRequest, DeleteSessionRequest, DisarmArchiveRequest,
    DismissAttentionRequest, ForkSessionRequest, GenerateTitleRequest, ListSessionsRequest,
    MarkReadRequest, NewSessionRequest, OpenSessionRequest, PageRequest, ResumeSessionRequest,
    RewindRequest, RewindSessionRequest, SetMarkRequest, SetParentRequest, SetSessionTitleRequest,
    UnarchiveSessionRequest,
};
use crate::session_options::{SessionOptionsRequest, SetSessionConfigOptionRequest};

/// A request a client sends: the method it goes under and the params it carries.
#[derive(Debug, Clone, PartialEq)]
// A server dispatches every request exhaustively, so a new method must break it.
#[allow(clippy::exhaustive_enums)]
pub enum ClientRequest {
    /// Opens the connection and agrees the protocol versions.
    Initialize(Box<InitializeRequest>),
    /// Lists the sessions a filter and a directory admit.
    ListSessions(ListSessionsRequest),
    /// Starts a session, on an adapter and in a directory or a new worktree.
    NewSession(NewSessionRequest),
    /// Reads the options a new session would start with, before starting it.
    SessionOptions(SessionOptionsRequest),
    /// Reads a session's transcript and what waits on it.
    OpenSession(OpenSessionRequest),
    /// Reads an earlier stretch of a session's transcript.
    Page(PageRequest),
    /// Puts a prompt in front of the agent, starting a turn or queued behind one.
    Prompt(PromptRequest),
    /// Stores a file for a later prompt to link to.
    UploadFile(UploadFileRequest),
    /// Reads a file a transcript links to, whole or as a preview.
    FetchFile(FetchFileRequest),
    /// Stops one tool call that can be stopped on its own.
    CancelToolCall(CancelToolCallRequest),
    /// Stops one terminal that can be stopped on its own.
    CancelTerminal(CancelTerminalRequest),
    /// Rolls a session's conversation, its files or both back to a message.
    Rewind(RewindRequest),
    /// ACP's rewind, to a cursor the server announced.
    RewindSession(RewindSessionRequest),
    /// Starts a session from another's history, leaving the source unchanged.
    Fork(ForkSessionRequest),
    /// Stops the agent behind a session and files the session as closed.
    Close(CloseSessionRequest),
    /// Makes a session active on the connection, binding its agent only when it carries
    /// `configOptions`.
    Resume(ResumeSessionRequest),
    /// Removes a session and its transcript for good.
    Delete(DeleteSessionRequest),
    /// ACP's archive.
    Archive(ArchiveSessionRequest),
    /// ACP's unarchive.
    Unarchive(UnarchiveSessionRequest),
    /// Clears a session's unread mark on every client.
    MarkRead(MarkReadRequest),
    /// Pins, sets aside or unmarks a session on every client.
    SetMark(SetMarkRequest),
    /// Moves a session under another one, or to the top level.
    SetParent(SetParentRequest),
    /// Puts aside what an agent asked of a person, on every client.
    DismissAttention(DismissAttentionRequest),
    /// Keeps a session armed to archive when its turn ends.
    DisarmArchive(DisarmArchiveRequest),
    /// Binds a push endpoint for the events a client asks for.
    PushRegister(PushRegisterRequest),
    /// Sets a session's title, which then outranks any the agent offers.
    SetTitle(SetSessionTitleRequest),
    /// `session/set_title` with no title: asks the server to generate one now.
    GenerateTitle(GenerateTitleRequest),
    /// Sets one of the agent's configuration options on a session.
    SetConfigOption(SetSessionConfigOptionRequest),
    /// Answers a pending permission request.
    RespondPermission(RespondPermissionRequest),
    /// Answers a pending elicitation.
    RespondElicitation(RespondElicitationRequest),
    /// Names a stream to receive.
    Subscribe(SubscribeRequest),
    /// Lists one directory inside a browsable root.
    ListDirectory(ListDirectoryRequest),
    /// Reads the agents again, since a server's set can change. Takes no params.
    ListAgents,
    /// `_sh.uniji/account/list`, which takes no params.
    ListAccounts,
    /// Asks whether an agent is signed in, and how it can be.
    AuthStatus(AgentAuthStatusRequest),
    /// Signs an agent in.
    AuthLogin(AgentLoginRequest),
    /// Signs an agent out.
    AuthLogout(AgentLogoutRequest),
}

impl ClientRequest {
    /// The method this request is sent under.
    #[must_use]
    pub fn method(&self) -> &'static str {
        match self {
            Self::Initialize(_) => method::INITIALIZE,
            Self::ListSessions(_) => method::LIST_SESSIONS,
            Self::NewSession(_) => method::NEW_SESSION,
            Self::SessionOptions(_) => method::SESSION_OPTIONS,
            Self::OpenSession(_) => method::OPEN_SESSION,
            Self::Page(_) => method::PAGE,
            Self::Prompt(_) => method::PROMPT,
            Self::UploadFile(_) => method::FILE_UPLOAD,
            Self::FetchFile(_) => method::FILE_FETCH,
            Self::CancelToolCall(_) => method::TOOL_CALL_CANCEL,
            Self::CancelTerminal(_) => method::TERMINAL_CANCEL,
            Self::Rewind(_) => method::REWIND,
            Self::RewindSession(_) => method::SESSION_REWIND,
            Self::Fork(_) => method::FORK,
            Self::Close(_) => method::CLOSE,
            Self::Resume(_) => method::RESUME,
            Self::Delete(_) => method::DELETE,
            Self::Archive(_) => method::ARCHIVE,
            Self::Unarchive(_) => method::UNARCHIVE,
            Self::MarkRead(_) => method::MARK_READ,
            Self::SetMark(_) => method::SET_MARK,
            Self::SetParent(_) => method::SET_PARENT,
            Self::DismissAttention(_) => method::DISMISS_ATTENTION,
            Self::DisarmArchive(_) => method::DISARM_ARCHIVE,
            Self::PushRegister(_) => method::PUSH_REGISTER,
            Self::SetTitle(_) | Self::GenerateTitle(_) => method::SET_TITLE,
            Self::SetConfigOption(_) => method::SET_CONFIG_OPTION,
            Self::RespondPermission(_) => method::PERMISSION_RESPOND,
            Self::RespondElicitation(_) => method::ELICITATION_RESPOND,
            Self::Subscribe(_) => method::SUBSCRIBE,
            Self::ListDirectory(_) => method::LIST_DIRECTORY,
            Self::ListAgents => method::LIST_AGENTS,
            Self::ListAccounts => method::LIST_ACCOUNTS,
            Self::AuthStatus(_) => method::AUTH_STATUS,
            Self::AuthLogin(_) => method::AUTH_LOGIN,
            Self::AuthLogout(_) => method::AUTH_LOGOUT,
        }
    }

    /// The params as they go on the wire, `null` for a method that takes none.
    ///
    /// # Errors
    ///
    /// When the params do not serialize.
    pub fn params(&self) -> Result<Value, serde_json::Error> {
        match self {
            Self::Initialize(params) => serde_json::to_value(params),
            Self::NewSession(params) => serde_json::to_value(params),
            Self::SessionOptions(params) => serde_json::to_value(params),
            Self::OpenSession(params) => serde_json::to_value(params),
            Self::Page(params) => serde_json::to_value(params),
            Self::Prompt(params) => serde_json::to_value(params),
            Self::UploadFile(params) => serde_json::to_value(params),
            Self::FetchFile(params) => serde_json::to_value(params),
            Self::CancelToolCall(params) => serde_json::to_value(params),
            Self::CancelTerminal(params) => serde_json::to_value(params),
            Self::Rewind(params) => serde_json::to_value(params),
            Self::RewindSession(params) => serde_json::to_value(params),
            Self::Fork(params) => serde_json::to_value(params),
            Self::ListSessions(params) => serde_json::to_value(params),
            Self::Close(params) => serde_json::to_value(params),
            Self::Resume(params) => serde_json::to_value(params),
            Self::Delete(params) => serde_json::to_value(params),
            Self::Archive(params) => serde_json::to_value(params),
            Self::Unarchive(params) => serde_json::to_value(params),
            Self::MarkRead(params) => serde_json::to_value(params),
            Self::SetMark(params) => serde_json::to_value(params),
            Self::SetParent(params) => serde_json::to_value(params),
            Self::DismissAttention(params) => serde_json::to_value(params),
            Self::DisarmArchive(params) => serde_json::to_value(params),
            Self::PushRegister(params) => serde_json::to_value(params),
            Self::SetTitle(params) => serde_json::to_value(params),
            Self::GenerateTitle(params) => serde_json::to_value(params),
            Self::SetConfigOption(params) => serde_json::to_value(params),
            Self::RespondPermission(params) => serde_json::to_value(params),
            Self::RespondElicitation(params) => serde_json::to_value(params),
            Self::Subscribe(params) => serde_json::to_value(params),
            Self::ListDirectory(params) => serde_json::to_value(params),
            Self::AuthStatus(params) => serde_json::to_value(params),
            Self::AuthLogin(params) => serde_json::to_value(params),
            Self::AuthLogout(params) => serde_json::to_value(params),
            Self::ListAgents | Self::ListAccounts => Ok(Value::Null),
        }
    }

    /// The request as one line's envelope, under `id`.
    ///
    /// # Errors
    ///
    /// When the params do not serialize.
    pub fn into_envelope(self, id: RequestId) -> Result<Envelope, serde_json::Error> {
        let method = self.method();
        let params = self.params()?;
        Ok(Envelope::request(id, method, params))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::entry::v2;
    use crate::file::PreviewSize;
    use crate::permission::RespondPermissionResponse;
    use crate::prompt::PromptRequestExt;
    use crate::session::{
        CloseSessionResponse, ForkHistory, MarkReadResponse, RewindMode, SetMarkResponse,
        SetSessionTitleResponse,
    };
    use serde_json::json;

    /// The permission id is the whole key — a session id on the answer would be
    /// a second source of truth whose only contribution is to disagree.
    #[test]
    fn respond_carries_acp_outcome() {
        let wire = json!({"permissionId": "perm-7",
                          "outcome": {"outcome": "selected", "optionId": "allow"}});
        let params: RespondPermissionRequest =
            serde_json::from_value(wire.clone()).expect("params decode");
        assert_eq!(
            params,
            RespondPermissionRequest {
                permission_id: "perm-7".to_string(),
                outcome: v2::RequestPermissionOutcome::Selected(
                    v2::SelectedPermissionOutcome::new("allow")
                ),
            }
        );
        let request = ClientRequest::RespondPermission(params);
        assert_eq!(request.method(), "_sh.uniji/permission/respond");
        assert_eq!(request.params().expect("serializes"), wire);
        assert_eq!(
            serde_json::to_value(RespondPermissionResponse {}).expect("serializes"),
            json!({}),
            "an ack is an object, not null, so it can gain fields later"
        );
    }

    #[test]
    fn a_prompt_is_sent_as_acp_session_prompt() {
        let request = ClientRequest::Prompt(PromptRequest::text("s1", "hi"));
        assert_eq!(request.method(), "session/prompt");
        assert_eq!(
            request.params().expect("serializes"),
            json!({"sessionId": "s1", "prompt": [{"type": "text", "text": "hi"}]}),
        );
    }

    #[test]
    fn an_upload_is_sent_as_file_upload_in_camel_case() {
        let request = ClientRequest::UploadFile(UploadFileRequest {
            session_id: "s1".to_string(),
            name: "a.txt".to_string(),
            mime_type: "text/plain".to_string(),
            data: "aGk=".to_string(),
        });
        assert_eq!(request.method(), "_sh.uniji/file/upload");
        assert_eq!(
            request.params().expect("serializes"),
            json!({"sessionId": "s1", "name": "a.txt", "mimeType": "text/plain", "data": "aGk="}),
        );
    }

    #[test]
    fn a_fetch_is_sent_as_file_fetch_in_camel_case() {
        let request = ClientRequest::FetchFile(FetchFileRequest {
            agent: None,
            uri: "uniji://media/m1".to_string(),
            session_id: None,
            preview: Some(PreviewSize {
                width: 64,
                height: 64,
            }),
        });
        assert_eq!(request.method(), "_sh.uniji/file/fetch");
        assert_eq!(
            request.params().expect("serializes"),
            json!({"uri": "uniji://media/m1", "preview": {"width": 64, "height": 64}}),
        );
        let whole = ClientRequest::FetchFile(FetchFileRequest {
            agent: None,
            uri: "uniji://media/m1".to_string(),
            session_id: None,
            preview: None,
        });
        assert_eq!(
            whole.params().expect("serializes"),
            json!({"uri": "uniji://media/m1"})
        );
    }

    #[test]
    fn asking_for_a_title_is_a_set_title_with_none() {
        let request = ClientRequest::GenerateTitle(GenerateTitleRequest::new("s"));
        assert_eq!(request.method(), "session/set_title");
        let params = request.params().expect("serializes");
        assert_eq!(params, json!({"sessionId": "s"}));
        assert!(GenerateTitleRequest::is_asked_by(&params));
        for given in [json!(""), json!(null), json!("t")] {
            assert!(!GenerateTitleRequest::is_asked_by(
                &json!({"sessionId": "s", "title": given})
            ));
        }
    }

    #[test]
    fn a_hooks_token_makes_its_title_a_generated_one() {
        let asked = GenerateTitleRequest::new("s");
        assert!(!asked.uniji().yields_to_a_person());
        assert!(asked.clone().generated().uniji().yields_to_a_person());
        let hooks = asked.from_hook("t".to_string());
        assert!(hooks.uniji().yields_to_a_person());
        assert_eq!(
            serde_json::to_value(hooks).expect("serializes"),
            json!({"sessionId": "s", "_meta": {"sh.uniji/sessionSetTitle": {"hook": "t"}}})
        );
    }

    /// Closing names the session and nothing else, and answers with the same
    /// shape of acknowledgement — the release is the whole result, and a client
    /// learns the session row survived by the row still being there.
    #[test]
    fn closing_names_the_session_and_nothing_else() {
        let request = ClientRequest::Close(CloseSessionRequest::new("abc".to_string()));

        assert_eq!(request.method(), "session/close");
        assert_eq!(
            request.params().expect("serializes"),
            json!({"sessionId": "abc"})
        );
        assert_eq!(
            serde_json::to_value(CloseSessionResponse::new()).expect("serializes"),
            json!({}),
            "an ack is an object, not null, so it can gain fields later"
        );
    }

    #[test]
    fn marking_read_names_the_session_and_nothing_else() {
        let request = ClientRequest::MarkRead(MarkReadRequest {
            session_id: "s".to_string(),
        });

        assert_eq!(request.method(), "_sh.uniji/session/mark_read");
        assert_eq!(
            request.params().expect("serializes"),
            json!({"sessionId": "s"})
        );
        assert_eq!(
            serde_json::to_value(MarkReadResponse::default()).expect("serializes"),
            json!({})
        );
    }

    #[test]
    fn dismissing_a_request_names_the_session_and_the_reason() {
        let request = ClientRequest::DismissAttention(DismissAttentionRequest {
            session_id: "s".to_string(),
            reason: "Merge it".to_string(),
        });

        assert_eq!(request.method(), "_sh.uniji/session/dismiss_attention");
        assert_eq!(
            request.params().expect("serializes"),
            json!({"sessionId": "s", "reason": "Merge it"})
        );
    }

    #[test]
    fn disarming_an_archive_names_the_session_alone() {
        let request = ClientRequest::DisarmArchive(DisarmArchiveRequest {
            session_id: "s".to_string(),
        });

        assert_eq!(request.method(), "_sh.uniji/session/disarm_archive");
        assert_eq!(
            request.params().expect("serializes"),
            json!({"sessionId": "s"})
        );
    }

    #[test]
    fn setting_a_mark_names_the_session_and_the_mark() {
        let request = ClientRequest::SetMark(SetMarkRequest {
            session_id: "s".to_string(),
            mark: crate::session::SessionMark::SetAside,
        });

        assert_eq!(request.method(), "_sh.uniji/session/set_mark");
        assert_eq!(
            request.params().expect("serializes"),
            json!({"sessionId": "s", "mark": "set_aside"})
        );
        assert_eq!(
            serde_json::to_value(SetMarkResponse::default()).expect("serializes"),
            json!({})
        );
    }

    /// Every field is optional on the way out, so a client that names neither
    /// an adapter nor a directory sends `new_session` with no keys at all
    /// rather than explicit nulls.
    #[test]
    fn new_session_omits_the_fields_it_names_none_of() {
        let params = ClientRequest::NewSession(NewSessionRequest::default())
            .params()
            .expect("serializes");
        assert_eq!(params, json!({}));

        let params = ClientRequest::NewSession(
            NewSessionRequest::default().with_adapter("agent-a".to_string()),
        )
        .params()
        .expect("serializes");
        assert_eq!(
            params,
            json!({"_meta": {"sh.uniji/sessionNew": {"agent": "agent-a"}}})
        );

        let params = ClientRequest::NewSession(NewSessionRequest {
            cwd: Some(PathBuf::from("/srv/work")),
            ..NewSessionRequest::default()
        })
        .params()
        .expect("serializes");
        assert_eq!(params, json!({"cwd": "/srv/work"}));
    }

    #[test]
    fn the_set_title_params_round_trip() {
        let request = ClientRequest::SetTitle(SetSessionTitleRequest::new(
            "abc".to_string(),
            "auth work".to_string(),
        ));
        assert_eq!(request.method(), "session/set_title");

        let params = request.params().expect("serializes");
        assert_eq!(params, json!({"sessionId": "abc", "title": "auth work"}));

        let result = serde_json::to_value(SetSessionTitleResponse::new("auth work".to_string()))
            .expect("serializes");
        assert_eq!(result, json!({"title": "auth work"}));
    }

    #[test]
    fn fork_params_leave_out_what_they_do_not_name() {
        let bare = ForkSessionRequest::new("s".to_string());
        assert_eq!(
            serde_json::to_value(&bare).expect("serialises"),
            json!({"sessionId": "s"})
        );
        assert_eq!(ClientRequest::Fork(bare).method(), "session/fork");
        let full: ForkSessionRequest = serde_json::from_value(json!({
            "sessionId": "s",
            "cwd": "/w",
            "_meta": {"sh.uniji/sessionFork": {
                "messageId": "m",
                "prompt": [{"type": "text", "text": "go on"}],
            }},
        }))
        .expect("decodes");
        let uniji = full.uniji();
        assert_eq!(uniji.message_id.as_deref(), Some("m"));
        assert_eq!(uniji.prompt.map(|prompt| prompt.len()), Some(1));
        for (wire, history) in [
            ("verbatim", ForkHistory::Verbatim),
            ("summary", ForkHistory::Summary),
            ("context", ForkHistory::Context),
            ("synthesis", ForkHistory::Other("synthesis".to_string())),
        ] {
            assert_eq!(
                serde_json::from_value::<ForkHistory>(json!(wire)).expect("decodes"),
                history
            );
        }
    }

    #[test]
    fn rewind_params_take_their_mode_names() {
        let params = RewindRequest {
            session_id: "s".to_string(),
            message_id: "m".to_string(),
            mode: RewindMode::Both,
        };
        assert_eq!(
            serde_json::to_value(&params).expect("serialises"),
            json!({"sessionId": "s", "messageId": "m", "mode": "both"})
        );
        assert_eq!(
            ClientRequest::Rewind(params).method(),
            "_sh.uniji/session/rewind"
        );
        for (wire, mode) in [
            ("conversation", RewindMode::Conversation),
            ("files", RewindMode::Files),
            (
                "rewind_everything",
                RewindMode::Other("rewind_everything".to_string()),
            ),
        ] {
            assert_eq!(
                serde_json::from_value::<RewindMode>(json!(wire)).expect("decodes"),
                mode
            );
        }
    }
}
