mod acp_delivery;
mod agent_errors;
mod capabilities;
mod extensions;
mod handshake;
mod profiles;
mod prompt;
mod refusals;
mod seam;
mod sequence;
mod session_changes;
mod session_list;
mod shutdown;
mod support;
mod wire_properties;

use super::agent_tools::*;
use super::options::*;
use super::*;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use uniji_protocol::initialize::{CapabilitiesExt, SessionCapabilitiesExt};

use anyhow::Result;
use serde_json::Value;

use uniji_protocol::daemon::{self};
use uniji_protocol::entry::v2;
use uniji_protocol::meta::key;
use uniji_protocol::{
    RpcError,
    event::Event,
    method,
    permission::RespondPermissionRequest,
    prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt as _},
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, CloseSessionRequest, ListSessionsRequest, ListSessionsResponse,
        NewSessionRequest, NewSessionResponse, OpenSessionRequest, OpenSessionResponse, SessionId,
        SetSessionTitleRequest, SetSessionTitleResponse,
    },
};

use crate::asks::AskScope;
use crate::permission::RequestedPermission;
use crate::pre_acp::text_chunk;
use crate::proxy::TraceLog;
use crate::sequence::SequencedEvent;
use crate::session_file::Transcript;
use crate::session_file::record_entry;
use crate::session_view::{publish_session_changed, status_of, summary_of};
use crate::state::ConnectionLease;
use crate::state::{LabelOrigin, SessionEntry, SharedState, TurnControl};
use crate::testing::{
    PermissionLog, StubProposal, agent_text, asking_stub_runner, erroring_stub_runner, harness,
    harness_at, named_failing_runner, plain_stub_runner, said, stub_runner, user_text,
};
use crate::transport::{ByteLines, ByteSink};
use crate::turn_end::clear_last_error;
use serde_json::json;
use std::sync::atomic::AtomicUsize;
use support::*;
use tokio::sync::Mutex;
use tokio::sync::broadcast;
use uniji_protocol::daemon::Profile;
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::initialize::AgentCapabilitiesExt;
use uniji_protocol::initialize::InitializeRequest;
use uniji_protocol::initialize::{
    InitializeRequestExt as _, InitializeResponse, InitializeResponseExt as _,
};
use uniji_protocol::session::{
    Checkout, SessionChangedNotification, SessionInfo, SessionInfoCapabilities, SessionInfoMeta,
    SessionState,
};
use uniji_protocol::{Envelope, RequestId, ResponsePayload, error_code, notification};
