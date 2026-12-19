//! Moving a file's bytes: uploading one, and fetching what a link names. The
//! protocol specification's *Files* page states the rules.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::session::SessionId;

/// The result is an ACP `resource_link` content block, which a prompt carries
/// as it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct UploadFileRequest {
    /// The session whose agent will be handed the file.
    pub session_id: SessionId,
    /// The file's name, as a person would read it.
    pub name: String,
    /// The file's media type.
    pub mime_type: String,
    /// The file's bytes, base64-encoded.
    pub data: String,
}

/// The result is ACP's `BlobResourceContents`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FetchFileRequest {
    /// A link the server issued, or a file in a browsable root.
    pub uri: String,
    /// With it, a still no larger than this; without it, the whole file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<PreviewSize>,
    /// The session whose transcript holds the link; a link to a host path
    /// resolves only in it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    /// The agent whose server is asked, named as it is advertised, when no session is named;
    /// absent asks the server the client is connected to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

/// In pixels. The still fits inside both, keeps its aspect, and is never
/// larger than the original.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PreviewSize {
    /// The widest the still may be.
    pub width: u32,
    /// The tallest the still may be.
    pub height: u32,
}
