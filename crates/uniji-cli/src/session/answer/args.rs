//! The arguments of `uniji session answer`.

use std::path::Path;

use anyhow::Result;
use clap::Args;
use tokio::io::AsyncWrite;

use super::super::Env;
use super::{Answer, requests};
use crate::{BackendArg, JsonArg, key_value};

#[derive(Args)]
#[group(id = "answer", multiple = false, conflicts_with = "json", args = ["pick", "accept", "decline", "cancel"])]
pub(crate) struct AnswerArgs {
    id: String,
    /// The request to answer, by the id printed for it. Needed when several wait.
    #[arg(long, value_name = "REQUEST", requires = "answer")]
    request: Option<String>,
    /// Answer a permission with one of its options, by its id or its name.
    #[arg(long, value_name = "OPTION")]
    pick: Option<String>,
    /// Submit a form with the values `--field` gives, or agree to open a page, which this does
    /// not open.
    #[arg(long)]
    accept: bool,
    /// A form's field and its value; may be repeated, and for a field taking several values is
    /// given once for each. A refusal names the field. A secret one is not taken here.
    #[arg(long = "field", value_name = "FIELD=VALUE", requires = "accept", value_parser = key_value)]
    fields: Vec<(String, String)>,
    /// Refuse to fill in a form or open a page.
    #[arg(long)]
    decline: bool,
    /// Dismiss the request without an answer; the agent decides what follows.
    #[arg(long)]
    cancel: bool,
    #[command(flatten)]
    pub(crate) backend: BackendArg,
    #[command(flatten)]
    output: JsonArg,
}

impl AnswerArgs {
    pub(crate) async fn run(
        self,
        socket: &Path,
        env: Env<'_>,
        out: &mut (impl AsyncWrite + Unpin),
    ) -> Result<()> {
        let answer = if let Some(option) = self.pick {
            Answer::Pick(option)
        } else if self.accept {
            Answer::Accept(self.fields)
        } else if self.decline {
            Answer::Decline
        } else if self.cancel {
            Answer::Cancel
        } else {
            return requests(socket, &self.id, env, self.output.json, out).await;
        };
        super::answer(socket, &self.id, self.request.as_deref(), &answer, env, out).await
    }
}
