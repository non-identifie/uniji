//! The one request the daemon makes of the push service.

use std::time::Duration;

use reqwest::StatusCode;
use reqwest::header::CONTENT_TYPE;
use serde::Serialize;
use uniji_protocol::push::PushEvent;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Delivery {
    Delivered,
    Gone,
    Dropped,
    Retryable,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PushRequest<'a> {
    pub(crate) send_token: &'a str,
    pub(crate) event: &'a PushEvent,
    pub(crate) collapse_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) ciphertext: Option<&'a str>,
}

pub(super) async fn post(push_url: &str, request: &PushRequest<'_>, timeout: Duration) -> Delivery {
    let attempt = send(push_url, request);
    match tokio::time::timeout(timeout, attempt).await {
        Ok(Ok(status)) => classify(status),
        Ok(Err(err)) => {
            tracing::warn!(event = ?request.event, err = %format_args!("{err:#}"), "the push service could not be reached");
            Delivery::Retryable
        }
        Err(_) => {
            tracing::warn!(event = ?request.event, "the push service did not answer in time");
            Delivery::Retryable
        }
    }
}

fn classify(status: StatusCode) -> Delivery {
    match status {
        status if status.is_success() => Delivery::Delivered,
        StatusCode::GONE => Delivery::Gone,
        status if status.is_server_error() => Delivery::Retryable,
        status => {
            tracing::warn!(%status, "the push service refused a push; dropping it");
            Delivery::Dropped
        }
    }
}

async fn send(push_url: &str, request: &PushRequest<'_>) -> anyhow::Result<StatusCode> {
    // A redirect would carry the send token to an address nobody registered.
    let client = reqwest::Client::builder()
        .tls_backend_preconfigured(uniji_server::tls::client_config()?)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()?;
    let response = client
        .post(format!("{}/v1/push", push_url.trim_end_matches('/')))
        .header(CONTENT_TYPE, "application/json")
        .body(serde_json::to_vec(request)?)
        .send()
        .await
        .map_err(reqwest::Error::without_url)?;
    Ok(response.status())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn answered(head: &'static str, chunk: &'static str) -> Delivery {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binds");
        let url = format!("http://{}", listener.local_addr().expect("bound"));
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accepts");
            let mut read = [0u8; 4096];
            let _ = socket.read(&mut read).await;
            let _ = socket.write_all(head.as_bytes()).await;
            if chunk.is_empty() {
                return std::future::pending().await;
            }
            while socket.write_all(chunk.as_bytes()).await.is_ok() {}
        });
        let request = PushRequest {
            send_token: "t",
            event: &PushEvent::Lost,
            collapse_id: "c",
            ciphertext: None,
        };
        post(&url, &request, Duration::from_secs(30)).await
    }

    #[tokio::test]
    async fn an_endless_response_body_is_not_read() {
        let head = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";
        assert_eq!(answered(head, "4\r\nxxxx\r\n").await, Delivery::Delivered);
    }

    #[tokio::test]
    async fn a_status_is_acted_on_though_its_body_never_comes() {
        let head = "HTTP/1.1 410 Gone\r\ncontent-length: 20\r\n\r\n";
        assert_eq!(answered(head, "").await, Delivery::Gone);
    }

    #[tokio::test]
    async fn a_redirect_is_dropped_rather_than_followed() {
        let head = "HTTP/1.1 307 Temporary Redirect\r\nlocation: http://127.0.0.1:1/\r\ncontent-length: 0\r\n\r\n";
        assert_eq!(answered(head, "").await, Delivery::Dropped);
    }

    #[test]
    fn only_a_gone_token_and_server_trouble_are_more_than_a_dropped_push() {
        assert_eq!(classify(StatusCode::OK), Delivery::Delivered);
        assert_eq!(classify(StatusCode::GONE), Delivery::Gone);
        assert_eq!(classify(StatusCode::BAD_GATEWAY), Delivery::Retryable);
        assert_eq!(classify(StatusCode::TOO_MANY_REQUESTS), Delivery::Dropped);
        assert_eq!(classify(StatusCode::PAYLOAD_TOO_LARGE), Delivery::Dropped);
    }
}
