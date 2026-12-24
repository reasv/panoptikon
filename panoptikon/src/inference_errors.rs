//! User-facing messages for the three ways a request to the inference server
//! fails before any model sees it: the server's policy refused it (403), the
//! TLS handshake failed, or the server could not be reached. Other inference
//! failures keep the messages of their call sites.

use axum::http::StatusCode;
use hyper_tls::native_tls;

use crate::api_error::ApiError;
use crate::inferio_client::{PeerFrozen, inference_failure};

/// The README section that explains the server-side setup.
const REMOTE_INFERENCE_DOC: &str = "\"Remote inference\" in the README";

/// How to trust a private CA. native-tls reads `SSL_CERT_FILE` only where
/// it uses OpenSSL; Windows and macOS use the system trust store.
#[cfg(target_os = "windows")]
const PRIVATE_CA_HINT: &str = "for a private CA add it to the Windows certificate store";
#[cfg(target_vendor = "apple")]
const PRIVATE_CA_HINT: &str = "for a private CA add it to the macOS Keychain";
#[cfg(not(any(target_os = "windows", target_vendor = "apple")))]
const PRIVATE_CA_HINT: &str = "for a private CA set SSL_CERT_FILE";

/// Context naming the inference endpoint an error came from, for callers
/// that talk to more than one (the job pool).
#[derive(Debug, Clone)]
pub(crate) struct InferenceEndpoint(pub String);

impl std::fmt::Display for InferenceEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "inference endpoint {}", self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UpstreamFailure {
    /// The server answered 403.
    Refused(String),
    /// The TLS handshake failed; carries the TLS library's reason.
    Tls(String),
    /// No connection or no answer: refused, DNS, timeout, a server declared
    /// frozen. Carries the innermost cause.
    Unreachable { reason: String, timed_out: bool },
}

impl UpstreamFailure {
    /// Classifies an inference client error; `None` for every other failure.
    pub(crate) fn classify(err: &anyhow::Error) -> Option<Self> {
        if let Some(failure) = inference_failure(err).filter(|failure| failure.status == 403) {
            return Some(Self::Refused(failure.message.clone()));
        }
        if let Some(tls) = err
            .chain()
            .find_map(|cause| cause.downcast_ref::<native_tls::Error>())
        {
            return Some(Self::Tls(tls.to_string()));
        }
        if let Some(frozen) = err
            .chain()
            .find_map(|cause| cause.downcast_ref::<PeerFrozen>())
        {
            return Some(Self::Unreachable {
                reason: frozen.to_string(),
                timed_out: true,
            });
        }
        let transport = err
            .chain()
            .find_map(|cause| cause.downcast_ref::<reqwest::Error>())?;
        if !transport.is_connect() && !transport.is_timeout() {
            return None;
        }
        let reason = err.chain().last().map(ToString::to_string)?;
        Some(Self::Unreachable {
            reason,
            timed_out: transport.is_timeout(),
        })
    }

    pub(crate) fn message(&self, base_url: &str) -> String {
        match self {
            Self::Refused(hint) => format!(
                "The inference server at {base_url} refused the request (403): {hint}. See {REMOTE_INFERENCE_DOC}"
            ),
            Self::Tls(reason) => {
                format!("TLS handshake with {base_url} failed: {reason}; {PRIVATE_CA_HINT}")
            }
            Self::Unreachable { reason, .. } => {
                format!("Could not reach the inference server at {base_url}: {reason}")
            }
        }
    }

    /// 504 for a timeout, 502 for everything else: the failure is upstream.
    pub(crate) fn status(&self) -> StatusCode {
        match self {
            Self::Unreachable {
                timed_out: true, ..
            } => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::BAD_GATEWAY,
        }
    }

    pub(crate) fn api_error(&self, base_url: &str) -> ApiError {
        ApiError::new(self.status(), self.message(base_url))
    }
}

/// The endpoint named by an [`InferenceEndpoint`] context on `err`, else
/// `base_url`.
fn endpoint_url<'a>(err: &'a anyhow::Error, base_url: &'a str) -> &'a str {
    err.downcast_ref::<InferenceEndpoint>()
        .map_or(base_url, |endpoint| endpoint.0.as_str())
}

/// The message for `err` if it is one of the three failures.
pub(crate) fn upstream_message(err: &anyhow::Error, base_url: &str) -> Option<String> {
    UpstreamFailure::classify(err).map(|failure| failure.message(endpoint_url(err, base_url)))
}

/// The API error for `err` if it is one of the three failures, else
/// `fallback()`.
pub(crate) fn upstream_api_error(
    err: &anyhow::Error,
    base_url: &str,
    fallback: impl FnOnce() -> ApiError,
) -> ApiError {
    match UpstreamFailure::classify(err) {
        Some(failure) => failure.api_error(endpoint_url(err, base_url)),
        None => fallback(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inferio_client::InferenceApiClient;
    use axum::{Router, routing::get};

    async fn serve(app: Router) -> String {
        let listener = crate::inferio_client::tests::loopback_listener().await;
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    fn client(base_url: &str) -> InferenceApiClient {
        InferenceApiClient::new_with_metadata_cache(base_url, false).unwrap()
    }

    #[tokio::test]
    async fn a_policy_refusal_is_a_502_naming_the_policy() {
        let url = serve(Router::new().route(
            "/api/inference/metadata",
            get(|| async { StatusCode::FORBIDDEN }),
        ))
        .await;
        let err = client(&url).get_metadata().await.unwrap_err();
        let refusal = UpstreamFailure::classify(&err).unwrap();
        assert!(matches!(refusal, UpstreamFailure::Refused(_)));
        let api = refusal.api_error(&url);
        assert_eq!(api.detail(), refusal.message(&url));
        assert!(
            api.detail()
                .contains(&format!("at {url} refused the request (403)"))
        );
        assert!(api.detail().contains("\"Remote inference\""));
        assert_eq!(refusal.status(), StatusCode::BAD_GATEWAY);
        assert!(api.detail().contains("host/endpoint policy"));
    }

    #[test]
    fn only_known_policy_reasons_can_reach_job_history() {
        for (body, expected) in [
            (
                r#"{"detail":"PRIVATE","reason":"ruleset_denied"}"#,
                "ruleset",
            ),
            (
                r#"{"detail":"PRIVATE","reason":"no_policy"}"#,
                "no policy matched",
            ),
            (
                r#"{"detail":"PRIVATE","reason":"PRIVATE"}"#,
                "host/endpoint policy",
            ),
            ("<html>PRIVATE</html>", "host/endpoint policy"),
        ] {
            let refusal = crate::inferio_client::InferenceFailure::parse(
                reqwest::StatusCode::FORBIDDEN,
                None,
                body,
            );
            assert!(!refusal.to_string().contains("PRIVATE"));
            let msg = upstream_message(&anyhow::Error::new(refusal), "http://gpu:7777").unwrap();
            assert!(msg.contains(expected) && !msg.contains("PRIVATE"), "{msg}");
        }
    }

    #[tokio::test]
    async fn other_server_answers_are_not_classified() {
        let url = serve(Router::new().route(
            "/api/inference/metadata",
            get(|| async { StatusCode::NOT_FOUND }),
        ))
        .await;
        let err = client(&url).get_metadata().await.unwrap_err();
        assert_eq!(UpstreamFailure::classify(&err), None);
        let api = upstream_api_error(&err, &url, || ApiError::internal("kept"));
        assert_eq!(api.detail(), "kept");
    }

    #[tokio::test]
    async fn a_closed_port_is_unreachable_with_the_os_reason() {
        let (_held, addr) = crate::inferio_client::tests::closed_port();
        let url = format!("http://{addr}");
        let err = client(&url).get_metadata().await.unwrap_err();
        let Some(UpstreamFailure::Unreachable { reason, timed_out }) =
            UpstreamFailure::classify(&err)
        else {
            panic!("not unreachable: {err:#}");
        };
        assert!(!timed_out);
        assert!(
            reason.to_lowercase().contains("refused"),
            "reason: {reason}"
        );
        let message = upstream_message(&err, &url).unwrap();
        assert_eq!(
            message,
            format!("Could not reach the inference server at {url}: {reason}")
        );
    }

    /// A peer that answers the ClientHello with plain HTTP fails the
    /// handshake inside the TLS library, like an untrusted certificate does.
    #[tokio::test]
    async fn a_failed_handshake_is_a_tls_failure() {
        let listener = crate::inferio_client::tests::loopback_listener().await;
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\n\r\n")
                    .await;
            }
        });
        let url = format!("https://{addr}");
        let err = client(&url).get_metadata().await.unwrap_err();
        let Some(UpstreamFailure::Tls(reason)) = UpstreamFailure::classify(&err) else {
            panic!("not a TLS failure: {err:#}");
        };
        assert!(!reason.is_empty());
        let message = upstream_message(&err, &url).unwrap();
        assert_eq!(
            message,
            format!("TLS handshake with {url} failed: {reason}; {PRIVATE_CA_HINT}")
        );
        assert_eq!(
            UpstreamFailure::Tls(reason).status(),
            StatusCode::BAD_GATEWAY
        );
    }

    /// A reqwest error that is neither a connect error nor a timeout (here a
    /// body that is not JSON) is not "unreachable".
    #[tokio::test]
    async fn a_decode_error_is_not_classified() {
        let url =
            serve(Router::new().route("/api/inference/metadata", get(|| async { "not json" })))
                .await;
        let err = client(&url).get_metadata().await.unwrap_err();
        assert!(
            err.chain().any(|cause| cause.is::<reqwest::Error>()),
            "{err:#}"
        );
        assert_eq!(UpstreamFailure::classify(&err), None);
    }

    /// A peer that accepts and never answers, behind a request deadline.
    #[tokio::test]
    async fn a_timeout_is_unreachable_and_a_504() {
        let listener = crate::inferio_client::tests::loopback_listener().await;
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let err = reqwest::Client::new()
            .get(format!("http://{addr}/"))
            .timeout(std::time::Duration::from_millis(100))
            .send()
            .await
            .unwrap_err();
        let err = anyhow::Error::new(err).context("inference metadata request failed");
        let failure = UpstreamFailure::classify(&err).expect("classified");
        assert!(
            matches!(
                failure,
                UpstreamFailure::Unreachable {
                    timed_out: true,
                    ..
                }
            ),
            "{failure:?}"
        );
        assert_eq!(failure.status(), StatusCode::GATEWAY_TIMEOUT);
        let api = upstream_api_error(&err, "http://gpu:7777", || ApiError::internal("x"));
        assert!(
            api.detail()
                .starts_with("Could not reach the inference server at http://gpu:7777: "),
            "{}",
            api.detail()
        );
    }

    #[test]
    fn an_endpoint_context_names_that_endpoint() {
        let failure = crate::inferio_client::InferenceFailure::parse(
            reqwest::StatusCode::FORBIDDEN,
            None,
            "",
        );
        let err = anyhow::Error::new(failure)
            .context(InferenceEndpoint("http://gpu-b:7777".into()))
            .context("model x failed to load on all 2 inference endpoints");
        let message = upstream_message(&err, "http://gpu-a:7777").unwrap();
        assert!(
            message.contains("at http://gpu-b:7777 refused"),
            "{message}"
        );
    }
}
