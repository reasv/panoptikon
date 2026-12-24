use anyhow::{Context, Result, bail};
use axum::{
    body::Body,
    extract::{ConnectInfo, State},
    http::{
        HeaderMap, Request, Response, StatusCode, Uri, Version,
        header::{self, HeaderName, HeaderValue},
    },
    response::IntoResponse,
};
use hyper::upgrade::OnUpgrade;
use hyper_tls::HttpsConnector;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioIo},
};
use std::{net::SocketAddr, sync::Arc};
use tokio::sync::watch;

use crate::config::Settings;
use crate::inference_errors::UpstreamFailure;
use crate::inferio_client::{InferenceApiClient, InferenceTransportHealth, PeerFrozen};
use crate::log_throttle::LogThrottle;
use crate::policy::{ListenerEndpoint, PolicyContext};
use crate::policy_token::{POLICY_TOKEN_HEADER, TokenKey};

#[derive(Clone)]
pub struct Upstream {
    name: String,
    base_uri: Uri,
}

impl Upstream {
    pub fn parse(name: &str, raw: &str) -> Result<Self> {
        let base_uri: Uri = raw.parse().context("invalid upstream URL")?;
        if base_uri.scheme().is_none() || base_uri.authority().is_none() {
            bail!("upstream URL must include scheme and authority");
        }
        Ok(Self {
            name: name.to_string(),
            base_uri,
        })
    }
}

type ProxyClient = Client<HttpsConnector<HttpConnector>, Body>;

pub struct ProxyState {
    /// Offers `h2` and `http/1.1` by ALPN on `https://` upstreams; HTTP/1.1
    /// in the clear.
    pub client: ProxyClient,
    /// HTTP/1.1 only, for upgrade (WebSocket) requests: an upgrade does not
    /// exist on an HTTP/2 connection, so it must never be pooled onto one.
    upgrade_client: ProxyClient,
    pub ui: Upstream,
    pub api: Upstream,
    pub inference: Upstream,
    pub inference_client: InferenceApiClient,
    pub search_embedding_cache_size: usize,
    /// Full gateway settings, for handlers that need policy/ruleset config
    /// (the /api/client-config capability derivation).
    pub settings: Arc<Settings>,
    /// Mints the `x-panoptikon-policy` token injected on UI-bound requests.
    pub token_key: Arc<TokenKey>,
    /// Becomes `true` on the first shutdown signal (main's watch channel).
    /// Upgrade bridges select on it: axum's graceful drain never waits on
    /// upgraded connections (hyper hands the raw socket off to the bridge
    /// task), so without this a live WebSocket would outlive cleanup.
    pub shutdown_rx: watch::Receiver<bool>,
    /// One "upstream request failed" ERROR per upstream per window: while an
    /// upstream is down every request would log one.
    upstream_failed: LogThrottle,
}

impl ProxyState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ui: Upstream,
        api: Upstream,
        inference: Upstream,
        inference_client: InferenceApiClient,
        search_embedding_cache_size: usize,
        settings: Arc<Settings>,
        token_key: Arc<TokenKey>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<Self> {
        Ok(Self {
            client: proxy_client(true, &[])?,
            upgrade_client: proxy_client(false, &[])?,
            ui,
            api,
            inference,
            inference_client,
            search_embedding_cache_size,
            settings,
            token_key,
            shutdown_rx,
            upstream_failed: LogThrottle::new("upstream request failed", tracing::Level::ERROR),
        })
    }
}

/// A client for the proxy's upstreams. An upstream can be `https://`;
/// `http://` still connects in the clear, as HTTP/1.1. With `alpn` a TLS
/// upstream picks `h2` or `http/1.1`, so a front that speaks only HTTP/2 is
/// reachable. Built by hand because `HttpsConnector::new` panics on a TLS
/// context the platform cannot create, and offers no ALPN. A private CA is
/// trusted through `SSL_CERT_FILE`; `roots` adds more (tests).
fn proxy_client(alpn: bool, roots: &[hyper_tls::native_tls::Certificate]) -> Result<ProxyClient> {
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    let mut tls = hyper_tls::native_tls::TlsConnector::builder();
    if alpn {
        tls.request_alpns(&["h2", "http/1.1"]);
    }
    for root in roots {
        tls.add_root_certificate(root.clone());
    }
    let tls = tls
        .build()
        .context("building the gateway's TLS client context")?;
    Ok(Client::builder(TokioExecutor::new()).build(HttpsConnector::from((http, tls.into()))))
}

/// A `ProxyState` over stand-in upstreams, for tests that call an API
/// handler taking `State<Arc<ProxyState>>` directly.
///
/// Nothing is ever dialed: the settings are deserialized rather than loaded
/// (no config file, no env templating, so no `env_lock`), and the handler
/// paths this serves reach the inference client only for queries that need
/// an embedding.
///
/// Not usable for upgrade-bridge tests: the shutdown `Sender` is dropped
/// here, which `proxy_request`'s bridge deliberately reads as "no signal can
/// ever arrive", so a test expecting shutdown-driven teardown would hang —
/// and a test that does reach the inference client waits out its ~10s retries
/// against the discard port.
#[cfg(test)]
pub(crate) fn test_proxy_state() -> Arc<ProxyState> {
    // Discard-protocol port: parsed and stored, never connected to.
    const STAND_IN: &str = "http://127.0.0.1:9";
    let upstream = Upstream::parse("api", STAND_IN).expect("stand-in upstream");
    let inference_client = InferenceApiClient::new_with_metadata_cache(STAND_IN.to_string(), false)
        .expect("stand-in inference client");
    let settings: Settings = toml::from_str(
        r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:9"

[upstreams.api]
base_url = "http://127.0.0.1:9"
"#,
    )
    .expect("minimal settings");
    Arc::new(
        ProxyState::new(
            upstream.clone(),
            upstream.clone(),
            upstream,
            inference_client,
            0,
            Arc::new(settings),
            Arc::new(TokenKey::random()),
            watch::channel(false).1,
        )
        .expect("a TLS client context"),
    )
}

pub async fn proxy_ui(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<Arc<ProxyState>>,
    req: Request<Body>,
) -> impl IntoResponse {
    proxy_request(addr, state, UpstreamKind::Ui, req).await
}

pub async fn proxy_api(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<Arc<ProxyState>>,
    req: Request<Body>,
) -> impl IntoResponse {
    proxy_request(addr, state, UpstreamKind::Api, req).await
}

pub async fn proxy_inference(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<Arc<ProxyState>>,
    mut req: Request<Body>,
) -> impl IntoResponse {
    let client = state.inference_client.clone();
    // While the server is declared frozen no inference route waits on it: the
    // request that starts a health check waits for its verdict, the others
    // get the 504 at once.
    if client.frozen_after_recheck().await.is_some() {
        return unanswered_inference(&client, PeerFrozen.to_string());
    }
    let health = req.method() == axum::http::Method::GET && req.uri().path() == INFERENCE_HEALTH;
    if !health {
        return proxy_request(addr, state, UpstreamKind::Inference, req).await;
    }
    // The report is merged below, which needs a body it can parse.
    req.headers_mut().insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("identity"),
    );
    let deadline = client.health_check_timeout();
    let proxied = async {
        with_gateway_clients(proxy_request(addr, state, UpstreamKind::Inference, req).await).await
    };
    // A missed deadline, or a proxy's 502-504, is what a health check counts
    // as a miss: check the server, so a gateway polled only for its health
    // still reaches a verdict.
    match tokio::time::timeout(deadline, proxied).await {
        Ok(response) => {
            if matches!(response.status().as_u16(), 502..=504) {
                client.start_health_checks();
            }
            response
        }
        Err(_) => {
            client.start_health_checks();
            unanswered_inference(
                &client,
                format!(
                    "it did not answer GET {INFERENCE_HEALTH} within {} s",
                    deadline.as_secs()
                ),
            )
        }
    }
}

const INFERENCE_HEALTH: &str = "/api/inference/health";

// Also the 504 to every other `/api/inference/*` request while the server is
// declared frozen. The doc comment below is the OpenAPI schema's description.
/// The gateway's 504 to `GET /api/inference/health` when the inference server
/// it forwards to is declared frozen or does not answer in time.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct UnansweredHealth {
    /// Why the server's report is missing.
    pub detail: String,
    /// This gateway's clients; `frozen_since` says whether the server is
    /// declared frozen.
    pub inference_clients: Vec<InferenceTransportHealth>,
}

fn unanswered_inference(client: &InferenceApiClient, reason: String) -> Response<Body> {
    let failure = UpstreamFailure::Unreachable {
        reason,
        timed_out: true,
    };
    let body = UnansweredHealth {
        detail: failure.message(client.base_url()),
        inference_clients: crate::inferio_client::endpoint_health(),
    };
    (failure.status(), axum::Json(body)).into_response()
}

/// Above any health report the upstream produces.
const HEALTH_BODY_LIMIT: usize = 16 * 1024 * 1024;

/// Where a proxied health report keeps the `inference_clients` of the
/// gateways and server behind this one, nearest first.
const UPSTREAM_CLIENTS: &str = "upstream_inference_clients";

/// The upstream's health report with `inference_clients` set to this
/// gateway's: the clients that talk to the upstream live here. The
/// upstream's own list moves to the front of [`UPSTREAM_CLIENTS`], so a chain
/// of gateways reports every hop. Anything but an uncompressed 200 JSON
/// object passes through unchanged. The body is read here whatever the
/// status, so the caller's deadline covers it.
async fn with_gateway_clients(response: Response<Body>) -> Response<Body> {
    let (mut parts, body) = response.into_parts();
    let bytes = match axum::body::to_bytes(body, HEALTH_BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(err) => {
            tracing::warn!(error = %err, "reading the upstream health report failed");
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };
    let encoded = parts
        .headers
        .get(header::CONTENT_ENCODING)
        .is_some_and(|encoding| encoding != "identity");
    if parts.status != StatusCode::OK || encoded {
        return Response::from_parts(parts, Body::from(bytes));
    }
    let mut report = match serde_json::from_slice::<serde_json::Value>(&bytes) {
        Ok(serde_json::Value::Object(report)) => report,
        _ => return Response::from_parts(parts, Body::from(bytes)),
    };
    let ours = serde_json::to_value(crate::inferio_client::endpoint_health()).unwrap_or_default();
    // In place, so the report keeps its key order.
    match report.get_mut("inference_clients") {
        Some(slot) => {
            let theirs = std::mem::replace(slot, ours);
            match report.get_mut(UPSTREAM_CLIENTS) {
                Some(serde_json::Value::Array(hops)) => hops.insert(0, theirs),
                _ => {
                    report.insert(
                        UPSTREAM_CLIENTS.to_owned(),
                        serde_json::Value::Array(vec![theirs]),
                    );
                }
            }
        }
        None => {
            report.insert("inference_clients".to_owned(), ours);
        }
    }
    let Ok(body) = serde_json::to_vec(&report) else {
        return Response::from_parts(parts, Body::from(bytes));
    };
    parts.headers.remove(header::CONTENT_LENGTH);
    Response::from_parts(parts, Body::from(body))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpstreamKind {
    Ui,
    Api,
    Inference,
}

/// Counts how many times a request has already passed through a panoptikon
/// gateway, so a self-referential upstream (a base_url pointing back at one
/// of our own listeners) is cut off after a few hops instead of recursing
/// until the ephemeral port range is exhausted.
pub(crate) const HOP_COUNT_HEADER: &str = "x-panoptikon-hops";
/// Legitimate gateway chains (e.g. forwarding inference to another
/// machine's gateway) are one or two hops deep; anything deeper is a
/// routing loop.
const MAX_PROXY_HOPS: u64 = 4;

/// Hop-by-hop headers (RFC 9110 §7.6.1 / RFC 7230 §6.1): connection-level
/// metadata a proxy must not forward. `Transfer-Encoding` is listed because
/// hyper re-frames bodies itself on each hop, so the inbound framing header
/// must not leak through; `Keep-Alive` and `Proxy-Connection` are the
/// legacy non-standard companions of `Connection`.
const HOP_BY_HOP_HEADERS: [HeaderName; 9] = [
    header::CONNECTION,
    HeaderName::from_static("keep-alive"),
    HeaderName::from_static("proxy-connection"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
];

/// Remove hop-by-hop headers: first every header nominated by the message's
/// own `Connection` header, then the fixed RFC set (including `Connection`
/// itself). End-to-end headers — `Content-Length`, `Sec-WebSocket-*`, the
/// `x-forwarded-*` family — are untouched.
fn strip_hop_by_hop_headers(headers: &mut HeaderMap) {
    let nominated: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|token| HeaderName::from_bytes(token.trim().as_bytes()).ok())
        .collect();
    for name in nominated {
        headers.remove(name);
    }
    for name in &HOP_BY_HOP_HEADERS {
        headers.remove(name);
    }
}

/// Strip hop-by-hop headers, optionally preserving an upgrade handshake:
/// `Connection: upgrade` + `Upgrade: <protocol>` are hop-by-hop, but on the
/// upgrade path the next hop is exactly who the handshake is addressed to,
/// so they are re-inserted (canonicalized) after the strip.
fn sanitize_proxy_headers(headers: &mut HeaderMap, upgrade: Option<&HeaderValue>) {
    strip_hop_by_hop_headers(headers);
    if let Some(protocol) = upgrade {
        headers.insert(header::UPGRADE, protocol.clone());
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    }
}

/// The protocol this message asks to upgrade to, when it carries a
/// well-formed handshake: a `Connection` header nominating `upgrade` AND an
/// `Upgrade` header naming the protocol. `None` for plain requests.
fn requested_upgrade(headers: &HeaderMap) -> Option<HeaderValue> {
    let nominates_upgrade = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case("upgrade"));
    if !nominates_upgrade {
        return None;
    }
    headers.get(header::UPGRADE).cloned()
}

/// Bridge an upgraded client connection to the upgraded upstream connection
/// until either side closes or the gateway shuts down. Runs as a detached
/// task: the proxy handler has already returned the 101 by the time both
/// `OnUpgrade` futures resolve. The shutdown select is the drain bound —
/// upgraded sockets are invisible to axum's graceful shutdown, and cutting a
/// live WebSocket at shutdown is fine (clients reconnect); a task that keeps
/// the connection past cleanup is not.
fn spawn_upgrade_bridge(
    client: OnUpgrade,
    upstream_conn: OnUpgrade,
    mut shutdown_rx: watch::Receiver<bool>,
    upstream_name: String,
    path: String,
) {
    tokio::spawn(async move {
        let (client_io, upstream_io) = match tokio::try_join!(client, upstream_conn) {
            Ok(pair) => pair,
            Err(err) => {
                tracing::debug!(
                    error = %err,
                    upstream = %upstream_name,
                    path = %path,
                    "upgrade failed after 101 handshake"
                );
                return;
            }
        };
        let mut client_io = TokioIo::new(client_io);
        let mut upstream_io = TokioIo::new(upstream_io);
        tracing::debug!(upstream = %upstream_name, path = %path, "upgrade bridge open");
        tokio::select! {
            result = tokio::io::copy_bidirectional(&mut client_io, &mut upstream_io) => {
                match result {
                    Ok((to_upstream, to_client)) => tracing::debug!(
                        upstream = %upstream_name,
                        path = %path,
                        to_upstream,
                        to_client,
                        "upgrade bridge closed"
                    ),
                    Err(err) => tracing::debug!(
                        error = %err,
                        upstream = %upstream_name,
                        path = %path,
                        "upgrade bridge closed with error"
                    ),
                }
            }
            // Fires on the first shutdown signal. A dropped sender is NOT a
            // signal: it means no signal can ever arrive (the runtime is
            // being torn down, which reaps this task itself), so treat it
            // as never instead of killing a healthy bridge.
            _ = async {
                let signalled = shutdown_rx.wait_for(|stop| *stop).await.is_ok();
                if !signalled {
                    std::future::pending::<()>().await;
                }
            } => {
                tracing::debug!(
                    upstream = %upstream_name,
                    path = %path,
                    "upgrade bridge closed for shutdown"
                );
            }
        }
    });
}

async fn proxy_request(
    client_addr: SocketAddr,
    state: Arc<ProxyState>,
    upstream_kind: UpstreamKind,
    mut req: Request<Body>,
) -> Response<Body> {
    let method = req.method().clone();
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|value| value.as_str())
        .unwrap_or("/")
        .to_string();
    let original_host = req
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.to_string());
    let policy_context = req.extensions().get::<PolicyContext>().cloned();

    let upstream = match upstream_kind {
        UpstreamKind::Ui => state.ui.clone(),
        UpstreamKind::Api => state.api.clone(),
        UpstreamKind::Inference => state.inference.clone(),
    };

    let hops = req
        .headers()
        .get(HOP_COUNT_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    if hops >= MAX_PROXY_HOPS {
        tracing::error!(
            upstream = %upstream.name,
            path = %path_and_query,
            hops,
            "proxy loop detected; refusing to forward"
        );
        return StatusCode::LOOP_DETECTED.into_response();
    }

    // Upgrade forwarding (WebSockets — e.g. Next.js dev HMR): honored only
    // when the server connection can actually hand us the raw client stream
    // (HTTP/1.1, where hyper leaves an OnUpgrade extension on the request).
    // A request that asks for an upgrade this connection cannot deliver is
    // forwarded as a plain request with the upgrade headers stripped.
    let client_upgrade = requested_upgrade(req.headers()).and_then(|protocol| {
        let on_upgrade = req.extensions_mut().remove::<OnUpgrade>()?;
        Some((protocol, on_upgrade))
    });

    // Hop-by-hop hygiene (RFC 9110 §7.6.1) runs BEFORE the gateway's own
    // header injections (hop count, policy token, x-forwarded-*), so a
    // client nominating one of those names in its Connection header cannot
    // strip what the gateway is about to set.
    sanitize_proxy_headers(
        req.headers_mut(),
        client_upgrade.as_ref().map(|(protocol, _)| protocol),
    );

    req.headers_mut().insert(
        HeaderName::from_static(HOP_COUNT_HEADER),
        HeaderValue::from(hops + 1),
    );

    // Policy token injection (policy_token.rs): UI-bound requests carry a
    // short-lived signed token naming the policy the policy layer matched
    // for THIS request, so the Next.js server's SSR API calls back into the
    // gateway inherit exactly that policy instead of whatever its own
    // network position would match. Any inbound value was already
    // verified-and-consumed at policy ingress, so this insert cannot be
    // forwarding a client header. The token also carries the loopback URL
    // of the listener this request arrived on: a UI server the gateway did
    // not launch (no PANOPTIKON_API_URL) routes its SSR calls there instead
    // of to a compiled-in default port. Without a listener extension (only
    // the case in tests) the primary listener stands in.
    if upstream_kind == UpstreamKind::Ui
        && let Some(context) = &policy_context
    {
        let origin = req
            .extensions()
            .get::<ListenerEndpoint>()
            .and_then(|endpoint| state.settings.endpoint_loopback_url(&endpoint.0))
            .unwrap_or_else(|| state.settings.primary_loopback_url());
        let token = state.token_key.mint(&context.policy_name, &origin);
        match HeaderValue::from_str(&token) {
            Ok(value) => {
                req.headers_mut()
                    .insert(HeaderName::from_static(POLICY_TOKEN_HEADER), value);
            }
            Err(err) => tracing::warn!(
                error = %err,
                policy = %context.policy_name,
                "policy token not header-safe; UI request sent without one"
            ),
        }
    }

    if let Err(err) = build_upstream_request(
        &upstream,
        client_addr,
        original_host,
        &mut req,
        &path_and_query,
    ) {
        tracing::error!(error = %err, "failed to prepare upstream request");
        return StatusCode::BAD_GATEWAY.into_response();
    }

    // The connection decides the version, not the client's request: hyper
    // refuses an HTTP/2 request on an HTTP/1.1 connection, so an h2c client
    // would get a 502 from every HTTP/1.1 upstream, and an h2 connection
    // ignores the field. An upgrade handshake must go out as HTTP/1.1, on a
    // client that never negotiates h2: protocol upgrades do not exist there.
    *req.version_mut() = Version::HTTP_11;
    let client = if client_upgrade.is_some() {
        &state.upgrade_client
    } else {
        &state.client
    };

    let mut response = match client.request(req).await {
        Ok(response) => response,
        Err(err) => {
            // `{:#}` prints the causes: hyper's own message names only the
            // layer (`client error (Connect)`).
            if state.upstream_failed.admit_for(&upstream.name) {
                tracing::error!(
                    error = %format_args!("{:#}", anyhow::Error::new(err)),
                    upstream = %upstream.name,
                    path = %path_and_query,
                    "upstream request failed"
                );
            }
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };

    let status = response.status();
    if let Some(context) = policy_context {
        tracing::debug!(
            method = %method,
            path = %path_and_query,
            upstream = %upstream.name,
            status = %status,
            policy = %context.policy_name,
            selected_by = %context.selected_by,
            db_params = %context.db_action,
            "proxied request"
        );
    } else {
        tracing::debug!(
            method = %method,
            path = %path_and_query,
            upstream = %upstream.name,
            status = %status,
            "proxied request"
        );
    }

    // Upstream accepted the upgrade: hand both raw connections to a bridge
    // task and answer the client with the (sanitized) 101 so hyper performs
    // the protocol switch on our side too. A non-101 answer to an upgrade
    // request falls through and flows back as a normal response.
    if status == StatusCode::SWITCHING_PROTOCOLS {
        let Some((_, client_upgrade)) = client_upgrade else {
            // A 101 to a request that never asked to switch protocols is
            // nonsensical: there is no client handshake to complete and
            // nothing to bridge. Reject it instead of relaying a bare 101.
            tracing::warn!(
                upstream = %upstream.name,
                path = %path_and_query,
                "upstream answered 101 to a non-upgrade request; returning 502"
            );
            return StatusCode::BAD_GATEWAY.into_response();
        };
        let upstream_upgrade = hyper::upgrade::on(&mut response);
        let (mut parts, _body) = response.into_parts();
        let protocol = parts.headers.get(header::UPGRADE).cloned();
        sanitize_proxy_headers(&mut parts.headers, protocol.as_ref());
        spawn_upgrade_bridge(
            client_upgrade,
            upstream_upgrade,
            state.shutdown_rx.clone(),
            upstream.name.clone(),
            path_and_query,
        );
        return Response::from_parts(parts, Body::empty());
    }

    let (mut parts, body) = response.into_parts();
    strip_hop_by_hop_headers(&mut parts.headers);
    Response::from_parts(parts, Body::new(body))
}

fn build_upstream_request(
    upstream: &Upstream,
    client_addr: SocketAddr,
    original_host: Option<String>,
    req: &mut Request<Body>,
    path_and_query: &str,
) -> Result<()> {
    let new_uri = build_uri(&upstream.base_uri, path_and_query)?;
    *req.uri_mut() = new_uri;

    if let Some(authority) = upstream.base_uri.authority() {
        let value = HeaderValue::from_str(authority.as_str())
            .context("invalid upstream authority header")?;
        req.headers_mut().insert(header::HOST, value);
    }

    if let Some(original_host) = original_host {
        let value =
            HeaderValue::from_str(&original_host).context("invalid original host header")?;
        req.headers_mut()
            .insert(HeaderName::from_static("x-forwarded-host"), value);
    }

    let forwarded_proto = req.uri().scheme_str().unwrap_or("http");
    let value =
        HeaderValue::from_str(forwarded_proto).context("invalid x-forwarded-proto header")?;
    req.headers_mut()
        .insert(HeaderName::from_static("x-forwarded-proto"), value);

    append_forwarded_for(req.headers_mut(), client_addr)?;

    Ok(())
}

fn build_uri(base: &Uri, path_and_query: &str) -> Result<Uri> {
    let mut parts = base.clone().into_parts();
    parts.path_and_query = Some(path_and_query.parse()?);
    Ok(Uri::from_parts(parts)?)
}

fn append_forwarded_for(
    headers: &mut axum::http::HeaderMap,
    client_addr: SocketAddr,
) -> Result<()> {
    let name = HeaderName::from_static("x-forwarded-for");
    let client_ip = client_addr.ip();
    let value = match headers.get(&name).and_then(|value| value.to_str().ok()) {
        Some(existing) => format!("{}, {}", existing, client_ip),
        None => client_ip.to_string(),
    };
    headers.insert(name, HeaderValue::from_str(&value)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::any;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    /// Minimal settings for constructing a ProxyState in tests.
    fn test_settings() -> Arc<Settings> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        std::fs::write(
            &path,
            r#"
[server]
host = "127.0.0.1"
port = 9155

# Extra listeners, for the policy token's origin claim: one inheriting the
# primary host, one with its own wildcard bind (mints a loopback address).
[[server.endpoints]]
name = "test"
port = 9156

[[server.endpoints]]
name = "lan"
host = "0.0.0.0"
port = 9157

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"
"#,
        )
        .unwrap();
        Arc::new(Settings::load(Some(path)).unwrap())
    }

    fn test_state(upstream: Upstream) -> Arc<ProxyState> {
        let inference_client = InferenceApiClient::new_with_metadata_cache(
            format!("http://{}", upstream.base_uri.authority().unwrap()),
            false,
        )
        .unwrap();
        Arc::new(
            ProxyState::new(
                upstream.clone(),
                upstream.clone(),
                upstream,
                inference_client,
                0,
                test_settings(),
                Arc::new(TokenKey::random()),
                watch::channel(false).1,
            )
            .expect("a TLS client context"),
        )
    }

    // Regression test for the /api self-proxy recursion (2026-07-07): an
    // upstream that points back at the proxy's own listener must be cut off
    // by the hop guard instead of recursing until the ephemeral port range
    // is exhausted.
    #[tokio::test]
    async fn self_referential_upstream_is_cut_off() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = Upstream::parse("api", &format!("http://{addr}")).unwrap();
        let state = test_state(upstream);
        let app = axum::Router::new()
            .route("/api/{*path}", any(proxy_api))
            .with_state(state);
        tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .unwrap();
        });
        let response = reqwest::get(format!("http://{addr}/api/no-such-route"))
            .await
            .unwrap();
        assert_eq!(
            response.status().as_u16(),
            StatusCode::LOOP_DETECTED.as_u16()
        );
    }

    /// UI-bound proxied requests carry a freshly minted policy token naming
    /// the policy the policy layer matched (from the PolicyContext
    /// extension); requests without a PolicyContext get none, and API-bound
    /// requests never get one.
    #[tokio::test]
    async fn ui_requests_carry_a_minted_policy_token() {
        // Echo server: returns the received x-panoptikon-policy header (or
        // "absent") in the response body.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let echo = axum::Router::new().fallback(any(|req: Request<Body>| async move {
            req.headers()
                .get(POLICY_TOKEN_HEADER)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("absent")
                .to_string()
        }));
        tokio::spawn(async move {
            axum::serve(listener, echo).await.unwrap();
        });

        let upstream = Upstream::parse("ui", &format!("http://{addr}")).unwrap();
        let state = test_state(upstream);
        let key = Arc::clone(&state.token_key);
        let client_addr: SocketAddr = "127.0.0.1:5555".parse().unwrap();

        // With a PolicyContext (as the policy layer would insert).
        let mut req = Request::builder()
            .uri("http://gateway/some/page")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(PolicyContext {
            policy_name: "demo".to_string(),
            db_action: crate::policy::DbAction::Skipped,
            selected_by: crate::policy::PolicySelection::ListenerHost,
            search_cache: true,
        });
        let response = proxy_request(client_addr, Arc::clone(&state), UpstreamKind::Ui, req).await;
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let token = String::from_utf8(body.to_vec()).unwrap();
        let claims = key.verify(&token).expect("minted token verifies");
        assert_eq!(claims.policy, "demo", "token: {token}");
        // No listener extension on this hand-built request: the origin
        // claim falls back to the primary listener.
        assert_eq!(
            claims.origin,
            state.settings.primary_loopback_url(),
            "token: {token}"
        );

        // The origin claim follows the listener the request arrived on
        // (the ListenerEndpoint extension main mounts per listener): a
        // named extra listener, one with its own wildcard bind host (minted
        // as a loopback address), and an unknown name (primary again).
        for (endpoint, expected) in [
            ("test", "http://127.0.0.1:9156"),
            ("lan", "http://127.0.0.1:9157"),
            ("default", "http://127.0.0.1:9155"),
            ("no-such-listener", "http://127.0.0.1:9155"),
        ] {
            let mut req = Request::builder()
                .uri("http://gateway/some/page")
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(PolicyContext {
                policy_name: "demo".to_string(),
                db_action: crate::policy::DbAction::Skipped,
                selected_by: crate::policy::PolicySelection::ListenerHost,
                search_cache: true,
            });
            req.extensions_mut()
                .insert(crate::policy::ListenerEndpoint(Arc::from(endpoint)));
            let response =
                proxy_request(client_addr, Arc::clone(&state), UpstreamKind::Ui, req).await;
            let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                .await
                .unwrap();
            let token = String::from_utf8(body.to_vec()).unwrap();
            let claims = key.verify(&token).expect("minted token verifies");
            assert_eq!(claims.origin, expected, "endpoint {endpoint}: {token}");
        }

        // Without a PolicyContext: no token minted.
        let req = Request::builder()
            .uri("http://gateway/some/page")
            .body(Body::empty())
            .unwrap();
        let response = proxy_request(client_addr, Arc::clone(&state), UpstreamKind::Ui, req).await;
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"absent");

        // API-bound requests never carry one, PolicyContext or not.
        let mut req = Request::builder()
            .uri("http://gateway/api/things")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(PolicyContext {
            policy_name: "demo".to_string(),
            db_action: crate::policy::DbAction::Skipped,
            selected_by: crate::policy::PolicySelection::ListenerHost,
            search_cache: true,
        });
        let response = proxy_request(client_addr, state, UpstreamKind::Api, req).await;
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"absent");
    }

    /// Hop-by-hop stripping table (RFC 9110 §7.6.1): the fixed set goes,
    /// headers nominated by `Connection` go (including custom ones), and
    /// end-to-end headers stay.
    #[test]
    fn strips_hop_by_hop_headers_table() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONNECTION,
            "keep-alive, x-custom-hop".parse().unwrap(),
        );
        headers.insert("keep-alive", "timeout=5".parse().unwrap());
        headers.insert("proxy-connection", "keep-alive".parse().unwrap());
        headers.insert(header::PROXY_AUTHENTICATE, "Basic".parse().unwrap());
        headers.insert(header::PROXY_AUTHORIZATION, "Basic abc".parse().unwrap());
        headers.insert(header::TE, "trailers".parse().unwrap());
        headers.insert(header::TRAILER, "Expires".parse().unwrap());
        headers.insert(header::TRANSFER_ENCODING, "chunked".parse().unwrap());
        headers.insert(header::UPGRADE, "websocket".parse().unwrap());
        headers.insert("x-custom-hop", "nominated by connection".parse().unwrap());
        headers.insert(header::CONTENT_LENGTH, "12".parse().unwrap());
        headers.insert("sec-websocket-key", "abc".parse().unwrap());
        headers.insert("x-end-to-end", "keep".parse().unwrap());

        strip_hop_by_hop_headers(&mut headers);

        let survivors: Vec<&str> = headers.keys().map(HeaderName::as_str).collect();
        let mut survivors_sorted = survivors.clone();
        survivors_sorted.sort_unstable();
        assert_eq!(
            survivors_sorted,
            vec!["content-length", "sec-websocket-key", "x-end-to-end"],
            "survivors: {survivors:?}"
        );
    }

    /// Upgrade-request detection: needs BOTH a Connection header nominating
    /// `upgrade` (any position, any case) and an Upgrade header.
    #[test]
    fn detects_upgrade_requests() {
        let build = |connection: Option<&str>, upgrade: Option<&str>| {
            let mut headers = HeaderMap::new();
            if let Some(connection) = connection {
                headers.insert(header::CONNECTION, connection.parse().unwrap());
            }
            if let Some(upgrade) = upgrade {
                headers.insert(header::UPGRADE, upgrade.parse().unwrap());
            }
            requested_upgrade(&headers)
        };

        assert_eq!(
            build(Some("Upgrade"), Some("websocket")),
            Some(HeaderValue::from_static("websocket"))
        );
        // Token among several, mixed case.
        assert!(build(Some("keep-alive, UPGRADE"), Some("websocket")).is_some());
        // Upgrade header without Connection nomination: not a handshake.
        assert_eq!(build(None, Some("websocket")), None);
        assert_eq!(build(Some("keep-alive"), Some("websocket")), None);
        // Connection: upgrade without an Upgrade header: not a handshake.
        assert_eq!(build(Some("upgrade"), None), None);
        // Plain request.
        assert_eq!(build(None, None), None);
    }

    /// On the handshake path the upgrade headers are preserved through the
    /// hop-by-hop strip (re-inserted canonically), while everything else
    /// hop-by-hop still goes and end-to-end handshake headers survive.
    #[test]
    fn preserves_upgrade_headers_on_handshake_path() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONNECTION, "keep-alive, Upgrade".parse().unwrap());
        headers.insert(header::UPGRADE, "websocket".parse().unwrap());
        headers.insert("keep-alive", "timeout=5".parse().unwrap());
        headers.insert(
            "sec-websocket-key",
            "dGhlIHNhbXBsZSBub25jZQ==".parse().unwrap(),
        );
        headers.insert("sec-websocket-version", "13".parse().unwrap());

        let protocol = requested_upgrade(&headers).expect("handshake detected");
        sanitize_proxy_headers(&mut headers, Some(&protocol));

        assert_eq!(
            headers.get(header::CONNECTION),
            Some(&HeaderValue::from_static("upgrade"))
        );
        assert_eq!(
            headers.get(header::UPGRADE),
            Some(&HeaderValue::from_static("websocket"))
        );
        assert!(headers.get("keep-alive").is_none());
        assert!(headers.get("sec-websocket-key").is_some());
        assert!(headers.get("sec-websocket-version").is_some());
    }

    /// Serve the test router (fallback → proxy_ui) on an ephemeral port,
    /// exactly like the production listeners (connect-info make service).
    async fn spawn_gateway(upstream_addr: SocketAddr) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = Upstream::parse("ui", &format!("http://{upstream_addr}")).unwrap();
        let app = axum::Router::new()
            .fallback(any(proxy_ui))
            .with_state(test_state(upstream));
        tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .unwrap();
        });
        addr
    }

    /// Read from `stream` until the end of an HTTP message head, returning
    /// the head as a string (any bytes past the head are discarded — callers
    /// only send/expect payload after acting on the head).
    async fn read_http_head(stream: &mut TcpStream) -> String {
        let mut head = Vec::new();
        let mut buf = [0u8; 1024];
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            assert!(n > 0, "connection closed before end of HTTP head");
            head.extend_from_slice(&buf[..n]);
            if let Some(end) = head.windows(4).position(|w| w == b"\r\n\r\n") {
                head.truncate(end + 4);
                return String::from_utf8_lossy(&head).into_owned();
            }
        }
    }

    /// End-to-end upgrade bridging: a raw TCP upstream that answers 101 and
    /// echoes bytes, a real gateway in front of it, and a raw client that
    /// performs a WebSocket-style handshake through the gateway. Asserts the
    /// forwarded handshake headers, the echo through the bridge, and that
    /// closing the client propagates EOF to the upstream.
    #[tokio::test]
    async fn upgrade_requests_are_bridged_to_upstream() {
        // Upstream: accept one connection, send its request head to the
        // test, answer 101, echo payload bytes until EOF, then report EOF.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let (head_tx, head_rx) = tokio::sync::oneshot::channel::<String>();
        let (eof_tx, eof_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let head = read_http_head(&mut stream).await;
            head_tx.send(head).unwrap();
            stream
                .write_all(
                    b"HTTP/1.1 101 Switching Protocols\r\n\
                      Upgrade: websocket\r\n\
                      Connection: Upgrade\r\n\
                      Sec-WebSocket-Accept: dGVzdC1hY2NlcHQ=\r\n\
                      Keep-Alive: timeout=5\r\n\r\n",
                )
                .await
                .unwrap();
            let mut buf = [0u8; 1024];
            loop {
                let n = stream.read(&mut buf).await.unwrap();
                if n == 0 {
                    eof_tx.send(()).unwrap();
                    return;
                }
                stream.write_all(&buf[..n]).await.unwrap();
            }
        });

        let gateway_addr = spawn_gateway(upstream_addr).await;

        // Client: raw WebSocket-style handshake through the gateway.
        let mut client = TcpStream::connect(gateway_addr).await.unwrap();
        client
            .write_all(
                b"GET /hmr HTTP/1.1\r\n\
                  Host: localhost\r\n\
                  Connection: keep-alive, Upgrade\r\n\
                  Upgrade: websocket\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                  Sec-WebSocket-Version: 13\r\n\
                  Keep-Alive: timeout=5\r\n\r\n",
            )
            .await
            .unwrap();

        let response_head = read_http_head(&mut client).await;
        assert!(
            response_head.starts_with("HTTP/1.1 101"),
            "expected 101 through the gateway, got: {response_head}"
        );
        let response_lower = response_head.to_ascii_lowercase();
        assert!(response_lower.contains("upgrade: websocket"));
        assert!(response_lower.contains("connection: upgrade"));
        assert!(response_lower.contains("sec-websocket-accept: dgvzdc1hy2nlchq="));
        // Upstream's hop-by-hop response header must not reach the client.
        assert!(!response_lower.contains("keep-alive:"));

        // The forwarded handshake: upgrade headers preserved, other
        // hop-by-hop stripped, gateway metadata injected.
        let forwarded = head_rx.await.unwrap().to_ascii_lowercase();
        assert!(forwarded.contains("connection: upgrade"));
        assert!(forwarded.contains("upgrade: websocket"));
        assert!(forwarded.contains("sec-websocket-key: dghlihnhbxbszsbub25jzq=="));
        assert!(!forwarded.contains("keep-alive:"));
        assert!(forwarded.contains("x-panoptikon-hops: 1"));
        assert!(forwarded.contains("x-forwarded-for: 127.0.0.1"));

        // Bytes flow both ways through the bridge.
        client.write_all(b"hello-bridge").await.unwrap();
        let mut echo = [0u8; 12];
        client.read_exact(&mut echo).await.unwrap();
        assert_eq!(&echo, b"hello-bridge");

        // Closing the client propagates to the upstream as EOF.
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(5), eof_rx)
            .await
            .expect("upstream must see EOF after client close")
            .unwrap();
    }

    /// Plain (non-upgrade) responses get hop-by-hop headers stripped on the
    /// way back to the client — including Connection-nominated custom
    /// headers — while end-to-end headers and the body pass through.
    #[tokio::test]
    async fn plain_responses_are_stripped_of_hop_by_hop_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _head = read_http_head(&mut stream).await;
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\n\
                      Content-Length: 2\r\n\
                      Connection: x-hop\r\n\
                      X-Hop: nominated\r\n\
                      Keep-Alive: timeout=5\r\n\
                      X-Keep: end-to-end\r\n\r\nok",
                )
                .await
                .unwrap();
        });

        let gateway_addr = spawn_gateway(upstream_addr).await;
        let response = reqwest::get(format!("http://{gateway_addr}/page"))
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
        assert!(response.headers().get("x-hop").is_none());
        assert!(response.headers().get("keep-alive").is_none());
        assert_eq!(
            response
                .headers()
                .get("x-keep")
                .and_then(|value| value.to_str().ok()),
            Some("end-to-end")
        );
        assert_eq!(response.text().await.unwrap(), "ok");
    }

    /// A 101 from the upstream to a request that never asked to switch
    /// protocols is nonsensical — there is no client handshake to complete —
    /// so the gateway coerces it to 502 instead of relaying a bare 101.
    #[tokio::test]
    async fn unrequested_101_is_coerced_to_502() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _head = read_http_head(&mut stream).await;
            stream
                .write_all(
                    b"HTTP/1.1 101 Switching Protocols\r\n\
                      Upgrade: websocket\r\n\
                      Connection: Upgrade\r\n\r\n",
                )
                .await
                .unwrap();
        });

        let gateway_addr = spawn_gateway(upstream_addr).await;
        // A plain GET: no Connection: upgrade, no Upgrade header.
        let response = reqwest::get(format!("http://{gateway_addr}/page"))
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 502);
    }

    /// Settings for the policy-layer tests: an open allow-all policy for
    /// localhost, and a "locked" policy for host denied.local whose ruleset
    /// admits nothing but GET /api/db.
    fn policy_settings() -> Arc<Settings> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gw.toml");
        std::fs::write(
            &path,
            r#"
[server]
host = "127.0.0.1"
port = 9155

[upstreams.ui]
base_url = "http://127.0.0.1:6339"

[upstreams.api]
base_url = "http://127.0.0.1:6342"

[rulesets.nothing]
allow = [{ methods = ["GET"], path = "/api/db" }]

[[policies]]
name = "locked"
ruleset = "nothing"

[policies.match]
hosts = ["denied.local"]

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"

[[policies]]
name = "open"

[policies.match]
hosts = ["localhost", "127.0.0.1"]

[policies.index_db]
default = "default"
allow = "*"

[policies.user_data_db]
default = "default"
allow = "*"
"#,
        )
        .unwrap();
        Arc::new(Settings::load(Some(path)).unwrap())
    }

    /// Serve a gateway wrapped in the REAL PolicyLayer (like production):
    /// /api/* → proxy_api, everything else → proxy_ui, both pointing at
    /// `upstream_addr`.
    async fn spawn_policy_gateway(upstream_addr: SocketAddr) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let settings = policy_settings();
        let token_key = Arc::new(TokenKey::random());
        let upstream = Upstream::parse("ui", &format!("http://{upstream_addr}")).unwrap();
        let inference_client =
            InferenceApiClient::new_with_metadata_cache(format!("http://{upstream_addr}"), false)
                .unwrap();
        let state = Arc::new(
            ProxyState::new(
                upstream.clone(),
                upstream.clone(),
                upstream,
                inference_client,
                0,
                Arc::clone(&settings),
                Arc::clone(&token_key),
                watch::channel(false).1,
            )
            .expect("a TLS client context"),
        );
        let app = axum::Router::new()
            .route("/api/{*path}", any(proxy_api))
            .fallback(any(proxy_ui))
            .with_state(state)
            .layer(crate::policy::PolicyLayer::new(settings, token_key));
        tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .unwrap();
        });
        addr
    }

    /// The OnUpgrade extension survives the tower PolicyLayer: an upgrade
    /// request through the real policy stack still bridges, with the
    /// policy's work visible in the forwarded handshake (a minted policy
    /// token, and the UI-bound query string left untouched).
    #[tokio::test]
    async fn upgrade_bridges_through_the_policy_layer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let (head_tx, head_rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let head = read_http_head(&mut stream).await;
            head_tx.send(head).unwrap();
            stream
                .write_all(
                    b"HTTP/1.1 101 Switching Protocols\r\n\
                      Upgrade: websocket\r\n\
                      Connection: Upgrade\r\n\r\n",
                )
                .await
                .unwrap();
            let mut buf = [0u8; 1024];
            loop {
                let n = stream.read(&mut buf).await.unwrap();
                if n == 0 {
                    return;
                }
                stream.write_all(&buf[..n]).await.unwrap();
            }
        });

        let gateway_addr = spawn_policy_gateway(upstream_addr).await;
        let mut client = TcpStream::connect(gateway_addr).await.unwrap();
        client
            .write_all(
                b"GET /hmr HTTP/1.1\r\n\
                  Host: localhost\r\n\
                  Connection: Upgrade\r\n\
                  Upgrade: websocket\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                  Sec-WebSocket-Version: 13\r\n\r\n",
            )
            .await
            .unwrap();

        let response_head = read_http_head(&mut client).await;
        assert!(
            response_head.starts_with("HTTP/1.1 101"),
            "expected 101 through the policy layer, got: {response_head}"
        );

        // The policy layer ran on this request: a policy token was minted
        // for the UI-bound handshake, and the query string was left alone —
        // UI-bound requests must reach the Next.js server with exactly the
        // URL the browser sent, or SSR/hydration URL state diverges.
        let raw_head = head_rx.await.unwrap();
        let forwarded = raw_head.to_ascii_lowercase();
        assert!(forwarded.contains("get /hmr "), "head: {forwarded}");
        assert!(!forwarded.contains("index_db="), "head: {forwarded}");
        assert!(
            forwarded.contains("x-panoptikon-policy:"),
            "head: {forwarded}"
        );
        // ...and that token names a loopback origin the UI can route SSR
        // calls to: the primary listener's, since this test gateway mounts
        // no per-listener extension.
        // (From the raw head: lowercasing would corrupt the base64url.)
        let token = raw_head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("x-panoptikon-policy")
                    .then(|| value.trim())
            })
            .expect("token header present");
        let origin_segment = token.rsplit('.').nth(1).expect("four-segment token");
        let origin = base64::Engine::decode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            origin_segment,
        )
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .expect("origin claim decodes");
        assert_eq!(origin, "http://127.0.0.1:9155", "token: {token}");

        // And the bridge still works end to end.
        client.write_all(b"policy-bridge").await.unwrap();
        let mut echo = [0u8; 13];
        client.read_exact(&mut echo).await.unwrap();
        assert_eq!(&echo, b"policy-bridge");
    }

    /// With inference remote, `/api/inference/health` is the upstream's report
    /// carrying this gateway's own client section: the upstream's is about
    /// its clients, and the ones dialing it live here.
    #[tokio::test]
    async fn the_proxied_health_report_carries_this_gateways_clients() {
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        let upstream_app = axum::Router::new()
            .route(
                "/api/inference/health",
                any(|| async {
                    axum::Json(serde_json::json!({"status": "ok", "inference_clients": []}))
                }),
            )
            .route(
                "/api/inference/metadata",
                any(|| async { axum::Json(serde_json::json!({"inference_clients": []})) }),
            );
        tokio::spawn(async move { axum::serve(upstream_listener, upstream_app).await });

        let upstream = Upstream::parse("inference", &format!("http://{upstream_addr}")).unwrap();
        let state = test_state(upstream);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = listener.local_addr().unwrap();
        let app = axum::Router::new()
            .route("/api/inference/{*path}", any(proxy_inference))
            .with_state(state);
        tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
        });

        let get = async |path: &str| -> serde_json::Value {
            reqwest::get(format!("http://{gateway}{path}"))
                .await
                .unwrap()
                .json()
                .await
                .unwrap()
        };
        let health = get("/api/inference/health").await;
        assert_eq!(health["status"], "ok", "the upstream's report: {health}");
        let ours = format!("http://{upstream_addr}/api/inference");
        let clients = health["inference_clients"].as_array().unwrap();
        assert!(
            clients
                .iter()
                .any(|client| client["base_url"] == ours.as_str()),
            "this gateway's client for the upstream: {health}"
        );
        let metadata = get("/api/inference/metadata").await;
        assert_eq!(metadata["inference_clients"], serde_json::json!([]));
    }

    /// `/api/inference/health` through the gateway answers 504 at its deadline
    /// when the server hangs, at once while the gateway holds it frozen, and
    /// the server's report again once it answers a health check.
    #[tokio::test]
    async fn the_proxied_health_report_does_not_wait_on_a_frozen_server() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let answers = Arc::new(AtomicBool::new(false));
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        let health = {
            let answers = Arc::clone(&answers);
            move || async move {
                if !answers.load(Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
                axum::Json(serde_json::json!({"status": "ok"}))
            }
        };
        let upstream_app = axum::Router::new()
            .route("/api/inference/health", any(health))
            .route("/api/inference/metadata", any(std::future::pending::<()>));
        tokio::spawn(async move { axum::serve(upstream_listener, upstream_app).await });

        let url = format!("http://{upstream_addr}");
        let client = crate::inferio_client::tests::health_checked_client(
            &url,
            crate::inferio_client::Transport::Http11,
        )
        .await;
        let deadline = client.health_check_timeout();
        let state = test_state(Upstream::parse("inference", &url).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = listener.local_addr().unwrap();
        let app = axum::Router::new()
            .route("/api/inference/{*path}", any(proxy_inference))
            .with_state(state);
        tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
        });
        let ours = format!("{url}/api/inference");
        let get_health = async || {
            let started = std::time::Instant::now();
            let request = reqwest::get(format!("http://{gateway}/api/inference/health"));
            let response = tokio::time::timeout(3 * deadline, request)
                .await
                .expect("answered")
                .unwrap();
            let status = response.status();
            let body: serde_json::Value = response.json().await.unwrap();
            let frozen_since = body["inference_clients"]
                .as_array()
                .and_then(|clients| clients.iter().find(|c| c["base_url"] == ours.as_str()))
                .map(|ours| ours["frozen_since"].clone());
            (status, body, frozen_since, started.elapsed())
        };

        let (status, body, frozen_since, elapsed) = get_health().await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
        assert_eq!(
            body["detail"],
            format!(
                "Could not reach the inference server at {url}: it did not answer \
                 GET /api/inference/health within {} s",
                deadline.as_secs()
            )
        );
        assert_eq!(frozen_since, Some(serde_json::Value::Null), "{body}");
        assert!(elapsed >= deadline && elapsed < 2 * deadline, "{elapsed:?}");

        // Polling the health route alone is enough for the gateway to check
        // the server and find it frozen (KL-kl2-C4-health): no other request
        // stalls on it.
        let frozen_detail = format!("Could not reach the inference server at {url}: {PeerFrozen}");
        let mut polls = 0;
        loop {
            let (status, body, frozen_since, _) = get_health().await;
            assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
            if body["detail"] == frozen_detail.as_str() {
                assert!(
                    frozen_since.is_some_and(|since| since.is_string()),
                    "{body}"
                );
                break;
            }
            polls += 1;
            assert!(
                polls < 10,
                "health polls alone never found it frozen: {body}"
            );
        }

        // While frozen, the poll that starts a check waits for its verdict;
        // polls and other inference routes meanwhile answer at once
        // (KL-kl2-poll-while-frozen, KL-kl2-health-only-deadline). The
        // checker from the verdict above ends first, so the next poll starts
        // a check of its own.
        tokio::time::sleep(3 * deadline).await;
        let starter = tokio::spawn(async move {
            let started = std::time::Instant::now();
            let response = reqwest::get(format!("http://{gateway}/api/inference/health"))
                .await
                .unwrap();
            (response.status(), started.elapsed())
        });
        tokio::time::sleep(deadline / 5).await;
        let (status, body, frozen_since, elapsed) = get_health().await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
        assert_eq!(body["detail"], frozen_detail.as_str());
        assert!(
            frozen_since.is_some_and(|since| since.is_string()),
            "{body}"
        );
        assert!(elapsed < deadline / 2, "at once: {elapsed:?}");
        let started = std::time::Instant::now();
        let response = reqwest::Client::new()
            .post(format!("http://{gateway}/api/inference/predict/g/model"))
            .body("{}")
            .send()
            .await
            .unwrap();
        let elapsed = started.elapsed();
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["detail"], frozen_detail.as_str());
        assert!(
            elapsed < deadline / 2,
            "a predict fails at once: {elapsed:?}"
        );
        let (status, elapsed) = starter.await.unwrap();
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
        assert!(
            elapsed >= deadline / 2,
            "the poll that started the check waited for it: {elapsed:?}"
        );

        // Once the server answers, the poll that starts a check gets the
        // server's report, not a 504 from before the check.
        tokio::time::sleep(3 * deadline).await;
        answers.store(true, Ordering::SeqCst);
        let (status, body, frozen_since, elapsed) = get_health().await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "ok", "{body}");
        assert_eq!(frozen_since, Some(serde_json::Value::Null), "{body}");
        assert!(elapsed < 2 * deadline, "{elapsed:?}");
    }

    /// Through two gateways, the outer report carries every hop's clients:
    /// its own in `inference_clients`, then the inner gateway's and the
    /// server's in `upstream_inference_clients` (KL-kl1-G8). Each hop asks
    /// for an uncompressed report, so a server that compresses when allowed
    /// to still gets merged.
    #[tokio::test]
    async fn a_gateway_chain_reports_every_hops_clients_uncompressed() {
        use std::io::Write;
        let seen_encodings = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let server_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = server_listener.local_addr().unwrap();
        let health = {
            let seen = Arc::clone(&seen_encodings);
            move |headers: HeaderMap| async move {
                let accept = headers
                    .get(header::ACCEPT_ENCODING)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                seen.lock().unwrap().push(accept.clone());
                let report = serde_json::json!({
                    "status": "ok",
                    "inference_clients": [{"base_url": "server-side"}],
                    "model_count": 0,
                });
                let body = serde_json::to_vec(&report).unwrap();
                if accept.contains("gzip") {
                    let mut gz =
                        flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                    gz.write_all(&body).unwrap();
                    let compressed = gz.finish().unwrap();
                    return Response::builder()
                        .header(header::CONTENT_TYPE, "application/json")
                        .header(header::CONTENT_ENCODING, "gzip")
                        .body(Body::from(compressed))
                        .unwrap();
                }
                Response::builder()
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body))
                    .unwrap()
            }
        };
        let server_app = axum::Router::new().route("/api/inference/health", any(health));
        tokio::spawn(async move { axum::serve(server_listener, server_app).await });

        let gateway_to = async |upstream: SocketAddr| -> SocketAddr {
            let state =
                test_state(Upstream::parse("inference", &format!("http://{upstream}")).unwrap());
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let app = axum::Router::new()
                .route("/api/inference/{*path}", any(proxy_inference))
                .with_state(state);
            tokio::spawn(async move {
                axum::serve(
                    listener,
                    app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .await
            });
            addr
        };
        let inner = gateway_to(server).await;
        let outer = gateway_to(inner).await;

        let response = reqwest::Client::new()
            .get(format!("http://{outer}/api/inference/health"))
            .header(header::ACCEPT_ENCODING, "gzip")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(header::CONTENT_ENCODING).is_none());
        let report: serde_json::Value = response.json().await.unwrap();
        assert_eq!(report["status"], "ok", "{report}");
        let names = |clients: &serde_json::Value, base: SocketAddr| {
            let base = format!("http://{base}/api/inference");
            clients
                .as_array()
                .is_some_and(|clients| clients.iter().any(|c| c["base_url"] == base.as_str()))
        };
        assert!(names(&report["inference_clients"], inner), "{report}");
        let hops = report["upstream_inference_clients"]
            .as_array()
            .unwrap_or_else(|| panic!("{report}"));
        assert_eq!(hops.len(), 2, "{report}");
        assert!(names(&hops[0], server), "the inner gateway's: {report}");
        assert_eq!(
            hops[1],
            serde_json::json!([{"base_url": "server-side"}]),
            "the server's own: {report}"
        );
        let keys: Vec<_> = report.as_object().unwrap().keys().cloned().collect();
        assert_eq!(
            keys,
            [
                "status",
                "inference_clients",
                "model_count",
                "upstream_inference_clients"
            ],
            "the report keeps its key order"
        );
        assert_eq!(*seen_encodings.lock().unwrap(), ["identity"]);
    }

    /// server (hung) ← inner gateway ← outer gateway, polling only the outer
    /// gateway's health route: the outer gateway's own checks miss on the
    /// inner one's 504s, so it reports the inner gateway frozen instead of
    /// only ever timing out (KL-kl2-C5-chained).
    #[tokio::test]
    async fn a_gateway_behind_a_gateway_reports_its_upstream_frozen() {
        let server_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", server_listener.local_addr().unwrap());
        let server_app =
            axum::Router::new().route("/api/inference/health", any(std::future::pending::<()>));
        tokio::spawn(async move { axum::serve(server_listener, server_app).await });

        // Each gateway's client is held so its short check timings stay.
        let gateway_to = async |upstream: &str| -> (String, InferenceApiClient) {
            let client = crate::inferio_client::tests::health_checked_client(
                upstream,
                crate::inferio_client::Transport::Http11,
            )
            .await;
            let state = test_state(Upstream::parse("inference", upstream).unwrap());
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let app = axum::Router::new()
                .route("/api/inference/{*path}", any(proxy_inference))
                .with_state(state);
            tokio::spawn(async move {
                axum::serve(
                    listener,
                    app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .await
            });
            (format!("http://{addr}"), client)
        };
        let (inner, _inner_client) = gateway_to(&server).await;
        let (outer, _outer_client) = gateway_to(&inner).await;

        let frozen = format!("Could not reach the inference server at {inner}: {PeerFrozen}");
        for _ in 0..10 {
            let response = reqwest::get(format!("{outer}/api/inference/health"))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
            let body: serde_json::Value = response.json().await.unwrap();
            if body["detail"] == frozen.as_str() {
                return;
            }
        }
        panic!("the outer gateway never found its upstream frozen");
    }

    /// An upstream that sends the head of its health answer and then stalls
    /// the body is cut off at the health deadline, whatever its status
    /// (MUT-M3-health): the gateway answers its own 504 in time.
    #[tokio::test]
    async fn a_stalled_health_body_is_cut_off_at_the_deadline() {
        for head in [
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 64\r\n\r\n{",
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 64\r\n\r\nbusy",
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                let mut held = Vec::new();
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    stream.write_all(head.as_bytes()).await.unwrap();
                    held.push(stream);
                }
            });
            let client = crate::inferio_client::tests::health_checked_client(
                &url,
                crate::inferio_client::Transport::Http11,
            )
            .await;
            let deadline = client.health_check_timeout();
            let state = test_state(Upstream::parse("inference", &url).unwrap());
            let gateway_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let gateway = gateway_listener.local_addr().unwrap();
            let app = axum::Router::new()
                .route("/api/inference/{*path}", any(proxy_inference))
                .with_state(state);
            tokio::spawn(async move {
                axum::serve(
                    gateway_listener,
                    app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .await
            });
            let started = std::time::Instant::now();
            let answer = tokio::time::timeout(3 * deadline, async {
                let response = reqwest::get(format!("http://{gateway}/api/inference/health"))
                    .await
                    .unwrap();
                let status = response.status();
                (status, response.bytes().await)
            })
            .await
            .unwrap_or_else(|_| panic!("{head:?}: no answer within the deadline"));
            let elapsed = started.elapsed();
            assert_eq!(answer.0, StatusCode::GATEWAY_TIMEOUT, "{head:?}");
            assert!(answer.1.is_ok(), "{head:?}: a whole body");
            assert!(elapsed < 2 * deadline, "{head:?}: {elapsed:?}");
            drop(client);
        }
    }

    /// A client speaking h2c (another gateway's job pool does) reaches an
    /// HTTP/1.1 upstream: the outgoing request takes the connection's version.
    /// hyper refuses an HTTP/2 request on an HTTP/1.1 connection, which was a
    /// 502 on every proxied route.
    #[tokio::test]
    async fn an_h2c_client_is_proxied_to_an_http1_upstream() {
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = upstream_listener.local_addr().unwrap();
        let app = axum::Router::new().route(
            "/api/inference/metadata",
            any(|req: Request<Body>| async move { format!("{:?}", req.version()) }),
        );
        tokio::spawn(async move { axum::serve(upstream_listener, app).await });
        let state =
            test_state(Upstream::parse("inference", &format!("http://{upstream}")).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway = listener.local_addr().unwrap();
        let app = axum::Router::new()
            .route("/api/inference/{*path}", any(proxy_inference))
            .with_state(state);
        tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
        });
        let h2c = reqwest::Client::builder()
            .http2_prior_knowledge()
            .build()
            .unwrap();
        let response = h2c
            .get(format!("http://{gateway}/api/inference/metadata"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.version(), reqwest::Version::HTTP_2);
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.text().await.unwrap(), "HTTP/1.1");
    }

    /// TLS upstreams for the ALPN tests: a throwaway certificate and a server
    /// offering `alpn`. Over h2 it serves a router; otherwise it speaks raw
    /// HTTP/1.1, answering an upgrade with 101 and echoing. Each request is
    /// recorded as `"<version> <method> <path> host=<Host> authority=<:authority>"`.
    #[cfg(target_os = "linux")]
    mod tls_upstream {
        use super::*;
        use tokio_rustls::rustls;

        pub(super) fn certificate() -> &'static (Vec<u8>, Vec<u8>) {
            static CERT: std::sync::OnceLock<(Vec<u8>, Vec<u8>)> = std::sync::OnceLock::new();
            CERT.get_or_init(|| {
                use openssl::{asn1, hash, pkey, rsa, x509};
                let key = pkey::PKey::from_rsa(rsa::Rsa::generate(2048).unwrap()).unwrap();
                let mut name = x509::X509NameBuilder::new().unwrap();
                name.append_entry_by_text("CN", "127.0.0.1").unwrap();
                let name = name.build();
                let mut cert = x509::X509Builder::new().unwrap();
                cert.set_version(2).unwrap();
                cert.set_subject_name(&name).unwrap();
                cert.set_issuer_name(&name).unwrap();
                cert.set_pubkey(&key).unwrap();
                cert.set_not_before(&asn1::Asn1Time::days_from_now(0).unwrap())
                    .unwrap();
                cert.set_not_after(&asn1::Asn1Time::days_from_now(1).unwrap())
                    .unwrap();
                let san = x509::extension::SubjectAlternativeName::new()
                    .ip("127.0.0.1")
                    .build(&cert.x509v3_context(None, None))
                    .unwrap();
                cert.append_extension(san).unwrap();
                cert.sign(&key, hash::MessageDigest::sha256()).unwrap();
                (
                    cert.build().to_der().unwrap(),
                    key.private_key_to_pkcs8().unwrap(),
                )
            })
        }

        /// A gateway proxying UI and API to `upstream`, trusting
        /// [`certificate`].
        pub(super) async fn gateway(upstream: &str) -> SocketAddr {
            let root = hyper_tls::native_tls::Certificate::from_der(&certificate().0).unwrap();
            let upstream = Upstream::parse("ui", upstream).unwrap();
            let mut state = ProxyState::new(
                upstream.clone(),
                upstream.clone(),
                upstream,
                InferenceApiClient::new_with_metadata_cache("http://127.0.0.1:9", false).unwrap(),
                0,
                test_settings(),
                Arc::new(TokenKey::random()),
                watch::channel(false).1,
            )
            .unwrap();
            state.client = proxy_client(true, std::slice::from_ref(&root)).unwrap();
            state.upgrade_client = proxy_client(false, &[root]).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let app = axum::Router::new()
                .route("/api/{*path}", any(proxy_api))
                .fallback(any(proxy_ui))
                .with_state(Arc::new(state));
            tokio::spawn(async move {
                axum::serve(
                    listener,
                    app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .await
            });
            addr
        }

        pub(super) type Seen = Arc<std::sync::Mutex<Vec<String>>>;

        pub(super) async fn spawn(alpn: &[&[u8]]) -> (String, Seen) {
            let (cert, key) = certificate();
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let mut config = rustls::ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![cert.clone().into()],
                    rustls::pki_types::PrivatePkcs8KeyDer::from(key.clone()).into(),
                )
                .unwrap();
            config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let seen = Seen::default();
            let record = Arc::clone(&seen);
            tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let (acceptor, record) = (acceptor.clone(), Arc::clone(&record));
                    tokio::spawn(async move {
                        let Ok(tls) = acceptor.accept(socket).await else {
                            return;
                        };
                        if tls.get_ref().1.alpn_protocol() == Some(&b"h2"[..]) {
                            serve_h2(tls, record).await;
                        } else {
                            serve_h1(tls, record).await;
                        }
                    });
                }
            });
            (format!("https://{addr}"), seen)
        }

        async fn serve_h2(tls: tokio_rustls::server::TlsStream<TcpStream>, record: Seen) {
            let service =
                hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let record = Arc::clone(&record);
                    async move {
                        let host = req
                            .headers()
                            .get(header::HOST)
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or("-")
                            .to_owned();
                        let authority = req
                            .uri()
                            .authority()
                            .map_or("-".to_owned(), ToString::to_string);
                        record.lock().unwrap().push(format!(
                            "{:?} {} {} host={host} authority={authority}",
                            req.version(),
                            req.method(),
                            req.uri().path()
                        ));
                        Ok::<_, std::convert::Infallible>(hyper::Response::new(
                            http_body_util::Full::new(axum::body::Bytes::from_static(b"ok")),
                        ))
                    }
                });
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(tls), service)
                .await;
        }

        async fn serve_h1(mut tls: tokio_rustls::server::TlsStream<TcpStream>, record: Seen) {
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                if tls.read(&mut byte).await.unwrap_or(0) == 0 {
                    return;
                }
                head.push(byte[0]);
            }
            let head = String::from_utf8_lossy(&head).to_ascii_lowercase();
            let line = head.lines().next().unwrap_or("").to_owned();
            let host = head
                .lines()
                .find_map(|line| line.strip_prefix("host: "))
                .unwrap_or("-")
                .to_owned();
            record
                .lock()
                .unwrap()
                .push(format!("h1 {line} host={host}"));
            if !head.contains("upgrade: websocket") {
                let _ = tls
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
                let _ = tls.shutdown().await;
                return;
            }
            tls.write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n",
            )
            .await
            .unwrap();
            let mut buf = [0u8; 1024];
            loop {
                match tls.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => {
                        if tls.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    }

    /// An `https://` upstream that offers only h2 by ALPN (Caddy
    /// `protocols h2`) is reached over HTTP/2 with its authority as both
    /// `:authority` and `Host`; one offering only HTTP/1.1 is still reached
    /// over HTTP/1.1 (F1 of the proxy harness: every proxied route was 502).
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_tls_upstream_is_reached_over_the_protocol_it_offers() {
        for (alpn, expected) in [
            (&[b"h2".as_slice()][..], "HTTP/2.0 GET /api/items"),
            (&[b"http/1.1".as_slice()][..], "h1 get /api/items http/1.1"),
            (
                &[b"h2".as_slice(), b"http/1.1".as_slice()][..],
                "HTTP/2.0 GET /api/items",
            ),
        ] {
            let (upstream, seen) = tls_upstream::spawn(alpn).await;
            let authority = upstream.trim_start_matches("https://").to_owned();
            let gateway = tls_upstream::gateway(&upstream).await;
            let response = reqwest::get(format!("http://{gateway}/api/items"))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{alpn:?}");
            assert_eq!(response.text().await.unwrap(), "ok", "{alpn:?}");
            let seen = seen.lock().unwrap().clone();
            assert_eq!(seen.len(), 1, "{alpn:?}: {seen:?}");
            assert!(seen[0].starts_with(expected), "{alpn:?}: {seen:?}");
            assert!(
                seen[0].contains(&format!("host={authority}")),
                "{alpn:?}: the upstream's own authority: {seen:?}"
            );
            if expected.starts_with("HTTP/2") {
                assert!(
                    seen[0].ends_with(&format!("authority={authority}")),
                    "{seen:?}"
                );
            }
        }
    }

    /// Against a TLS upstream that would pick h2, an upgrade still goes out
    /// as an HTTP/1.1 handshake and is bridged: upgrades never use the
    /// h2-capable client.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_upgrade_to_an_h2_capable_tls_upstream_stays_http1() {
        let (upstream, seen) =
            tls_upstream::spawn(&[b"h2".as_slice(), b"http/1.1".as_slice()]).await;
        let gateway = tls_upstream::gateway(&upstream).await;
        let mut client = TcpStream::connect(gateway).await.unwrap();
        client
            .write_all(
                b"GET /hmr HTTP/1.1\r\n\
                  Host: localhost\r\n\
                  Connection: Upgrade\r\n\
                  Upgrade: websocket\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                  Sec-WebSocket-Version: 13\r\n\r\n",
            )
            .await
            .unwrap();
        let head = read_http_head(&mut client).await;
        assert!(head.starts_with("HTTP/1.1 101"), "{head}");
        client.write_all(b"over-tls").await.unwrap();
        let mut echo = [0u8; 8];
        client.read_exact(&mut echo).await.unwrap();
        assert_eq!(&echo, b"over-tls");
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1, "{seen:?}");
        assert!(seen[0].starts_with("h1 get /hmr http/1.1"), "{seen:?}");
    }

    /// While an upstream is down, its "upstream request failed" ERROR is
    /// logged once per window, not once per request (WP4-3f).
    #[tokio::test]
    async fn an_unreachable_upstream_logs_one_error_per_window() {
        use tracing_subscriber::layer::SubscriberExt;
        #[derive(Clone, Default)]
        struct Errors(Arc<std::sync::Mutex<Vec<String>>>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Errors {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _ctx: tracing_subscriber::layer::Context<'_, S>,
            ) {
                if *event.metadata().level() == tracing::Level::ERROR {
                    self.0
                        .lock()
                        .unwrap()
                        .push(event.metadata().target().to_owned());
                }
            }
        }
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = closed.local_addr().unwrap();
        drop(closed);
        let state = test_state(Upstream::parse("api", &format!("http://{addr}")).unwrap());
        let errors = Errors::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(errors.clone()));
        for _ in 0..5 {
            let request = Request::builder()
                .uri("/api/items")
                .body(Body::empty())
                .unwrap();
            let response = proxy_request(
                "127.0.0.1:1".parse().unwrap(),
                Arc::clone(&state),
                UpstreamKind::Api,
                request,
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        }
        assert_eq!(errors.0.lock().unwrap().len(), 1);
    }

    /// The `/api/inference/*` routes are proxied on this client, and with
    /// `inference_local = false` the upstream can be an `https://` TLS front.
    /// A cleartext-only connector refuses that scheme before a packet leaves,
    /// which is a 502 on every inference route while the job path works.
    #[tokio::test]
    async fn the_proxy_client_dials_an_https_upstream() {
        let state = test_proxy_state();
        // Port 1 is below `ip_local_port_range`: nothing answers, so the only
        // question this asks is which side refused, the connector or the peer.
        let err = state
            .client
            .get("https://127.0.0.1:1/".parse().unwrap())
            .await
            .expect_err("nothing is listening on port 1");
        let chain = format!("{:#}", anyhow::Error::new(err));
        assert!(
            !chain.contains("scheme is not http"),
            "the connector refused the scheme, not the peer: {chain}"
        );
    }

    /// A ruleset-denied upgrade request on an API-surface path is rejected
    /// with 403 by the policy layer without the upstream ever seeing a
    /// connection.
    #[tokio::test]
    async fn ruleset_denied_upgrade_gets_403_without_touching_upstream() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let touched = Arc::new(AtomicBool::new(false));
        let touched_flag = Arc::clone(&touched);
        tokio::spawn(async move {
            let _ = listener.accept().await;
            touched_flag.store(true, Ordering::SeqCst);
        });

        let gateway_addr = spawn_policy_gateway(upstream_addr).await;
        let mut client = TcpStream::connect(gateway_addr).await.unwrap();
        client
            .write_all(
                b"GET /api/anything HTTP/1.1\r\n\
                  Host: denied.local\r\n\
                  Connection: Upgrade\r\n\
                  Upgrade: websocket\r\n\
                  Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                  Sec-WebSocket-Version: 13\r\n\r\n",
            )
            .await
            .unwrap();

        let response_head = read_http_head(&mut client).await;
        assert!(
            response_head.starts_with("HTTP/1.1 403"),
            "expected 403 from the ruleset, got: {response_head}"
        );
        // Give a would-be forwarded connection time to land, then assert
        // the upstream was never touched.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !touched.load(Ordering::SeqCst),
            "upstream must not be contacted for a ruleset-denied request"
        );
    }
}
