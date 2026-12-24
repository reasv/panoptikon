use std::sync::{Arc, LazyLock, OnceLock};

use anyhow::{Context, Result, anyhow, bail};
use tokio::sync::Mutex;

use crate::config::InferenceEndpointConfig;
use crate::inference_errors::InferenceEndpoint;
use crate::inferio_client::{
    InferenceApiClient, InferenceFailure, InferenceInput, PredictResponse, inference_failure,
};
use crate::log_throttle::LogThrottle;

#[derive(Clone)]
pub(crate) struct InferencePool {
    state: Arc<Mutex<PoolState>>,
}

struct PoolState {
    endpoints: Vec<EndpointState>,
}

struct EndpointState {
    client: InferenceApiClient,
    weight: f64,
    current_weight: f64,
}

impl InferencePool {
    pub fn new(endpoints: Vec<InferenceEndpointConfig>) -> Result<Self> {
        let mut states = Vec::new();
        for endpoint in endpoints {
            let client = InferenceApiClient::new_with_metadata_cache(endpoint.base_url, false)
                .context("failed to create inference API client")?;
            states.push(EndpointState {
                client,
                weight: endpoint.weight,
                current_weight: 0.0,
            });
        }
        Ok(Self {
            state: Arc::new(Mutex::new(PoolState { endpoints: states })),
        })
    }

    /// Whether every endpoint is known to multiplex requests (HTTP/2
    /// cleartext). An unknown transport or an empty pool reads as `false`.
    pub async fn requests_are_multiplexed(&self) -> bool {
        let guard = self.state.lock().await;
        let mut enabled = 0usize;
        for endpoint in guard.endpoints.iter().filter(|e| e.weight > 0.0) {
            enabled += 1;
            match endpoint.client.known_transport() {
                Some(transport) if transport.is_multiplexed() => {}
                // One HTTP/1.1 endpoint puts the per-request socket cost back.
                _ => return false,
            }
        }
        enabled > 0
    }

    pub async fn is_empty(&self) -> bool {
        let guard = self.state.lock().await;
        guard
            .endpoints
            .iter()
            .all(|endpoint| endpoint.weight <= 0.0)
    }

    /// Weighted round-robin with failover: when the selected endpoint fails
    /// (after the client's own HTTP retries), the request is retried on each
    /// remaining endpoint before giving up, unless a gateway timeout means
    /// the first endpoint may still be processing the upload.
    #[allow(clippy::too_many_arguments)]
    pub async fn predict(
        &self,
        inference_id: &str,
        cache_key: &str,
        lru_size: i64,
        ttl_seconds: i64,
        max_batch: Option<u32>,
        prewarm: Option<bool>,
        remaining_items: Option<u64>,
        inputs: &[InferenceInput],
    ) -> Result<PredictResponse> {
        let mut tried = Vec::new();
        let mut last_err: Option<anyhow::Error> = None;
        loop {
            let selected = {
                let mut guard = self.state.lock().await;
                guard.select_client(&tried)
            };
            let Some((idx, client)) = selected else {
                return Err(last_err.unwrap_or_else(|| anyhow!("no inference endpoints available")));
            };
            if let Some(&previous) = tried.last() {
                static TRYING_ANOTHER: LazyLock<LogThrottle> = LazyLock::new(|| {
                    LogThrottle::new("inference endpoint failures", tracing::Level::WARN)
                });
                if TRYING_ANOTHER.admit_for(&format!("{inference_id} endpoint {previous}")) {
                    tracing::warn!(
                        inference_id,
                        endpoint = previous,
                        next_endpoint = idx,
                        "inference endpoint failed, trying another"
                    );
                }
            }
            match client
                .predict(
                    inference_id,
                    cache_key,
                    lru_size,
                    ttl_seconds,
                    max_batch,
                    prewarm,
                    remaining_items,
                    inputs,
                )
                .await
            {
                Ok(output) => {
                    // Per endpoint: the figure is about the endpoint that
                    // published it. The job's `UnitBudget` reads the same header.
                    if let Some(items) = output.desired_in_flight_items {
                        client.observe_desired_in_flight(items);
                    }
                    return Ok(output);
                }
                Err(err)
                    if inference_failure(&err)
                        .is_some_and(InferenceFailure::is_gateway_timeout) =>
                {
                    return Err(err);
                }
                Err(err) => {
                    tried.push(idx);
                    // A frozen verdict stops the job only if every endpoint
                    // is frozen. A live peer's answer is more informative.
                    if last_err.is_none() || !err.is::<crate::inferio_client::PeerFrozen>() {
                        last_err = Some(err);
                    }
                }
            }
        }
    }

    pub async fn load_model_all(
        &self,
        inference_id: &str,
        cache_key: &str,
        lru_size: i64,
        ttl_seconds: i64,
        prewarm: Option<bool>,
    ) -> Result<()> {
        let clients = {
            let guard = self.state.lock().await;
            guard
                .endpoints
                .iter()
                .filter(|endpoint| endpoint.weight > 0.0)
                .map(|endpoint| endpoint.client.clone())
                .collect::<Vec<_>>()
        };
        if clients.is_empty() {
            bail!("no inference endpoints available");
        }
        // Partial availability is fine: failed endpoints lazy-load on predict.
        let total = clients.len();
        // Keep the most informative error, not the last: a typed load-failure
        // cooldown must not be overwritten by a plain 500. Ties go to the last.
        let mut kept: Option<anyhow::Error> = None;
        let mut kept_is_cooldown = false;
        let mut failed = 0usize;
        for (idx, client) in clients.into_iter().enumerate() {
            if let Err(err) = client
                .load_model(inference_id, cache_key, lru_size, ttl_seconds, prewarm)
                .await
            {
                tracing::error!(
                    error = %err,
                    endpoint = idx,
                    inference_id,
                    "failed to load model on inference endpoint"
                );
                failed += 1;
                let is_cooldown =
                    inference_failure(&err).is_some_and(InferenceFailure::is_load_cooldown);
                if is_cooldown || !kept_is_cooldown {
                    kept_is_cooldown = is_cooldown;
                    kept = Some(err.context(InferenceEndpoint(client.base_url().to_owned())));
                }
            }
        }
        if failed == total {
            return Err(kept
                .unwrap_or_else(|| anyhow!("model load failed on all inference endpoints"))
                .context(format!(
                    "model {inference_id} failed to load on all {total} inference endpoints"
                )));
        }
        Ok(())
    }

    /// On process shutdown the local manager stops its workers directly.
    /// Trying that listener over HTTP first would stall remote unloads and
    /// the writer flush because the listener has stopped accepting.
    pub async fn unload_model_all(
        &self,
        inference_id: &str,
        cache_key: &str,
        skip_local: Option<&str>,
    ) -> Result<()> {
        let clients = {
            let guard = self.state.lock().await;
            guard
                .endpoints
                .iter()
                .filter(|endpoint| endpoint.weight > 0.0)
                .map(|endpoint| endpoint.client.clone())
                .collect::<Vec<_>>()
        };
        for client in clients {
            let url = client.base_url().trim_end_matches('/');
            if skip_local == Some(url.strip_suffix("/api/inference").unwrap_or(url)) {
                continue;
            }
            let _ = client.unload_model(inference_id, cache_key).await;
        }
        Ok(())
    }
}

impl PoolState {
    /// Smooth weighted round-robin, skipping `exclude`d endpoints (already
    /// tried in this failover round).
    fn select_client(&mut self, exclude: &[usize]) -> Option<(usize, InferenceApiClient)> {
        let mut total_weight = 0.0;
        let mut best_idx: Option<usize> = None;
        let mut best_weight = f64::MIN;

        for (idx, endpoint) in self.endpoints.iter_mut().enumerate() {
            if endpoint.weight <= 0.0 || exclude.contains(&idx) {
                continue;
            }
            endpoint.current_weight += endpoint.weight;
            total_weight += endpoint.weight;
            if endpoint.current_weight > best_weight {
                best_weight = endpoint.current_weight;
                best_idx = Some(idx);
            }
        }

        let idx = best_idx?;
        let endpoint = &mut self.endpoints[idx];
        endpoint.current_weight -= total_weight;
        Some((idx, endpoint.client.clone()))
    }
}

#[derive(Clone)]
pub(crate) struct JobInferenceContext {
    pub primary: InferenceApiClient,
    pub pool: InferencePool,
    /// This process's own inference listener, when enabled.
    pub local_base_url: Option<String>,
    pub embedding_cache_size: usize,
    /// Concurrent extraction input loaders (from the gateway's `[jobs]`
    /// config).
    pub loader_concurrency: usize,
    /// Intermediate-data budget for in-flight extraction items, in KiB.
    pub intermediate_budget_kib: u32,
}

static JOB_INFERENCE_CONTEXT: OnceLock<JobInferenceContext> = OnceLock::new();

pub(crate) fn set_job_inference_context(context: JobInferenceContext) -> Result<()> {
    JOB_INFERENCE_CONTEXT
        .set(context)
        .map_err(|_| anyhow::anyhow!("job inference context already set"))?;
    Ok(())
}

pub(crate) fn job_inference_context() -> &'static JobInferenceContext {
    try_job_inference_context().expect("job inference context not initialized")
}

/// For callers that must tolerate an uninitialized context (background tasks
/// spawned by the job queue, which also runs in tests where no inference
/// endpoint exists).
pub(crate) fn try_job_inference_context() -> Option<&'static JobInferenceContext> {
    JOB_INFERENCE_CONTEXT.get()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::InferenceEndpointConfig;
    use axum::http::StatusCode;
    use axum::routing::put;
    use axum::{Json, Router};

    async fn spawn(handler: Router) -> String {
        let listener = crate::inferio_client::tests::loopback_listener().await;
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, handler).await.unwrap();
        });
        format!("http://{addr}")
    }

    fn pool<const N: usize>(urls: [String; N]) -> InferencePool {
        InferencePool::new(
            urls.map(|base_url| InferenceEndpointConfig {
                base_url,
                weight: 1.0,
                use_for_jobs: true,
            })
            .to_vec(),
        )
        .unwrap()
    }

    async fn constant(status: StatusCode) -> String {
        spawn(Router::new().fallback(move || async move { status })).await
    }

    #[tokio::test]
    async fn shutdown_skips_only_the_local_inference_listener() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

        async fn endpoint(count: Arc<AtomicUsize>) -> String {
            spawn(Router::new().fallback(move |method: axum::http::Method| {
                let count = count.clone();
                async move {
                    if method == axum::http::Method::DELETE {
                        count.fetch_add(1, SeqCst);
                    }
                    Json(serde_json::json!({"status": "unloaded"}))
                }
            }))
            .await
        }
        let local = Arc::new(AtomicUsize::new(0));
        let remote = Arc::new(AtomicUsize::new(0));
        let base = endpoint(local.clone()).await;
        let endpoints = pool([
            format!("{base}/api/inference/"),
            endpoint(remote.clone()).await,
        ]);
        endpoints
            .unload_model_all("g/m", "batch", Some(&base))
            .await
            .unwrap();
        assert_eq!(local.load(SeqCst), 0);
        assert_eq!(remote.load(SeqCst), 1);
        endpoints
            .unload_model_all("g/m", "batch", None)
            .await
            .unwrap();
        assert_eq!(local.load(SeqCst), 1);
        assert_eq!(remote.load(SeqCst), 2);
    }

    #[tokio::test]
    async fn a_proxy_page_stays_out_of_logs_and_only_real_failover_is_announced() {
        use crate::inferio_client::tests::logs_during;

        let input = [InferenceInput::new(
            serde_json::json!({"text":"test"}),
            None,
        )];
        for status in [StatusCode::TOO_MANY_REQUESTS, StatusCode::PAYLOAD_TOO_LARGE] {
            let refusing = spawn(Router::new().fallback(move || async move {
                (status, axum::response::Html("<html>PRIVATE</html>"))
            }))
            .await;
            let single = pool([refusing.clone()]);
            let (err, log) =
                logs_during(single.predict("g/single", "k", 1, 60, None, None, None, &input)).await;
            let err = err.unwrap_err();
            assert_eq!(inference_failure(&err).unwrap().status, status.as_u16());
            assert!(!format!("{err:#}").contains("PRIVATE"), "{err:#}");
            assert!(log.contains("inference predict failed"), "{log}");
            assert!(
                !log.contains("PRIVATE") && !log.contains("trying another"),
                "{log}"
            );
            if status == StatusCode::PAYLOAD_TOO_LARGE {
                let two = pool([refusing, constant(StatusCode::FORBIDDEN).await]);
                let (err, log) =
                    logs_during(two.predict("g/failover", "k", 1, 60, None, None, None, &input))
                        .await;
                assert_eq!(inference_failure(&err.unwrap_err()).unwrap().status, 403);
                assert_eq!(log.matches("trying another").count(), 1, "{log}");
                assert!(!log.contains("PRIVATE"), "{log}");
            }
        }
    }

    /// The second endpoint would replace the timeout with a 403 if contacted.
    #[tokio::test]
    async fn a_gateway_timeout_stops_predict_failover() {
        let pool = pool([
            constant(StatusCode::GATEWAY_TIMEOUT).await,
            constant(StatusCode::FORBIDDEN).await,
        ]);
        let input = InferenceInput::new(serde_json::json!({"text":"test"}), None);
        let err = pool
            .predict("g/m", "key", 1, 60, None, None, None, &[input])
            .await
            .expect_err("the first upstream timed out");
        assert!(
            inference_failure(&err).is_some_and(InferenceFailure::is_gateway_timeout),
            "{err:#}"
        );
    }

    /// The error the pool keeps names the endpoint it came from, so a 403
    /// from the second endpoint is reported against that endpoint.
    #[tokio::test]
    async fn a_kept_load_error_names_its_endpoint() {
        let broken = constant(StatusCode::INTERNAL_SERVER_ERROR).await;
        let refusing = constant(StatusCode::FORBIDDEN).await;
        let pool = pool([broken, refusing.clone()]);

        let err = pool
            .load_model_all("group/model-a", "key", 10, -1, None)
            .await
            .expect_err("both endpoints refuse the load");
        let message = crate::inference_errors::upstream_message(&err, "http://primary:1")
            .expect("the kept error is the 403");
        assert!(
            message.starts_with(&format!(
                "The inference server at {refusing} refused the request (403)"
            )),
            "{message}"
        );
    }

    /// When every endpoint fails, the job keeps the most informative error
    /// (a typed load-failure cooldown), not the last one (a plain 500). The
    /// cooldown comes from the endpoint asked first, so the two rules differ.
    #[tokio::test]
    async fn a_cooldown_survives_a_plainer_failure_on_another_endpoint() {
        let cooling = spawn(Router::new().route(
            "/api/inference/load/{group}/{id}",
            put(|| async {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(serde_json::json!({"detail": {
                        "kind": "load_cooldown",
                        "message": "model is in a load-failure cooldown",
                        "model": "group/model-a",
                        "failures": 3,
                        "retry_at": "2026-09-04T12:00:00Z",
                        "last_error": "CUDA out of memory",
                    }})),
                )
            }),
        ))
        .await;
        let broken = spawn(Router::new().route(
            "/api/inference/load/{group}/{id}",
            put(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
        ))
        .await;

        let pool = pool([cooling, broken]);
        let err = pool
            .load_model_all("group/model-a", "key", 10, -1, None)
            .await
            .expect_err("both endpoints refuse the load");
        let failure = inference_failure(&err).expect("the typed cooldown survives the pool");
        assert!(failure.is_load_cooldown());
        assert_eq!(failure.model.as_deref(), Some("group/model-a"));
        assert_eq!(failure.failures, Some(3));
        assert_eq!(failure.retry_at.as_deref(), Some("2026-09-04T12:00:00Z"));
        assert_eq!(failure.last_error.as_deref(), Some("CUDA out of memory"));
        assert!(
            format!("{err}").contains("group/model-a"),
            "and the context names the model: {err}"
        );
    }
}
