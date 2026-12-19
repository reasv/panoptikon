use crate::api_error::ApiError;
use crate::inference_errors::UpstreamFailure;
use crate::inferio_client::{
    BODY_BUDGET_KIND, GATEWAY_TIMEOUT_KIND, InferenceApiClient, InferenceFailure, InferenceInput,
    LOAD_COOLDOWN_KIND, PredictOutput, PredictResponse, REQUEST_INCOMPLETE_KIND, TRANSPORT_KIND,
    WORKER_DIED_KIND, inference_failure,
};
use crate::pql::embedding_utils::{embedding_from_npy_bytes, extract_embeddings, serialize_f32};
use crate::pql::model::{
    DistanceFunction, EmbedArgs, FailedFor, HasUnprocessedData, InBookmarks, InPinboard, IndexMode,
    Match, MatchAnd, MatchOps, MatchOr, MatchPath, MatchTags, MatchText, MatchValue, MatchValues,
    Matches, ProcessedBy, QuantResolved, QueryElement, SemanticImageSearch, SemanticTextSearch,
    SimilarTo,
};
use crate::pql::utils::parse_and_escape_query;
use axum::http::StatusCode;
use base64::{Engine as _, engine::general_purpose};
use hashlink::LruCache;
use serde::Serialize;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::OnceLock;
use tokio::sync::Mutex;
use tracing::warn;
use utoipa::ToSchema;

#[derive(Debug)]
pub(crate) struct PqlError {
    pub message: String,
    /// Set when the inference server refused the request (403), failed the
    /// TLS handshake, or could not be reached.
    pub upstream: Option<UpstreamFailure>,
    /// Set when the inference server, or a proxy in front of it, failed the
    /// request without rejecting the query (5xx, 429, no response).
    server: Option<ServerFailure>,
}

/// An embed the server failed rather than rejected: the status the search
/// answers with, and what to name in its message. Only the status and a kind
/// token this client knows are kept: the server's own text may come from a
/// foreign proxy, and this message can reach job history.
#[derive(Debug)]
struct ServerFailure {
    status: StatusCode,
    what: String,
}

impl ServerFailure {
    /// `None` for a 4xx other than 429: the server rejected the query itself.
    fn of(failure: &InferenceFailure) -> Option<Self> {
        let status = match failure.status {
            0 => StatusCode::BAD_GATEWAY,
            429 | 503 => StatusCode::SERVICE_UNAVAILABLE,
            504 => StatusCode::GATEWAY_TIMEOUT,
            500..=599 => StatusCode::BAD_GATEWAY,
            _ => return None,
        };
        let kind = failure.kind.as_deref().filter(|kind| {
            [
                WORKER_DIED_KIND,
                LOAD_COOLDOWN_KIND,
                REQUEST_INCOMPLETE_KIND,
                BODY_BUDGET_KIND,
                GATEWAY_TIMEOUT_KIND,
                TRANSPORT_KIND,
            ]
            .contains(kind)
        });
        let answer = match failure.status {
            0 => "no response".to_owned(),
            status => format!("HTTP {status}"),
        };
        let what = match kind {
            Some(kind) => format!("{answer}, {kind}"),
            None => answer,
        };
        Some(Self { status, what })
    }
}

impl PqlError {
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            upstream: None,
            server: None,
        }
    }

    /// A 400 with `message`, or the upstream failure's own status and a
    /// message naming `inference_url`.
    fn into_api_error(self, inference_url: &str) -> ApiError {
        match (self.upstream, self.server) {
            (Some(failure), _) => failure.api_error(inference_url),
            (None, Some(server)) => ApiError::new(
                server.status,
                format!(
                    "The inference server at {inference_url} failed the embed request ({}); \
                     see its log",
                    server.what
                ),
            ),
            (None, None) => ApiError::bad_request(self.message),
        }
    }
}

impl std::fmt::Display for PqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for PqlError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum EmbeddingKind {
    Text,
    Image,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct EmbeddingCacheKey {
    model: String,
    kind: EmbeddingKind,
    query: String,
}

#[derive(Debug, Clone)]
struct CachedEmbedding {
    value: Vec<u8>,
}

static EMBEDDING_CACHE: OnceLock<Mutex<LruCache<EmbeddingCacheKey, CachedEmbedding>>> =
    OnceLock::new();

fn embedding_cache() -> &'static Mutex<LruCache<EmbeddingCacheKey, CachedEmbedding>> {
    EMBEDDING_CACHE.get_or_init(|| Mutex::new(LruCache::new(1)))
}

fn ensure_cache_capacity(
    cache: &mut LruCache<EmbeddingCacheKey, CachedEmbedding>,
    capacity: usize,
) {
    let target = capacity.max(1);
    if cache.capacity() != target {
        cache.set_capacity(target);
    }
}

async fn get_cached_embedding(key: &EmbeddingCacheKey, capacity: usize) -> Option<Vec<u8>> {
    let cache = embedding_cache();
    let mut guard = cache.lock().await;
    ensure_cache_capacity(&mut guard, capacity);
    if let Some(entry) = guard.get(key) {
        return Some(entry.value.clone());
    }
    guard.remove(key);
    None
}

async fn put_cached_embedding(key: EmbeddingCacheKey, capacity: usize, value: Vec<u8>) {
    let cache = embedding_cache();
    let mut guard = cache.lock().await;
    ensure_cache_capacity(&mut guard, capacity);
    guard.insert(key, CachedEmbedding { value });
}

async fn cached_embedding_or_fetch<F>(
    key: EmbeddingCacheKey,
    cache_size: usize,
    fetch: F,
) -> Result<Vec<u8>, PqlError>
where
    F: Future<Output = Result<Vec<u8>, PqlError>>,
{
    if cache_size == 0 {
        return fetch.await;
    }
    if let Some(value) = get_cached_embedding(&key, cache_size).await {
        return Ok(value);
    }
    let value = fetch.await?;
    put_cached_embedding(key, cache_size, value.clone()).await;
    Ok(value)
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct EmbeddingCacheEntry {
    pub inference_id: String,
    pub kind: String,
    pub size: usize,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct EmbeddingCacheStats {
    pub used_slots: usize,
    pub total_slots: usize,
    pub page: usize,
    pub page_size: usize,
    pub entries: Vec<EmbeddingCacheEntry>,
}

pub(crate) async fn clear_embedding_cache(cache_size: usize) {
    if cache_size == 0 {
        return;
    }
    let cache = embedding_cache();
    let mut guard = cache.lock().await;
    ensure_cache_capacity(&mut guard, cache_size);
    guard.clear();
}

pub(crate) async fn embedding_cache_stats(
    cache_size: usize,
    page: usize,
    page_size: usize,
) -> EmbeddingCacheStats {
    if cache_size == 0 {
        return EmbeddingCacheStats {
            used_slots: 0,
            total_slots: 0,
            page,
            page_size,
            entries: Vec::new(),
        };
    }

    let cache = embedding_cache();
    let mut guard = cache.lock().await;
    ensure_cache_capacity(&mut guard, cache_size);
    let used_slots = guard.len();
    let total_slots = guard.capacity();

    let mut entries: Vec<EmbeddingCacheEntry> = guard
        .iter()
        .map(|(key, value)| EmbeddingCacheEntry {
            inference_id: key.model.clone(),
            kind: match key.kind {
                EmbeddingKind::Text => "text".to_string(),
                EmbeddingKind::Image => "image".to_string(),
            },
            size: value.value.len(),
        })
        .collect();
    entries.reverse();

    let page = page.max(1);
    let page_size = page_size.max(1);
    let start = (page - 1).saturating_mul(page_size);
    let entries = entries.into_iter().skip(start).take(page_size).collect();

    EmbeddingCacheStats {
        used_slots,
        total_slots,
        page,
        page_size,
        entries,
    }
}

pub(crate) fn preprocess_query(el: QueryElement) -> Result<Option<QueryElement>, PqlError> {
    match el {
        QueryElement::And(mut op) => {
            let mut cleaned = Vec::new();
            for sub_element in op.and_ {
                if let Some(subquery) = preprocess_query(sub_element)? {
                    cleaned.push(subquery);
                }
            }
            if cleaned.is_empty() {
                Ok(None)
            } else if cleaned.len() == 1 {
                Ok(Some(cleaned.remove(0)))
            } else {
                op.and_ = cleaned;
                Ok(Some(QueryElement::And(op)))
            }
        }
        QueryElement::Or(mut op) => {
            let mut cleaned = Vec::new();
            for sub_element in op.or_ {
                if let Some(subquery) = preprocess_query(sub_element)? {
                    cleaned.push(subquery);
                }
            }
            if cleaned.is_empty() {
                Ok(None)
            } else if cleaned.len() == 1 {
                Ok(Some(cleaned.remove(0)))
            } else {
                op.or_ = cleaned;
                Ok(Some(QueryElement::Or(op)))
            }
        }
        QueryElement::Not(mut op) => {
            if let Some(subquery) = preprocess_query(*op.not_)? {
                op.not_ = Box::new(subquery);
                Ok(Some(QueryElement::Not(op)))
            } else {
                Ok(None)
            }
        }
        QueryElement::Match(filter) => {
            Ok(filter.validate().map(|f| QueryElement::Match(Box::new(f))))
        }
        QueryElement::MatchPath(filter) => Ok(filter.validate().map(QueryElement::MatchPath)),
        QueryElement::MatchText(filter) => Ok(filter.validate().map(QueryElement::MatchText)),
        QueryElement::SemanticTextSearch(filter) => filter
            .validate_sync()
            .map(|value| value.map(QueryElement::SemanticTextSearch)),
        QueryElement::SemanticImageSearch(filter) => filter
            .validate_sync()
            .map(|value| value.map(QueryElement::SemanticImageSearch)),
        QueryElement::SimilarTo(filter) => filter
            .validate_sync()
            .map(|value| value.map(QueryElement::SimilarTo)),
        QueryElement::MatchTags(filter) => Ok(filter.validate().map(QueryElement::MatchTags)),
        QueryElement::InBookmarks(filter) => Ok(filter.validate().map(QueryElement::InBookmarks)),
        QueryElement::ProcessedBy(filter) => Ok(filter.validate().map(QueryElement::ProcessedBy)),
        QueryElement::HasUnprocessedData(filter) => {
            Ok(filter.validate().map(QueryElement::HasUnprocessedData))
        }
        QueryElement::FailedFor(filter) => Ok(filter.validate().map(QueryElement::FailedFor)),
        QueryElement::InPinboard(filter) => Ok(filter.validate().map(QueryElement::InPinboard)),
    }
}

/// Resolves the query's semantic filters into embeddings. A failure is a 400,
/// or the upstream status and message naming the server when the
/// inference server refused the request, failed TLS or was unreachable.
pub(crate) async fn preprocess_query_async(
    el: QueryElement,
    inference: &InferenceApiClient,
    embedding_cache_size: usize,
    index_db: Option<&str>,
) -> Result<Option<QueryElement>, ApiError> {
    let mut state = AsyncPreprocessState {
        inference,
        metadata: None,
        embedding_cache_size,
        index_db: index_db.map(str::to_string),
        quant_conn: None,
    };
    preprocess_query_async_inner(el, &mut state)
        .await
        .map_err(|err| err.into_api_error(inference.base_url()))
}

struct AsyncPreprocessState<'a> {
    inference: &'a InferenceApiClient,
    metadata: Option<Value>,
    embedding_cache_size: usize,
    /// The index DB vector filters resolve quant profiles against; None
    /// (no DB context) makes `auto` resolve to exact.
    index_db: Option<String>,
    quant_conn: Option<sqlx::SqliteConnection>,
}

impl<'a> AsyncPreprocessState<'a> {
    async fn metadata(&mut self) -> Result<&Value, PqlError> {
        if self.metadata.is_none() {
            let value = self
                .inference
                .get_metadata()
                .await
                .map_err(|err| inference_error("inference metadata error", err))?;
            self.metadata = Some(value);
        }
        Ok(self.metadata.as_ref().expect("metadata cached"))
    }

    /// Lazily opened read connection for quant-profile resolution.
    async fn quant_conn(&mut self) -> Result<Option<&mut sqlx::SqliteConnection>, PqlError> {
        if self.quant_conn.is_none() {
            let Some(index_db) = self.index_db.clone() else {
                return Ok(None);
            };
            let conn = crate::db::open_index_db_read_no_user_data(&index_db)
                .await
                .map_err(|err| {
                    tracing::error!(index_db, error = ?err, "failed to open index db for quant resolution");
                    PqlError::invalid("Failed to resolve vector quant profiles")
                })?;
            self.quant_conn = Some(conn);
        }
        Ok(self.quant_conn.as_mut())
    }
}

/// Resolves the quant profile for a vector filter (docs:
/// "Filter arguments"). `auto` falls back to exact (None) when anything
/// isn't ready; `quant` (or an explicit `variant`) turns the same
/// conditions into validation errors instead of silent fallbacks.
async fn resolve_vector_quant(
    state: &mut AsyncPreprocessState<'_>,
    index: IndexMode,
    variant: &Option<String>,
    k: i64,
    model: &str,
    clip_xmodal: bool,
    embedding: Option<&[u8]>,
) -> Result<Option<QuantResolved>, PqlError> {
    validate_quant_args(index, k)?;
    if !quant_requested(index, variant) {
        return Ok(None);
    }
    // A blank variant is "no profile named", not a strict selection of a
    // profile whose name is empty (profile names are never empty — see
    // resolve_desired). Clients that model "unset" as "" would otherwise
    // turn every vector query into a validation error.
    let variant = normalize_variant(variant);
    let strict = index == IndexMode::Quant || variant.is_some();
    let Some(conn) = state.quant_conn().await? else {
        if strict {
            return Err(PqlError::invalid(
                "vector quant profiles are unavailable in this context",
            ));
        }
        return Ok(None);
    };
    let profile_name = match variant {
        Some(name) => Some(name.clone()),
        None => crate::db::vector_quants::default_profile_name(conn)
            .await
            .map_err(|err| PqlError::invalid(format!("{err:?}")))?,
    };
    let Some(profile_name) = profile_name else {
        if strict {
            return Err(PqlError::invalid(
                "no default vector quant profile is configured",
            ));
        }
        return Ok(None);
    };
    let mut setters = vec![model.to_string()];
    if clip_xmodal {
        setters.push(crate::db::vector_quants::xmodal_text_sibling_name(model));
    }
    let pair = crate::db::vector_quants::resolve_ready_pair(conn, &profile_name, &setters)
        .await
        .map_err(|err| PqlError::invalid(format!("{err:?}")))?;
    let Some(pair) = pair else {
        if strict {
            return Err(PqlError::invalid(format!(
                "vector quant profile '{profile_name}' does not exist or is not ready for model '{model}'"
            )));
        }
        return Ok(None);
    };
    let query_quant = match embedding {
        Some(embedding) => {
            if embedding.len() as i64 != pair.dim * 4 {
                if strict {
                    return Err(PqlError::invalid(format!(
                        "query embedding dimension mismatch for model '{model}' \
                         (expected {}, got {})",
                        pair.dim,
                        embedding.len() / 4
                    )));
                }
                return Ok(None);
            }
            Some(crate::db::vector_quants::compute_query_quant(
                embedding, pair.scale,
            ))
        }
        None => None,
    };
    Ok(Some(QuantResolved {
        profile_id: pair.profile_id,
        query_quant,
    }))
}

/// Whether the filter is asking for a quant profile at all.
///
/// **Release policy: a bare `auto` resolves to the default quant profile,
/// non-strictly.** Decided 2026-07-30 when the `quant` index mode was
/// remapped to single-pass int8-gsym (docs/vector-int8-quant.md). int8
/// measured effectively-parity recall against exact search — overlap@100
/// 0.989/0.960 on mpnet, 0.969/0.920 on clip, candidate-recall@10k 1.000,
/// true-distance ratio 1.00001 — while never being slower (mpnet 2.94 →
/// 1.374s at 690k, clip 0.577 → 0.367s at 90k). There is no size gate: the
/// payload is strictly smaller than the full-precision vector, so the quant
/// pass cannot lose.
///
/// Non-strict is what makes this safe: `resolve_vector_quant` falls back to
/// exact whenever there is no default profile, or the setter's coverage is
/// not ready, or the query embedding's dimension disagrees. An explicit
/// `variant` under `auto` stays a strict selection, exactly like `quant`:
/// naming a profile is an opt-in, and the sync validator already treats it
/// as one (unresolvable ⇒ error, never a silent fallback).
fn quant_requested(index: IndexMode, _variant: &Option<String>) -> bool {
    match index {
        IndexMode::Exact => false,
        // Rejected by validate_quant_args before this is reached; false is
        // the safe answer either way.
        IndexMode::Ann => false,
        IndexMode::Auto | IndexMode::Quant => true,
    }
}

/// Blank/whitespace variant names mean "unset"; profile names are never
/// empty, so this can never mask a real selection.
fn normalize_variant(variant: &Option<String>) -> Option<String> {
    variant
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
}

/// Argument checks shared by sync and async validation. `k` is deprecated
/// and ignored (reserved for a future ANN mode), but a nonsensical value is
/// still rejected rather than silently accepted.
fn validate_quant_args(index: IndexMode, k: i64) -> Result<(), PqlError> {
    if matches!(index, IndexMode::Ann) {
        return Err(PqlError::invalid(
            "index \"ann\" is reserved and not yet available",
        ));
    }
    if k < 1 {
        return Err(PqlError::invalid("k must be a positive integer"));
    }
    Ok(())
}

/// Sync-path guard: naming a profile is a strict selection, and only async
/// preprocessing can resolve one — silently searching exact instead would
/// be the fallback the design forbids.
fn validate_quant_args_sync(
    index: IndexMode,
    variant: &Option<String>,
    k: i64,
    resolved: bool,
) -> Result<(), PqlError> {
    validate_quant_args(index, k)?;
    if !resolved && (matches!(index, IndexMode::Quant) || normalize_variant(variant).is_some()) {
        return Err(PqlError::invalid(
            "selecting a vector quant profile (index \"quant\" or `variant`) \
             requires async preprocessing",
        ));
    }
    Ok(())
}

fn preprocess_query_async_inner<'a, 'b>(
    el: QueryElement,
    state: &'b mut AsyncPreprocessState<'a>,
) -> Pin<Box<dyn Future<Output = Result<Option<QueryElement>, PqlError>> + Send + 'b>> {
    Box::pin(async move {
        match el {
            QueryElement::And(mut op) => {
                let mut cleaned = Vec::new();
                for sub_element in op.and_ {
                    if let Some(subquery) = preprocess_query_async_inner(sub_element, state).await?
                    {
                        cleaned.push(subquery);
                    }
                }
                if cleaned.is_empty() {
                    Ok(None)
                } else if cleaned.len() == 1 {
                    Ok(Some(cleaned.remove(0)))
                } else {
                    op.and_ = cleaned;
                    Ok(Some(QueryElement::And(op)))
                }
            }
            QueryElement::Or(mut op) => {
                let mut cleaned = Vec::new();
                for sub_element in op.or_ {
                    if let Some(subquery) = preprocess_query_async_inner(sub_element, state).await?
                    {
                        cleaned.push(subquery);
                    }
                }
                if cleaned.is_empty() {
                    Ok(None)
                } else if cleaned.len() == 1 {
                    Ok(Some(cleaned.remove(0)))
                } else {
                    op.or_ = cleaned;
                    Ok(Some(QueryElement::Or(op)))
                }
            }
            QueryElement::Not(mut op) => {
                if let Some(subquery) = preprocess_query_async_inner(*op.not_, state).await? {
                    op.not_ = Box::new(subquery);
                    Ok(Some(QueryElement::Not(op)))
                } else {
                    Ok(None)
                }
            }
            QueryElement::Match(filter) => {
                Ok(filter.validate().map(|f| QueryElement::Match(Box::new(f))))
            }
            QueryElement::MatchPath(filter) => Ok(filter.validate().map(QueryElement::MatchPath)),
            QueryElement::MatchText(filter) => Ok(filter.validate().map(QueryElement::MatchText)),
            QueryElement::SemanticTextSearch(filter) => filter
                .validate_async(state)
                .await
                .map(|value| value.map(QueryElement::SemanticTextSearch)),
            QueryElement::SemanticImageSearch(filter) => filter
                .validate_async(state)
                .await
                .map(|value| value.map(QueryElement::SemanticImageSearch)),
            QueryElement::SimilarTo(filter) => filter
                .validate_async(state)
                .await
                .map(|value| value.map(QueryElement::SimilarTo)),
            QueryElement::MatchTags(filter) => Ok(filter.validate().map(QueryElement::MatchTags)),
            QueryElement::InBookmarks(filter) => {
                Ok(filter.validate().map(QueryElement::InBookmarks))
            }
            QueryElement::ProcessedBy(filter) => {
                Ok(filter.validate().map(QueryElement::ProcessedBy))
            }
            QueryElement::HasUnprocessedData(filter) => {
                Ok(filter.validate().map(QueryElement::HasUnprocessedData))
            }
            QueryElement::FailedFor(filter) => Ok(filter.validate().map(QueryElement::FailedFor)),
            QueryElement::InPinboard(filter) => Ok(filter.validate().map(QueryElement::InPinboard)),
        }
    })
}

impl Match {
    fn validate(mut self) -> Option<Self> {
        if clean_matches(&mut self.match_) {
            Some(self)
        } else {
            None
        }
    }
}

impl MatchPath {
    fn validate(mut self) -> Option<Self> {
        if self.match_path.r#match.trim().is_empty() {
            return None;
        }
        if !self.match_path.raw_fts5_match {
            self.match_path.r#match = parse_and_escape_query(&self.match_path.r#match);
        }
        Some(self)
    }
}

impl MatchText {
    fn validate(mut self) -> Option<Self> {
        if !self.match_text.filter_only && self.match_text.r#match.trim().is_empty() {
            return None;
        }
        if self.match_text.filter_only {
            self.match_text.select_snippet_as = None;
            self.sort.order_by = false;
            self.sort.select_as = None;
            self.sort.row_n = false;
            self.match_text.r#match.clear();
        }
        if !self.match_text.raw_fts5_match {
            self.match_text.r#match = parse_and_escape_query(&self.match_text.r#match);
        }
        Some(self)
    }
}

impl MatchTags {
    fn validate(mut self) -> Option<Self> {
        if self.match_tags.tags.is_empty() {
            return None;
        }
        if self.match_tags.all_setters_required && self.match_tags.setters.is_empty() {
            self.match_tags.all_setters_required = false;
        }
        Some(self)
    }
}

impl InBookmarks {
    fn validate(self) -> Option<Self> {
        if self.in_bookmarks.filter {
            Some(self)
        } else {
            None
        }
    }
}

impl InPinboard {
    fn validate(self) -> Option<Self> {
        if self.in_pinboard.filter {
            Some(self)
        } else {
            None
        }
    }
}

impl ProcessedBy {
    fn validate(self) -> Option<Self> {
        if self.processed_by.trim().is_empty() {
            None
        } else {
            Some(self)
        }
    }
}

impl FailedFor {
    fn validate(self) -> Option<Self> {
        if self.failed_for.trim().is_empty() {
            None
        } else {
            Some(self)
        }
    }
}

impl HasUnprocessedData {
    fn validate(self) -> Option<Self> {
        if self.has_data_unprocessed.setter_name.trim().is_empty() {
            return None;
        }
        if self.has_data_unprocessed.data_types.is_empty() {
            return None;
        }
        Some(self)
    }
}

impl SemanticTextSearch {
    fn validate_sync(mut self) -> Result<Option<Self>, PqlError> {
        if self.text_embeddings.query.trim().is_empty() {
            return Ok(None);
        }
        validate_quant_args_sync(
            self.text_embeddings.index,
            &self.text_embeddings.variant,
            self.text_embeddings.k,
            self.text_embeddings._quant.is_some(),
        )?;
        if self.text_embeddings._embedding.is_some() {
            return Ok(Some(self));
        }
        if self.text_embeddings.embed.is_none() {
            let embedding =
                extract_embeddings(&self.text_embeddings.query).map_err(PqlError::invalid)?;
            self.text_embeddings._embedding = Some(embedding);
            return Ok(Some(self));
        }
        Err(PqlError::invalid(
            "text_embeddings requires async preprocessing to embed the query",
        ))
    }

    async fn validate_async(
        mut self,
        state: &mut AsyncPreprocessState<'_>,
    ) -> Result<Option<Self>, PqlError> {
        if self.text_embeddings.query.trim().is_empty() {
            return Ok(None);
        }
        if self.text_embeddings._embedding.is_none() {
            if let Some(embed_args) = &self.text_embeddings.embed {
                let embedding = embed_text_query(
                    state,
                    &self.text_embeddings.query,
                    &self.text_embeddings.model,
                    embed_args,
                )
                .await?;
                self.text_embeddings._embedding = Some(embedding);
            } else {
                let embedding =
                    extract_embeddings(&self.text_embeddings.query).map_err(PqlError::invalid)?;
                self.text_embeddings._embedding = Some(embedding);
            }
        }
        self.text_embeddings._quant = resolve_vector_quant(
            state,
            self.text_embeddings.index,
            &self.text_embeddings.variant,
            self.text_embeddings.k,
            &self.text_embeddings.model,
            false,
            self.text_embeddings._embedding.as_deref(),
        )
        .await?;
        Ok(Some(self))
    }
}

impl SemanticImageSearch {
    fn validate_sync(mut self) -> Result<Option<Self>, PqlError> {
        if self.image_embeddings.query.trim().is_empty() {
            return Ok(None);
        }
        validate_quant_args_sync(
            self.image_embeddings.index,
            &self.image_embeddings.variant,
            self.image_embeddings.k,
            self.image_embeddings._quant.is_some(),
        )?;
        if self.image_embeddings._embedding.is_none() {
            if self.image_embeddings.embed.is_none() {
                let embedding =
                    extract_embeddings(&self.image_embeddings.query).map_err(PqlError::invalid)?;
                self.image_embeddings._embedding = Some(embedding);
            } else {
                return Err(PqlError::invalid(
                    "image_embeddings requires async preprocessing to embed the query",
                ));
            }
        }
        if self.image_embeddings._distance_func_override.is_none() {
            // Only async preprocessing can look up the model's distance function;
            // silently falling back to cosine would rank results with the wrong
            // metric for L2 models.
            return Err(PqlError::invalid(
                "image_embeddings requires async preprocessing to apply distance function overrides",
            ));
        }
        if !self.image_embeddings.clip_xmodal && self.image_embeddings.src_text.is_some() {
            self.image_embeddings.src_text = None;
        }
        Ok(Some(self))
    }

    async fn validate_async(
        mut self,
        state: &mut AsyncPreprocessState<'_>,
    ) -> Result<Option<Self>, PqlError> {
        if self.image_embeddings.query.trim().is_empty() {
            return Ok(None);
        }
        if self.image_embeddings._embedding.is_none() {
            if let Some(embed_args) = &self.image_embeddings.embed {
                let embedding = embed_image_query(
                    state,
                    &self.image_embeddings.query,
                    &self.image_embeddings.model,
                    embed_args,
                )
                .await?;
                self.image_embeddings._embedding = Some(embedding);
            } else {
                let embedding =
                    extract_embeddings(&self.image_embeddings.query).map_err(PqlError::invalid)?;
                self.image_embeddings._embedding = Some(embedding);
            }
        }

        self.image_embeddings._distance_func_override =
            get_distance_func_override(state, &self.image_embeddings.model).await?;

        if !self.image_embeddings.clip_xmodal && self.image_embeddings.src_text.is_some() {
            self.image_embeddings.src_text = None;
        }
        self.image_embeddings._quant = resolve_vector_quant(
            state,
            self.image_embeddings.index,
            &self.image_embeddings.variant,
            self.image_embeddings.k,
            &self.image_embeddings.model,
            self.image_embeddings.clip_xmodal,
            self.image_embeddings._embedding.as_deref(),
        )
        .await?;
        Ok(Some(self))
    }
}

impl SimilarTo {
    fn validate_sync(self) -> Result<Option<Self>, PqlError> {
        if self.similar_to.target.trim().is_empty() {
            return Ok(None);
        }
        if self.similar_to.model.trim().is_empty() {
            return Ok(None);
        }
        validate_quant_args_sync(
            self.similar_to.index,
            &self.similar_to.variant,
            self.similar_to.k,
            self.similar_to._quant.is_some(),
        )?;
        if self.similar_to.force_distance_function.unwrap_or(false) {
            return Ok(Some(self));
        }
        Err(PqlError::invalid(
            "similar_to requires async preprocessing to apply distance function overrides",
        ))
    }

    async fn validate_async(
        mut self,
        state: &mut AsyncPreprocessState<'_>,
    ) -> Result<Option<Self>, PqlError> {
        if self.similar_to.target.trim().is_empty() {
            return Ok(None);
        }
        if self.similar_to.model.trim().is_empty() {
            return Ok(None);
        }
        if !self.similar_to.force_distance_function.unwrap_or(false)
            && let Some(override_fn) =
                get_distance_func_override(state, &self.similar_to.model).await?
        {
            self.similar_to.distance_function = override_fn;
        }
        self.similar_to._quant = resolve_vector_quant(
            state,
            self.similar_to.index,
            &self.similar_to.variant,
            self.similar_to.k,
            &self.similar_to.model,
            self.similar_to.clip_xmodal,
            None,
        )
        .await?;
        Ok(Some(self))
    }
}

async fn embed_text_query(
    state: &AsyncPreprocessState<'_>,
    query: &str,
    model: &str,
    embed: &EmbedArgs,
) -> Result<Vec<u8>, PqlError> {
    let key = EmbeddingCacheKey {
        model: model.to_string(),
        kind: EmbeddingKind::Text,
        query: query.to_string(),
    };
    cached_embedding_or_fetch(key, state.embedding_cache_size, async {
        let inputs = [InferenceInput::new(
            serde_json::json!({"text": query, "task": "s2s"}),
            None,
        )];
        let output = state
            .inference
            .predict(
                model,
                &embed.cache_key,
                embed.lru_size,
                embed.ttl_seconds,
                // Search-time embeds have no batch-size opinion: let the
                // server merge them freely (its own default cap applies).
                None,
                // No prewarm opinion either (absent = true): search-driven
                // loads are exactly what the warm pool exists for.
                None,
                None,
                &inputs,
            )
            .await
            .map_err(|err| inference_error("inference embed error", err))?;
        embedding_from_predict(output)
    })
    .await
}

async fn embed_image_query(
    state: &AsyncPreprocessState<'_>,
    query: &str,
    model: &str,
    embed: &EmbedArgs,
) -> Result<Vec<u8>, PqlError> {
    let key = EmbeddingCacheKey {
        model: model.to_string(),
        kind: EmbeddingKind::Image,
        query: query.to_string(),
    };
    cached_embedding_or_fetch(key, state.embedding_cache_size, async {
        let inputs = [InferenceInput::new(
            serde_json::json!({"text": query}),
            None,
        )];
        let output = state
            .inference
            .predict(
                model,
                &embed.cache_key,
                embed.lru_size,
                embed.ttl_seconds,
                // Search-time embeds have no batch-size opinion: let the
                // server merge them freely (its own default cap applies).
                None,
                // No prewarm opinion either (absent = true): search-driven
                // loads are exactly what the warm pool exists for.
                None,
                None,
                &inputs,
            )
            .await
            .map_err(|err| inference_error("inference embed error", err))?;
        embedding_from_predict(output)
    })
    .await
}

fn inference_error(context: &'static str, err: anyhow::Error) -> PqlError {
    warn!(error = %format_args!("{err:#}"), "{context}");
    PqlError {
        message: context.to_owned(),
        upstream: UpstreamFailure::classify(&err),
        server: inference_failure(&err).and_then(ServerFailure::of),
    }
}

/// A search-time embed is a single input: a typed error slot on it means the
/// model rejected the query itself, so there is no embedding to be had. It is
/// surfaced like every other embed failure (never persisted anywhere — the
/// ledger is about indexed media, not queries).
fn embedding_from_predict(response: PredictResponse) -> Result<Vec<u8>, PqlError> {
    if let Some(error) = response.errors.first() {
        warn!(
            class = error.class.as_str(),
            "inference rejected the embed input: {}", error.message
        );
        return Err(PqlError::invalid("inference embed error"));
    }
    match response.outputs {
        PredictOutput::Binary(values) => {
            let first = values
                .first()
                .ok_or_else(|| PqlError::invalid("inference output missing"))?;
            embedding_from_npy_bytes(first).map_err(PqlError::invalid)
        }
        PredictOutput::Json(values) => {
            let first = values
                .first()
                .ok_or_else(|| PqlError::invalid("inference output missing"))?;
            embedding_from_json_value(first)
        }
    }
}

fn embedding_from_json_value(value: &Value) -> Result<Vec<u8>, PqlError> {
    if let Some(obj) = value.as_object() {
        if let Some(Value::String(kind)) = obj.get("__type__")
            && kind == "base64"
        {
            let content = obj
                .get("content")
                .and_then(|value| value.as_str())
                .ok_or_else(|| PqlError::invalid("base64 output missing content"))?;
            let decoded = general_purpose::STANDARD
                .decode(content.as_bytes())
                .map_err(|err| PqlError::invalid(format!("invalid base64 output: {err}")))?;
            return embedding_from_npy_bytes(&decoded).map_err(PqlError::invalid);
        }
        if let Some(Value::Array(array)) = obj.get("embedding") {
            return embedding_from_json_array(array);
        }
    }
    if let Some(array) = value.as_array() {
        if array.is_empty() {
            return Err(PqlError::invalid("inference output embedding is empty"));
        }
        if let Some(first) = array.first()
            && let Some(nested) = first.as_array()
        {
            return embedding_from_json_array(nested);
        }
        return embedding_from_json_array(array);
    }
    Err(PqlError::invalid(
        "unsupported inference JSON output for embedding",
    ))
}

fn embedding_from_json_array(values: &[Value]) -> Result<Vec<u8>, PqlError> {
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        let num = value
            .as_f64()
            .ok_or_else(|| PqlError::invalid("inference embedding JSON must be numeric"))?;
        out.push(num as f32);
    }
    Ok(serialize_f32(&out))
}

async fn get_distance_func_override(
    state: &mut AsyncPreprocessState<'_>,
    model_name: &str,
) -> Result<Option<DistanceFunction>, PqlError> {
    let metadata = state.metadata().await?;
    parse_distance_func_override(metadata, model_name)
}

fn parse_distance_func_override(
    metadata: &Value,
    model_name: &str,
) -> Result<Option<DistanceFunction>, PqlError> {
    let (group_name, inference_id) = model_name
        .split_once('/')
        .ok_or_else(|| PqlError::invalid(format!("invalid model name: {model_name}")))?;

    let group = metadata
        .get(group_name)
        .ok_or_else(|| PqlError::invalid(format!("group does not exist: {group_name}")))?;
    let inference_ids = group
        .get("inference_ids")
        .and_then(|value| value.as_object())
        .ok_or_else(|| PqlError::invalid("inference metadata missing inference_ids"))?;
    let group_metadata = group
        .get("group_metadata")
        .and_then(|value| value.as_object());
    let inference_metadata = inference_ids
        .get(inference_id)
        .and_then(|value| value.as_object())
        .ok_or_else(|| {
            PqlError::invalid(format!(
                "inference id does not exist: {group_name}/{inference_id}"
            ))
        })?;

    let distance_value = inference_metadata
        .get("distance_func")
        .or_else(|| group_metadata.and_then(|value| value.get("distance_func")));

    let value = match distance_value {
        None => return Ok(None),
        Some(Value::Null) => return Ok(None),
        Some(Value::String(value)) => value.as_str(),
        Some(other) => {
            return Err(PqlError::invalid(format!(
                "Invalid `distance_func` value for {model_name}: {other}. Must be one of: null, 'L2', 'cosine'"
            )));
        }
    };

    let override_fn = DistanceFunction::from_override(value).ok_or_else(|| {
        PqlError::invalid(format!(
            "Invalid `distance_func` value for {model_name}: {value}. Must be one of: null, 'L2', 'cosine'"
        ))
    })?;
    Ok(Some(override_fn))
}

fn clean_matches(matches: &mut Matches) -> bool {
    match matches {
        Matches::Ops(ops) => clean_match_ops(ops),
        Matches::And(and_ops) => clean_match_and(and_ops),
        Matches::Or(or_ops) => clean_match_or(or_ops),
        Matches::Not(not_ops) => clean_match_ops(&mut not_ops.not_),
    }
}

fn clean_match_and(and_ops: &mut MatchAnd) -> bool {
    let mut cleaned = Vec::new();
    for mut op in std::mem::take(&mut and_ops.and_) {
        if clean_match_ops(&mut op) {
            cleaned.push(op);
        }
    }
    and_ops.and_ = cleaned;
    !and_ops.and_.is_empty()
}

fn clean_match_or(or_ops: &mut MatchOr) -> bool {
    let mut cleaned = Vec::new();
    for mut op in std::mem::take(&mut or_ops.or_) {
        if clean_match_ops(&mut op) {
            cleaned.push(op);
        }
    }
    or_ops.or_ = cleaned;
    !or_ops.or_.is_empty()
}

fn clean_match_ops(ops: &mut MatchOps) -> bool {
    let mut has_valid = false;

    if let Some(value) = ops.eq.as_ref() {
        if value.is_empty() {
            ops.eq = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.neq.as_ref() {
        if value.is_empty() {
            ops.neq = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.in_.as_ref() {
        if value.is_empty() {
            ops.in_ = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.nin.as_ref() {
        if value.is_empty() {
            ops.nin = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.gt.as_ref() {
        if value.is_empty() {
            ops.gt = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.gte.as_ref() {
        if value.is_empty() {
            ops.gte = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.lt.as_ref() {
        if value.is_empty() {
            ops.lt = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.lte.as_ref() {
        if value.is_empty() {
            ops.lte = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.startswith.as_ref() {
        if value.is_empty() {
            ops.startswith = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.not_startswith.as_ref() {
        if value.is_empty() {
            ops.not_startswith = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.endswith.as_ref() {
        if value.is_empty() {
            ops.endswith = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.not_endswith.as_ref() {
        if value.is_empty() {
            ops.not_endswith = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.contains.as_ref() {
        if value.is_empty() {
            ops.contains = None;
        } else {
            has_valid = true;
        }
    }
    if let Some(value) = ops.not_contains.as_ref() {
        if value.is_empty() {
            ops.not_contains = None;
        } else {
            has_valid = true;
        }
    }

    has_valid
}

impl MatchValue {
    fn is_empty(&self) -> bool {
        self.file_id.is_none()
            && self.item_id.is_none()
            && self.path.is_none()
            && self.filename.is_none()
            && self.sha256.is_none()
            && self.last_modified.is_none()
            && self.r#type.is_none()
            && self.size.is_none()
            && self.width.is_none()
            && self.height.is_none()
            && self.duration.is_none()
            && self.time_added.is_none()
            && self.md5.is_none()
            && self.audio_tracks.is_none()
            && self.video_tracks.is_none()
            && self.subtitle_tracks.is_none()
            && self.blurhash.is_none()
            && self.outro_kind.is_none()
            && self.content_end_ms.is_none()
            && self.video_codec.is_none()
            && self.audio_codec.is_none()
            && self.data_id.is_none()
            && self.language.is_none()
            && self.language_confidence.is_none()
            && self.text.is_none()
            && self.confidence.is_none()
            && self.text_length.is_none()
            && self.job_id.is_none()
            && self.setter_id.is_none()
            && self.setter_name.is_none()
            && self.data_index.is_none()
            && self.source_id.is_none()
    }
}

impl MatchValues {
    fn is_empty(&self) -> bool {
        self.file_id.is_none()
            && self.item_id.is_none()
            && self.path.is_none()
            && self.filename.is_none()
            && self.sha256.is_none()
            && self.last_modified.is_none()
            && self.r#type.is_none()
            && self.size.is_none()
            && self.width.is_none()
            && self.height.is_none()
            && self.duration.is_none()
            && self.time_added.is_none()
            && self.md5.is_none()
            && self.audio_tracks.is_none()
            && self.video_tracks.is_none()
            && self.subtitle_tracks.is_none()
            && self.blurhash.is_none()
            && self.outro_kind.is_none()
            && self.content_end_ms.is_none()
            && self.video_codec.is_none()
            && self.audio_codec.is_none()
            && self.data_id.is_none()
            && self.language.is_none()
            && self.language_confidence.is_none()
            && self.text.is_none()
            && self.confidence.is_none()
            && self.text_length.is_none()
            && self.job_id.is_none()
            && self.setter_id.is_none()
            && self.setter_name.is_none()
            && self.data_index.is_none()
            && self.source_id.is_none()
    }
}

#[cfg(test)]
mod quant_policy_tests {
    use super::{IndexMode, normalize_variant, quant_requested};

    // The release policy since the int8 remap: a bare `auto` asks for the
    // default profile. It is only safe because the resolution is non-strict
    // (see `strict` below) — `auto` never turns an unready profile into an
    // error, it searches exact.
    #[test]
    fn bare_auto_requests_quants() {
        assert!(quant_requested(IndexMode::Auto, &None));
        assert!(quant_requested(IndexMode::Auto, &Some(String::new())));
        assert!(quant_requested(IndexMode::Auto, &Some("   ".to_string())));
        assert!(quant_requested(IndexMode::Auto, &Some("plain".to_string())));
        assert!(quant_requested(IndexMode::Quant, &None));
        assert!(quant_requested(
            IndexMode::Quant,
            &Some("plain".to_string())
        ));
    }

    // `exact` is the one mode that never consults a profile, whatever the
    // variant says.
    #[test]
    fn exact_never_requests_quants() {
        assert!(!quant_requested(IndexMode::Exact, &None));
        assert!(!quant_requested(
            IndexMode::Exact,
            &Some("plain".to_string())
        ));
    }

    // Strictness (the `strict` flag in `resolve_vector_quant`) is what keeps
    // bare `auto` a fallback and a named profile an opt-in. Pinned here as a
    // truth table over its two inputs.
    #[test]
    fn strictness_follows_mode_and_named_variant() {
        let strict = |index, variant: Option<&str>| {
            let variant = variant.map(str::to_string);
            index == IndexMode::Quant || normalize_variant(&variant).is_some()
        };
        assert!(!strict(IndexMode::Auto, None), "bare auto falls back");
        assert!(!strict(IndexMode::Auto, Some("  ")), "blank is unset");
        assert!(strict(IndexMode::Auto, Some("plain")), "named is opt-in");
        assert!(strict(IndexMode::Quant, None), "quant demands a profile");
    }
}

#[cfg(test)]
mod inference_error_tests {
    use super::{PqlError, inference_error};
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    // A search whose embed never reached the server answers with the
    // upstream status and message; any other embed failure stays a 400.
    #[test]
    fn an_upstream_failure_keeps_its_status_and_message() {
        let refused = anyhow::Error::new(crate::inferio_client::InferenceFailure::parse(
            reqwest::StatusCode::FORBIDDEN,
            None,
            "",
        ));
        let error =
            inference_error("inference embed error", refused).into_api_error("http://gpu:7777");
        assert!(
            error
                .detail()
                .starts_with("The inference server at http://gpu:7777 refused the request (403)"),
            "{}",
            error.detail()
        );
        assert_eq!(error.into_response().status(), StatusCode::BAD_GATEWAY);

        let other = anyhow::anyhow!("inference request failed (500): boom");
        let error =
            inference_error("inference embed error", other).into_api_error("http://gpu:7777");
        assert_eq!(error.detail(), "inference embed error");
        assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);

        let error = PqlError::invalid("bad query").into_api_error("http://gpu:7777");
        assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
    }

    /// An embed the server failed during an outage is the server's failure,
    /// not a bad query (WP4-4a): 5xx and no response name the server with the
    /// status and a known kind, and never the body's text; a query the
    /// server rejected stays a 400.
    #[test]
    fn a_failed_embed_is_an_upstream_status_and_a_rejected_one_stays_400() {
        use crate::inferio_client::{InferenceFailure, TransportPhase};
        let typed = |status: u16, body: &str| {
            anyhow::Error::new(InferenceFailure::parse(
                reqwest::StatusCode::from_u16(status).unwrap(),
                None,
                body,
            ))
        };
        let url = "http://gpu:7777";
        let cases = [
            (
                typed(
                    500,
                    r#"{"detail":{"kind":"worker_died","message":"SECRET"}}"#,
                ),
                StatusCode::BAD_GATEWAY,
                Some("HTTP 500, worker_died"),
            ),
            (
                typed(
                    503,
                    r#"{"detail":{"kind":"load_cooldown","message":"SECRET"}}"#,
                ),
                StatusCode::SERVICE_UNAVAILABLE,
                Some("HTTP 503, load_cooldown"),
            ),
            (
                typed(500, r#"{"detail":{"kind":"SECRET","message":"SECRET"}}"#),
                StatusCode::BAD_GATEWAY,
                Some("HTTP 500"),
            ),
            (
                typed(502, "<html>SECRET</html>"),
                StatusCode::BAD_GATEWAY,
                Some("HTTP 502"),
            ),
            (
                typed(504, ""),
                StatusCode::GATEWAY_TIMEOUT,
                Some("HTTP 504, gateway_timeout"),
            ),
            (
                typed(429, "SECRET"),
                StatusCode::SERVICE_UNAVAILABLE,
                Some("HTTP 429"),
            ),
            (
                anyhow::Error::new(InferenceFailure::transport(
                    TransportPhase::Body,
                    "body",
                    "SECRET".to_owned(),
                )),
                StatusCode::BAD_GATEWAY,
                Some("no response, transport"),
            ),
            (typed(400, "SECRET"), StatusCode::BAD_REQUEST, None),
            (typed(404, "SECRET"), StatusCode::BAD_REQUEST, None),
            (typed(422, "SECRET"), StatusCode::BAD_REQUEST, None),
        ];
        for (err, status, what) in cases {
            let label = format!("{err:#}");
            let error = inference_error("inference embed error", err.context("predict"))
                .into_api_error(url);
            let expected = match what {
                Some(what) => format!(
                    "The inference server at {url} failed the embed request ({what}); see its log"
                ),
                None => "inference embed error".to_owned(),
            };
            assert_eq!(error.detail(), expected, "{label}");
            assert!(!error.detail().contains("SECRET"), "{label}");
            assert_eq!(error.into_response().status(), status, "{label}");
        }
    }

    /// The same through the entry point, against a server that answers every
    /// predict with a typed 503 or 500.
    #[tokio::test]
    async fn an_embed_during_an_outage_is_a_5xx_from_the_entry_point() {
        use axum::Router;
        for (status, kind, expected) in [
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "load_cooldown",
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "worker_died",
                StatusCode::BAD_GATEWAY,
            ),
        ] {
            let app = Router::new().fallback(move || async move {
                (
                    status,
                    axum::Json(serde_json::json!({"detail": {"kind": kind, "message": "x"}})),
                )
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            let client =
                crate::inferio_client::InferenceApiClient::new_with_metadata_cache(&url, false)
                    .unwrap();
            let query: super::QueryElement = serde_json::from_value(serde_json::json!({
                "text_embeddings": { "query": "hello", "model": "textembed/test" }
            }))
            .unwrap();
            let error = super::preprocess_query_async(query, &client, 0, None)
                .await
                .unwrap_err();
            assert!(
                error.detail().starts_with(&format!(
                    "The inference server at {url} failed the embed request (HTTP {}, {kind})",
                    status.as_u16()
                )),
                "{}",
                error.detail()
            );
            assert_eq!(error.into_response().status(), expected);
        }
    }

    // The entry point search and extraction jobs call: a semantic query
    // against a server that refuses everything is a 502 naming that server.
    #[tokio::test]
    async fn a_refused_embed_is_a_502_from_the_entry_point() {
        use axum::Router;
        let app = Router::new().fallback(|| async { StatusCode::FORBIDDEN });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client =
            crate::inferio_client::InferenceApiClient::new_with_metadata_cache(&url, false)
                .unwrap();
        let query: super::QueryElement = serde_json::from_value(serde_json::json!({
            "text_embeddings": { "query": "hello", "model": "textembed/test" }
        }))
        .unwrap();
        let error = super::preprocess_query_async(query, &client, 0, None)
            .await
            .unwrap_err();
        assert!(
            error.detail().starts_with(&format!(
                "The inference server at {url} refused the request (403)"
            )),
            "{}",
            error.detail()
        );
        assert_eq!(error.into_response().status(), StatusCode::BAD_GATEWAY);
    }
}
