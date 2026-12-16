use axum::{
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use futures_util::StreamExt;
use http_content_range::ContentRange;
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;
use tower_http::services::ServeFile;

use crate::{
    cache::{CacheLease, CacheStore, CachedObject},
    db::registry_route,
    error::{ApiResult, AppError},
    registry_routes::RepositoryMode,
    resource_budget::{BudgetedBytes, MemoryLease, StreamMemoryBudget},
    state::AppState,
};

const STREAM_READ_BYTES: usize = 64 * 1024;
const SEQUENTIAL_STREAM_MEMORY_BYTES: u64 = 1024 * 1024;

pub async fn handle(State(state): State<AppState>, request: Request) -> Response {
    let count_traffic = request.uri().path().starts_with("/v2");
    let traffic = state.traffic.clone();
    if count_traffic {
        traffic.record_request();
    }
    let response = match handle_inner(state, request).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    };
    if count_traffic {
        traffic.track_response(response)
    } else {
        response
    }
}

async fn handle_inner(state: AppState, request: Request) -> ApiResult<Response> {
    if crate::helpers::is_helper_path(request.uri().path()) {
        return crate::helpers::serve(&state, request).await;
    }
    if !request.uri().path().starts_with("/v2") {
        return match crate::domainfold::proxy_if_mapping(&state, request).await? {
            Ok(response) => Ok(response),
            Err(_) => Err(AppError::not_found("route")),
        };
    }
    // Docker Engine probes this endpoint before using a registry mirror.  It
    // is a local capability check and must not depend on an upstream node;
    // otherwise a slow/unavailable source makes Docker fall back to a direct
    // Docker Hub connection.
    if matches!(request.uri().path(), "/v2" | "/v2/") {
        let mut response = StatusCode::OK.into_response();
        response.headers_mut().insert(
            "docker-distribution-api-version",
            header::HeaderValue::from_static("registry/2.0"),
        );
        return Ok(response);
    }
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        return Ok((
            StatusCode::METHOD_NOT_ALLOWED,
            "pull-through proxy is read-only",
        )
            .into_response());
    }
    let path = request.uri().path().to_owned();
    // tag 语法允许 `v1..2`，所以只拒绝恰好等于 `..` 的路径段。
    if path.len() > 4096
        || !path.starts_with("/v2")
        || path.split(['/', '?']).any(|segment| segment == "..")
    {
        return Err(AppError::bad_request("invalid Registry path"));
    }

    let host = request_host(request.uri(), request.headers());
    let resolved = route_registry_path(&state, request.uri(), host.as_deref()).await?;
    let upstream_path = resolved.upstream_path;
    let registry_route_id = resolved.route.id;
    let nodes = state
        .nodes
        .enabled_registry_nodes(registry_route_id)
        .await?;
    if nodes.is_empty() {
        return Err(AppError::unavailable(
            "resolved Registry route has no enabled nodes",
        ));
    }
    if resolved.is_blob {
        let blob_path = upstream_path
            .split_once('?')
            .map_or(upstream_path.as_str(), |(path, _)| path);
        let digest = blob_path
            .rsplit_once("/blobs/")
            .map(|(_, digest)| digest)
            .ok_or_else(|| AppError::bad_request("invalid Blob path"))?;
        if !valid_sha256_digest(digest) {
            return Err(AppError::bad_request("invalid Blob digest"));
        }
        if request.method() == Method::HEAD {
            let key = state
                .cache
                .request_key(
                    &registry_route_id.to_string(),
                    &upstream_path,
                    request
                        .headers()
                        .get(header::AUTHORIZATION)
                        .and_then(|value| value.to_str().ok()),
                    nodes.iter().all(|node| {
                        node.node.auth_mode == "none" && node.node.auth_secret_enc.is_none()
                    }),
                )
                .await;
            if let Some(object) = state.cache.get_for_head_request(&key).await? {
                return serve_cached(&state.cache, object, request, Instant::now(), true).await;
            }
        } else {
            // Keep the verified/cache-aware path for normal-sized blobs. If
            // it cannot produce a response promptly (large/slow layers),
            // switch to a streaming retry so Docker receives headers quickly.
            let request_started = Instant::now();
            let stream_fallback_timeout = state.scheduler.stream_fallback_timeout().await;
            match tokio::time::timeout(
                stream_fallback_timeout,
                state.scheduler.fetch_blob(
                    &upstream_path,
                    request.headers(),
                    Some(digest),
                    nodes.clone(),
                ),
            )
            .await
            {
                Ok(result) => {
                    let result = result?;
                    return serve_cached(
                        &state.cache,
                        result.object,
                        request,
                        request_started,
                        result.cache_hit,
                    )
                    .await;
                }
                Err(_) => {
                    return stream_blob(
                        &state,
                        &upstream_path,
                        request.headers().clone(),
                        Some(digest),
                        nodes,
                        request_started,
                    )
                    .await;
                }
            }
        }
    }
    let method = request.method().clone();
    let mut headers = request.headers().clone();
    // 客户端没声明 OCI 能力时，由代理补齐 Accept，否则只提供 OCI 的上游会直接 404。
    let media_fallback =
        state.config.media_type_fallback && !crate::media_fallback::client_supports_oci(&headers);
    if media_fallback {
        crate::media_fallback::upgrade_accept(&mut headers);
    }
    // 补 Accept 只影响上游返回哪种表示，字节不变；改写响应体则会让字节不再等于
    // 请求的 digest。所以按 digest 取 manifest 的请求逐字节透传，客户端的内容
    // 寻址校验才不会失败。
    let rewrite_manifest = media_fallback && !manifest_reference_is_digest(&upstream_path);
    let pull_subject = (matches!(method, Method::GET | Method::HEAD)
        && state.runtime_flags.pull_logging_enabled())
    .then(|| manifest_pull_subject(&upstream_path))
    .flatten();
    let mut response = proxy_passthrough(&state, method, upstream_path, headers, nodes).await?;
    if let Some((repository, reference)) = pull_subject
        && response.status().is_success()
    {
        let resolved_digest = response
            .headers()
            .get("docker-content-digest")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let event = crate::db::pull_event::Model {
            id: uuid::Uuid::new_v4(),
            registry_route_id,
            repository,
            reference,
            resolved_digest,
            status_code: i32::from(response.status().as_u16()),
            created_at: chrono::Utc::now(),
        };
        if let Err(error) = crate::db::insert_pull_event(&state.db, event).await {
            tracing::warn!(?error, "failed to record image pull event");
        } else {
            let cutoff = chrono::Utc::now()
                - chrono::Duration::days(state.runtime_flags.pull_log_retention_days() as i64);
            if let Err(error) = crate::db::prune_pull_events(
                &state.db,
                cutoff,
                state.runtime_flags.pull_log_max_entries(),
            )
            .await
            {
                tracing::warn!(?error, "failed to prune image pull events");
            }
        }
    }
    if rewrite_manifest && response.status().is_success() {
        response = crate::media_fallback::downgrade_response(response).await;
    }
    Ok(response)
}

fn manifest_pull_subject(path: &str) -> Option<(String, String)> {
    let path = path.split('?').next()?;
    let path = path.strip_prefix("/v2/")?;
    let (repository, reference) = path.rsplit_once("/manifests/")?;
    if repository.is_empty()
        || reference.is_empty()
        || repository.len() > 1024
        || reference.len() > 256
        || valid_sha256_digest(reference)
    {
        return None;
    }
    Some((repository.to_owned(), reference.to_owned()))
}

async fn stream_blob(
    state: &AppState,
    path: &str,
    headers: HeaderMap,
    expected_digest: Option<&str>,
    nodes: Vec<crate::nodes::NodeView>,
    request_started: Instant,
) -> ApiResult<Response> {
    let nodes = state.scheduler.ordered_stream_nodes(&nodes, path).await;
    if nodes.is_empty() {
        return Err(AppError::unavailable(
            "no enabled Registry nodes are available for Blob streaming",
        ));
    }
    let cache = state.cache.clone();
    let metrics = cache.metrics();
    let key = cache
        .request_key(
            &nodes[0].route.id.to_string(),
            path,
            headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok()),
            nodes
                .iter()
                .all(|node| node.node.auth_mode == "none" && node.node.auth_secret_enc.is_none()),
        )
        .await;
    if let Some(object) = cache.get(&key).await? {
        return serve_cached(
            &cache,
            object,
            cached_get_request(path, &headers)?,
            request_started,
            false,
        )
        .await;
    }
    // Acquire the per-Blob lease before opening an upstream connection.  A
    // second request for the same uncached Blob now waits for the first relay,
    // then rechecks the index instead of duplicating the entire transfer.
    let lease = cache.lock(&key).await?;
    if let Some(object) = cache.get(&key).await? {
        drop(lease);
        return serve_cached(
            &cache,
            object,
            cached_get_request(path, &headers)?,
            request_started,
            false,
        )
        .await;
    }
    let memory_budget = state.scheduler.stream_memory_budget();
    let client_idle_timeout = state.upstream.timeout().await;
    let sequential_memory = tokio::time::timeout(
        client_idle_timeout,
        memory_budget.acquire(SEQUENTIAL_STREAM_MEMORY_BYTES),
    )
    .await
    .map_err(|_| AppError::Upstream("stream byte capacity remained unavailable".into()))??;
    let mut last_error = None;
    let mut attempted_nodes = std::collections::HashSet::new();
    loop {
        let capacity_changed = state.scheduler.capacity_changed();
        for (node_index, node) in nodes.iter().enumerate() {
            if attempted_nodes.contains(&node.node.id) {
                continue;
            }
            let Some(node_lease) = state
                .scheduler
                .try_acquire(node.node.id, node.max_concurrency)
            else {
                continue;
            };
            attempted_nodes.insert(node.node.id);
            let started = std::time::Instant::now();
            let upstream = match state
                .upstream
                .send(
                    node,
                    Method::GET,
                    path,
                    &headers,
                    crate::upstream::RangeMode::ForwardClient,
                )
                .await
            {
                Ok(response) if response.status().is_success() => {
                    state
                        .scheduler
                        .observe_node(node.node.id, 0, started.elapsed(), true);
                    response
                }
                Ok(response) => {
                    if response.status() != StatusCode::NOT_FOUND {
                        state
                            .scheduler
                            .observe_node(node.node.id, 0, started.elapsed(), false);
                        state
                            .nodes
                            .record_transfer(node.node.id, 0, started.elapsed(), false)
                            .await;
                    }
                    last_error = Some(AppError::Upstream(format!(
                        "{} returned {}",
                        node.node.name,
                        response.status()
                    )));
                    continue;
                }
                Err(error) => {
                    state
                        .scheduler
                        .observe_node(node.node.id, 0, started.elapsed(), false);
                    state
                        .nodes
                        .record_transfer(node.node.id, 0, started.elapsed(), false)
                        .await;
                    last_error = Some(error);
                    continue;
                }
            };

            let status = upstream.status();
            let response_headers = upstream.headers().clone();
            let Some(window) = stream_window(&upstream) else {
                let media_type = response_headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or("application/octet-stream")
                    .to_owned();
                return stream_unknown_blob(UnknownBlobRelay {
                    cache,
                    key,
                    media_type,
                    expected_digest: expected_digest.map(str::to_owned),
                    node: node.clone(),
                    scheduler: state.scheduler.clone(),
                    node_service: state.nodes.clone(),
                    response: upstream,
                    _lease: lease,
                    _node_lease: node_lease,
                    client_idle_timeout,
                    request_started,
                    metrics: metrics.clone(),
                    sequential_memory,
                })
                .await;
            };
            let stream_config = state
                .scheduler
                .stream_download_config(
                    window.total,
                    nodes
                        .iter()
                        .map(|node| usize::from(node.max_concurrency))
                        .sum(),
                )
                .await;
            let parallel = (stream_config.concurrency > 1
                && window.start == 0
                && window.end.checked_add(1) == Some(window.total)
                && window.total >= stream_config.parallel_threshold
                && response_headers
                    .get(header::ACCEPT_RANGES)
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(|value| value.eq_ignore_ascii_case("bytes")))
            .then_some(stream_config);
            if parallel.is_some() {
                state
                    .scheduler
                    .record_parallel_blob(stream_config.chunk_size);
            }
            let media_type = response_headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream")
                .to_owned();
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<BudgetedBytes, std::io::Error>>(8);
            let expected = expected_digest.map(str::to_owned);
            let relay = StreamRelay {
                upstream: state.upstream.clone(),
                nodes: nodes.clone(),
                current_node: node_index,
                response: upstream,
                node_lease,
                client_idle_timeout,
                path: path.to_owned(),
                headers,
                window,
                cache,
                key,
                media_type,
                expected_digest: expected,
                _lease: lease,
                node_service: state.nodes.clone(),
                parallel,
                scheduler: state.scheduler.clone(),
                range_failures: std::sync::Arc::new(DashMap::new()),
                metrics: metrics.clone(),
                memory_budget,
                sequential_memory,
            };
            let (complete_tx, complete_rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let _ = complete_tx.send(relay_stream_blob(relay, tx).await);
            });

            let body = track_body(
                relay_body(rx, complete_rx),
                metrics.clone(),
                request_started,
                false,
                false,
            );
            let mut response = Response::new(body);
            *response.status_mut() = status;
            copy_response_headers(&response_headers, response.headers_mut());
            response.headers_mut().insert(
                "docker-distribution-api-version",
                header::HeaderValue::from_static("registry/2.0"),
            );
            return Ok(response);
        }
        if attempted_nodes.len() == nodes.len() {
            break;
        }
        capacity_changed.await;
    }
    Err(last_error.unwrap_or_else(|| AppError::unavailable("all upstream nodes failed")))
}

fn cached_get_request(path: &str, headers: &HeaderMap) -> ApiResult<Request> {
    let mut request = Request::builder()
        .method(Method::GET)
        .uri(path)
        .body(Body::empty())
        .map_err(AppError::internal)?;
    *request.headers_mut() = headers.clone();
    Ok(request)
}

// Completion travels separately from the bounded data queue. A stalled
// client must still see a terminal error when it resumes reading, even if
// there was no room to enqueue that error before the relay timed out.
fn relay_body(
    rx: tokio::sync::mpsc::Receiver<Result<BudgetedBytes, std::io::Error>>,
    complete: tokio::sync::oneshot::Receiver<ApiResult<()>>,
) -> Body {
    let data = futures_util::stream::unfold(rx, |mut rx| async {
        rx.recv()
            .await
            .map(|chunk| (chunk.map(BudgetedBytes::into_bytes), rx))
    });
    let terminal = futures_util::stream::once(async move {
        match complete.await {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(Err(std::io::Error::other(error.to_string()))),
            Err(error) => Some(Err(std::io::Error::other(error.to_string()))),
        }
    })
    .filter_map(std::future::ready);
    Body::from_stream(data.chain(terminal))
}

// A downstream consumer must not retain scarce upstream slots forever.
// Reuse the configured upstream timeout as the per-send idle budget.
async fn send_relay_chunk(
    tx: &tokio::sync::mpsc::Sender<Result<BudgetedBytes, std::io::Error>>,
    chunk: Result<BudgetedBytes, std::io::Error>,
    idle_timeout: std::time::Duration,
) -> ApiResult<()> {
    tokio::time::timeout(idle_timeout, tx.send(chunk))
        .await
        .map_err(|_| AppError::Upstream("client stopped reading Blob stream".into()))?
        .map_err(|_| AppError::Upstream("client disconnected during Blob stream".into()))
}

async fn stream_unknown_blob(relay: UnknownBlobRelay) -> ApiResult<Response> {
    let status = relay.response.status();
    let response_headers = relay.response.headers().clone();
    let request_started = relay.request_started;
    let metrics = relay.metrics.clone();
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<BudgetedBytes, std::io::Error>>(8);
    let (complete_tx, complete_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _ = complete_tx.send(relay_unknown_blob(relay, tx).await);
    });
    let body = track_body(
        relay_body(rx, complete_rx),
        metrics,
        request_started,
        false,
        false,
    );
    let mut response = Response::new(body);
    *response.status_mut() = status;
    copy_response_headers(&response_headers, response.headers_mut());
    response.headers_mut().remove(header::CONTENT_LENGTH);
    response.headers_mut().insert(
        "docker-distribution-api-version",
        header::HeaderValue::from_static("registry/2.0"),
    );
    Ok(response)
}

async fn relay_unknown_blob(
    relay: UnknownBlobRelay,
    tx: tokio::sync::mpsc::Sender<Result<BudgetedBytes, std::io::Error>>,
) -> ApiResult<()> {
    let cancellation = tx.clone();
    tokio::select! {
        biased;
        _ = cancellation.closed() => Err(stream_disconnected()),
        result = relay_unknown_blob_inner(relay, tx) => result,
    }
}

async fn relay_unknown_blob_inner(
    relay: UnknownBlobRelay,
    tx: tokio::sync::mpsc::Sender<Result<BudgetedBytes, std::io::Error>>,
) -> ApiResult<()> {
    let UnknownBlobRelay {
        cache,
        key,
        media_type,
        expected_digest,
        node,
        scheduler,
        node_service,
        response,
        _lease,
        _node_lease,
        client_idle_timeout,
        request_started: _,
        metrics,
        sequential_memory,
    } = relay;
    let partial_dir = cache.temp_dir().join(&key);
    tokio::fs::create_dir_all(&partial_dir).await?;
    let partial = partial_dir.join("object.partial");
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&partial)
        .await?;
    let started = std::time::Instant::now();
    let mut transferred = 0_u64;
    let mut non_network_wait = Duration::ZERO;
    let no_progress_timeout = client_idle_timeout.min(Duration::from_secs(30));
    let mut progress_deadline = tokio::time::Instant::now() + no_progress_timeout;
    let mut hasher = Sha256::new();
    let mut body = bounded_response_stream(response);
    let mut node_outcome = None;
    let result = async {
        while let Some(chunk) = tokio::time::timeout_at(progress_deadline, body.next())
            .await
            .map_err(|_| {
                node_outcome = Some(false);
                stream_stalled()
            })?
        {
            let chunk = chunk.map_err(|error| {
                node_outcome = Some(false);
                AppError::Upstream(error.to_string())
            })?;
            if chunk.is_empty() {
                continue;
            }
            hasher.update(&chunk);
            let wait_started = Instant::now();
            transferred = transferred.saturating_add(chunk.len() as u64);
            metrics.record_upstream_bytes(chunk.len() as u64);
            file.write_all(&chunk).await?;
            send_relay_chunk(
                &tx,
                Ok(sequential_memory.clone().attach(chunk)),
                client_idle_timeout,
            )
            .await?;
            non_network_wait += wait_started.elapsed();
            progress_deadline = tokio::time::Instant::now() + no_progress_timeout;
        }
        let wait_started = Instant::now();
        if let Some(expected) = expected_digest.as_deref() {
            let actual = format!("sha256:{:x}", hasher.finalize());
            if actual != expected {
                // Do not replay a full-size corrupt partial on the next
                // request; it would fail the same digest check forever while
                // never giving an alternate node a chance to repair it.
                let _ = tokio::fs::remove_file(&partial).await;
                node_outcome = Some(false);
                return Err(AppError::Integrity);
            }
        }
        node_outcome = Some(true);
        file.flush().await?;
        cache
            .admit(&key, &partial, &media_type, expected_digest)
            .await?;
        non_network_wait += wait_started.elapsed();
        Ok(())
    }
    .await;
    let elapsed = started.elapsed();
    if let Some(success) = node_outcome {
        let measure_speed = result.is_ok() && measures_network_speed(elapsed, non_network_wait);
        scheduler.observe_node(
            node.node.id,
            if measure_speed { transferred } else { 0 },
            elapsed,
            success,
        );
        node_service
            .record_transfer_observation(node.node.id, transferred, elapsed, success, measure_speed)
            .await;
    }
    if result.is_ok() {
        let _ = tokio::fs::remove_dir_all(&partial_dir).await;
    } else {
        let _ = tokio::fs::remove_file(&partial).await;
    }
    result
}

#[derive(Clone, Copy)]
struct StreamWindow {
    start: u64,
    end: u64,
    total: u64,
}

struct StreamRelay {
    upstream: crate::upstream::UpstreamService,
    nodes: Vec<crate::nodes::NodeView>,
    current_node: usize,
    response: reqwest::Response,
    node_lease: crate::node_selection::NodeLease,
    client_idle_timeout: std::time::Duration,
    path: String,
    headers: HeaderMap,
    window: StreamWindow,
    cache: CacheStore,
    key: String,
    media_type: String,
    expected_digest: Option<String>,
    _lease: CacheLease,
    node_service: crate::nodes::NodeService,
    parallel: Option<crate::scheduler::StreamDownloadConfig>,
    scheduler: crate::scheduler::Scheduler,
    range_failures: std::sync::Arc<DashMap<uuid::Uuid, ()>>,
    metrics: crate::transfer_metrics::TransferMetrics,
    memory_budget: StreamMemoryBudget,
    sequential_memory: MemoryLease,
}

struct UnknownBlobRelay {
    cache: CacheStore,
    key: String,
    media_type: String,
    expected_digest: Option<String>,
    node: crate::nodes::NodeView,
    scheduler: crate::scheduler::Scheduler,
    node_service: crate::nodes::NodeService,
    response: reqwest::Response,
    _lease: CacheLease,
    _node_lease: crate::node_selection::NodeLease,
    client_idle_timeout: std::time::Duration,
    request_started: Instant,
    metrics: crate::transfer_metrics::TransferMetrics,
    sequential_memory: MemoryLease,
}

fn bounded_response_stream(
    response: reqwest::Response,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> {
    let stream = response
        .bytes_stream()
        .map(|chunk| chunk.map_err(std::io::Error::other));
    tokio_util::io::ReaderStream::with_capacity(
        tokio_util::io::StreamReader::new(stream),
        STREAM_READ_BYTES,
    )
}

struct ResumeRequest<'a> {
    upstream: &'a crate::upstream::UpstreamService,
    nodes: &'a [crate::nodes::NodeView],
    scheduler: &'a crate::scheduler::Scheduler,
    node_service: &'a crate::nodes::NodeService,
    current_node: usize,
    path: &'a str,
    headers: &'a HeaderMap,
    start: u64,
    end: u64,
    total: u64,
    progress_deadline: tokio::time::Instant,
}

fn stream_window(response: &reqwest::Response) -> Option<StreamWindow> {
    if response.status() == StatusCode::PARTIAL_CONTENT {
        let range = response
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .and_then(ContentRange::parse)?;
        let ContentRange::Bytes(range) = range else {
            return None;
        };
        let length = range
            .last_byte
            .checked_sub(range.first_byte)?
            .checked_add(1)?;
        if response.content_length() != Some(length) {
            return None;
        }
        return Some(StreamWindow {
            start: range.first_byte,
            end: range.last_byte,
            total: range.complete_length,
        });
    }
    if response.status().is_success() {
        let total = response.content_length().filter(|size| *size > 0)?;
        return Some(StreamWindow {
            start: 0,
            end: total - 1,
            total,
        });
    }
    None
}

fn remaining_window_bytes(end: u64, offset: u64) -> Option<u64> {
    end.checked_sub(offset)?.checked_add(1)
}

const MAX_RETRY_AFTER: Duration = Duration::from_secs(2);
const MAX_STALLED_RESPONSES: usize = 4;

fn stream_disconnected() -> AppError {
    AppError::Upstream("client disconnected during Blob stream".into())
}

fn stream_stalled() -> AppError {
    AppError::Upstream("Blob stream made no progress within its retry budget".into())
}

fn measures_network_speed(elapsed: Duration, non_network_wait: Duration) -> bool {
    non_network_wait < Duration::from_millis(10) || non_network_wait.saturating_mul(5) < elapsed
}

fn transient_status(status: StatusCode) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
        || status.is_server_error()
}

fn bounded_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = headers.get(header::RETRY_AFTER)?.to_str().ok()?;
    let delay = value
        .parse::<u64>()
        .map(Duration::from_secs)
        .ok()
        .or_else(|| {
            chrono::DateTime::parse_from_rfc2822(value)
                .ok()
                .map(|deadline| {
                    deadline
                        .signed_duration_since(chrono::Utc::now())
                        .to_std()
                        .unwrap_or(Duration::ZERO)
                })
        })?;
    Some(delay.min(MAX_RETRY_AFTER))
}

async fn relay_stream_blob(
    relay: StreamRelay,
    tx: tokio::sync::mpsc::Sender<Result<BudgetedBytes, std::io::Error>>,
) -> ApiResult<()> {
    let cancellation = tx.clone();
    tokio::select! {
        biased;
        _ = cancellation.closed() => Err(stream_disconnected()),
        result = relay_stream_blob_inner(relay, tx) => result,
    }
}

async fn relay_stream_blob_inner(
    relay: StreamRelay,
    tx: tokio::sync::mpsc::Sender<Result<BudgetedBytes, std::io::Error>>,
) -> ApiResult<()> {
    let StreamRelay {
        upstream,
        nodes,
        mut current_node,
        response,
        node_lease,
        client_idle_timeout,
        path,
        headers,
        window,
        cache,
        key,
        media_type,
        expected_digest,
        _lease,
        node_service,
        parallel,
        scheduler,
        range_failures,
        metrics,
        memory_budget,
        sequential_memory,
    } = relay;
    let complete_blob = window.start == 0 && window.end.checked_add(1) == Some(window.total);
    let stable_partial_dir = cache.temp_dir().join(&key);
    let temporary_range = if complete_blob {
        None
    } else {
        Some(
            tempfile::Builder::new()
                .prefix("donkey-range-")
                .tempdir_in(cache.temp_dir())?,
        )
    };
    let partial = if let Some(temporary_range) = temporary_range.as_ref() {
        temporary_range.path().join("object.partial")
    } else {
        tokio::fs::create_dir_all(&stable_partial_dir).await?;
        stable_partial_dir.join("object.partial")
    };
    let mut existing = if complete_blob {
        tokio::fs::metadata(&partial)
            .await
            .map(|metadata| metadata.len())
            .unwrap_or(0)
    } else {
        0
    };
    if existing > window.total {
        tokio::fs::remove_file(&partial).await?;
        existing = 0;
    }
    let mut hasher = Sha256::new();
    let mut offset = window.start;
    let mut response = Some((response, node_lease));
    let no_progress_timeout = client_idle_timeout.min(Duration::from_secs(30));
    let mut progress_deadline = tokio::time::Instant::now() + no_progress_timeout;
    let mut stalled_responses = 0;

    if complete_blob && existing > 0 {
        // The initial body is superseded by replay/resume. Release its slot
        // before opening a replacement (including on a single-slot node).
        response.take();
        let mut saved = tokio::fs::File::open(&partial).await?;
        let mut buffer = vec![0_u8; STREAM_READ_BYTES];
        loop {
            let read = saved.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            let chunk = Bytes::copy_from_slice(&buffer[..read]);
            hasher.update(&chunk);
            offset += read as u64;
            send_relay_chunk(
                &tx,
                Ok(sequential_memory.clone().attach(chunk)),
                client_idle_timeout,
            )
            .await?;
            progress_deadline = tokio::time::Instant::now() + no_progress_timeout;
        }
        if offset <= window.end {
            scheduler.record_resume();
            let (next_node, next_response, next_lease) = resume_stream_response(ResumeRequest {
                upstream: &upstream,
                nodes: &nodes,
                scheduler: &scheduler,
                node_service: &node_service,
                current_node,
                path: &path,
                headers: &headers,
                start: offset,
                end: window.end,
                total: window.total,
                progress_deadline,
            })
            .await?;
            current_node = next_node;
            response = Some((next_response, next_lease));
        }
    }

    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&partial)
        .await?;

    if let Some(config) = parallel
        && offset <= window.end
    {
        response.take();
        relay_parallel_ranges(ParallelRelay {
            upstream: &upstream,
            nodes: &nodes,
            node_service: &node_service,
            path: &path,
            headers: &headers,
            start: offset,
            end: window.end,
            total: window.total,
            config,
            scheduler: &scheduler,
            file: &mut file,
            hasher: &mut hasher,
            tx: &tx,
            client_idle_timeout,
            range_failures: range_failures.clone(),
            memory_budget: &memory_budget,
        })
        .await?;
        offset = window.end + 1;
    }

    while offset <= window.end {
        let (current_response, node_lease) = response
            .take()
            .ok_or_else(|| AppError::Upstream("Blob stream response is missing".into()))?;
        let started = std::time::Instant::now();
        let mut transferred = 0_u64;
        let mut non_network_wait = Duration::ZERO;
        let mut body = bounded_response_stream(current_response);
        let mut stream_error = None;
        loop {
            let next = match tokio::time::timeout_at(progress_deadline, body.next()).await {
                Ok(next) => next,
                Err(_) => {
                    stream_error = Some(stream_stalled().to_string());
                    break;
                }
            };
            let Some(chunk) = next else {
                break;
            };
            match chunk {
                Ok(chunk) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    let Some(remaining) = remaining_window_bytes(window.end, offset) else {
                        return Err(AppError::Integrity);
                    };
                    if chunk.len() as u64 > remaining {
                        return Err(AppError::Integrity);
                    }
                    if complete_blob {
                        hasher.update(&chunk);
                    }
                    let wait_started = Instant::now();
                    file.write_all(&chunk).await?;
                    offset += chunk.len() as u64;
                    transferred += chunk.len() as u64;
                    metrics.record_upstream_bytes(chunk.len() as u64);
                    send_relay_chunk(
                        &tx,
                        Ok(sequential_memory.clone().attach(chunk)),
                        client_idle_timeout,
                    )
                    .await?;
                    non_network_wait += wait_started.elapsed();
                    stalled_responses = 0;
                    progress_deadline = tokio::time::Instant::now() + no_progress_timeout;
                }
                Err(error) => {
                    stream_error = Some(error.to_string());
                    break;
                }
            }
        }
        let completed = offset > window.end;
        drop(body);
        drop(node_lease);
        let elapsed = started.elapsed();
        let measure_speed = measures_network_speed(elapsed, non_network_wait);
        scheduler.observe_node(
            nodes[current_node].node.id,
            if measure_speed { transferred } else { 0 },
            elapsed,
            completed,
        );
        node_service
            .record_transfer_observation(
                nodes[current_node].node.id,
                transferred,
                elapsed,
                completed,
                measure_speed,
            )
            .await;
        if completed {
            break;
        }
        if transferred == 0 {
            stalled_responses += 1;
            if stalled_responses >= MAX_STALLED_RESPONSES {
                return Err(stream_stalled());
            }
        }
        tracing::warn!(
            path,
            offset,
            expected_end = window.end,
            error = stream_error
                .as_deref()
                .unwrap_or("upstream body ended early"),
            "Blob stream interrupted; resuming from another node"
        );
        scheduler.record_retry();
        scheduler.record_resume();
        let (next_node, next_response, next_lease) = resume_stream_response(ResumeRequest {
            upstream: &upstream,
            nodes: &nodes,
            scheduler: &scheduler,
            node_service: &node_service,
            current_node,
            path: &path,
            headers: &headers,
            start: offset,
            end: window.end,
            total: window.total,
            progress_deadline,
        })
        .await?;
        current_node = next_node;
        response = Some((next_response, next_lease));
    }

    file.flush().await?;
    if complete_blob {
        if let Some(expected) = expected_digest.as_deref() {
            let actual = format!("sha256:{:x}", hasher.finalize());
            if actual != expected {
                let _ = tokio::fs::remove_file(&partial).await;
                return Err(AppError::Integrity);
            }
        }
        cache
            .admit(&key, &partial, &media_type, expected_digest)
            .await?;
        let _ = tokio::fs::remove_dir(&stable_partial_dir).await;
    }
    Ok(())
}

async fn resume_stream_response(
    request: ResumeRequest<'_>,
) -> ApiResult<(usize, reqwest::Response, crate::node_selection::NodeLease)> {
    tokio::time::timeout_at(
        request.progress_deadline,
        resume_stream_response_inner(request),
    )
    .await
    .map_err(|_| stream_stalled())?
}

async fn resume_stream_response_inner(
    request: ResumeRequest<'_>,
) -> ApiResult<(usize, reqwest::Response, crate::node_selection::NodeLease)> {
    use backoff::backoff::Backoff;

    if request.nodes.is_empty() {
        return Err(AppError::unavailable(
            "no nodes are available for Blob resume",
        ));
    }
    let mut policy = backoff::ExponentialBackoffBuilder::new()
        .with_initial_interval(std::time::Duration::from_millis(100))
        .with_max_interval(std::time::Duration::from_secs(2))
        .with_max_elapsed_time(Some(std::time::Duration::from_secs(30)))
        .build();
    let mut last_error = None;
    loop {
        let capacity_changed = request.scheduler.capacity_changed();
        let mut attempted = false;
        let mut retry_delay = Duration::ZERO;
        let ordered = request
            .scheduler
            .ordered_parallel_nodes(
                request.nodes,
                crate::scheduling::ScheduleContext {
                    sequence: crate::scheduler::Scheduler::sequence_for(
                        request.path,
                        request.start,
                    ),
                    blob_size: request.total,
                    range_required: true,
                    chunk: Some((request.start, request.end)),
                },
            )
            .await;
        let mut candidates = ordered
            .into_iter()
            .filter(|node| node.node.id != request.nodes[request.current_node].node.id)
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            candidates = request.nodes.to_vec();
        }
        for node in candidates {
            let Some(index) = request
                .nodes
                .iter()
                .position(|candidate| candidate.node.id == node.node.id)
            else {
                continue;
            };
            let Some(node_lease) = request
                .scheduler
                .try_acquire(node.node.id, node.max_concurrency)
            else {
                continue;
            };
            attempted = true;
            let started = std::time::Instant::now();
            match request
                .upstream
                .send(
                    &node,
                    Method::GET,
                    request.path,
                    request.headers,
                    crate::upstream::RangeMode::Exact(request.start, request.end),
                )
                .await
            {
                Ok(response)
                    if response.status() == StatusCode::PARTIAL_CONTENT
                        && stream_window(&response).is_some_and(|window| {
                            window.start == request.start
                                && window.end == request.end
                                && window.total == request.total
                        }) =>
                {
                    request
                        .scheduler
                        .observe_node(node.node.id, 0, started.elapsed(), true);
                    return Ok((index, response, node_lease));
                }
                Ok(response) => {
                    if transient_status(response.status()) {
                        retry_delay = retry_delay
                            .max(bounded_retry_after(response.headers()).unwrap_or(Duration::ZERO));
                    }
                    if response.status() != StatusCode::NOT_FOUND {
                        request
                            .scheduler
                            .observe_node(node.node.id, 0, started.elapsed(), false);
                        request
                            .node_service
                            .record_transfer(node.node.id, 0, started.elapsed(), false)
                            .await;
                    }
                    last_error = Some(format!(
                        "{} returned an invalid resume response ({})",
                        node.node.name,
                        response.status()
                    ));
                }
                Err(error) => {
                    request
                        .scheduler
                        .observe_node(node.node.id, 0, started.elapsed(), false);
                    request
                        .node_service
                        .record_transfer(node.node.id, 0, started.elapsed(), false)
                        .await;
                    last_error = Some(error.to_string());
                }
            }
        }
        if !attempted {
            capacity_changed.await;
            continue;
        }
        let Some(delay) = policy.next_backoff() else {
            break;
        };
        tokio::time::sleep(delay.max(retry_delay)).await;
    }
    Err(AppError::Upstream(last_error.unwrap_or_else(|| {
        "all nodes failed to resume the Blob stream".into()
    })))
}

#[derive(Clone, Copy)]
struct StreamChunk {
    sequence: usize,
    start: u64,
    end: u64,
    total: u64,
}

struct ParallelRelay<'a> {
    upstream: &'a crate::upstream::UpstreamService,
    nodes: &'a [crate::nodes::NodeView],
    node_service: &'a crate::nodes::NodeService,
    path: &'a str,
    headers: &'a HeaderMap,
    start: u64,
    end: u64,
    total: u64,
    config: crate::scheduler::StreamDownloadConfig,
    scheduler: &'a crate::scheduler::Scheduler,
    file: &'a mut tokio::fs::File,
    hasher: &'a mut Sha256,
    tx: &'a tokio::sync::mpsc::Sender<Result<BudgetedBytes, std::io::Error>>,
    client_idle_timeout: std::time::Duration,
    range_failures: std::sync::Arc<DashMap<uuid::Uuid, ()>>,
    memory_budget: &'a StreamMemoryBudget,
}

struct ParallelChunkRequest {
    upstream: crate::upstream::UpstreamService,
    nodes: std::sync::Arc<Vec<crate::nodes::NodeView>>,
    scheduler: crate::scheduler::Scheduler,
    node_service: crate::nodes::NodeService,
    path: std::sync::Arc<str>,
    headers: std::sync::Arc<HeaderMap>,
    chunk: StreamChunk,
    range_failures: std::sync::Arc<DashMap<uuid::Uuid, ()>>,
    metrics: crate::transfer_metrics::TransferMetrics,
    /// 单个分片在多少时间内没有收到任何字节就放弃该节点，与顺序流式路径一致。
    no_progress_timeout: std::time::Duration,
}

async fn relay_parallel_ranges(relay: ParallelRelay<'_>) -> ApiResult<()> {
    // 与缓存下载路径一致：慢源不领分片，只作整层兜底。
    let leaders = relay
        .scheduler
        .parallel_chunk_nodes(relay.nodes, relay.config.chunk_size);
    let nodes = std::sync::Arc::new(if leaders.is_empty() {
        relay.nodes.to_vec()
    } else {
        leaders
    });
    let path: std::sync::Arc<str> = relay.path.to_owned().into();
    let headers = std::sync::Arc::new(relay.headers.clone());
    let mut chunks = Vec::new();
    let mut start = relay.start;
    while start <= relay.end {
        let end = start
            .saturating_add(relay.config.chunk_size.saturating_sub(1))
            .min(relay.end);
        chunks.push(StreamChunk {
            sequence: chunks.len(),
            start,
            end,
            total: relay.total,
        });
        start = end + 1;
    }
    let concurrency = relay.config.concurrency.min(chunks.len()).max(1);
    let results = futures_util::stream::iter(chunks)
        .then(|chunk| {
            let memory_budget = relay.memory_budget.clone();
            let request = ParallelChunkRequest {
                upstream: relay.upstream.clone(),
                nodes: nodes.clone(),
                scheduler: relay.scheduler.clone(),
                node_service: relay.node_service.clone(),
                path: path.clone(),
                headers: headers.clone(),
                chunk,
                range_failures: relay.range_failures.clone(),
                metrics: relay.scheduler.transfer_metrics(),
                no_progress_timeout: relay
                    .client_idle_timeout
                    .min(std::time::Duration::from_secs(30)),
            };
            async move {
                let memory = tokio::time::timeout(
                    relay.client_idle_timeout,
                    memory_budget.acquire(chunk.end - chunk.start + 1),
                )
                .await
                .map_err(|_| {
                    AppError::Upstream("stream byte capacity remained unavailable".into())
                })??;
                Ok::<_, AppError>(tokio_util::task::AbortOnDropHandle::new(tokio::spawn(
                    fetch_parallel_chunk(request, memory),
                )))
            }
        })
        .map(|task| async move { task?.await.map_err(AppError::internal)? })
        .buffered(concurrency);
    futures_util::pin_mut!(results);

    while let Some(result) = results.next().await {
        let chunk = result?;
        relay.hasher.update(chunk.bytes());
        relay.file.write_all(chunk.bytes()).await?;
        send_relay_chunk(relay.tx, Ok(chunk), relay.client_idle_timeout).await?;
    }
    Ok(())
}

async fn fetch_parallel_chunk(
    request: ParallelChunkRequest,
    memory: MemoryLease,
) -> ApiResult<BudgetedBytes> {
    use backoff::backoff::Backoff;

    let expected = request.chunk.end - request.chunk.start + 1;
    let mut policy = backoff::ExponentialBackoffBuilder::new()
        .with_initial_interval(std::time::Duration::from_millis(50))
        .with_max_interval(std::time::Duration::from_secs(1))
        .with_max_elapsed_time(Some(std::time::Duration::from_secs(15)))
        .build();
    let mut last_error = None;
    loop {
        let capacity_changed = request.scheduler.capacity_changed();
        let mut attempted = false;
        let mut retry_delay = Duration::ZERO;
        let eligible = request
            .nodes
            .iter()
            .filter(|node| !request.range_failures.contains_key(&node.node.id))
            .cloned()
            .collect::<Vec<_>>();
        if eligible.is_empty() {
            return Err(last_error.unwrap_or(AppError::Integrity));
        }
        let candidates = request
            .scheduler
            .ordered_parallel_nodes(
                &eligible,
                crate::scheduling::ScheduleContext {
                    sequence: crate::scheduler::Scheduler::sequence_for(
                        &request.path,
                        request.chunk.sequence as u64,
                    ),
                    blob_size: request.chunk.total,
                    range_required: true,
                    chunk: Some((request.chunk.start, request.chunk.end)),
                },
            )
            .await;
        for node in candidates {
            if request.range_failures.contains_key(&node.node.id) {
                continue;
            }
            let Some(permit) = request
                .scheduler
                .try_acquire(node.node.id, node.max_concurrency)
            else {
                continue;
            };
            attempted = true;
            let started = std::time::Instant::now();
            let mut penalize_node = true;
            let mut unavailable = false;
            let result = async {
                let response = request
                    .upstream
                    .send(
                        &node,
                        Method::GET,
                        &request.path,
                        &request.headers,
                        crate::upstream::RangeMode::Exact(request.chunk.start, request.chunk.end),
                    )
                    .await?;
                let status = response.status();
                if !status.is_success() {
                    penalize_node = status != StatusCode::NOT_FOUND;
                    unavailable = !transient_status(status);
                    if !unavailable {
                        retry_delay = retry_delay
                            .max(bounded_retry_after(response.headers()).unwrap_or(Duration::ZERO));
                    }
                    return Err(AppError::Upstream(format!(
                        "{} returned {status} for a stream chunk",
                        node.node.name,
                    )));
                }
                if response.status() != StatusCode::PARTIAL_CONTENT
                    || !stream_window(&response).is_some_and(|window| {
                        window.start == request.chunk.start
                            && window.end == request.chunk.end
                            && window.total == request.chunk.total
                    })
                {
                    return Err(AppError::Integrity);
                }
                let mut body = response.bytes_stream();
                let mut bytes = BytesMut::with_capacity(expected as usize);
                let mut progress_deadline =
                    tokio::time::Instant::now() + request.no_progress_timeout;
                loop {
                    let next = match tokio::time::timeout_at(progress_deadline, body.next()).await {
                        Ok(next) => next,
                        Err(_) => {
                            return Err(AppError::Upstream(
                                "stream chunk stalled without progress".into(),
                            ));
                        }
                    };
                    let Some(chunk) = next else {
                        break;
                    };
                    let chunk = chunk.map_err(|error| AppError::Upstream(error.to_string()))?;
                    if bytes.len().saturating_add(chunk.len()) as u64 > expected {
                        return Err(AppError::Integrity);
                    }
                    request.metrics.record_upstream_bytes(chunk.len() as u64);
                    bytes.extend_from_slice(&chunk);
                    progress_deadline = tokio::time::Instant::now() + request.no_progress_timeout;
                }
                if bytes.len() as u64 != expected {
                    return Err(AppError::Integrity);
                }
                Ok(bytes.freeze())
            }
            .await;
            drop(permit);
            let elapsed = started.elapsed();
            if penalize_node {
                request.scheduler.observe_node(
                    node.node.id,
                    result.as_ref().map_or(0, |bytes| bytes.len() as u64),
                    elapsed,
                    result.is_ok(),
                );
                request
                    .node_service
                    .record_transfer(
                        node.node.id,
                        result.as_ref().map_or(0, |bytes| bytes.len() as u64),
                        elapsed,
                        result.is_ok(),
                    )
                    .await;
            }
            match result {
                Ok(bytes) => return Ok(memory.attach(bytes)),
                Err(error) => {
                    if unavailable || matches!(&error, AppError::Integrity) {
                        request.range_failures.insert(node.node.id, ());
                    }
                    request.scheduler.record_retry();
                    last_error = Some(error);
                }
            }
        }
        if request.range_failures.len() >= request.nodes.len() {
            return Err(last_error.unwrap_or(AppError::Integrity));
        }
        if !attempted {
            capacity_changed.await;
            continue;
        }
        let Some(delay) = policy.next_backoff() else {
            break;
        };
        tokio::time::sleep(delay.max(retry_delay)).await;
    }
    Err(last_error.unwrap_or_else(|| AppError::Upstream("all nodes failed a stream chunk".into())))
}

async fn serve_cached(
    cache: &CacheStore,
    object: CachedObject,
    request: Request,
    request_started: Instant,
    warm: bool,
) -> ApiResult<Response> {
    let guard = cache.lock(&object.key).await?;
    let method = request.method().clone();
    let is_get = method == Method::GET;
    let uri = request.uri().clone();
    let headers = request.headers().clone();
    if let Some(digest) = object.digest.as_deref()
        && etag_matches(headers.get(header::IF_NONE_MATCH), digest)
    {
        if is_get && warm {
            let elapsed = request_started.elapsed();
            cache.metrics().record_warm_ttfb(elapsed);
            cache.metrics().record_warm_complete(elapsed);
        }
        drop(guard);
        let mut response = StatusCode::NOT_MODIFIED.into_response();
        set_registry_validators(response.headers_mut(), digest);
        return Ok(response);
    }
    let mut file_request = Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::empty())
        .map_err(AppError::internal)?;
    *file_request.headers_mut() = headers;
    let response = ServeFile::new(object.path)
        .oneshot(file_request)
        .await
        .map_err(AppError::internal)?;
    let (parts, body) = response.into_parts();
    let guarded = Body::new(body).into_data_stream().map(move |chunk| {
        let _keep_alive = &guard;
        chunk
    });
    let body = if is_get {
        track_body(
            Body::from_stream(guarded),
            cache.metrics(),
            request_started,
            warm,
            true,
        )
    } else {
        Body::from_stream(guarded)
    };
    let mut response = Response::from_parts(parts, body);
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        object
            .media_type
            .parse()
            .unwrap_or_else(|_| header::HeaderValue::from_static("application/octet-stream")),
    );
    response.headers_mut().insert(
        "docker-distribution-api-version",
        header::HeaderValue::from_static("registry/2.0"),
    );
    if let Some(digest) = object.digest {
        set_registry_validators(response.headers_mut(), &digest);
    }
    Ok(response)
}

fn track_body(
    body: Body,
    metrics: crate::transfer_metrics::TransferMetrics,
    started: Instant,
    warm: bool,
    count_cache_bytes: bool,
) -> Body {
    let stream = body.into_data_stream();
    let stream = futures_util::stream::unfold(
        (stream, false, false),
        move |(mut stream, mut saw_first, mut failed)| {
            let metrics = metrics.clone();
            async move {
                match stream.next().await {
                    Some(Ok(chunk)) => {
                        if !chunk.is_empty() {
                            if !saw_first {
                                if warm {
                                    metrics.record_warm_ttfb(started.elapsed());
                                } else {
                                    metrics.record_cold_ttfb(started.elapsed());
                                }
                                saw_first = true;
                            }
                            if count_cache_bytes {
                                metrics.record_cache_bytes_served(chunk.len() as u64);
                            }
                        }
                        Some((Ok(chunk), (stream, saw_first, failed)))
                    }
                    Some(Err(error)) => {
                        failed = true;
                        Some((Err(error), (stream, saw_first, failed)))
                    }
                    None => {
                        if !failed {
                            if warm {
                                metrics.record_warm_complete(started.elapsed());
                            } else {
                                metrics.record_cold_complete(started.elapsed());
                            }
                        }
                        None
                    }
                }
            }
        },
    );
    Body::from_stream(stream)
}

fn set_registry_validators(headers: &mut HeaderMap, digest: &str) {
    if let Ok(value) = digest.parse() {
        headers.insert("docker-content-digest", value);
    }
    if let Ok(value) = format!("\"{digest}\"").parse() {
        headers.insert(header::ETAG, value);
    }
    headers.insert(
        "docker-distribution-api-version",
        header::HeaderValue::from_static("registry/2.0"),
    );
}

fn etag_matches(value: Option<&header::HeaderValue>, digest: &str) -> bool {
    value
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value.split(',').any(|candidate| {
                let candidate = candidate
                    .trim()
                    .strip_prefix("W/")
                    .unwrap_or(candidate.trim());
                candidate == "*" || candidate.trim_matches('"') == digest
            })
        })
}

fn valid_sha256_digest(value: &str) -> bool {
    value.len() == 71
        && value.starts_with("sha256:")
        && value[7..].bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// 请求是否按 digest 而不是按 tag 取 manifest。
///
/// 按 digest 取到的内容会被客户端做摘要校验，因此这条路径必须逐字节透传。
fn manifest_reference_is_digest(path: &str) -> bool {
    let path = path.split('?').next().unwrap_or(path);
    path.rsplit_once("/manifests/")
        .is_some_and(|(_, reference)| valid_sha256_digest(reference))
}

async fn proxy_passthrough(
    state: &AppState,
    method: Method,
    path: String,
    request_headers: HeaderMap,
    nodes: Vec<crate::nodes::NodeView>,
) -> ApiResult<Response> {
    let mut last_error = None;
    let mut attempted_nodes = std::collections::HashSet::new();
    loop {
        let capacity_changed = state.scheduler.capacity_changed();
        for node in &nodes {
            if attempted_nodes.contains(&node.node.id) {
                continue;
            }
            let Some(node_lease) = state
                .scheduler
                .try_acquire(node.node.id, node.max_concurrency)
            else {
                continue;
            };
            attempted_nodes.insert(node.node.id);
            let result = async {
                let upstream_response = state
                    .upstream
                    .send(
                        node,
                        method.clone(),
                        &path,
                        &request_headers,
                        crate::upstream::RangeMode::ForwardClient,
                    )
                    .await?;
                if retryable_upstream_status(upstream_response.status()) {
                    return Err(AppError::Upstream(format!(
                        "{} returned {}",
                        node.node.name,
                        upstream_response.status()
                    )));
                }
                Ok::<_, AppError>(to_response(
                    upstream_response,
                    Some(state.transfer_metrics.clone()),
                    node_lease,
                ))
            }
            .await;
            match result {
                Ok(response) => return Ok(response),
                Err(error) => last_error = Some(error),
            }
        }
        if attempted_nodes.len() == nodes.len() {
            break;
        }
        capacity_changed.await;
    }
    Err(last_error.unwrap_or_else(|| AppError::unavailable("Registry route is unavailable")))
}

/// Statuses that indicate a transient upstream failure and should trigger a
/// retry on the next configured node. Client errors such as 401/403/404 are
/// returned as-is because another mirror is unlikely to change authorization
/// or repository existence.
fn retryable_upstream_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_EARLY | StatusCode::TOO_MANY_REQUESTS
    ) || status.is_server_error()
}

#[derive(Debug)]
struct ResolvedRegistryPath {
    upstream_path: String,
    route: registry_route::Model,
    /// 路由按最右标记判定出的请求类型；Blob 判定必须与路由一致，
    /// 否则仓库名里恰好含有 `blobs` 段的 manifest 请求会被误判。
    is_blob: bool,
}

async fn route_registry_path(
    state: &AppState,
    uri: &http::Uri,
    host: Option<&str>,
) -> ApiResult<ResolvedRegistryPath> {
    let path = uri.path();
    let Some(rest) = path.strip_prefix("/v2/") else {
        let route = require_enabled_route(state.registry_routes.default_route().await?)?;
        return Ok(ResolvedRegistryPath {
            upstream_path: path_and_query(uri),
            route,
            is_blob: false,
        });
    };
    let marker = ["/manifests/", "/blobs/", "/tags/"]
        .into_iter()
        .filter_map(|marker| rest.rfind(marker).map(|index| (marker, index)))
        .max_by_key(|(_, index)| *index);
    let Some((marker, marker_index)) = marker else {
        let route = require_enabled_route(state.registry_routes.default_route().await?)?;
        return Ok(ResolvedRegistryPath {
            upstream_path: path_and_query(uri),
            route,
            is_blob: false,
        });
    };
    let mut repository = rest[..marker_index].to_owned();
    let suffix = &rest[marker_index..];
    let first = repository.split('/').next().unwrap_or_default();
    let route = if let Some(route) = state.registry_routes.by_path_prefix(first).await? {
        let prefix = route.path_prefix.as_deref().ok_or_else(|| {
            AppError::internal(anyhow::anyhow!("prefixed route has no path prefix"))
        })?;
        repository = repository
            .strip_prefix(prefix)
            .and_then(|value| value.strip_prefix('/'))
            .ok_or_else(|| AppError::bad_request("Registry route has no repository"))?
            .to_owned();
        route
    } else if let Some(route) = host_routed_registry(state, host).await? {
        // 访问主机名自带命名空间（`ghcr.12725500.xyz`）时，路径就是上游路径原样，
        // 不做前缀剥离，也不再要求客户端写 `/ghcr`。
        route
    } else {
        state.registry_routes.default_route().await?
    };
    let route = require_enabled_route(route)?;
    if RepositoryMode::parse(&route.repository_mode)? == RepositoryMode::DockerHubLibrary
        && !repository.contains('/')
    {
        repository = format!("library/{repository}");
    }
    if repository.is_empty() {
        return Err(AppError::bad_request("Registry repository is empty"));
    }
    let mut normalized = format!("/v2/{repository}{suffix}");
    if let Some(query) = uri.query() {
        normalized.push('?');
        normalized.push_str(query);
    }
    Ok(ResolvedRegistryPath {
        upstream_path: normalized,
        route,
        is_blob: marker == "/blobs/",
    })
}

/// 客户端访问 Registry 用的主机名：HTTP/2 从 `:authority` 取，HTTP/1.1 从 `Host` 头取。
fn request_host(uri: &http::Uri, headers: &HeaderMap) -> Option<String> {
    if let Some(authority) = uri.authority() {
        return Some(authority.as_str().to_owned());
    }
    headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

/// 用访问主机名的首段解析仓库路由。
///
/// 只有配置了 `DONKEY_REGISTRY_HOST_SUFFIX` 才启用；标签命中不到任何路由时返回
/// `None`，让调用方回落到路径前缀 / 默认路由的老逻辑。
async fn host_routed_registry(
    state: &AppState,
    host: Option<&str>,
) -> ApiResult<Option<registry_route::Model>> {
    let (Some(suffix), Some(host)) = (state.config.registry_host_suffix.as_deref(), host) else {
        return Ok(None);
    };
    let Some(label) = host_label(host, suffix) else {
        return Ok(None);
    };
    let key = match label.as_str() {
        // Docker Hub 的别名，方便写成 `hub.<suffix>` 或 `docker.<suffix>`。
        "docker" | "hub" => crate::registry_routes::DOCKER_HUB_ROUTE_KEY,
        other => other,
    };
    state.registry_routes.by_key(key).await
}

/// 从 `ghcr.12725500.xyz:5443` 里取出手写标签 `ghcr`。
///
/// 只接受单层标签：更深的子域（`a.b.12725500.xyz`）与主机名本身等于后缀的情况都
/// 返回 `None`，避免把普通仓库路径误判成路由。
fn host_label(host: &str, suffix: &str) -> Option<String> {
    let host = host.trim().trim_end_matches('.');
    let host = host.split(':').next().unwrap_or(host).to_ascii_lowercase();
    let prefix = host.strip_suffix(suffix)?;
    let label = prefix.strip_suffix('.')?;
    if label.is_empty() || label.contains('.') {
        return None;
    }
    Some(label.to_owned())
}

fn require_enabled_route(route: registry_route::Model) -> ApiResult<registry_route::Model> {
    if route.enabled {
        Ok(route)
    } else {
        Err(AppError::unavailable(format!(
            "Registry route '{}' is disabled",
            route.key
        )))
    }
}

fn path_and_query(uri: &http::Uri) -> String {
    uri.path_and_query()
        .map(|value| value.as_str())
        .unwrap_or_else(|| uri.path())
        .to_owned()
}

fn to_response(
    upstream: reqwest::Response,
    metrics: Option<crate::transfer_metrics::TransferMetrics>,
    node_lease: crate::node_selection::NodeLease,
) -> Response {
    let status = upstream.status();
    let headers = upstream.headers().clone();
    let body = Body::from_stream(futures_util::stream::unfold(
        (upstream.bytes_stream(), node_lease),
        move |(mut stream, node_lease)| {
            let metrics = metrics.clone();
            async move {
                let chunk = stream.next().await?;
                if let (Some(metrics), Ok(bytes)) = (&metrics, &chunk) {
                    metrics.record_upstream_bytes(bytes.len() as u64);
                }
                Some((chunk.map_err(std::io::Error::other), (stream, node_lease)))
            }
        },
    ));
    let mut response = Response::new(body);
    *response.status_mut() = status;
    copy_response_headers(&headers, response.headers_mut());
    response
}

fn copy_response_headers(source: &HeaderMap, destination: &mut HeaderMap) {
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::ETAG,
        header::LAST_MODIFIED,
        header::LOCATION,
        header::WWW_AUTHENTICATE,
        header::CACHE_CONTROL,
    ] {
        if let Some(value) = source.get(&name) {
            destination.insert(name, value.clone());
        }
    }
    for name in ["docker-content-digest", "docker-distribution-api-version"] {
        if let Some(value) = source.get(name) {
            destination.insert(name, value.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Config,
        nodes::NodeInput,
        registry_routes::{
            DOCKER_HUB_ROUTE_ID, DOCKER_HUB_ROUTE_KEY, GHCR_ROUTE_ID, GHCR_ROUTE_KEY,
        },
    };
    use sea_orm::{ActiveModelTrait, IntoActiveModel};

    #[tokio::test]
    async fn routes_registry_prefix_and_preserves_query() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::new(Config::for_test(directory.path().to_owned()))
            .await
            .unwrap();
        let node = state
            .nodes
            .create(NodeInput {
                name: "ghcr".into(),
                url: "http://127.0.0.1:5001".into(),
                registry_route_id: GHCR_ROUTE_ID,
                enabled: true,
                priority: 1,
                max_concurrency: 4,
                cf_preferred: false,
                connect_ip_type: "ip".into(),
                connect_ip: None,
                auth_mode: "none".into(),
                auth_username: None,
                auth_header: None,
                auth_secret: None,
            })
            .await
            .unwrap();
        let uri: http::Uri = "/v2/ghcr/org/image/manifests/latest?ns=value"
            .parse()
            .unwrap();
        let resolved = route_registry_path(&state, &uri, None).await.unwrap();
        assert_eq!(
            resolved.upstream_path,
            "/v2/org/image/manifests/latest?ns=value"
        );
        assert_eq!(resolved.route.id, GHCR_ROUTE_ID);

        let short: http::Uri = "/v2/nginx/manifests/latest".parse().unwrap();
        let resolved = route_registry_path(&state, &short, None).await.unwrap();
        assert_eq!(resolved.upstream_path, "/v2/library/nginx/manifests/latest");
        assert_eq!(resolved.route.id, DOCKER_HUB_ROUTE_ID);

        let ghcr_short: http::Uri = "/v2/ghcr/nginx/manifests/latest".parse().unwrap();
        let resolved = route_registry_path(&state, &ghcr_short, None)
            .await
            .unwrap();
        assert_eq!(resolved.upstream_path, "/v2/nginx/manifests/latest");

        let mut disabled = node.node.clone();
        disabled.enabled = false;
        disabled.updated_at = chrono::Utc::now();
        crate::db::save_node(&state.db, disabled).await.unwrap();
        let resolved = route_registry_path(&state, &uri, None).await.unwrap();
        assert_eq!(resolved.route.id, GHCR_ROUTE_ID);
        assert_eq!(
            resolved.upstream_path,
            "/v2/org/image/manifests/latest?ns=value"
        );
    }

    #[tokio::test]
    async fn disabled_or_empty_route_is_explicitly_unavailable() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::new(Config::for_test(directory.path().to_owned()))
            .await
            .unwrap();
        let uri: http::Uri = "/v2/ghcr/org/image/manifests/latest".parse().unwrap();
        let resolved = route_registry_path(&state, &uri, None).await.unwrap();
        assert_eq!(resolved.route.id, GHCR_ROUTE_ID);

        let response = handle_inner(
            state.clone(),
            Request::builder()
                .uri(uri.clone())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap_err();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        let route = state.registry_routes.get(GHCR_ROUTE_ID).await.unwrap();
        let mut disabled = route.into_active_model();
        disabled.enabled = sea_orm::ActiveValue::Set(false);
        disabled.update(&state.db).await.unwrap();
        let error = route_registry_path(&state, &uri, None).await.unwrap_err();
        assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn cached_blob_get_and_head_require_an_enabled_route_node() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::new(Config::for_test(directory.path().to_owned()))
            .await
            .unwrap();
        let node = state
            .nodes
            .create(NodeInput {
                name: "docker".into(),
                url: "http://127.0.0.1:5001".into(),
                registry_route_id: DOCKER_HUB_ROUTE_ID,
                enabled: true,
                priority: 1,
                max_concurrency: 4,
                cf_preferred: false,
                connect_ip_type: "ip".into(),
                connect_ip: None,
                auth_mode: "none".into(),
                auth_username: None,
                auth_header: None,
                auth_secret: None,
            })
            .await
            .unwrap();
        let digest = format!("sha256:{}", "a".repeat(64));
        let client_path = format!("/v2/test/blobs/{digest}");
        let upstream_path = format!("/v2/library/test/blobs/{digest}");
        let cache_key = CacheStore::key(
            &DOCKER_HUB_ROUTE_ID.to_string(),
            &upstream_path,
            None,
            false,
        );
        let temporary = directory.path().join("primed-blob");
        tokio::fs::write(&temporary, b"cached").await.unwrap();
        state
            .cache
            .admit(
                &cache_key,
                &temporary,
                "application/octet-stream",
                Some(digest),
            )
            .await
            .unwrap();

        let mut disabled = node.node;
        disabled.enabled = false;
        disabled.updated_at = chrono::Utc::now();
        crate::db::save_node(&state.db, disabled).await.unwrap();

        for method in [Method::GET, Method::HEAD] {
            let result = handle_inner(
                state.clone(),
                Request::builder()
                    .method(method.clone())
                    .uri(&client_path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
            let error = match result {
                Err(error) => error,
                Ok(response) => panic!("{method} unexpectedly returned {}", response.status()),
            };
            assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
    }

    #[tokio::test]
    async fn uses_the_rightmost_operation_marker_after_named_repository_components() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::new(Config::for_test(directory.path().to_owned()))
            .await
            .unwrap();
        let uri: http::Uri = "/v2/team/manifests/blobs/tags/image/tags/list?n=10"
            .parse()
            .unwrap();
        let resolved = route_registry_path(&state, &uri, None).await.unwrap();
        assert_eq!(resolved.route.id, DOCKER_HUB_ROUTE_ID);
        assert_eq!(
            resolved.upstream_path,
            "/v2/team/manifests/blobs/tags/image/tags/list?n=10"
        );

        let short: http::Uri = "/v2/busybox/manifests/latest?source=test".parse().unwrap();
        let resolved = route_registry_path(&state, &short, None).await.unwrap();
        assert_eq!(
            resolved.upstream_path,
            "/v2/library/busybox/manifests/latest?source=test"
        );
    }

    #[test]
    fn cached_digest_etag_accepts_strong_weak_and_list_validators() {
        let digest = "sha256:abc";
        assert!(etag_matches(
            Some(&"\"sha256:abc\"".parse().unwrap()),
            digest
        ));
        assert!(etag_matches(
            Some(&"W/\"sha256:abc\"".parse().unwrap()),
            digest
        ));
        assert!(etag_matches(
            Some(&"\"other\", \"sha256:abc\"".parse().unwrap()),
            digest
        ));
        assert!(etag_matches(Some(&"*".parse().unwrap()), digest));
        assert!(!etag_matches(
            Some(&"\"sha256:def\"".parse().unwrap()),
            digest
        ));
    }

    #[test]
    fn stream_rejects_an_overrun_without_panicking() {
        assert_eq!(remaining_window_bytes(9, 0), Some(10));
        assert_eq!(remaining_window_bytes(9, 10), None);
    }

    #[tokio::test]
    async fn relay_queue_keeps_byte_capacity_until_http_delivery() {
        let global = std::sync::Arc::new(tokio::sync::Semaphore::new(8));
        let budget = StreamMemoryBudget::new(global.clone());
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let (complete_tx, complete_rx) = tokio::sync::oneshot::channel();
        send_relay_chunk(
            &tx,
            Ok(budget
                .acquire(8)
                .await
                .unwrap()
                .attach(Bytes::from_static(b"12345678"))),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(global.available_permits(), 0);
        drop(tx);
        complete_tx.send(Ok(())).unwrap();
        let bytes = axum::body::to_bytes(relay_body(rx, complete_rx), usize::MAX)
            .await
            .unwrap();
        assert_eq!(bytes.as_ref(), b"12345678");
        assert_eq!(global.available_permits(), 8);
    }

    #[tokio::test]
    async fn dropping_relay_body_releases_queued_byte_capacity() {
        let global = std::sync::Arc::new(tokio::sync::Semaphore::new(8));
        let budget = StreamMemoryBudget::new(global.clone());
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let (_complete_tx, complete_rx) = tokio::sync::oneshot::channel();
        tx.send(Ok(budget
            .acquire(8)
            .await
            .unwrap()
            .attach(Bytes::from_static(b"12345678"))))
            .await
            .ok()
            .unwrap();
        let body = relay_body(rx, complete_rx);
        assert_eq!(global.available_permits(), 0);
        drop(body);
        assert!(tx.is_closed());
        assert_eq!(global.available_permits(), 8);
    }

    #[tokio::test]
    async fn passthrough_shares_node_capacity_until_body_completion() {
        let upstream = httpmock::MockServer::start_async().await;
        let manifest = upstream.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/v2/test/manifests/latest");
            then.status(200).body("manifest");
        });
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::new(Config::for_test(directory.path().to_owned()))
            .await
            .unwrap();
        let node = state
            .nodes
            .create(NodeInput {
                name: "shared-passthrough".into(),
                url: upstream.base_url(),
                registry_route_id: DOCKER_HUB_ROUTE_ID,
                enabled: true,
                priority: 0,
                max_concurrency: 1,
                cf_preferred: false,
                connect_ip_type: "ip".into(),
                connect_ip: None,
                auth_mode: "none".into(),
                auth_username: None,
                auth_header: None,
                auth_secret: None,
            })
            .await
            .unwrap();
        let held = state.nodes.acquire_request(&node).await.unwrap();
        let result = tokio::time::timeout(
            Duration::from_millis(100),
            proxy_passthrough(
                &state,
                Method::GET,
                "/v2/test/manifests/latest".into(),
                HeaderMap::new(),
                vec![node.clone()],
            ),
        )
        .await;
        assert!(
            result.is_err(),
            "passthrough must not bypass Blob node leases"
        );
        manifest.assert_calls(0);
        drop(held);
        let response = proxy_passthrough(
            &state,
            Method::GET,
            "/v2/test/manifests/latest".into(),
            HeaderMap::new(),
            vec![node.clone()],
        )
        .await
        .unwrap();
        assert_eq!(state.nodes.capacity.active(node.node.id), 1);
        assert_eq!(
            axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .as_ref(),
            b"manifest"
        );
        assert_eq!(state.nodes.capacity.active(node.node.id), 0);
        manifest.assert_calls(1);
    }

    #[test]
    fn tells_digest_references_apart_from_tags() {
        let digest = format!("/v2/library/alpine/manifests/sha256:{}", "a".repeat(64));
        assert!(manifest_reference_is_digest(&digest));
        assert!(manifest_reference_is_digest(&format!(
            "{digest}?ns=docker.io"
        )));
        assert!(!manifest_reference_is_digest(
            "/v2/library/alpine/manifests/latest"
        ));
        assert!(!manifest_reference_is_digest(
            "/v2/library/alpine/blobs/sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        ));
        // 非 manifest 路径一律不拦，交给下游判定。
        assert!(!manifest_reference_is_digest("/v2/"));
        assert!(!manifest_reference_is_digest(
            "/v2/library/alpine/tags/list"
        ));
    }

    #[tokio::test]
    async fn blob_requests_follow_the_routed_marker() {
        let (_directory, state) = state_with_host_suffix(None).await;
        let blob: http::Uri = "/v2/team/widget/blobs/sha256:abc".parse().unwrap();
        assert!(
            route_registry_path(&state, &blob, None)
                .await
                .unwrap()
                .is_blob
        );
        // 仓库名里恰好有 blobs 段：最右标记是 manifests，所以是 manifest 请求。
        let tricky: http::Uri = "/v2/foo/blobs/bar/manifests/latest".parse().unwrap();
        let resolved = route_registry_path(&state, &tricky, None).await.unwrap();
        assert!(!resolved.is_blob);
        assert_eq!(resolved.upstream_path, "/v2/foo/blobs/bar/manifests/latest");
        let tags: http::Uri = "/v2/foo/blobs/bar/tags/list".parse().unwrap();
        assert!(
            !route_registry_path(&state, &tags, None)
                .await
                .unwrap()
                .is_blob
        );
    }

    #[test]
    fn extracts_single_host_label_before_the_suffix() {
        let suffix = "12725500.xyz";
        assert_eq!(
            host_label("ghcr.12725500.xyz:5443", suffix).as_deref(),
            Some("ghcr")
        );
        assert_eq!(
            host_label("GHCR.12725500.xyz.", suffix).as_deref(),
            Some("ghcr")
        );
        // 更深一层子域、只有后缀本身、以及别的域名都不算。
        assert_eq!(host_label("a.b.12725500.xyz", suffix), None);
        assert_eq!(host_label("12725500.xyz", suffix), None);
        assert_eq!(host_label("registry.example.com", suffix), None);
        assert_eq!(host_label("192.168.66.66:5443", suffix), None);
    }

    async fn state_with_host_suffix(suffix: Option<&str>) -> (tempfile::TempDir, AppState) {
        let directory = tempfile::tempdir().unwrap();
        let mut config = Config::for_test(directory.path().to_owned());
        config.registry_host_suffix = suffix.map(str::to_owned);
        let state = AppState::new(config).await.unwrap();
        (directory, state)
    }

    #[tokio::test]
    async fn routes_by_public_host_suffix_without_path_prefix() {
        let (_directory, state) = state_with_host_suffix(Some("12725500.xyz")).await;
        let uri: http::Uri = "/v2/victoralvesf/aonsoku/manifests/latest".parse().unwrap();

        let resolved = route_registry_path(&state, &uri, Some("ghcr.12725500.xyz:5443"))
            .await
            .unwrap();
        assert_eq!(resolved.route.key, GHCR_ROUTE_KEY);
        assert_eq!(
            resolved.upstream_path,
            "/v2/victoralvesf/aonsoku/manifests/latest"
        );

        // Docker Hub 的别名主机，仓库单段时仍然补 `library/`。
        let hub_uri: http::Uri = "/v2/alpine/manifests/latest".parse().unwrap();
        let resolved = route_registry_path(&state, &hub_uri, Some("hub.12725500.xyz"))
            .await
            .unwrap();
        assert_eq!(resolved.route.key, DOCKER_HUB_ROUTE_KEY);
        assert_eq!(
            resolved.upstream_path,
            "/v2/library/alpine/manifests/latest"
        );
    }

    #[tokio::test]
    async fn unknown_host_label_falls_back_to_path_prefix_and_default() {
        let (_directory, state) = state_with_host_suffix(Some("12725500.xyz")).await;

        // 老写法：普通主机名 + 路径前缀仍然走 ghcr。
        let prefixed: http::Uri = "/v2/ghcr/org/image/manifests/latest".parse().unwrap();
        let resolved = route_registry_path(&state, &prefixed, Some("registry.12725500.xyz:5443"))
            .await
            .unwrap();
        assert_eq!(resolved.route.key, GHCR_ROUTE_KEY);
        assert_eq!(resolved.upstream_path, "/v2/org/image/manifests/latest");

        // 认不出的标签一律回落默认路由，避免把普通仓库路径当成命名空间。
        let plain: http::Uri = "/v2/owner/image/manifests/latest".parse().unwrap();
        let resolved = route_registry_path(&state, &plain, Some("a.b.12725500.xyz"))
            .await
            .unwrap();
        assert_eq!(resolved.route.key, DOCKER_HUB_ROUTE_KEY);
        assert_eq!(resolved.upstream_path, "/v2/owner/image/manifests/latest");
    }

    #[tokio::test]
    async fn host_routing_is_off_without_a_configured_suffix() {
        let (_directory, state) = state_with_host_suffix(None).await;
        let uri: http::Uri = "/v2/owner/image/manifests/latest".parse().unwrap();
        let resolved = route_registry_path(&state, &uri, Some("ghcr.12725500.xyz"))
            .await
            .unwrap();
        assert_eq!(resolved.route.key, DOCKER_HUB_ROUTE_KEY);
        assert_eq!(resolved.upstream_path, "/v2/owner/image/manifests/latest");
    }
}
