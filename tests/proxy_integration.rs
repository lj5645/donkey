mod proxy_integration {
    use std::{
        collections::BTreeSet,
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use axum::{
        Router,
        body::{Body, to_bytes},
        extract::{Request as AxumRequest, State},
        http::{HeaderMap, Method, StatusCode, header},
        response::Response,
    };
    use donkey::{
        AppState, Config,
        nodes::NodeInput,
        registry_routes::{DOCKER_HUB_ROUTE_ID, GHCR_ROUTE_ID},
        server::registry_router,
    };
    use secrecy::SecretString;
    use sha2::{Digest, Sha256};
    use tokio::{net::TcpListener, sync::Mutex, task::JoinHandle};
    use tower::ServiceExt;

    const REPOSITORY: &str = "team/widget";

    #[derive(Clone, Copy)]
    enum FixtureBehavior {
        ValidRange,
        DelayedHeadRange(std::time::Duration),
        RangeUnsupported,
        RetryableFailure,
        TransientRange(StatusCode, &'static str),
        EmptyRangeBody(std::time::Duration),
        EmptyChunkedBody(std::time::Duration),
        MissingBlob,
        MissingRange,
        WrongContentRange,
        CorruptChunk,
        DropAfterPrefix,
        ThrottledRange,
        ThrottledWhole,
        ChunkedWhole,
    }

    #[derive(Default)]
    struct FixtureStats {
        head_count: AtomicUsize,
        get_count: AtomicUsize,
        active_requests: AtomicUsize,
        max_active_requests: AtomicUsize,
        ranges: Mutex<Vec<Option<String>>>,
        range_attempts: Mutex<Vec<(String, std::time::Instant)>>,
        uris: Mutex<Vec<String>>,
        route_auth: Mutex<Vec<Option<String>>>,
    }

    #[derive(Clone)]
    struct FixtureState {
        behavior: FixtureBehavior,
        bytes: Arc<Vec<u8>>,
        stats: Arc<FixtureStats>,
        head_gate: Option<Arc<tokio::sync::Barrier>>,
    }

    struct Fixture {
        address: SocketAddr,
        state: FixtureState,
        server: JoinHandle<()>,
    }

    impl Fixture {
        async fn start(behavior: FixtureBehavior, bytes: Vec<u8>) -> Self {
            Self::start_with_gate(behavior, bytes, None).await
        }

        async fn start_with_gate(
            behavior: FixtureBehavior,
            bytes: Vec<u8>,
            head_gate: Option<Arc<tokio::sync::Barrier>>,
        ) -> Self {
            let state = FixtureState {
                behavior,
                bytes: Arc::new(bytes),
                stats: Arc::new(FixtureStats::default()),
                head_gate,
            };
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let app = Router::new()
                .fallback(fixture_handler)
                .with_state(state.clone());
            let server = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            Self {
                address,
                state,
                server,
            }
        }

        fn url(&self) -> String {
            format!("http://{}/", self.address)
        }

        fn head_count(&self) -> usize {
            self.state.stats.head_count.load(Ordering::Relaxed)
        }

        fn get_count(&self) -> usize {
            self.state.stats.get_count.load(Ordering::Relaxed)
        }

        async fn ranges(&self) -> Vec<Option<String>> {
            self.state.stats.ranges.lock().await.clone()
        }

        async fn uris(&self) -> Vec<String> {
            self.state.stats.uris.lock().await.clone()
        }

        async fn route_auth(&self) -> Vec<Option<String>> {
            self.state.stats.route_auth.lock().await.clone()
        }

        fn max_active_requests(&self) -> usize {
            self.state.stats.max_active_requests.load(Ordering::Relaxed)
        }

        fn reset_max_active_requests(&self) {
            self.state
                .stats
                .max_active_requests
                .store(0, Ordering::Relaxed);
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    async fn fixture_handler(State(state): State<FixtureState>, request: AxumRequest) -> Response {
        state
            .stats
            .uris
            .lock()
            .await
            .push(request.uri().to_string());
        state.stats.route_auth.lock().await.push(
            request
                .headers()
                .get("x-route-key")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
        );
        match *request.method() {
            Method::HEAD => {
                state.stats.head_count.fetch_add(1, Ordering::Relaxed);
                if let Some(gate) = &state.head_gate {
                    gate.wait().await;
                }
                if let FixtureBehavior::DelayedHeadRange(delay) = state.behavior {
                    tokio::time::sleep(delay).await;
                }
                fixture_response(
                    StatusCode::OK,
                    &state.bytes,
                    matches!(
                        state.behavior,
                        FixtureBehavior::ValidRange
                            | FixtureBehavior::DelayedHeadRange(_)
                            | FixtureBehavior::RetryableFailure
                            | FixtureBehavior::TransientRange(_, _)
                            | FixtureBehavior::EmptyRangeBody(_)
                            | FixtureBehavior::MissingBlob
                            | FixtureBehavior::MissingRange
                            | FixtureBehavior::WrongContentRange
                            | FixtureBehavior::CorruptChunk
                            | FixtureBehavior::DropAfterPrefix
                            | FixtureBehavior::ThrottledRange
                    ),
                    None,
                )
            }
            Method::GET => {
                state.stats.get_count.fetch_add(1, Ordering::Relaxed);
                let requested_range = request
                    .headers()
                    .get(header::RANGE)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                state
                    .stats
                    .ranges
                    .lock()
                    .await
                    .push(requested_range.clone());
                let range_attempt = if let Some(range) = &requested_range {
                    let mut attempts = state.stats.range_attempts.lock().await;
                    attempts.push((range.clone(), std::time::Instant::now()));
                    attempts.len()
                } else {
                    0
                };
                match state.behavior {
                    FixtureBehavior::MissingBlob => {
                        fixture_response(StatusCode::NOT_FOUND, &[], false, None)
                    }
                    FixtureBehavior::MissingRange => {
                        if requested_range.is_some() {
                            fixture_response(StatusCode::NOT_FOUND, &[], false, None)
                        } else {
                            ranged_or_whole(&state.bytes, None, false)
                        }
                    }
                    FixtureBehavior::EmptyRangeBody(delay)
                    | FixtureBehavior::EmptyChunkedBody(delay) => {
                        let (start, end) = requested_range
                            .as_deref()
                            .and_then(parse_range)
                            .unwrap_or((0, state.bytes.len() as u64 - 1));
                        state.stats.active_requests.fetch_add(1, Ordering::Relaxed);
                        let activity = WholeRequestActivity(state.stats.clone());
                        let body = futures_util::stream::once(async move {
                            let _activity = activity;
                            tokio::time::sleep(delay).await;
                            Err::<bytes::Bytes, _>(std::io::Error::new(
                                std::io::ErrorKind::ConnectionReset,
                                "fixture empty body",
                            ))
                        });
                        let mut response = Response::new(Body::from_stream(body));
                        if matches!(state.behavior, FixtureBehavior::EmptyChunkedBody(_)) {
                            return response;
                        }
                        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
                        response.headers_mut().insert(
                            header::CONTENT_LENGTH,
                            (end - start + 1).to_string().parse().unwrap(),
                        );
                        response.headers_mut().insert(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{}", state.bytes.len())
                                .parse()
                                .unwrap(),
                        );
                        response
                    }
                    FixtureBehavior::TransientRange(status, retry_after) => {
                        if range_attempt == 1 {
                            let mut response = fixture_response(status, &[], false, None);
                            let retry_after = if retry_after == "http-date" {
                                (chrono::Utc::now() + chrono::Duration::days(1))
                                    .format("%a, %d %b %Y %H:%M:%S GMT")
                                    .to_string()
                            } else {
                                retry_after.to_owned()
                            };
                            response
                                .headers_mut()
                                .insert(header::RETRY_AFTER, retry_after.parse().unwrap());
                            response
                        } else {
                            ranged_or_whole(&state.bytes, requested_range, false)
                        }
                    }
                    FixtureBehavior::RetryableFailure => {
                        fixture_response(StatusCode::SERVICE_UNAVAILABLE, &[], false, None)
                    }
                    FixtureBehavior::RangeUnsupported => {
                        fixture_response(StatusCode::OK, &state.bytes, false, None)
                    }
                    FixtureBehavior::ValidRange | FixtureBehavior::DelayedHeadRange(_) => {
                        ranged_or_whole(&state.bytes, requested_range, false)
                    }
                    FixtureBehavior::WrongContentRange => {
                        ranged_or_whole(&state.bytes, requested_range, true)
                    }
                    FixtureBehavior::CorruptChunk => {
                        let mut corrupt = state.bytes.as_ref().clone();
                        if let Some(first) = corrupt.first_mut() {
                            *first ^= 0xff;
                        }
                        ranged_or_whole(&corrupt, requested_range, false)
                    }
                    FixtureBehavior::DropAfterPrefix => {
                        let (start, end) = requested_range
                            .as_deref()
                            .and_then(parse_range)
                            .unwrap_or((0, state.bytes.len().saturating_sub(1) as u64));
                        let end = end.min(state.bytes.len().saturating_sub(1) as u64);
                        let prefix_end = (start + 3).min(end);
                        let prefix = state.bytes[start as usize..=prefix_end as usize].to_vec();
                        let body = futures_util::stream::unfold(
                            (0_u8, Some(bytes::Bytes::from(prefix))),
                            |(step, mut prefix)| async move {
                                match step {
                                    0 => Some((
                                        Ok::<_, std::io::Error>(prefix.take().unwrap()),
                                        (1, prefix),
                                    )),
                                    1 => {
                                        tokio::time::sleep(std::time::Duration::from_millis(25))
                                            .await;
                                        Some((
                                            Err(std::io::Error::new(
                                                std::io::ErrorKind::ConnectionReset,
                                                "fixture drop",
                                            )),
                                            (2, prefix),
                                        ))
                                    }
                                    _ => None,
                                }
                            },
                        );
                        let mut response = Response::new(Body::from_stream(body));
                        response.headers_mut().insert(
                            header::CONTENT_LENGTH,
                            (end - start + 1).to_string().parse().unwrap(),
                        );
                        if requested_range.is_some() {
                            response.headers_mut().insert(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{end}/{}", state.bytes.len())
                                    .parse()
                                    .unwrap(),
                            );
                            response
                                .headers_mut()
                                .insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
                            *response.status_mut() = StatusCode::PARTIAL_CONTENT;
                        }
                        response
                    }
                    FixtureBehavior::ThrottledRange => {
                        throttled_ranged_or_whole(&state.bytes, requested_range, &state.stats).await
                    }
                    FixtureBehavior::ThrottledWhole => {
                        throttled_ranged_or_whole(&state.bytes, None, &state.stats).await
                    }
                    FixtureBehavior::ChunkedWhole => {
                        let split = state.bytes.len() / 2;
                        let first = bytes::Bytes::copy_from_slice(&state.bytes[..split]);
                        let second = bytes::Bytes::copy_from_slice(&state.bytes[split..]);
                        Response::new(Body::from_stream(futures_util::stream::iter([
                            Ok::<_, std::io::Error>(first),
                            Ok::<_, std::io::Error>(second),
                        ])))
                    }
                }
            }
            _ => fixture_response(StatusCode::METHOD_NOT_ALLOWED, &[], false, None),
        }
    }

    fn ranged_or_whole(
        bytes: &[u8],
        requested_range: Option<String>,
        wrong_content_range: bool,
    ) -> Response {
        let Some((start, end)) = requested_range.as_deref().and_then(parse_range) else {
            let body = if wrong_content_range {
                corrupt(bytes)
            } else {
                bytes.to_vec()
            };
            return fixture_response(StatusCode::OK, &body, true, None);
        };
        let end = end.min(bytes.len().saturating_sub(1) as u64);
        let body = bytes[start as usize..=end as usize].to_vec();
        let content_range = if wrong_content_range {
            format!(
                "bytes {}-{}/{}",
                start.saturating_add(1),
                end.saturating_add(1),
                bytes.len()
            )
        } else {
            format!("bytes {start}-{end}/{}", bytes.len())
        };
        fixture_response(
            StatusCode::PARTIAL_CONTENT,
            &body,
            true,
            Some(content_range),
        )
    }

    fn corrupt(bytes: &[u8]) -> Vec<u8> {
        let mut corrupt = bytes.to_vec();
        if let Some(first) = corrupt.first_mut() {
            *first ^= 0xff;
        }
        corrupt
    }

    async fn throttled_ranged_or_whole(
        bytes: &[u8],
        requested_range: Option<String>,
        stats: &Arc<FixtureStats>,
    ) -> Response {
        const NETWORK_CHUNK: usize = 256 * 1024;
        const CHUNK_DELAY: std::time::Duration = std::time::Duration::from_millis(40);

        let (start, end, status) = requested_range
            .as_deref()
            .and_then(parse_range)
            .map(|(start, end)| {
                (
                    start,
                    end.min(bytes.len().saturating_sub(1) as u64),
                    StatusCode::PARTIAL_CONTENT,
                )
            })
            .unwrap_or((0, bytes.len().saturating_sub(1) as u64, StatusCode::OK));
        let body = bytes[start as usize..=end as usize].to_vec();
        let simulated_chunks = body.len().div_ceil(NETWORK_CHUNK) as u32;
        let response_body = if status == StatusCode::PARTIAL_CONTENT {
            let active = stats.active_requests.fetch_add(1, Ordering::Relaxed) + 1;
            stats
                .max_active_requests
                .fetch_max(active, Ordering::Relaxed);
            tokio::time::sleep(CHUNK_DELAY * simulated_chunks).await;
            stats.active_requests.fetch_sub(1, Ordering::Relaxed);
            Body::from(body)
        } else {
            let active = stats.active_requests.fetch_add(1, Ordering::Relaxed) + 1;
            stats
                .max_active_requests
                .fetch_max(active, Ordering::Relaxed);
            let activity = WholeRequestActivity(stats.clone());
            let chunks = body
                .chunks(NETWORK_CHUNK)
                .map(bytes::Bytes::copy_from_slice)
                .collect::<Vec<_>>();
            Body::from_stream(futures_util::stream::unfold(
                (chunks.into_iter(), activity),
                |(mut chunks, activity)| async move {
                    let chunk = chunks.next()?;
                    tokio::time::sleep(CHUNK_DELAY).await;
                    Some((Ok::<_, std::io::Error>(chunk), (chunks, activity)))
                },
            ))
        };
        let mut response = Response::new(response_body);
        *response.status_mut() = status;
        response.headers_mut().insert(
            header::CONTENT_LENGTH,
            (end - start + 1).to_string().parse().unwrap(),
        );
        response
            .headers_mut()
            .insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            "application/octet-stream".parse().unwrap(),
        );
        if status == StatusCode::PARTIAL_CONTENT {
            response.headers_mut().insert(
                header::CONTENT_RANGE,
                format!("bytes {start}-{end}/{}", bytes.len())
                    .parse()
                    .unwrap(),
            );
        }
        response
    }

    struct WholeRequestActivity(Arc<FixtureStats>);

    impl Drop for WholeRequestActivity {
        fn drop(&mut self) {
            self.0.active_requests.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn parse_range(value: &str) -> Option<(u64, u64)> {
        let (start, end) = value.strip_prefix("bytes=")?.split_once('-')?;
        Some((start.parse().ok()?, end.parse().ok()?))
    }

    fn fixture_response(
        status: StatusCode,
        body: &[u8],
        accepts_ranges: bool,
        content_range: Option<String>,
    ) -> Response {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            "application/octet-stream".parse().unwrap(),
        );
        headers.insert(
            header::CONTENT_LENGTH,
            body.len().to_string().parse().unwrap(),
        );
        if accepts_ranges {
            headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
        }
        if let Some(content_range) = content_range {
            headers.insert(header::CONTENT_RANGE, content_range.parse().unwrap());
        }
        let mut response = Response::builder()
            .status(status)
            .body(Body::from(body.to_vec()))
            .unwrap();
        *response.headers_mut() = headers;
        response
    }

    async fn proxy_state(fixtures: &[&Fixture]) -> (AppState, tempfile::TempDir) {
        let fixtures = fixtures
            .iter()
            .map(|fixture| (*fixture, DOCKER_HUB_ROUTE_ID))
            .collect::<Vec<_>>();
        routed_proxy_state(&fixtures).await
    }

    async fn serial_stream_state(fixture: &Fixture) -> (AppState, tempfile::TempDir) {
        let (state, directory) = proxy_state(&[fixture]).await;
        let mut config = (*state.config).clone();
        config.stream_fallback_timeout = std::time::Duration::ZERO;
        config.chunk_concurrency = 1;
        config.parallel_threshold = u64::MAX;
        state.scheduler.update_runtime(&config).await;
        let node = state.nodes.list().await.unwrap().remove(0);
        donkey::db::set_node_max_concurrency(&state.db, node.node.id, 1)
            .await
            .unwrap();
        (state, directory)
    }

    async fn routed_proxy_state(
        fixtures: &[(&Fixture, uuid::Uuid)],
    ) -> (AppState, tempfile::TempDir) {
        let directory = tempfile::tempdir().unwrap();
        let mut config = Config::for_test(directory.path().to_owned());
        config.chunk_size = 4;
        config.chunk_concurrency = 4;
        config.parallel_threshold = 1;
        let state = AppState::new(config).await.unwrap();
        for (index, (fixture, route_id)) in fixtures.iter().enumerate() {
            state
                .nodes
                .create(NodeInput {
                    name: format!("fixture-{index}"),
                    url: fixture.url(),
                    registry_route_id: *route_id,
                    enabled: true,
                    priority: index as i32,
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
        }
        (state, directory)
    }

    async fn authenticated_routed_proxy_state(
        fixtures: &[(&Fixture, uuid::Uuid, &str)],
    ) -> (AppState, tempfile::TempDir) {
        let directory = tempfile::tempdir().unwrap();
        let mut config = Config::for_test(directory.path().to_owned());
        config.registry_auth = Some(SecretString::from("client:password"));
        config.credential_key = Some(SecretString::from("88".repeat(32)));
        let state = AppState::new(config).await.unwrap();
        for (index, (fixture, route_id, secret)) in fixtures.iter().enumerate() {
            state
                .nodes
                .create(NodeInput {
                    name: format!("authenticated-fixture-{index}"),
                    url: fixture.url(),
                    registry_route_id: *route_id,
                    enabled: true,
                    priority: index as i32,
                    max_concurrency: 4,
                    cf_preferred: false,
                    connect_ip_type: "ip".into(),
                    connect_ip: None,
                    auth_mode: "header".into(),
                    auth_username: None,
                    auth_header: Some("x-route-key".into()),
                    auth_secret: Some((*secret).to_owned()),
                })
                .await
                .unwrap();
        }
        (state, directory)
    }

    fn digest(bytes: &[u8]) -> String {
        format!("sha256:{:x}", Sha256::digest(bytes))
    }

    fn blob_path(digest: &str) -> String {
        format!("/v2/{REPOSITORY}/blobs/{digest}")
    }

    async fn request(router: Router, method: Method, uri: &str, range: Option<&str>) -> Response {
        let mut headers = HeaderMap::new();
        if let Some(range) = range {
            headers.insert(header::RANGE, range.parse().unwrap());
        }
        request_with_headers(router, method, uri, headers).await
    }

    async fn request_with_headers(
        router: Router,
        method: Method,
        uri: &str,
        headers: HeaderMap,
    ) -> Response {
        let mut request = http::Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        *request.headers_mut() = headers;
        router.oneshot(request).await.unwrap()
    }

    mod fixture {
        use super::*;

        #[tokio::test]
        async fn serves_a_loopback_range_source_and_records_requests() {
            let bytes = b"fixture-bytes".to_vec();
            let fixture = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let head = reqwest::Client::new()
                .head(format!(
                    "{}v2/{REPOSITORY}/blobs/{}",
                    fixture.url(),
                    digest(&bytes)
                ))
                .send()
                .await
                .unwrap();
            assert_eq!(head.status(), StatusCode::OK);
            assert_eq!(head.headers()[header::CONTENT_LENGTH], "13");
            let response = reqwest::Client::new()
                .get(format!(
                    "{}v2/{REPOSITORY}/blobs/{}",
                    fixture.url(),
                    digest(&bytes)
                ))
                .header(header::RANGE, "bytes=2-5")
                .send()
                .await
                .unwrap();

            assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
            assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes 2-5/13");
            assert_eq!(response.bytes().await.unwrap().as_ref(), b"xtur");
            assert_eq!(fixture.head_count(), 1);
            assert_eq!(fixture.get_count(), 1);
            assert_eq!(fixture.ranges().await, vec![Some("bytes=2-5".into())]);
        }
    }

    mod range {
        use super::*;

        #[tokio::test]
        async fn capability_probes_run_concurrently() {
            let bytes = b"abcdefghijklmnop".to_vec();
            let gate = Arc::new(tokio::sync::Barrier::new(2));
            let first = Fixture::start_with_gate(
                FixtureBehavior::ValidRange,
                bytes.clone(),
                Some(gate.clone()),
            )
            .await;
            let second =
                Fixture::start_with_gate(FixtureBehavior::ValidRange, bytes.clone(), Some(gate))
                    .await;
            let (state, _directory) = proxy_state(&[&first, &second]).await;
            let path = blob_path(&digest(&bytes));
            let response = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                request(registry_router(state), Method::GET, &path, None),
            )
            .await
            .expect("both HEAD requests must start before either can complete");
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(first.head_count(), 1);
            assert_eq!(second.head_count(), 1);
        }

        #[tokio::test]
        async fn reconstructs_exact_bytes_from_multiple_ranges() {
            let bytes = b"0123456789abcdef".to_vec();
            let left = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let right = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&left, &right]).await;
            let digest = digest(&bytes);

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest),
                None,
            )
            .await;

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
            let ranges = left
                .ranges()
                .await
                .into_iter()
                .chain(right.ranges().await)
                .flatten()
                .collect::<BTreeSet<_>>();
            assert_eq!(
                ranges,
                BTreeSet::from([
                    "bytes=0-3".into(),
                    "bytes=4-7".into(),
                    "bytes=8-11".into(),
                    "bytes=12-15".into(),
                ])
            );
        }

        #[tokio::test]
        async fn replaces_a_retryable_source_with_a_healthy_source() {
            let bytes = b"0123456789abcdef".to_vec();
            let failing = Fixture::start(FixtureBehavior::RetryableFailure, bytes.clone()).await;
            let healthy = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&failing, &healthy]).await;
            let digest = digest(&bytes);

            let response = request(
                registry_router(state),
                Method::GET,
                &blob_path(&digest),
                None,
            )
            .await;

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert!(failing.get_count() >= 1);
            assert!(healthy.get_count() >= 4);
        }

        #[tokio::test]
        async fn rejects_wrong_content_range_without_cache_admission() {
            let bytes = b"0123456789abcdef".to_vec();
            let left = Fixture::start(FixtureBehavior::WrongContentRange, bytes.clone()).await;
            let right = Fixture::start(FixtureBehavior::WrongContentRange, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&left, &right]).await;

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;

            assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
            assert_eq!(state.cache.stats().await.unwrap().entries, 0);
        }

        #[tokio::test]
        async fn rejects_corrupt_chunks_without_cache_admission() {
            let bytes = b"0123456789abcdef".to_vec();
            let left = Fixture::start(FixtureBehavior::CorruptChunk, bytes.clone()).await;
            let right = Fixture::start(FixtureBehavior::CorruptChunk, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&left, &right]).await;

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;

            assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
            assert_eq!(state.cache.stats().await.unwrap().entries, 0);
        }

        #[tokio::test]
        async fn retries_a_digest_mismatch_from_an_alternate_node() {
            let bytes = vec![b'd'; 2 * 1024 * 1024];
            let corrupt = Fixture::start(FixtureBehavior::CorruptChunk, bytes.clone()).await;
            let healthy = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.parallel_threshold = 1;
            config.chunk_size = 256 * 1024;
            config.chunk_concurrency = 4;
            config.scheduler_policy = donkey::config::SchedulerPolicy::SpeedFirst;
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&corrupt, &healthy].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("digest-recovery-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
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
            }

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert!(corrupt.get_count() > 0);
            assert!(healthy.get_count() > 0);
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
            assert!(state.scheduler.stats().parallel_blobs >= 1);
        }
    }

    mod cache {
        use super::*;

        #[tokio::test]
        async fn falls_back_to_full_fetch_then_reuses_the_completed_cache_object() {
            let bytes = b"0123456789abcdef".to_vec();
            let fixture = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&fixture]).await;
            let digest = digest(&bytes);
            let path = blob_path(&digest);
            let router = registry_router(state);

            let first = request(router.clone(), Method::GET, &path, None).await;
            assert_eq!(first.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(first.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(fixture.head_count(), 1);
            assert_eq!(fixture.get_count(), 1);
            assert_eq!(fixture.ranges().await, vec![None]);

            let second = request(router.clone(), Method::GET, &path, None).await;
            assert_eq!(second.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(second.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(fixture.get_count(), 1);

            let head = request(router.clone(), Method::HEAD, &path, None).await;
            assert_eq!(head.status(), StatusCode::OK);
            assert_eq!(head.headers()["docker-content-digest"], digest);
            assert_eq!(head.headers()[header::CONTENT_LENGTH], "16");
            assert_eq!(
                to_bytes(head.into_body(), usize::MAX).await.unwrap().len(),
                0
            );
            assert_eq!(fixture.head_count(), 1);

            let range = request(router, Method::GET, &path, Some("bytes=2-5")).await;
            assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
            assert_eq!(range.headers()[header::CONTENT_RANGE], "bytes 2-5/16");
            assert_eq!(
                to_bytes(range.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                b"2345"
            );
            assert_eq!(fixture.head_count(), 1);
            assert_eq!(fixture.get_count(), 1);
        }

        #[tokio::test]
        async fn accepts_docker_mirror_namespace_query_and_reuses_blob_cache() {
            let bytes = b"query-aware-blob".to_vec();
            let fixture = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&fixture]).await;
            let digest = digest(&bytes);
            let path = blob_path(&digest);
            let query_path = format!("{path}?ns=docker.io");
            let router = registry_router(state.clone());

            let first = request(router.clone(), Method::GET, &query_path, None).await;
            assert_eq!(first.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(first.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
            let first_metrics = state.transfer_metrics.snapshot().lifetime;
            assert_eq!(first_metrics.blob_get_requests, 1);
            assert_eq!(first_metrics.blob_get_hits, 0);
            assert_eq!(first_metrics.blob_get_misses, 1);
            assert_eq!(first_metrics.cache_admissions_succeeded, 1);
            assert_eq!(first_metrics.cache_bytes_admitted, bytes.len() as u64);
            assert_eq!(first_metrics.upstream_bytes_fetched, bytes.len() as u64);
            assert_eq!(first_metrics.cache_bytes_served, bytes.len() as u64);

            let second = request(router, Method::GET, &path, None).await;
            assert_eq!(second.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(second.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(fixture.get_count(), 1);
            let second_metrics = state.transfer_metrics.snapshot().lifetime;
            assert_eq!(second_metrics.blob_get_requests, 2);
            assert_eq!(second_metrics.blob_get_hits, 1);
            assert_eq!(second_metrics.blob_get_misses, 1);
            assert_eq!(second_metrics.cache_bytes_served, (bytes.len() * 2) as u64);
            assert_eq!(second_metrics.upstream_bytes_fetched, bytes.len() as u64);
        }

        #[tokio::test]
        #[ignore = "loopback-only cache timing diagnostic; not part of CI"]
        async fn diagnostic_cache_cold_and_warm_percentiles() {
            let samples = std::env::var("DONKEY_BENCHMARK_SAMPLES")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(10)
                .clamp(1, 100);
            let bytes = vec![b'b'; 2 * 1024 * 1024 + 17];
            let fixture = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&fixture]).await;
            let path = blob_path(&digest(&bytes));
            let router = registry_router(state.clone());
            let mut cold = Vec::with_capacity(samples);
            let mut warm = Vec::with_capacity(samples);

            for _ in 0..samples {
                state.cache.clear_all().await.unwrap();
                let started = std::time::Instant::now();
                let response = request(router.clone(), Method::GET, &path, None).await;
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap()
                        .len(),
                    bytes.len()
                );
                cold.push(started.elapsed().as_millis());
            }
            for _ in 0..samples {
                let started = std::time::Instant::now();
                let response = request(router.clone(), Method::GET, &path, None).await;
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap()
                        .len(),
                    bytes.len()
                );
                warm.push(started.elapsed().as_millis());
            }

            eprintln!(
                "cache diagnostic: {}",
                serde_json::json!({
                    "samples": samples,
                    "cold_ms": percentile_ms(&cold),
                    "warm_ms": percentile_ms(&warm),
                    "metrics": state.transfer_metrics.snapshot(),
                })
            );
        }

        #[tokio::test]
        async fn concurrent_stream_misses_share_one_upstream_transfer() {
            let bytes = vec![b's'; 1024 * 1024 + 17];
            let fixture = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.parallel_threshold = bytes.len() as u64 + 1;
            let state = AppState::new(config).await.unwrap();
            state
                .nodes
                .create(NodeInput {
                    name: "single-stream-flight".into(),
                    url: fixture.url(),
                    registry_route_id: DOCKER_HUB_ROUTE_ID,
                    enabled: true,
                    priority: 0,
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

            let path = blob_path(&digest(&bytes));
            let router = registry_router(state.clone());
            let first = request(router.clone(), Method::GET, &path, None).await;
            assert_eq!(first.status(), StatusCode::OK);
            let second =
                tokio::spawn(async move { request(router, Method::GET, &path, None).await });
            assert_eq!(
                to_bytes(first.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            let second = second.await.unwrap();
            assert_eq!(second.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(second.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(fixture.get_count(), 1);
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
        }

        #[tokio::test]
        async fn chunked_upstream_response_is_streamed_and_cached() {
            for fallback_timeout in [
                std::time::Duration::ZERO,
                std::time::Duration::from_secs(10),
            ] {
                assert_chunked_upstream_is_cached(fallback_timeout).await;
            }
        }

        async fn assert_chunked_upstream_is_cached(fallback_timeout: std::time::Duration) {
            let bytes = vec![b'u'; 1024 * 1024 + 9];
            let fixture = Fixture::start(FixtureBehavior::ChunkedWhole, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = fallback_timeout;
            let state = AppState::new(config).await.unwrap();
            state
                .nodes
                .create(NodeInput {
                    name: "chunked-upstream".into(),
                    url: fixture.url(),
                    registry_route_id: DOCKER_HUB_ROUTE_ID,
                    enabled: true,
                    priority: 0,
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
            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
            assert_eq!(state.cache.stats().await.unwrap().bytes, bytes.len() as u64);
            let cached = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(cached.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(cached.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(fixture.get_count(), 1);
        }

        #[tokio::test]
        async fn corrupt_full_stream_partial_is_removed_after_digest_failure() {
            let bytes = vec![b'v'; 1024 * 1024 + 3];
            let fixture = Fixture::start(FixtureBehavior::CorruptChunk, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            let state = AppState::new(config).await.unwrap();
            state
                .nodes
                .create(NodeInput {
                    name: "corrupt-stream-partial".into(),
                    url: fixture.url(),
                    registry_route_id: DOCKER_HUB_ROUTE_ID,
                    enabled: true,
                    priority: 0,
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
            let path = blob_path(&digest(&bytes));
            let key = donkey::cache::CacheStore::key(
                &DOCKER_HUB_ROUTE_ID.to_string(),
                &path,
                None,
                false,
            );
            let partial = state.cache.temp_dir().join(&key).join("object.partial");
            tokio::fs::create_dir_all(partial.parent().unwrap())
                .await
                .unwrap();
            tokio::fs::write(&partial, vec![b'x'; bytes.len()])
                .await
                .unwrap();
            let response = request(registry_router(state.clone()), Method::GET, &path, None).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert!(to_bytes(response.into_body(), usize::MAX).await.is_err());
            assert!(tokio::fs::metadata(&partial).await.is_err());
            assert_eq!(state.cache.stats().await.unwrap().entries, 0);
        }

        #[tokio::test]
        async fn cached_blob_is_protected_until_response_body_finishes() {
            let bytes = vec![b'k'; 1024 * 1024];
            let fixture = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&fixture]).await;
            let digest = digest(&bytes);
            let path = blob_path(&digest);
            let router = registry_router(state.clone());
            let first = request(router.clone(), Method::GET, &path, None).await;
            assert_eq!(
                to_bytes(first.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );

            let cached = request(router, Method::GET, &path, None).await;
            let key = donkey::cache::CacheStore::key(
                &DOCKER_HUB_ROUTE_ID.to_string(),
                &format!("/v2/{REPOSITORY}/blobs/{digest}"),
                None,
                false,
            );
            let cache = state.cache.clone();
            let mut remove = tokio::spawn(async move { cache.remove(&key).await });
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(50), &mut remove)
                    .await
                    .is_err()
            );
            assert_eq!(
                to_bytes(cached.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            tokio::time::timeout(std::time::Duration::from_secs(1), remove)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }

        #[tokio::test]
        async fn authorization_scopes_do_not_share_cache_admission_across_routes() {
            let bytes = b"same-verified-blob".to_vec();
            let docker = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let ghcr = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let (state, _directory) =
                routed_proxy_state(&[(&docker, DOCKER_HUB_ROUTE_ID), (&ghcr, GHCR_ROUTE_ID)]).await;
            let digest = digest(&bytes);
            let docker_path = blob_path(&digest);
            let ghcr_path = format!("/v2/ghcr/{REPOSITORY}/blobs/{digest}");
            let router = registry_router(state.clone());

            for (path, authorization) in [
                (docker_path.as_str(), "Bearer docker-scope"),
                (ghcr_path.as_str(), "Bearer ghcr-scope"),
            ] {
                let mut headers = HeaderMap::new();
                headers.insert(header::AUTHORIZATION, authorization.parse().unwrap());
                let response =
                    request_with_headers(router.clone(), Method::GET, path, headers.clone()).await;
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap()
                        .as_ref(),
                    bytes
                );

                let cached = request_with_headers(router.clone(), Method::GET, path, headers).await;
                assert_eq!(cached.status(), StatusCode::OK);
            }

            assert_eq!(state.cache.stats().await.unwrap().entries, 2);
            assert_eq!(docker.head_count(), 1);
            assert_eq!(docker.get_count(), 1);
            assert_eq!(ghcr.head_count(), 1);
            assert_eq!(ghcr.get_count(), 1);
        }

        #[tokio::test]
        async fn resumes_partial_blob_from_another_node() {
            assert_resume_after_failure(FixtureBehavior::DropAfterPrefix, 12).await;
        }

        #[tokio::test]
        async fn resumes_from_zero_after_discarding_an_invalid_partial() {
            assert_resume_after_failure(FixtureBehavior::WrongContentRange, 0).await;
        }

        async fn assert_resume_after_failure(behavior: FixtureBehavior, healthy_start: u64) {
            let bytes = vec![b'x'; 8 * 1024 * 1024 + 4];
            let failing = Fixture::start(behavior, bytes.clone()).await;
            let healthy = Fixture::start(
                FixtureBehavior::DelayedHeadRange(std::time::Duration::from_secs(1)),
                bytes.clone(),
            )
            .await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.parallel_threshold = bytes.len() as u64 + 1;
            config.scheduler_policy = donkey::config::SchedulerPolicy::SpeedFirst;
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&failing, &healthy].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("fixture-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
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
            }
            let digest = digest(&bytes);
            let path = blob_path(&digest);
            let key = donkey::cache::CacheStore::key(
                &DOCKER_HUB_ROUTE_ID.to_string(),
                &format!("/v2/{REPOSITORY}/blobs/{digest}"),
                None,
                false,
            );
            let partial_dir = directory.path().join("cache/tmp").join(&key);
            tokio::fs::create_dir_all(&partial_dir).await.unwrap();
            tokio::fs::write(partial_dir.join("object.partial"), &bytes[..8])
                .await
                .unwrap();
            let router = registry_router(state.clone());
            let second = request(router, Method::GET, &path, None).await;
            assert_eq!(second.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(second.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(
                failing.ranges().await,
                vec![Some(format!("bytes=8-{}", bytes.len() - 1))]
            );
            assert_eq!(
                healthy.ranges().await,
                vec![Some(format!("bytes={healthy_start}-{}", bytes.len() - 1))]
            );
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
        }

        #[tokio::test]
        async fn streaming_resumes_after_source_body_disconnect() {
            let bytes = vec![b'z'; 1024 * 1024 + 17];
            let failing = Fixture::start(FixtureBehavior::DropAfterPrefix, bytes.clone()).await;
            let healthy = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&failing, &healthy].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("stream-fixture-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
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
            }

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert!(healthy.ranges().await.iter().any(|range| {
                range
                    .as_deref()
                    .is_some_and(|value| value.starts_with("bytes=4-"))
            }));
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
        }

        #[tokio::test]
        async fn streaming_empty_range_bodies_exhaust_one_cross_response_budget() {
            let bytes = vec![b'e'; 32];
            let fixture = Fixture::start(
                FixtureBehavior::EmptyRangeBody(std::time::Duration::from_millis(20)),
                bytes.clone(),
            )
            .await;
            let (state, _directory) = serial_stream_state(&fixture).await;
            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                to_bytes(response.into_body(), usize::MAX),
            )
            .await
            .expect("valid 206 headers must not reset the no-progress budget");
            assert!(result.is_err());
            assert!(fixture.get_count() <= 4);
            assert_eq!(state.cache.stats().await.unwrap().entries, 0);
        }

        #[tokio::test]
        async fn streaming_zero_progress_disconnect_releases_blob_and_node_leases() {
            for behavior in [
                FixtureBehavior::EmptyRangeBody(std::time::Duration::from_secs(30)),
                FixtureBehavior::EmptyChunkedBody(std::time::Duration::from_secs(30)),
            ] {
                let bytes = vec![b'c'; 32];
                let fixture = Fixture::start(behavior, bytes.clone()).await;
                let (state, _directory) = serial_stream_state(&fixture).await;
                let router = registry_router(state.clone());
                let path = blob_path(&digest(&bytes));
                let abandoned = request(router.clone(), Method::GET, &path, None).await;
                assert!(abandoned.status().is_success());
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                drop(abandoned);
                let next = tokio::time::timeout(
                    std::time::Duration::from_millis(500),
                    request(router, Method::GET, &path, None),
                )
                .await
                .expect("client closure must cancel a pending body read and release both leases");
                assert!(next.status().is_success());
                drop(next);
                assert_eq!(fixture.get_count(), 2);
                assert_eq!(state.cache.stats().await.unwrap().entries, 0);
            }
        }

        #[tokio::test]
        async fn streaming_real_offset_progress_resets_the_stall_budget() {
            let bytes = vec![b'p'; 32];
            let fixture = Fixture::start(FixtureBehavior::DropAfterPrefix, bytes.clone()).await;
            let (state, _directory) = serial_stream_state(&fixture).await;
            let mut config = (*state.config).clone();
            config.upstream_timeout = std::time::Duration::from_millis(150);
            state.upstream.update_runtime(&config).await;
            let started = std::time::Instant::now();
            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            let body = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                to_bytes(response.into_body(), usize::MAX),
            )
            .await
            .unwrap()
            .expect("a progressing transfer must not have a fixed total time or response limit");
            assert_eq!(body.as_ref(), bytes);
            assert!(started.elapsed() > config.upstream_timeout);
            assert!(fixture.get_count() > 4);
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
        }

        #[tokio::test]
        async fn streaming_slow_read_preserves_node_capacity_samples() {
            for behavior in [
                FixtureBehavior::RangeUnsupported,
                FixtureBehavior::ChunkedWhole,
            ] {
                let bytes = vec![b's'; 4 * 1024 * 1024];
                let fixture = Fixture::start(behavior, bytes.clone()).await;
                let (state, _directory) = serial_stream_state(&fixture).await;
                let node = state.nodes.list().await.unwrap().remove(0);
                state
                    .nodes
                    .record_transfer(
                        node.node.id,
                        64 * 1024 * 1024,
                        std::time::Duration::from_secs(1),
                        true,
                    )
                    .await;
                let before = state.nodes.list().await.unwrap().remove(0).metric;
                let response = request(
                    registry_router(state.clone()),
                    Method::GET,
                    &blob_path(&digest(&bytes)),
                    None,
                )
                .await;
                assert_eq!(response.status(), StatusCode::OK);
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                assert_eq!(
                    to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap()
                        .as_ref(),
                    bytes,
                );
                let after = state.nodes.list().await.unwrap().remove(0).metric;
                assert_eq!(
                    after.speed_bps, before.speed_bps,
                    "downstream stalls must not change node speed"
                );
                assert_eq!(after.current_bps, before.current_bps);
                assert_eq!(after.total_bytes, before.total_bytes + bytes.len() as i64);
                assert!(after.healthy);
                assert_eq!(after.success_rate, before.success_rate);
                assert_eq!(state.cache.stats().await.unwrap().entries, 1);
            }
        }

        #[tokio::test]
        async fn streaming_unknown_length_client_idle_timeout_does_not_penalize_upstream() {
            let bytes = vec![b'i'; 4 * 1024 * 1024];
            let fixture = Fixture::start(FixtureBehavior::ChunkedWhole, bytes.clone()).await;
            let (state, _directory) = serial_stream_state(&fixture).await;
            let mut config = (*state.config).clone();
            config.upstream_timeout = std::time::Duration::from_millis(100);
            state.upstream.update_runtime(&config).await;
            let node = state.nodes.list().await.unwrap().remove(0);
            state
                .nodes
                .record_transfer(
                    node.node.id,
                    64 * 1024 * 1024,
                    std::time::Duration::from_secs(1),
                    true,
                )
                .await;
            let before = state.nodes.list().await.unwrap().remove(0).metric;
            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert!(to_bytes(response.into_body(), usize::MAX).await.is_err());
            let after = state.nodes.list().await.unwrap().remove(0).metric;
            assert_eq!(after.success_rate, before.success_rate);
            assert_eq!(after.speed_bps, before.speed_bps);
            assert_eq!(after.current_bps, before.current_bps);
            assert!(after.healthy);
            assert_eq!(state.cache.stats().await.unwrap().entries, 0);
        }

        #[tokio::test]
        async fn streaming_reuses_partial_bytes_after_client_reconnects() {
            let bytes = vec![b'p'; 1024 * 1024 + 31];
            let failing = Fixture::start(FixtureBehavior::DropAfterPrefix, bytes.clone()).await;
            let healthy = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            let state = AppState::new(config).await.unwrap();
            state
                .nodes
                .create(NodeInput {
                    name: "disconnecting-stream".into(),
                    url: failing.url(),
                    registry_route_id: DOCKER_HUB_ROUTE_ID,
                    enabled: true,
                    priority: 0,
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
            let path = blob_path(&digest(&bytes));

            let abandoned = request(registry_router(state.clone()), Method::GET, &path, None).await;
            drop(abandoned);
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;

            state
                .nodes
                .create(NodeInput {
                    name: "resume-stream".into(),
                    url: healthy.url(),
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

            let resumed = request(registry_router(state.clone()), Method::GET, &path, None).await;
            assert_eq!(
                to_bytes(resumed.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert!(healthy.ranges().await.iter().any(|range| {
                range
                    .as_deref()
                    .and_then(parse_range)
                    .is_some_and(|(start, _)| start > 0)
            }));
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
        }

        #[tokio::test]
        async fn streaming_spreads_distinct_blobs_across_balanced_nodes() {
            let bytes = b"balanced-stream-body".to_vec();
            let first = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let second = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let third = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&first, &second, &third].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("balanced-stream-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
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
            }
            let digest = digest(&bytes);
            let router = registry_router(state.clone());
            for repository in 0..12 {
                state.cache.clear_all().await.unwrap();
                let path = format!("/v2/team/widget-{repository}/blobs/{digest}");
                let response = request(router.clone(), Method::GET, &path, None).await;
                assert_eq!(
                    to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap()
                        .as_ref(),
                    bytes
                );
            }

            let used = [first.get_count(), second.get_count(), third.get_count()]
                .into_iter()
                .filter(|count| *count > 0)
                .count();
            assert_eq!(used, 3);
        }

        #[tokio::test]
        async fn streaming_parallelizes_one_blob_across_range_nodes() {
            let bytes = b"0123456789abcdef".to_vec();
            let first = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let second = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.parallel_threshold = 1;
            config.chunk_size = 4;
            config.chunk_concurrency = 4;
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&first, &second].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("parallel-stream-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
                        max_concurrency: 2,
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
            }

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert!(first.ranges().await.iter().any(Option::is_some));
            assert!(second.ranges().await.iter().any(Option::is_some));
            let cache = state.cache.stats().await.unwrap();
            assert_eq!(cache.entries, 1);
            assert_eq!(cache.bytes, bytes.len() as u64);
            assert_eq!(state.traffic.snapshot().response_bytes, bytes.len() as u64);
            let scheduler = state.scheduler.stats();
            assert!(scheduler.parallel_blobs >= 1);
            assert_eq!(scheduler.last_chunk_size, 4);
        }

        #[tokio::test]
        async fn streaming_parallel_stalled_chunk_fails_over_to_another_node() {
            // 一个节点的 Range 请求只回响应头、不吐数据：分片必须在无进展超时后
            // 放弃它并换节点，而不是让整个流一直等下去（顺序路径早已有 30s 上限）。
            let bytes = b"0123456789abcdef".to_vec();
            let stalled = Fixture::start(
                FixtureBehavior::EmptyRangeBody(std::time::Duration::from_secs(30)),
                bytes.clone(),
            )
            .await;
            let healthy = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.parallel_threshold = 1;
            config.chunk_size = 4;
            config.upstream_timeout = std::time::Duration::from_millis(300);
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&stalled, &healthy].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("parallel-stall-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
                        max_concurrency: 2,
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
            }

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                to_bytes(response.into_body(), usize::MAX),
            )
            .await
            .expect("a stalled chunk must not hang the stream")
            .unwrap();
            assert_eq!(body.as_ref(), bytes);
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
            assert!(stalled.ranges().await.iter().any(Option::is_some));
        }

        #[tokio::test]
        async fn streaming_parallel_chunk_scheduling_skips_slow_sources() {
            // 慢源不该领分片：分片按序交付，一个慢源上的分片会拖住整层。
            // 三个源里两个快（16 MiB/s）、一个慢（16 KiB/s），只有快的两条
            // 应该收到 Range 分片请求。
            let bytes = b"0123456789abcdef".to_vec();
            let fast_a = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let fast_b = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let slow = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.parallel_threshold = 1;
            config.chunk_size = 4;
            config.chunk_concurrency = 4;
            let state = AppState::new(config).await.unwrap();
            let fixtures = [&fast_a, &fast_b, &slow];
            let mut ids = Vec::new();
            for (index, fixture) in fixtures.iter().enumerate() {
                let view = state
                    .nodes
                    .create(NodeInput {
                        name: format!("speed-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
                        max_concurrency: 2,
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
                ids.push(view.node.id);
            }
            state
                .nodes
                .record_transfer(
                    ids[0],
                    16 * 1024 * 1024,
                    std::time::Duration::from_secs(1),
                    true,
                )
                .await;
            state
                .nodes
                .record_transfer(
                    ids[1],
                    16 * 1024 * 1024,
                    std::time::Duration::from_secs(1),
                    true,
                )
                .await;
            state
                .nodes
                .record_transfer(ids[2], 16 * 1024, std::time::Duration::from_secs(1), true)
                .await;

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                to_bytes(response.into_body(), usize::MAX),
            )
            .await
            .expect("slow source must not be given chunks")
            .unwrap();
            assert_eq!(body.as_ref(), bytes);
            assert!(
                slow.ranges().await.iter().all(Option::is_none),
                "the slow source must not receive range chunk requests"
            );
            assert!(fast_a.ranges().await.iter().any(Option::is_some));
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
        }

        #[tokio::test]
        async fn streaming_parallel_reads_finish_while_downstream_is_paused() {
            const CHUNK: usize = 64 * 1024;
            let bytes = vec![b'b'; 20 * CHUNK];
            let fixture = Fixture::start(FixtureBehavior::ThrottledRange, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&fixture]).await;
            let mut config = (*state.config).clone();
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.chunk_size = CHUNK as u64;
            config.upstream_timeout = std::time::Duration::from_millis(400);
            state.scheduler.update_runtime(&config).await;
            state.upstream.update_runtime(&config).await;
            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    let node = state.nodes.list().await.unwrap().remove(0);
                    if node.metric.total_bytes >= (12 * CHUNK) as i64 {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("already-started Range reads must finish independently of downstream polling");
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes,
            );
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
        }

        #[tokio::test]
        async fn streaming_parallel_body_larger_than_memory_budget_is_collected() {
            let bytes = vec![b'm'; 68 * 1024 * 1024];
            let fixture = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&fixture]).await;
            let mut config = (*state.config).clone();
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.chunk_size = 4 * 1024 * 1024;
            state.scheduler.update_runtime(&config).await;
            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = tokio::time::timeout(
                std::time::Duration::from_secs(20),
                to_bytes(response.into_body(), usize::MAX),
            )
            .await
            .expect("delivered HTTP frames must not retain proxy-owned byte reservations")
            .unwrap();
            assert_eq!(body.as_ref(), bytes);
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
        }

        #[tokio::test]
        async fn streaming_saturated_byte_budget_still_enforces_client_idle_timeout() {
            const CHUNK: u64 = 8 * 1024 * 1024;
            let bytes = vec![b'q'; 72 * 1024 * 1024];
            let fixture = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let (state, _directory) = proxy_state(&[&fixture]).await;
            let mut config = (*state.config).clone();
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.chunk_size = CHUNK;
            config.upstream_timeout = std::time::Duration::from_secs(2);
            state.scheduler.update_runtime(&config).await;
            state.upstream.update_runtime(&config).await;
            let path = blob_path(&digest(&bytes));
            let key = donkey::cache::CacheStore::key(
                &DOCKER_HUB_ROUTE_ID.to_string(),
                &path,
                None,
                false,
            );
            let partial = state.cache.temp_dir().join(key).join("object.partial");
            let response = request(registry_router(state.clone()), Method::GET, &path, None).await;
            assert_eq!(response.status(), StatusCode::OK);
            tokio::time::timeout(std::time::Duration::from_secs(20), async {
                loop {
                    if tokio::fs::metadata(&partial)
                        .await
                        .is_ok_and(|metadata| metadata.len() >= 5 * CHUNK)
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the byte budget must fill before the client-idle interval starts");
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(20),
                to_bytes(response.into_body(), usize::MAX),
            )
            .await
            .unwrap();
            let error = result
                .expect_err("waiting on byte capacity must not bypass the client idle budget");
            assert!(
                error
                    .to_string()
                    .contains("stream byte capacity remained unavailable"),
                "{error:?}"
            );
            assert_eq!(state.cache.stats().await.unwrap().entries, 0);
        }

        #[tokio::test]
        async fn single_node_capacity_parallelizes_one_blob() {
            let bytes = vec![b'p'; 1024 * 1024];
            let fixture = Fixture::start(FixtureBehavior::ThrottledRange, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.parallel_threshold = 1;
            config.chunk_size = 256 * 1024;
            config.chunk_concurrency = 4;
            let state = AppState::new(config).await.unwrap();
            state
                .nodes
                .create(NodeInput {
                    name: "single-node-parallel".into(),
                    url: fixture.url(),
                    registry_route_id: DOCKER_HUB_ROUTE_ID,
                    enabled: true,
                    priority: 0,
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

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;

            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert!(fixture.max_active_requests() > 1);
            assert!(state.scheduler.stats().parallel_blobs >= 1);
        }

        #[tokio::test]
        async fn streaming_parallel_retries_transient_ranges_after_initial_get_success() {
            for status in [
                StatusCode::TOO_MANY_REQUESTS,
                StatusCode::SERVICE_UNAVAILABLE,
            ] {
                let bytes = vec![b't'; 32];
                let fixture =
                    Fixture::start(FixtureBehavior::TransientRange(status, "1"), bytes.clone())
                        .await;
                let (state, _directory) = proxy_state(&[&fixture]).await;
                let mut config = (*state.config).clone();
                config.stream_fallback_timeout = std::time::Duration::ZERO;
                config.chunk_concurrency = 2;
                state.scheduler.update_runtime(&config).await;

                let response = request(
                    registry_router(state.clone()),
                    Method::GET,
                    &blob_path(&digest(&bytes)),
                    None,
                )
                .await;
                assert_eq!(response.status(), StatusCode::OK);
                let body = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    to_bytes(response.into_body(), usize::MAX),
                )
                .await
                .expect("transient Range failures must have a bounded retry budget")
                .expect("a transient Range failure must not exclude its source");
                assert_eq!(body.as_ref(), bytes);
                let attempts = fixture.state.stats.range_attempts.lock().await;
                let (first_range, first_time) = &attempts[0];
                let (_, retried_at) = attempts
                    .iter()
                    .skip(1)
                    .find(|(range, _)| range == first_range)
                    .expect("the failed Range must be retried");
                assert!(
                    retried_at.duration_since(*first_time) >= std::time::Duration::from_secs(1)
                );
                assert_eq!(state.cache.stats().await.unwrap().entries, 1);
            }
        }

        #[tokio::test]
        async fn streaming_parallel_retry_after_seconds_and_http_date_are_capped() {
            for retry_after in ["999999999", "http-date"] {
                let bytes = vec![b'r'; 16];
                let fixture = Fixture::start(
                    FixtureBehavior::TransientRange(StatusCode::SERVICE_UNAVAILABLE, retry_after),
                    bytes.clone(),
                )
                .await;
                let (state, _directory) = proxy_state(&[&fixture]).await;
                let mut config = (*state.config).clone();
                config.stream_fallback_timeout = std::time::Duration::ZERO;
                config.chunk_concurrency = 2;
                state.scheduler.update_runtime(&config).await;
                let response = request(
                    registry_router(state.clone()),
                    Method::GET,
                    &blob_path(&digest(&bytes)),
                    None,
                )
                .await;
                let body = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    to_bytes(response.into_body(), usize::MAX),
                )
                .await
                .expect("Retry-After must not delay a request without an upper bound")
                .unwrap();
                assert_eq!(body.as_ref(), bytes);
                let attempts = fixture.state.stats.range_attempts.lock().await;
                let (range, failed_at) = &attempts[0];
                let (_, retried_at) = attempts
                    .iter()
                    .skip(1)
                    .find(|(next, _)| next == range)
                    .unwrap();
                assert!(retried_at.duration_since(*failed_at) >= std::time::Duration::from_secs(2));
            }
        }

        #[tokio::test]
        async fn streaming_disconnect_cancels_retry_after_backoff() {
            let bytes = vec![b'b'; 16];
            let fixture = Fixture::start(
                FixtureBehavior::TransientRange(StatusCode::SERVICE_UNAVAILABLE, "999999999"),
                bytes.clone(),
            )
            .await;
            let (state, _directory) = proxy_state(&[&fixture]).await;
            let mut config = (*state.config).clone();
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.chunk_concurrency = 2;
            state.scheduler.update_runtime(&config).await;
            let router = registry_router(state.clone());
            let path = blob_path(&digest(&bytes));
            let abandoned = request(router.clone(), Method::GET, &path, None).await;
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while fixture.state.stats.range_attempts.lock().await.is_empty() {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            drop(abandoned);
            let next = tokio::time::timeout(
                std::time::Duration::from_millis(500),
                request(router, Method::GET, &path, None),
            )
            .await
            .expect(
                "a cancelled relay must release its Blob lease without waiting for Retry-After",
            );
            assert!(next.status().is_success());
            drop(next);
        }

        #[tokio::test]
        async fn streaming_missing_blob_does_not_penalize_node_health() {
            for behavior in [FixtureBehavior::MissingBlob, FixtureBehavior::MissingRange] {
                let bytes = vec![b'm'; 32];
                let fixture = Fixture::start(behavior, bytes.clone()).await;
                let (state, _directory) = proxy_state(&[&fixture]).await;
                let mut config = (*state.config).clone();
                config.stream_fallback_timeout = std::time::Duration::ZERO;
                config.chunk_concurrency = 2;
                state.scheduler.update_runtime(&config).await;
                let before = state.nodes.list().await.unwrap().remove(0).metric;
                let response = request(
                    registry_router(state.clone()),
                    Method::GET,
                    &blob_path(&digest(&bytes)),
                    None,
                )
                .await;
                if response.status().is_success() {
                    assert!(to_bytes(response.into_body(), usize::MAX).await.is_err());
                } else {
                    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
                }
                let after = state.nodes.list().await.unwrap().remove(0).metric;
                assert_eq!(
                    after.success_rate, before.success_rate,
                    "a missing object is not a node failure"
                );
                assert_eq!(after.healthy, before.healthy);
                assert_eq!(state.scheduler.stats().cooling_nodes, 0);
                assert_eq!(state.cache.stats().await.unwrap().entries, 0);
            }
        }

        #[tokio::test]
        async fn streaming_parallel_skips_a_cooling_failed_node() {
            let bytes = vec![b'c'; 1024 * 1024];
            let failing = Fixture::start(FixtureBehavior::RetryableFailure, bytes.clone()).await;
            let healthy = Fixture::start(FixtureBehavior::ThrottledRange, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.parallel_threshold = 1;
            config.chunk_size = 256 * 1024;
            config.chunk_concurrency = 4;
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&failing, &healthy].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("cooling-stream-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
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
            }

            let response = request(
                registry_router(state),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert_eq!(failing.get_count(), 1);
            assert!(healthy.max_active_requests() > 1);
        }

        #[tokio::test]
        async fn parallel_filters_nodes_that_do_not_support_range() {
            let bytes = vec![b'r'; 2 * 1024 * 1024];
            let ranged = Fixture::start(FixtureBehavior::ValidRange, bytes.clone()).await;
            let whole_only = Fixture::start(FixtureBehavior::RangeUnsupported, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.parallel_threshold = 1;
            config.chunk_size = 256 * 1024;
            config.chunk_concurrency = 4;
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&ranged, &whole_only].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("range-capability-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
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
            }

            let response = request(
                registry_router(state.clone()),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                bytes
            );
            assert!(ranged.ranges().await.iter().any(Option::is_some));
            assert!(whole_only.ranges().await.iter().all(Option::is_none));
            assert_eq!(state.cache.stats().await.unwrap().entries, 1);
        }

        #[tokio::test]
        async fn node_concurrency_limit_is_global_across_streams() {
            let bytes = vec![b'g'; 1024 * 1024];
            let first = Fixture::start(FixtureBehavior::ThrottledRange, bytes.clone()).await;
            let second = Fixture::start(FixtureBehavior::ThrottledRange, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.parallel_threshold = 1;
            config.chunk_size = 256 * 1024;
            config.chunk_concurrency = 4;
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&first, &second].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("global-limit-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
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
            }
            let router = registry_router(state);
            let path = blob_path(&digest(&bytes));
            let pull = |authorization: &'static str| {
                let router = router.clone();
                let path = path.clone();
                let bytes = bytes.clone();
                async move {
                    let mut headers = HeaderMap::new();
                    headers.insert(header::AUTHORIZATION, authorization.parse().unwrap());
                    let response = request_with_headers(router, Method::GET, &path, headers).await;
                    assert_eq!(
                        to_bytes(response.into_body(), usize::MAX)
                            .await
                            .unwrap()
                            .as_ref(),
                        bytes
                    );
                }
            };
            tokio::join!(pull("Bearer first-scope"), pull("Bearer second-scope"));
            assert!(first.max_active_requests() <= 1);
            assert!(second.max_active_requests() <= 1);
            assert!(first.get_count() > 0 && second.get_count() > 0);
        }

        #[tokio::test]
        async fn whole_download_waits_for_node_capacity() {
            assert_whole_download_waits_for_node_capacity(false).await;
        }

        #[tokio::test]
        async fn streaming_download_waits_for_node_capacity() {
            assert_whole_download_waits_for_node_capacity(true).await;
        }

        #[tokio::test]
        async fn stalled_stream_clients_release_node_capacity() {
            for behavior in [
                FixtureBehavior::RangeUnsupported,
                FixtureBehavior::ChunkedWhole,
            ] {
                let bytes = vec![b's'; 4 * 1024 * 1024];
                let fixture = Fixture::start(behavior, bytes.clone()).await;
                let (state, _directory) = proxy_state(&[&fixture]).await;
                let mut config = (*state.config).clone();
                config.stream_fallback_timeout = std::time::Duration::ZERO;
                config.upstream_timeout = std::time::Duration::from_secs(1);
                state.scheduler.update_runtime(&config).await;
                state.upstream.update_runtime(&config).await;
                let node = state.nodes.list().await.unwrap().remove(0);
                donkey::db::set_node_max_concurrency(&state.db, node.node.id, 1)
                    .await
                    .unwrap();
                let router = registry_router(state);
                let path = blob_path(&digest(&bytes));
                let mut first_headers = HeaderMap::new();
                first_headers.insert(header::AUTHORIZATION, "Bearer stalled".parse().unwrap());
                let stalled =
                    request_with_headers(router.clone(), Method::GET, &path, first_headers).await;
                assert_eq!(stalled.status(), StatusCode::OK);
                let mut second_headers = HeaderMap::new();
                second_headers.insert(header::AUTHORIZATION, "Bearer reading".parse().unwrap());
                tokio::time::timeout(std::time::Duration::from_secs(3), async {
                    let response =
                        request_with_headers(router, Method::GET, &path, second_headers).await;
                    assert_eq!(response.status(), StatusCode::OK);
                    assert_eq!(
                        to_bytes(response.into_body(), usize::MAX)
                            .await
                            .unwrap()
                            .as_ref(),
                        bytes
                    );
                })
                .await
                .expect("a stalled client must release its node slot");
                // Even if the error cannot fit in the full data queue, a
                // client that resumes reading must observe a failed stream.
                tokio::time::sleep(std::time::Duration::from_millis(1_200)).await;
                assert!(to_bytes(stalled.into_body(), usize::MAX).await.is_err());
                assert_eq!(fixture.get_count(), 2);
            }
        }

        async fn assert_whole_download_waits_for_node_capacity(streaming: bool) {
            let bytes = vec![b'w'; 1024 * 1024];
            let fixture = Fixture::start(FixtureBehavior::ThrottledWhole, bytes.clone()).await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.parallel_threshold = 1;
            if streaming {
                config.stream_fallback_timeout = std::time::Duration::ZERO;
            }
            let state = AppState::new(config).await.unwrap();
            state
                .nodes
                .create(NodeInput {
                    name: "whole-capacity".into(),
                    url: fixture.url(),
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
            let router = registry_router(state);
            let path = blob_path(&digest(&bytes));
            let pull = |authorization: &'static str| {
                let router = router.clone();
                let path = path.clone();
                let bytes = bytes.clone();
                async move {
                    let mut headers = HeaderMap::new();
                    headers.insert(header::AUTHORIZATION, authorization.parse().unwrap());
                    let response = request_with_headers(router, Method::GET, &path, headers).await;
                    assert_eq!(response.status(), StatusCode::OK);
                    assert_eq!(
                        to_bytes(response.into_body(), usize::MAX)
                            .await
                            .unwrap()
                            .as_ref(),
                        bytes
                    );
                }
            };

            tokio::join!(pull("Bearer first-whole"), pull("Bearer second-whole"));
            assert_eq!(fixture.get_count(), 2);
            assert_eq!(fixture.max_active_requests(), 1);
        }

        #[tokio::test]
        #[ignore = "manual controlled performance diagnostic; not part of CI"]
        async fn diagnostic_parallel_streaming_vs_single_upstream() {
            let bytes = vec![b's'; 2 * 1024 * 1024];
            let first = Fixture::start(FixtureBehavior::ThrottledRange, bytes.clone()).await;
            let second = Fixture::start(FixtureBehavior::ThrottledRange, bytes.clone()).await;

            let direct_started = std::time::Instant::now();
            let direct = reqwest::get(format!(
                "{}v2/{REPOSITORY}/blobs/{}",
                first.url(),
                digest(&bytes)
            ))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
            let direct_elapsed = direct_started.elapsed();
            assert_eq!(direct.as_ref(), bytes);
            first.reset_max_active_requests();
            second.reset_max_active_requests();

            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.stream_fallback_timeout = std::time::Duration::ZERO;
            config.parallel_threshold = 1;
            config.chunk_size = 256 * 1024;
            config.chunk_concurrency = 4;
            let state = AppState::new(config).await.unwrap();
            for (index, fixture) in [&first, &second].into_iter().enumerate() {
                state
                    .nodes
                    .create(NodeInput {
                        name: format!("performance-stream-{index}"),
                        url: fixture.url(),
                        registry_route_id: DOCKER_HUB_ROUTE_ID,
                        enabled: true,
                        priority: index as i32,
                        max_concurrency: 2,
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
            }

            let parallel_started = std::time::Instant::now();
            let response = request(
                registry_router(state),
                Method::GET,
                &blob_path(&digest(&bytes)),
                None,
            )
            .await;
            let parallel = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let parallel_elapsed = parallel_started.elapsed();
            assert_eq!(parallel.as_ref(), bytes);
            assert!(
                first.ranges().await.iter().any(Option::is_some)
                    && second.ranges().await.iter().any(Option::is_some)
            );
            eprintln!(
                "parallel={parallel_elapsed:?}, direct={direct_elapsed:?}, active=({}, {}), first={:?}, second={:?}",
                first.max_active_requests(),
                second.max_active_requests(),
                first.ranges().await,
                second.ranges().await
            );
            assert!(
                parallel_elapsed < direct_elapsed,
                "parallel={parallel_elapsed:?}, direct={direct_elapsed:?}"
            );
        }
    }

    mod routes {
        use super::*;

        const CLIENT_AUTH: &str = "Basic Y2xpZW50OnBhc3N3b3Jk";

        fn authenticated_headers() -> HeaderMap {
            let mut headers = HeaderMap::new();
            headers.insert(header::AUTHORIZATION, CLIENT_AUTH.parse().unwrap());
            headers
        }

        #[tokio::test]
        async fn same_repository_tag_is_isolated_by_route_with_query_head_range_and_node_auth() {
            let docker_bytes = b"docker-manifest".to_vec();
            let ghcr_bytes = b"ghcr-manifest".to_vec();
            let docker = Fixture::start(FixtureBehavior::ValidRange, docker_bytes.clone()).await;
            let ghcr = Fixture::start(FixtureBehavior::ValidRange, ghcr_bytes.clone()).await;
            let (state, _directory) = authenticated_routed_proxy_state(&[
                (&docker, DOCKER_HUB_ROUTE_ID, "docker-route-secret"),
                (&ghcr, GHCR_ROUTE_ID, "ghcr-route-secret"),
            ])
            .await;
            let router = registry_router(state);

            let docker_response = request_with_headers(
                router.clone(),
                Method::GET,
                "/v2/team/widget/manifests/latest?channel=docker",
                authenticated_headers(),
            )
            .await;
            assert_eq!(docker_response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(docker_response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                docker_bytes
            );

            let ghcr_response = request_with_headers(
                router.clone(),
                Method::GET,
                "/v2/ghcr/team/widget/manifests/latest?channel=ghcr",
                authenticated_headers(),
            )
            .await;
            assert_eq!(ghcr_response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(ghcr_response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                ghcr_bytes
            );

            let head = request_with_headers(
                router.clone(),
                Method::HEAD,
                "/v2/ghcr/team/widget/manifests/latest?head=1",
                authenticated_headers(),
            )
            .await;
            assert_eq!(head.status(), StatusCode::OK);
            assert_eq!(head.headers()[header::CONTENT_LENGTH], "13");

            let mut range_headers = authenticated_headers();
            range_headers.insert(header::RANGE, "bytes=0-5".parse().unwrap());
            let range = request_with_headers(
                router,
                Method::GET,
                "/v2/team/widget/manifests/latest?range=1",
                range_headers,
            )
            .await;
            assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
            assert_eq!(range.headers()[header::CONTENT_RANGE], "bytes 0-5/15");
            assert_eq!(
                to_bytes(range.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                b"docker"
            );

            assert_eq!(
                docker.uris().await,
                vec![
                    "/v2/team/widget/manifests/latest?channel=docker",
                    "/v2/team/widget/manifests/latest?range=1",
                ]
            );
            assert_eq!(
                ghcr.uris().await,
                vec![
                    "/v2/team/widget/manifests/latest?channel=ghcr",
                    "/v2/team/widget/manifests/latest?head=1",
                ]
            );
            assert_eq!(
                docker.route_auth().await,
                vec![
                    Some("docker-route-secret".into()),
                    Some("docker-route-secret".into()),
                ]
            );
            assert_eq!(
                ghcr.route_auth().await,
                vec![
                    Some("ghcr-route-secret".into()),
                    Some("ghcr-route-secret".into()),
                ]
            );
        }

        #[tokio::test]
        async fn retryable_failure_never_crosses_registry_routes() {
            let docker_bytes = b"docker-only".to_vec();
            let failing =
                Fixture::start(FixtureBehavior::RetryableFailure, docker_bytes.clone()).await;
            let healthy = Fixture::start(FixtureBehavior::ValidRange, docker_bytes.clone()).await;
            let ghcr = Fixture::start(FixtureBehavior::ValidRange, b"ghcr-only".to_vec()).await;
            let (state, _directory) = routed_proxy_state(&[
                (&failing, DOCKER_HUB_ROUTE_ID),
                (&healthy, DOCKER_HUB_ROUTE_ID),
                (&ghcr, GHCR_ROUTE_ID),
            ])
            .await;

            let response = request(
                registry_router(state),
                Method::GET,
                "/v2/team/widget/manifests/latest",
                None,
            )
            .await;

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .as_ref(),
                docker_bytes
            );
            assert_eq!(failing.get_count(), 1);
            assert_eq!(healthy.get_count(), 1);
            assert_eq!(ghcr.head_count(), 0);
            assert_eq!(ghcr.get_count(), 0);
        }

        #[tokio::test]
        async fn successful_tag_manifest_requests_are_recorded_without_credentials() {
            let fixture = Fixture::start(
                FixtureBehavior::RangeUnsupported,
                br#"{"schemaVersion":2}"#.to_vec(),
            )
            .await;
            let (state, _directory) = proxy_state(&[&fixture]).await;
            let head = request(
                registry_router(state.clone()),
                Method::HEAD,
                "/v2/team/widget/manifests/latest",
                None,
            )
            .await;
            assert_eq!(head.status(), StatusCode::OK);
            let response = request(
                registry_router(state.clone()),
                Method::GET,
                "/v2/team/widget/manifests/latest",
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let events = donkey::db::list_pull_events(&state.db, 10).await.unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].repository, "team/widget");
            assert_eq!(events[0].reference, "latest");
            assert_eq!(events[0].registry_route_id, DOCKER_HUB_ROUTE_ID);
            assert_eq!(events[0].status_code, 200);
            let serialized = serde_json::to_string(&events[0]).unwrap();
            assert!(!serialized.to_ascii_lowercase().contains("authorization"));
        }

        #[tokio::test]
        async fn pull_history_can_be_disabled() {
            let fixture = Fixture::start(
                FixtureBehavior::RangeUnsupported,
                br#"{"schemaVersion":2}"#.to_vec(),
            )
            .await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = Config::for_test(directory.path().to_owned());
            config.pull_logging_enabled = false;
            let state = AppState::new(config).await.unwrap();
            state
                .nodes
                .create(NodeInput {
                    name: "history-disabled".into(),
                    url: fixture.url(),
                    registry_route_id: DOCKER_HUB_ROUTE_ID,
                    enabled: true,
                    priority: 0,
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
            let response = request(
                registry_router(state.clone()),
                Method::GET,
                "/v2/team/widget/manifests/latest",
                None,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert!(
                donkey::db::list_pull_events(&state.db, 10)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    fn percentile_ms(samples: &[u128]) -> serde_json::Value {
        let mut values = samples.to_vec();
        values.sort_unstable();
        serde_json::json!({
            "p50": values[(values.len() - 1) * 50 / 100],
            "p95": values[(values.len() - 1) * 95 / 100],
            "p99": values[(values.len() - 1) * 99 / 100],
        })
    }
}
