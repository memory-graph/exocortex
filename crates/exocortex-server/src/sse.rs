//! The client-facing SSE change feed (§9.3, §9.7): one long-lived stream per
//! subscription; events carry protobuf-encoded envelopes as base64 payloads
//! with heartbeats so clients detect stalls (R-C5).
//!
//! R-Sec5: per-client SSE HMAC. For an authenticated subscriber the handler
//! derives a per-client key from its Authorization bearer
//! `HMAC(cluster_key, "sse-client:" || token)` and re-signs every envelope
//! with it. Compromised credentials revoke one subscriber, not the fleet.

use axum::extract::{RawQuery, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Extension;
use futures::StreamExt;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use exocortex_cluster::{ClusterError, ClusterNode, Replay};
use exocortex_kernel::{Memory, MemoryId, Relationship, RelationshipId};
use exocortex_storage::{
    memory_visible, relationship_visible, Invalidation, Storage, StorageError, VisibilityContext,
};
use exocortex_wire::cluster::v1::InvalidationEnvelope;
use exocortex_wire::sse::v1::invalidation::Kind;

/// The seed-envelope future the stream awaits AFTER flushing its anchor
/// comment (issue #8: the scan runs inside the stream, so response
/// headers and keepalives are never withheld behind it). Boxed so the
/// handler and the tests can supply different producers.
type SeedBuild = Pin<Box<dyn Future<Output = Result<InvalidationEnvelope, StorageError>> + Send>>;

#[derive(serde::Serialize)]
struct ClientGraphSnapshot {
    memories: Vec<Memory>,
    relationships: Vec<Relationship>,
}

const MAX_RESEED_ROWS: usize = 50_000;
const MAX_RESEED_BYTES: usize = exocortex_wire::limits::MAX_SSE_RESEED_JSON_BYTES;
// D73: two seed-scan slots serialize every hydration; under
// post-store-restart reseed churn a fresh client can spend its whole
// 15s seed window behind two busy scans. Permits still release the
// moment a scan resolves (the D52 fix); 8 slots fit the multi-session
// pilot without unbounding concurrent read-only paged scans.
const MAX_CONCURRENT_RESEEDS: usize = 8;
const MAX_LIVE_STREAMS_GLOBAL: usize = 256;
// D73: every attached client holds one live stream for its whole
// lifetime as its principal, so the per-principal cap is the
// concurrent-SESSIONS-per-user ceiling. The multi-harness pilot
// (crush + claude code + codex + droid + CLI fallbacks on one shared
// node, all one principal) observed eight concurrent clients hours
// after a reboot — the 9th session 429'd forever and died at its 15s
// seed deadline. 64 fits pilot reality; the global cap above stays
// the node-wide backstop.
const MAX_LIVE_STREAMS_PER_PRINCIPAL: usize = 64;

struct SseState<S: Storage> {
    cluster: Arc<ClusterNode<S>>,
    reseeds: Arc<tokio::sync::Semaphore>,
    live_streams: LiveStreamAdmission,
    hydration: SharedEventHydration,
}

#[derive(Clone)]
struct LiveStreamAdmission {
    global: Arc<tokio::sync::Semaphore>,
    per_principal:
        Arc<std::sync::Mutex<std::collections::BTreeMap<[u8; 32], Arc<tokio::sync::Semaphore>>>>,
    per_principal_limit: usize,
}

struct LiveStreamPermits {
    _global: tokio::sync::OwnedSemaphorePermit,
    _principal: tokio::sync::OwnedSemaphorePermit,
}

impl LiveStreamAdmission {
    fn new(global_limit: usize, per_principal_limit: usize) -> Self {
        Self {
            global: Arc::new(tokio::sync::Semaphore::new(global_limit)),
            per_principal: Arc::new(std::sync::Mutex::new(Default::default())),
            per_principal_limit,
        }
    }

    fn try_admit(&self, principal_key: [u8; 32]) -> Result<LiveStreamPermits, ()> {
        let global = self.global.clone().try_acquire_owned().map_err(|_| ())?;
        let principal = {
            let mut entries = self
                .per_principal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            entries
                .entry(principal_key)
                .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(self.per_principal_limit)))
                .clone()
        };
        let principal = principal.try_acquire_owned().map_err(|_| ())?;
        Ok(LiveStreamPermits {
            _global: global,
            _principal: principal,
        })
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct HydrationKey {
    lsn: u64,
    kind: u8,
    id: Vec<u8>,
}

#[derive(Clone)]
// Variants carry hydrated payloads straight to serialization on this
// connection's own task; the size spread beats boxing (no shared
// ownership, no allocator churn per event).
#[allow(clippy::large_enum_variant)]
enum HydratedEvent {
    Memory(Option<Memory>),
    Relationship(Option<(Relationship, Vec<Memory>)>),
    Discovery(Option<(exocortex_storage::DiscoveryRecord, Vec<Memory>)>),
}

#[derive(Default)]
struct SharedEventHydration {
    entries: std::sync::Mutex<HydrationEntries>,
}

type HydrationCell = Arc<tokio::sync::OnceCell<Result<Arc<HydratedEvent>, String>>>;
type HydrationEntries = std::collections::BTreeMap<HydrationKey, HydrationCell>;

/// The `/v1/changes` SSE router over a cluster node's local hub.
pub fn sse_router<S: Storage + 'static>(cluster: Arc<ClusterNode<S>>) -> axum::Router {
    sse_router_with_limits(
        cluster,
        MAX_LIVE_STREAMS_GLOBAL,
        MAX_LIVE_STREAMS_PER_PRINCIPAL,
    )
}

/// Build the SSE router with explicit live-stream limits for deterministic
/// admission/cancellation tests. Production callers use [`sse_router`].
#[doc(hidden)]
pub fn sse_router_with_limits<S: Storage + 'static>(
    cluster: Arc<ClusterNode<S>>,
    global_limit: usize,
    per_principal_limit: usize,
) -> axum::Router {
    axum::Router::new()
        .route("/v1/changes", axum::routing::get(handler))
        .with_state(Arc::new(SseState {
            cluster,
            reseeds: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_RESEEDS)),
            live_streams: LiveStreamAdmission::new(global_limit, per_principal_limit),
            hydration: SharedEventHydration::default(),
        }))
}

/// Derive the per-client SSE key (R-Sec5): provisioned clients receive this
/// key out-of-band alongside their token.
pub fn derive_client_sse_key(cluster_key: &[u8; 32], token: &str) -> [u8; 32] {
    exocortex_wire::signing::derive_sse_client_key(cluster_key, token)
}

async fn handler<S: Storage + 'static>(
    State(state): State<Arc<SseState<S>>>,
    RawQuery(q): RawQuery,
    headers: http::HeaderMap,
    principal: Option<Extension<VisibilityContext>>,
) -> Response {
    let cluster = state.cluster.clone();
    let mut since_lsn = None;
    let mut seed = false;
    if let Some(qs) = q.as_deref() {
        for pair in qs.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                match k {
                    "since_lsn" => since_lsn = v.parse::<u64>().ok(),
                    "seed" => seed = v == "true",
                    _ => {}
                }
            }
        }
    }
    // R-Sec7 posture: on the backend op surface the feed is authenticated.
    let bearer = headers
        .get(http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|value| !value.is_empty());
    let supports_additive_events = headers
        .get("x-exocortex-sse-version")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u32>().ok())
        .is_some_and(|version| version >= exocortex_wire::SSE_EVENT_VERSION);
    if principal.is_none() || bearer.is_none() {
        return (http::StatusCode::UNAUTHORIZED, "missing SSE credentials").into_response();
    }
    let principal_visibility = &principal.as_ref().expect("checked principal").0;
    let principal_identity = format!(
        "{}:{}{}:{}",
        principal_visibility.org_id.len(),
        principal_visibility.org_id,
        principal_visibility.user_id.len(),
        principal_visibility.user_id
    );
    let principal_key = derive_client_sse_key(&cluster.hmac_key, &principal_identity);
    let live_permits = match state.live_streams.try_admit(principal_key) {
        Ok(permits) => permits,
        Err(()) => {
            return (
                http::StatusCode::TOO_MANY_REQUESTS,
                "SSE live-stream concurrency limit reached",
            )
                .into_response();
        }
    };
    // Subscribe before building an initial image so commits concurrent with
    // hydration are buffered for delivery immediately after the snapshot.
    let rx = cluster.subscribe_local();
    let visibility = principal.map(|Extension(vc)| vc);
    let _reseed_permit = if seed {
        match state.reseeds.clone().try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                return (
                    http::StatusCode::TOO_MANY_REQUESTS,
                    "SSE hydration concurrency limit reached",
                )
                    .into_response();
            }
        }
    } else {
        None
    };
    // Issue #8 / R-C5: the seed scan runs INSIDE the response stream.
    // Building it here (the old order) withheld the response headers —
    // and therefore the 5s keepalives — for the whole snapshot build, so
    // a slow scan (storage, the D46b post-boot quiesce window, or a
    // supervised store restart) outlived the client's 15s header
    // deadline and surfaced as "SSE response headers timed out". The
    // anchor comment below flushes first; keepalives hold the client's
    // silence window while the envelope builds; a build failure closes
    // the stream (the client reseeds with backoff — the existing
    // mid-stream-failure path) instead of a pre-stream 503.
    let seed_build = seed.then(|| {
        let cluster = cluster.clone();
        let visibility = visibility.clone();
        Box::pin(async move { graph_reseed_envelope(&cluster, visibility.as_ref()).await })
            as SeedBuild
    });
    // R-C6: a reconnect older than the replay window must reseed, not
    // silently skip deltas. The 409 carries the buffer floor so the client
    // can resume (and rehydrate the gap via its resync hook).
    let replay = if seed {
        vec![]
    } else {
        match since_lsn {
            // D25: replay consults the named change-log seam.
            Some(n) => match cluster.change_log().replay_since(n) {
                Replay::Fresh(envs) => envs,
                Replay::TooOld => {
                    let mut resp = (http::StatusCode::CONFLICT, "Resync Required").into_response();
                    if let Ok(v) = http::HeaderValue::from_str(
                        &cluster.change_log().replay_floor().to_string(),
                    ) {
                        resp.headers_mut().insert("x-exocortex-min-lsn", v);
                    }
                    return resp;
                }
            },
            None => vec![],
        }
    };

    let node_id = cluster.node_id.to_string();
    // R-Sec5: token → per-client key; envelopes re-sign with it.
    let client_key = bearer.map(|token| derive_client_sse_key(&cluster.hmac_key, token));
    let stream = event_stream(
        state,
        cluster,
        rx,
        visibility,
        client_key,
        supports_additive_events,
        replay,
        seed_build,
        node_id,
        live_permits,
        _reseed_permit,
    );
    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(5)))
        .into_response()
}

/// The handler's response stream, extracted so the seed-scan ordering
/// (issue #8) is testable with an injectable seed future: the anchor
/// comment flushes BEFORE the seed envelope builds, so headers and the
/// 5s keepalives are never withheld behind a slow scan.
#[allow(clippy::too_many_arguments)]
fn event_stream<S: Storage + 'static>(
    state: Arc<SseState<S>>,
    cluster: Arc<ClusterNode<S>>,
    rx: tokio::sync::broadcast::Receiver<InvalidationEnvelope>,
    visibility: Option<VisibilityContext>,
    client_key: Option<[u8; 32]>,
    supports_additive_events: bool,
    replay: Vec<InvalidationEnvelope>,
    seed_build: Option<SeedBuild>,
    node_id: String,
    live_permits: LiveStreamPermits,
    _reseed_permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> impl futures::Stream<Item = Result<Event, Infallible>> {
    async_stream::stream! {
        // Owned permits live exactly as long as the response stream. Client
        // cancellation drops the stream and releases both limits immediately.
        let _live_permits = live_permits;
        let mut rx = tokio_stream::wrappers::BroadcastStream::new(rx);
        // Initial comment anchors the connection before the first delta.
        yield Ok::<Event, Infallible>(Event::default().comment(format!("exocortex {node_id}")));
        if let Some(seed_build) = seed_build {
            // Issue #8: the scan is inside the stream; measure the phase.
            // Issue #10: the reseed permit caps concurrent seed SCANS, not
            // live streams — D52 bound it beside the live permits for the
            // stream's whole lifetime, so MAX_CONCURRENT_RESEEDS long-lived
            // seeded clients starved every later hydration with a permanent
            // 429. It is released the moment the scan resolves, before the
            // seed envelopes are yielded and the live loop begins.
            let started = std::time::Instant::now();
            let scanned = seed_build.await;
            drop(_reseed_permit);
            match scanned {
                Ok(envelope) => {
                    tracing::info!(
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "SSE seed envelope built"
                    );
                    let Some(envelopes) =
                        admit_envelope(&cluster, &state.hydration, envelope, visibility.as_ref(), client_key.as_ref(), supports_additive_events, "initial")
                            .await
                    else {
                        return;
                    };
                    for env in envelopes {
                        let payload = exocortex_wire::transport::base64_encode(&prost_encode(&env));
                        yield Ok(Event::default().event("inv").data(payload));
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        ?error,
                        "SSE initial hydration failed; closing stream for client reseed"
                    );
                    return;
                }
            }
        }
        // R-C6 replay first (LSN order); the client's LSN gate dedups any
        // overlap with the live stream that follows.
        for env in replay {
            let Some(envelopes) =
                admit_envelope(&cluster, &state.hydration, env, visibility.as_ref(), client_key.as_ref(), supports_additive_events, "replay")
                    .await
            else {
                return;
            };
            for env in envelopes {
                let payload = exocortex_wire::transport::base64_encode(&prost_encode(&env));
                yield Ok(Event::default().event("inv").data(payload));
            }
        }
        while let Some(item) = rx.next().await {
            let env = match item {
                Ok(env) => env,
                Err(error) => {
                    tracing::warn!(?error, "closing lagged SSE stream for replay recovery");
                    return;
                }
            };
            let Some(envelopes) =
                admit_envelope(&cluster, &state.hydration, env, visibility.as_ref(), client_key.as_ref(), supports_additive_events, "live")
                    .await
            else {
                return;
            };
            for env in envelopes {
                let payload = exocortex_wire::transport::base64_encode(&prost_encode(&env));
                yield Ok(Event::default().event("inv").data(payload));
            }
        }
    }
}

/// One envelope's full admission pipeline, shared by the initial-snapshot,
/// replay, and live loops: verify the cluster HMAC, hydrate per-subscriber
/// visibility, then re-sign for this subscriber. Logs and returns `None` on
/// the first failure (the stream closes; the client reseeds).
async fn admit_envelope<S: Storage + 'static>(
    cluster: &ClusterNode<S>,
    hydration: &SharedEventHydration,
    env: InvalidationEnvelope,
    visibility: Option<&VisibilityContext>,
    client_key: Option<&[u8; 32]>,
    supports_additive_events: bool,
    phase: &str,
) -> Option<Vec<InvalidationEnvelope>> {
    if let Err(error) = cluster.verify_hmac(&env) {
        tracing::warn!(?error, phase, "closing SSE stream after invalid envelope");
        return None;
    }
    let env = match prepare_for_subscriber(cluster, hydration, env, visibility).await {
        Ok(env) => env,
        Err(error) => {
            tracing::warn!(
                ?error,
                phase,
                "closing SSE stream after visibility lookup failure"
            );
            return None;
        }
    };
    match finalize_for_subscriber(cluster, env, client_key, supports_additive_events) {
        Ok(envelopes) => Some(envelopes),
        Err(error) => {
            tracing::warn!(
                ?error,
                phase,
                "closing SSE stream after invalid prepared envelope"
            );
            None
        }
    }
}

fn finalize_for_subscriber<S: Storage + 'static>(
    cluster: &ClusterNode<S>,
    mut env: InvalidationEnvelope,
    client_key: Option<&[u8; 32]>,
    supports_additive_events: bool,
) -> Result<Vec<InvalidationEnvelope>, ClusterError> {
    // Never authenticate an envelope that did not arrive authenticated.
    cluster.verify_hmac(&env)?;
    let needs_progress_companion = env.inv.as_ref().is_some_and(|invalidation| {
        matches!(
            invalidation.kind.as_ref(),
            Some(Kind::VisibilityAdvance(_))
                | Some(Kind::GraphReseed(_))
                | Some(Kind::DiscoveryAvailable(_))
        )
    });
    if needs_progress_companion && !supports_additive_events {
        let lsn = env
            .inv
            .as_ref()
            .map(|invalidation| invalidation.backend_lsn)
            .unwrap_or(0);
        // UUIDv7 cannot be all zero, so this known pre-R6 deletion is a
        // harmless progress carrier. Pre-R6 clients never receive an unknown
        // oneof arm that would force a permanent reseed loop.
        let mut companion = cluster.envelope(Invalidation::MemoryDeleted {
            id: MemoryId([0; 16]),
            lsn,
        });
        if let Some(key) = client_key {
            resign(key, &mut companion);
        }
        return Ok(vec![companion]);
    }
    if let Some(key) = client_key {
        resign(key, &mut env);
    }
    Ok(vec![env])
}

/// Replace an invisible row event with a signed, identifier-free LSN advance.
/// Lookup failures close the stream instead: advancing past a row whose
/// visibility could not be established would permanently hide a visible
/// change from this subscriber.
async fn prepare_for_subscriber<S: Storage + 'static>(
    cluster: &ClusterNode<S>,
    hydration: &SharedEventHydration,
    env: InvalidationEnvelope,
    visibility: Option<&VisibilityContext>,
) -> Result<InvalidationEnvelope, StorageError> {
    let inv = env
        .inv
        .as_ref()
        .ok_or_else(|| StorageError::Backend("SSE envelope missing invalidation".into()))?;
    let lsn = inv.backend_lsn;
    let kind = inv.kind.clone();
    match kind.as_ref() {
        Some(Kind::MemoryUpserted(row)) => {
            let hydrated =
                load_hydrated(hydration, cluster.storage.as_ref(), lsn, 1, row.id.clone()).await?;
            let HydratedEvent::Memory(memory) = hydrated.as_ref() else {
                return Err(StorageError::Backend("SSE hydration kind mismatch".into()));
            };
            match memory
                .as_ref()
                .filter(|memory| visibility.is_none_or(|vc| memory_visible(memory, vc)))
            {
                Some(memory) => {
                    let mut memory = memory.clone();
                    // Embeddings are a storage/search implementation detail.
                    // They are intentionally absent from both initial seeds
                    // and live snapshots so client caches never retain them.
                    memory.embedding = None;
                    Ok(cluster.envelope(Invalidation::MemorySnapshotUpserted {
                        memory: Box::new(memory),
                        lsn,
                    }))
                }
                None => Ok(cluster.envelope(Invalidation::VisibilityAdvance { lsn })),
            }
        }
        Some(Kind::MemoryDeleted(row)) => {
            let hydrated =
                load_hydrated(hydration, cluster.storage.as_ref(), lsn, 1, row.id.clone()).await?;
            let HydratedEvent::Memory(memory) = hydrated.as_ref() else {
                return Err(StorageError::Backend("SSE hydration kind mismatch".into()));
            };
            if visibility.is_none_or(|vc| memory.as_ref().is_some_and(|m| memory_visible(m, vc))) {
                Ok(env)
            } else {
                Ok(cluster.envelope(Invalidation::VisibilityAdvance { lsn }))
            }
        }
        Some(Kind::RelationshipUpserted(row)) => {
            let hydrated =
                load_hydrated(hydration, cluster.storage.as_ref(), lsn, 2, row.id.clone()).await?;
            let HydratedEvent::Relationship(relationship) = hydrated.as_ref() else {
                return Err(StorageError::Backend("SSE hydration kind mismatch".into()));
            };
            let visible = relationship.as_ref().filter(|(relationship, endpoints)| {
                visibility.is_none_or(|vc| {
                    relationship_visible_with_endpoints(relationship, endpoints, vc)
                })
            });
            match visible {
                Some((relationship, _)) => Ok(cluster.envelope(
                    Invalidation::RelationshipSnapshotUpserted {
                        relationship: Box::new(relationship.clone()),
                        lsn,
                    },
                )),
                None => Ok(cluster.envelope(Invalidation::VisibilityAdvance { lsn })),
            }
        }
        Some(Kind::RelationshipDeleted(row)) => {
            let hydrated =
                load_hydrated(hydration, cluster.storage.as_ref(), lsn, 2, row.id.clone()).await?;
            let HydratedEvent::Relationship(relationship) = hydrated.as_ref() else {
                return Err(StorageError::Backend("SSE hydration kind mismatch".into()));
            };
            let visible = visibility.is_none_or(|vc| {
                relationship
                    .as_ref()
                    .is_some_and(|(relationship, endpoints)| {
                        relationship_visible_with_endpoints(relationship, endpoints, vc)
                    })
            });
            if visible {
                Ok(env)
            } else {
                Ok(cluster.envelope(Invalidation::VisibilityAdvance { lsn }))
            }
        }
        Some(Kind::DiscoveryAvailable(row)) => {
            let encoded_record: exocortex_storage::DiscoveryRecord =
                serde_json::from_slice(&row.record_json).map_err(|error| {
                    StorageError::Backend(format!("SSE discovery record malformed: {error}"))
                })?;
            let hydrated = load_hydrated(
                hydration,
                cluster.storage.as_ref(),
                lsn,
                3,
                encoded_record.discovery_id.as_bytes().to_vec(),
            )
            .await?;
            let HydratedEvent::Discovery(discovery) = hydrated.as_ref() else {
                return Err(StorageError::Backend("SSE hydration kind mismatch".into()));
            };
            let visible = discovery.as_ref().is_some_and(|(record, endpoints)| {
                record == &encoded_record
                    && visibility.is_none_or(|vc| discovery_visible(record, endpoints, vc))
            });
            if visible {
                Ok(env)
            } else {
                Ok(cluster.envelope(Invalidation::VisibilityAdvance { lsn }))
            }
        }
        Some(Kind::VisibilityAdvance(_)) | Some(Kind::GraphReseed(_)) => Ok(env),
        None => Err(StorageError::Backend(
            "SSE invalidation missing event kind".into(),
        )),
    }
}

/// Hydrate one event through the shared cache (R6-R32 coalescing wrapper
/// around `SharedEventHydration::load` for the five subscriber arms).
async fn load_hydrated<S: Storage>(
    hydration: &SharedEventHydration,
    storage: &S,
    lsn: u64,
    kind: u8,
    id: Vec<u8>,
) -> Result<Arc<HydratedEvent>, StorageError> {
    hydration
        .load(storage, HydrationKey { lsn, kind, id })
        .await
}

impl SharedEventHydration {
    async fn load<S: Storage>(
        &self,
        storage: &S,
        key: HydrationKey,
    ) -> Result<Arc<HydratedEvent>, StorageError> {
        self.load_with(
            key.clone(),
            || async move { hydrate_event(storage, &key).await },
        )
        .await
    }

    async fn load_with<F, Fut>(
        &self,
        key: HydrationKey,
        loader: F,
    ) -> Result<Arc<HydratedEvent>, StorageError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<HydratedEvent, StorageError>>,
    {
        const MAX_SHARED_EVENTS: usize = 1_024;
        let cell = {
            let mut entries = self.entries.lock().expect("SSE hydration cache poisoned");
            if let Some(cell) = entries.get(&key) {
                cell.clone()
            } else {
                if entries.len() >= MAX_SHARED_EVENTS {
                    if let Some(oldest) = entries.keys().next().cloned() {
                        entries.remove(&oldest);
                    }
                }
                let cell = Arc::new(tokio::sync::OnceCell::new());
                entries.insert(key.clone(), cell.clone());
                cell
            }
        };
        let result = cell
            .get_or_init(|| async {
                loader()
                    .await
                    .map(Arc::new)
                    .map_err(|error| error.to_string())
            })
            .await
            .clone();
        if result.is_err() {
            // A backend outage is recoverable. Do not turn one failed lookup
            // into a permanent reconnect failure for this LSN.
            let mut entries = self.entries.lock().expect("SSE hydration cache poisoned");
            if entries
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, &cell))
            {
                entries.remove(&key);
            }
        }
        result.map_err(StorageError::Backend)
    }
}

async fn hydrate_event<S: Storage>(
    storage: &S,
    key: &HydrationKey,
) -> Result<HydratedEvent, StorageError> {
    match key.kind {
        1 => Ok(HydratedEvent::Memory(
            storage.get_memory(&MemoryId(decode_id(&key.id)?)).await?,
        )),
        2 => {
            let Some(relationship) = storage
                .get_relationship(&RelationshipId(decode_id(&key.id)?))
                .await?
            else {
                return Ok(HydratedEvent::Relationship(None));
            };
            let endpoints = storage
                .get_memories(&[relationship.from, relationship.to])
                .await?;
            Ok(HydratedEvent::Relationship(Some((relationship, endpoints))))
        }
        3 => {
            let discovery_id = std::str::from_utf8(&key.id)
                .map_err(|_| StorageError::Backend("discovery id is not UTF-8".into()))?;
            let Some(record) = storage.get_discovery(discovery_id).await? else {
                return Ok(HydratedEvent::Discovery(None));
            };
            let endpoints = storage.get_memories(&[record.from, record.to]).await?;
            Ok(HydratedEvent::Discovery(Some((record, endpoints))))
        }
        _ => Err(StorageError::Backend(
            "unsupported SSE hydration event kind".into(),
        )),
    }
}

fn discovery_visible(
    record: &exocortex_storage::DiscoveryRecord,
    endpoints: &[Memory],
    vc: &VisibilityContext,
) -> bool {
    if record.region.org != "*" && record.region.org.as_str() != vc.org_id.as_str() {
        return false;
    }
    if record.region.project != "*"
        && !exocortex_storage::types::project_granted(&record.region.project, &vc.project_ids)
    {
        return false;
    }
    let from = endpoints.iter().find(|memory| memory.id == record.from);
    let to = endpoints.iter().find(|memory| memory.id == record.to);
    matches!((from, to), (Some(from), Some(to)) if memory_visible(from, vc) && memory_visible(to, vc))
}

fn relationship_visible_with_endpoints(
    relationship: &Relationship,
    endpoints: &[Memory],
    vc: &VisibilityContext,
) -> bool {
    let from = endpoints
        .iter()
        .find(|memory| memory.id == relationship.from);
    let to = endpoints.iter().find(|memory| memory.id == relationship.to);
    matches!((from, to), (Some(from), Some(to)) if relationship_visible(relationship, from, to, vc))
}

async fn graph_reseed_envelope<S: Storage + 'static>(
    cluster: &ClusterNode<S>,
    visibility: Option<&VisibilityContext>,
) -> Result<InvalidationEnvelope, StorageError> {
    let now = chrono::Utc::now();
    // Capture the authoritative frontier before either scan. The subscription
    // is already live, so every later commit is buffered. Advancing this
    // frontier from rows observed during the two scans could otherwise discard
    // a buffered endpoint upsert while retaining its later relationship.
    let frontier = cluster.storage.backend_lsn_frontier().await?;
    graph_reseed_envelope_at(cluster, visibility, now, frontier).await
}

async fn graph_reseed_envelope_at<S: Storage + 'static>(
    cluster: &ClusterNode<S>,
    visibility: Option<&VisibilityContext>,
    now: chrono::DateTime<chrono::Utc>,
    frontier: u64,
) -> Result<InvalidationEnvelope, StorageError> {
    // Keep endpoint indices into the output vector rather than cloning full
    // rows into a second map. Invisible/dead rows need no retained metadata:
    // an edge with either endpoint absent cannot be visible to this caller.
    let mut visible_memory_indices = std::collections::HashMap::new();
    let mut memories = Vec::new();
    // Conservative JSON framing allowance; individual rows are measured
    // before they are retained so the aggregate ceiling is an allocation
    // boundary, not merely a post-serialization response check.
    let mut retained_json_bytes = 64usize;
    let mut memory_rows_seen = 0usize;
    let mut memory_rows = cluster.storage.stream_all_memories().await;
    while let Some(row) = memory_rows.next().await {
        let mut memory = row?;
        memory_rows_seen += 1;
        ensure_reseed_budget(memory_rows_seen, retained_json_bytes)?;
        let live =
            memory.valid_until.is_none_or(|until| until > now) && memory.invalidated_by.is_none();
        let visible = visibility.is_none_or(|vc| memory_visible(&memory, vc));
        if live && visible {
            memory.embedding = None;
            retained_json_bytes = retained_json_bytes
                .checked_add(encoded_json_len(&memory)?)
                .and_then(|bytes| bytes.checked_add(1))
                .ok_or_else(|| StorageError::Backend("SSE hydration byte count overflow".into()))?;
            ensure_reseed_budget(memory_rows_seen, retained_json_bytes)?;
            visible_memory_indices.insert(memory.id, memories.len());
            memories.push(memory);
        }
    }
    let mut relationships = Vec::new();
    let mut relationship_rows_seen = 0usize;
    let mut relationship_rows = cluster.storage.stream_all_relationships().await;
    while let Some(row) = relationship_rows.next().await {
        let relationship = row?;
        relationship_rows_seen += 1;
        let total_rows = memory_rows_seen
            .checked_add(relationship_rows_seen)
            .ok_or_else(|| StorageError::Backend("SSE hydration row count overflow".into()))?;
        ensure_reseed_budget(total_rows, retained_json_bytes)?;
        let live = relationship.valid_until.is_none_or(|until| until > now)
            && relationship.invalidated_by.is_none();
        if !live {
            continue;
        }
        let visible = match visibility {
            None => true,
            Some(vc) => match (
                visible_memory_indices.get(&relationship.from),
                visible_memory_indices.get(&relationship.to),
            ) {
                (Some(from), Some(to)) => {
                    relationship_visible(&relationship, &memories[*from], &memories[*to], vc)
                }
                _ => false,
            },
        };
        if visible {
            retained_json_bytes = retained_json_bytes
                .checked_add(encoded_json_len(&relationship)?)
                .and_then(|bytes| bytes.checked_add(1))
                .ok_or_else(|| StorageError::Backend("SSE hydration byte count overflow".into()))?;
            ensure_reseed_budget(total_rows, retained_json_bytes)?;
            relationships.push(relationship);
        }
    }
    let snapshot_json = serde_json::to_vec(&ClientGraphSnapshot {
        memories,
        relationships,
    })
    .map_err(|error| StorageError::Backend(error.to_string()))?;
    ensure_reseed_budget(0, snapshot_json.len())?;
    Ok(cluster.envelope(Invalidation::GraphReseed {
        snapshot_json,
        lsn: frontier,
    }))
}

struct CountingWriter {
    len: usize,
}

impl std::io::Write for CountingWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.len = self.len.checked_add(bytes.len()).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::FileTooLarge, "JSON length overflow")
        })?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn encoded_json_len<T: serde::Serialize>(value: &T) -> Result<usize, StorageError> {
    let mut counter = CountingWriter { len: 0 };
    serde_json::to_writer(&mut counter, value)
        .map_err(|error| StorageError::Backend(error.to_string()))?;
    Ok(counter.len)
}

fn ensure_reseed_budget(rows: usize, bytes: usize) -> Result<(), StorageError> {
    if rows > MAX_RESEED_ROWS {
        return Err(StorageError::Backend(format!(
            "SSE hydration exceeds {MAX_RESEED_ROWS} rows"
        )));
    }
    if bytes > MAX_RESEED_BYTES {
        return Err(StorageError::Backend(format!(
            "SSE hydration exceeds {MAX_RESEED_BYTES} bytes"
        )));
    }
    Ok(())
}

fn decode_id(raw: &[u8]) -> Result<[u8; 16], StorageError> {
    if raw.len() == 16 {
        return Ok(raw.try_into().expect("length checked"));
    }
    if raw.len() != 32 {
        return Err(StorageError::Backend(
            "SSE invalidation id has invalid width".into(),
        ));
    }
    let mut out = [0u8; 16];
    for (index, byte) in out.iter_mut().enumerate() {
        let hi = (raw[index * 2] as char).to_digit(16);
        let lo = (raw[index * 2 + 1] as char).to_digit(16);
        match (hi, lo) {
            (Some(hi), Some(lo)) => *byte = ((hi << 4) | lo) as u8,
            _ => {
                return Err(StorageError::Backend(
                    "SSE invalidation id is not hexadecimal".into(),
                ));
            }
        }
    }
    Ok(out)
}

/// Re-sign an envelope in place with a per-client key (R-Sec5).
fn resign(key: &[u8; 32], env: &mut exocortex_wire::cluster::v1::InvalidationEnvelope) {
    exocortex_wire::signing::sign_invalidation_envelope(key, env);
}

fn prost_encode(env: &exocortex_wire::cluster::v1::InvalidationEnvelope) -> Vec<u8> {
    use prost::Message;
    env.encode_to_vec()
}

#[cfg(test)]
mod tests {
    use super::{
        ensure_reseed_budget, finalize_for_subscriber, graph_reseed_envelope_at, prost_encode,
        MAX_RESEED_BYTES, MAX_RESEED_ROWS,
    };
    use exocortex_cluster::ClusterNode;
    use exocortex_kernel::{Memory, MemoryContext, MemoryId, Provenance, Visibility, LSN};
    use exocortex_storage::{
        DiscoveryRecord, InMemoryStorage, Invalidation, RegionKey, Storage, VisibilityContext,
    };
    use std::sync::Arc;

    #[derive(Clone, PartialEq, prost::Message)]
    struct FrozenEnvelope {
        #[prost(message, optional, tag = "4")]
        inv: Option<FrozenInvalidation>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct FrozenInvalidation {
        #[prost(oneof = "frozen_invalidation::Kind", tags = "1, 2, 3, 4")]
        kind: Option<frozen_invalidation::Kind>,
        #[prost(uint64, tag = "10")]
        backend_lsn: u64,
    }

    mod frozen_invalidation {
        #[derive(Clone, PartialEq, prost::Oneof)]
        pub enum Kind {
            #[prost(message, tag = "1")]
            MemoryUpserted(super::FrozenMemoryUpserted),
            #[prost(message, tag = "2")]
            MemoryDeleted(super::FrozenMemoryDeleted),
            #[prost(message, tag = "3")]
            RelationshipUpserted(super::FrozenEmpty),
            #[prost(message, tag = "4")]
            RelationshipDeleted(super::FrozenEmpty),
        }
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct FrozenMemoryUpserted {
        #[prost(bytes = "vec", tag = "1")]
        id: Vec<u8>,
        #[prost(bytes = "vec", tag = "2")]
        snapshot_json: Vec<u8>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct FrozenMemoryDeleted {
        #[prost(bytes = "vec", tag = "1")]
        id: Vec<u8>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct FrozenEmpty {}

    #[test]
    fn hydration_budget_is_inclusive_and_fail_closed() {
        assert!(ensure_reseed_budget(MAX_RESEED_ROWS, MAX_RESEED_BYTES).is_ok());
        assert!(ensure_reseed_budget(MAX_RESEED_ROWS + 1, 0).is_err());
        assert!(ensure_reseed_budget(0, MAX_RESEED_BYTES + 1).is_err());
    }

    #[test]
    fn additive_events_preserve_progress_for_a_frozen_pre_r6_decoder() {
        use prost::Message as _;

        let ontology = Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        );
        let cluster = ClusterNode::new(
            Arc::new(InMemoryStorage::new(ontology.clone())),
            "compat".into(),
            ontology.fingerprint,
            [8; 32],
        );
        let now = chrono::Utc::now();
        let record = DiscoveryRecord {
            discovery_id: "compat-discovery".into(),
            region: RegionKey {
                org: "org".into(),
                project: "project".into(),
                memory_type: 3,
            },
            from: MemoryId::new_v7(),
            to: MemoryId::new_v7(),
            discovery_type: "transitive".into(),
            quality: 0.8,
            via_types: [1, 2],
            discovery_cycle_id: "cycle".into(),
            discovered_at: now,
        };
        let events = [
            Invalidation::VisibilityAdvance { lsn: 31 },
            Invalidation::GraphReseed {
                snapshot_json: br#"{"memories":[],"relationships":[]}"#.to_vec(),
                lsn: 32,
            },
            Invalidation::DiscoveryAvailable { record, lsn: 33 },
        ];

        for (index, event) in events.into_iter().enumerate() {
            let expected_lsn = 31 + index as u64;
            let typed_envelope = cluster.envelope(event);
            let typed = finalize_for_subscriber(&cluster, typed_envelope.clone(), None, true)
                .expect("current-client envelope");
            assert_eq!(typed.len(), 1);
            assert!(matches!(
                typed[0]
                    .inv
                    .as_ref()
                    .and_then(|invalidation| invalidation.kind.as_ref()),
                Some(
                    exocortex_wire::sse::v1::invalidation::Kind::VisibilityAdvance(_)
                        | exocortex_wire::sse::v1::invalidation::Kind::GraphReseed(_)
                        | exocortex_wire::sse::v1::invalidation::Kind::DiscoveryAvailable(_)
                )
            ));

            let envelopes = finalize_for_subscriber(&cluster, typed_envelope, None, false)
                .expect("authenticated compatibility envelope");
            assert_eq!(envelopes.len(), 1);
            for envelope in &envelopes {
                cluster.verify_hmac(envelope).expect("bridge HMAC");
            }
            let companion = FrozenEnvelope::decode(prost_encode(&envelopes[0]).as_slice())
                .expect("pre-R6 decoder");
            let companion = companion.inv.expect("progress invalidation");
            assert_eq!(companion.backend_lsn, expected_lsn);
            let frozen_invalidation::Kind::MemoryDeleted(carrier) =
                companion.kind.expect("known progress arm")
            else {
                panic!("new event lacked a frozen-schema progress companion");
            };
            assert_eq!(carrier.id, b"00000000000000000000000000000000");
        }
    }

    #[test]
    fn unsigned_envelopes_are_not_resigned_for_subscribers() {
        let ontology = Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        );
        let cluster = ClusterNode::new(
            Arc::new(InMemoryStorage::new(ontology.clone())),
            "auth".into(),
            ontology.fingerprint,
            [8; 32],
        );
        let mut envelope = cluster.envelope(Invalidation::VisibilityAdvance { lsn: 41 });
        envelope.hmac.clear();
        assert!(finalize_for_subscriber(&cluster, envelope, Some(&[9; 32]), true).is_err());
    }

    #[test]
    fn reseed_byte_counter_matches_serialized_output_without_retaining_it() {
        // A test-local counting writer with the no-materialization probe:
        // writes landing inside the borrowed payload range are free; the
        // invariant is that serde_json never materializes the payload as
        // one owned chunk outside it.
        #[derive(Default)]
        struct ProbingWriter {
            len: usize,
            largest_external_write: usize,
            borrowed_range: Option<(usize, usize)>,
        }
        impl std::io::Write for ProbingWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.len = self.len.checked_add(bytes.len()).ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::FileTooLarge, "JSON length overflow")
                })?;
                let start = bytes.as_ptr() as usize;
                let end = start.saturating_add(bytes.len());
                let borrowed = self
                    .borrowed_range
                    .is_some_and(|(source_start, source_end)| {
                        start >= source_start && end <= source_end
                    });
                if !borrowed {
                    self.largest_external_write = self.largest_external_write.max(bytes.len());
                }
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let payload = "x".repeat(512 * 1024);
        let value = serde_json::json!({"memories": [payload], "relationships": []});
        let encoded = serde_json::to_vec(&value).unwrap();
        let source = value["memories"][0].as_str().unwrap();
        let source_start = source.as_ptr() as usize;
        let mut counter = ProbingWriter {
            borrowed_range: Some((source_start, source_start + source.len())),
            ..ProbingWriter::default()
        };
        serde_json::to_writer(&mut counter, &value).unwrap();
        let (measured, largest_external_write) = (counter.len, counter.largest_external_write);

        assert_eq!(measured, encoded.len());
        assert!(
            largest_external_write < encoded.len() / 8,
            "length-only encoding materialized a {largest_external_write}-byte output chunk outside the borrowed source for a {}-byte payload",
            encoded.len()
        );
        assert_eq!(
            super::encoded_json_len(&value).unwrap(),
            encoded.len(),
            "production length accounting agrees with the probed count"
        );
    }

    #[tokio::test]
    async fn hydration_never_advances_past_its_captured_frontier() {
        let ontology = Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        );
        let storage = Arc::new(InMemoryStorage::new(ontology.clone()));
        let now = chrono::Utc::now();
        let memory = Memory {
            rights: None,
            id: MemoryId::new_v7(),
            memory_type: 3,
            title: "concurrent".into(),
            content: "row".into(),
            summary: None,
            tags: Default::default(),
            visibility: Visibility::Org,
            provenance: Provenance::Asserted {
                author: "test".into(),
                producer_kind: None,
            },
            context: MemoryContext {
                timestamp: now,
                project_id: None,
                project_path: None,
                team_id: None,
                tenant_id: Some("org".into()),
                session_id: None,
                user_id: None,
                created_by: None,
                files_involved: Default::default(),
                languages: Default::default(),
                frameworks: Default::default(),
                technologies: Default::default(),
                git_commit: None,
                git_branch: None,
                working_directory: None,
                entities: Default::default(),
                additional_metadata: serde_json::Value::Null,
            },
            importance: exocortex_kernel::memory::F01::new(0.5).unwrap(),
            confidence: exocortex_kernel::memory::F01::new(0.8).unwrap(),
            effectiveness: None,
            usage_count: 0,
            valid_from: now,
            valid_until: None,
            recorded_at: now,
            invalidated_by: None,
            embedding: None,
            lsn: LSN::new_local(0),
        };
        let captured = storage.get_state_at(now).await.unwrap().backend_lsn;
        let later = storage.upsert_memory(&memory).await.unwrap().lsn;
        assert!(later > captured);
        let cluster = ClusterNode::new(storage, "seed-race".into(), ontology.fingerprint, [4; 32]);
        let envelope = graph_reseed_envelope_at(&cluster, None, now, captured)
            .await
            .unwrap();
        assert_eq!(envelope.inv.unwrap().backend_lsn, captured, "a row observed after capture is replayed from the live subscription, never acknowledged by the snapshot frontier");
    }

    #[tokio::test]
    async fn a_hydration_takes_its_frontier_without_the_state_counts() {
        use super::graph_reseed_envelope;
        // D88: the frontier came from get_state_at, whose two count scans
        // cost 22 to 26 ms on a quiet store and passed the store client's
        // response ceiling at every hydration on a loaded one.
        let onto = Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        );
        let storage = Arc::new(InMemoryStorage::new(onto.clone()));
        let cluster = ClusterNode::new(
            storage.clone(),
            "frontier-only".into(),
            onto.fingerprint,
            [13u8; 32],
        );
        graph_reseed_envelope(&cluster, None).await.unwrap();
        assert_eq!(
            storage.take_state_snapshot_reads(),
            0,
            "a hydration must not run the state counts"
        );
        let _ = storage.get_state_at(chrono::Utc::now()).await.unwrap();
        assert_eq!(
            storage.take_state_snapshot_reads(),
            1,
            "the counter does see a state snapshot"
        );
    }

    #[tokio::test]
    async fn hydration_rejects_aggregate_bytes_while_harvesting_rows() {
        let ontology = Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        );
        let storage = Arc::new(InMemoryStorage::new(ontology.clone()));
        let now = chrono::Utc::now();
        let rows = (0..520)
            .map(|index| Memory {
                rights: None,
                id: MemoryId::new_v7(),
                memory_type: 3,
                title: format!("oversized-{index}").into(),
                content: "x".repeat(exocortex_wire::limits::MAX_MEMORY_CONTENT_BYTES),
                summary: None,
                tags: Default::default(),
                visibility: Visibility::Org,
                provenance: Provenance::Asserted {
                    author: "test".into(),
                    producer_kind: None,
                },
                context: MemoryContext {
                    timestamp: now,
                    project_id: None,
                    project_path: None,
                    team_id: None,
                    tenant_id: Some("org".into()),
                    session_id: None,
                    user_id: None,
                    created_by: None,
                    files_involved: Default::default(),
                    languages: Default::default(),
                    frameworks: Default::default(),
                    technologies: Default::default(),
                    git_commit: None,
                    git_branch: None,
                    working_directory: None,
                    entities: Default::default(),
                    additional_metadata: serde_json::Value::Null,
                },
                importance: exocortex_kernel::memory::F01::new(0.5).unwrap(),
                confidence: exocortex_kernel::memory::F01::new(0.8).unwrap(),
                effectiveness: None,
                usage_count: 0,
                valid_from: now,
                valid_until: None,
                recorded_at: now,
                invalidated_by: None,
                embedding: None,
                lsn: LSN::new_local(0),
            })
            .collect::<Vec<_>>();
        storage.upsert_batch(&rows, &[]).await.unwrap();
        let cluster =
            ClusterNode::new(storage, "seed-budget".into(), ontology.fingerprint, [5; 32]);

        let error = graph_reseed_envelope_at(&cluster, None, now, 0)
            .await
            .unwrap_err();

        assert!(error.to_string().contains("hydration exceeds"));
    }

    /// The every-project wildcard is the standalone principal's form: a
    /// subscriber holding it is a member of every project, so a discovery
    /// in a concrete region reaches it. The region check compared project
    /// ids exactly, so that subscriber never received one.
    #[test]
    fn a_wildcard_subscriber_receives_a_discovery_in_a_concrete_region() {
        let now = chrono::Utc::now();
        let make_memory = |title: &str| Memory {
            rights: None,
            id: MemoryId::new_v7(),
            memory_type: 3,
            title: title.into(),
            content: "row".into(),
            summary: None,
            tags: Default::default(),
            visibility: Visibility::Project,
            provenance: Provenance::Asserted {
                author: "test".into(),
                producer_kind: None,
            },
            context: MemoryContext {
                timestamp: now,
                project_id: Some("project-a".into()),
                project_path: None,
                team_id: None,
                tenant_id: Some("org".into()),
                session_id: None,
                user_id: Some("user".into()),
                created_by: None,
                files_involved: Default::default(),
                languages: Default::default(),
                frameworks: Default::default(),
                technologies: Default::default(),
                git_commit: None,
                git_branch: None,
                working_directory: None,
                entities: Default::default(),
                additional_metadata: serde_json::Value::Null,
            },
            importance: exocortex_kernel::memory::F01::new(0.5).unwrap(),
            confidence: exocortex_kernel::memory::F01::new(0.8).unwrap(),
            effectiveness: None,
            usage_count: 0,
            valid_from: now,
            valid_until: None,
            recorded_at: now,
            invalidated_by: None,
            embedding: None,
            lsn: LSN::new_local(0),
        };
        let from = make_memory("from");
        let to = make_memory("to");
        let record = DiscoveryRecord {
            discovery_id: "discovery-wildcard".into(),
            region: RegionKey {
                org: "org".into(),
                project: "project-a".into(),
                memory_type: 3,
            },
            from: from.id,
            to: to.id,
            discovery_type: "transitive".into(),
            quality: 0.8,
            via_types: [1, 2],
            discovery_cycle_id: "cycle".into(),
            discovered_at: now,
        };
        let mut wildcard = VisibilityContext {
            user_id: "user".into(),
            org_id: "org".into(),
            project_ids: Default::default(),
            team_ids: Default::default(),
            max_visibility: Visibility::Org,
        };
        wildcard.project_ids.push("*".into());
        assert!(
            super::discovery_visible(&record, &[from.clone(), to.clone()], &wildcard),
            "the wildcard is membership in every project"
        );
        let mut outsider = wildcard;
        outsider.project_ids.clear();
        outsider.project_ids.push("project-b".into());
        assert!(
            !super::discovery_visible(&record, &[from, to], &outsider),
            "another project's member still does not see it"
        );
    }

    #[tokio::test]
    async fn subscribers_share_event_hydration_and_discoveries_are_visibility_filtered() {
        let ontology = Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        );
        let storage = Arc::new(InMemoryStorage::new(ontology.clone()));
        let now = chrono::Utc::now();
        let make_memory = |title: &str| Memory {
            rights: None,
            id: MemoryId::new_v7(),
            memory_type: 3,
            title: title.into(),
            content: "row".into(),
            summary: None,
            tags: Default::default(),
            visibility: Visibility::Project,
            provenance: Provenance::Asserted {
                author: "test".into(),
                producer_kind: None,
            },
            context: MemoryContext {
                timestamp: now,
                project_id: Some("project-a".into()),
                project_path: None,
                team_id: None,
                tenant_id: Some("org".into()),
                session_id: None,
                user_id: Some("user".into()),
                created_by: None,
                files_involved: Default::default(),
                languages: Default::default(),
                frameworks: Default::default(),
                technologies: Default::default(),
                git_commit: None,
                git_branch: None,
                working_directory: None,
                entities: Default::default(),
                additional_metadata: serde_json::Value::Null,
            },
            importance: exocortex_kernel::memory::F01::new(0.5).unwrap(),
            confidence: exocortex_kernel::memory::F01::new(0.8).unwrap(),
            effectiveness: None,
            usage_count: 0,
            valid_from: now,
            valid_until: None,
            recorded_at: now,
            invalidated_by: None,
            embedding: None,
            lsn: LSN::new_local(0),
        };
        let mut from = make_memory("from");
        from.embedding = Some(exocortex_kernel::Embedding {
            model: exocortex_kernel::EmbeddingModel {
                name: "test-model".into(),
                version: "v1".into(),
            },
            vector: vec![0.25, 0.75],
        });
        let to = make_memory("to");
        storage
            .upsert_batch(&[from.clone(), to.clone()], &[])
            .await
            .unwrap();
        let record = DiscoveryRecord {
            discovery_id: "discovery-shared".into(),
            region: RegionKey {
                org: "org".into(),
                project: "project-a".into(),
                memory_type: 3,
            },
            from: from.id,
            to: to.id,
            discovery_type: "transitive".into(),
            quality: 0.8,
            via_types: [1, 2],
            discovery_cycle_id: "cycle".into(),
            discovered_at: now,
        };
        storage.store_discovery(&record).await.unwrap();
        let cluster = ClusterNode::new(
            storage.clone(),
            "shared".into(),
            ontology.fingerprint,
            [7; 32],
        );
        let hydration = super::SharedEventHydration::default();
        let mut visible = VisibilityContext {
            user_id: "user".into(),
            org_id: "org".into(),
            project_ids: Default::default(),
            team_ids: Default::default(),
            max_visibility: Visibility::Org,
        };
        visible.project_ids.push("project-a".into());
        let mut hidden = visible.clone();
        hidden.project_ids.clear();

        storage.take_read_counts();
        let memory_env = cluster.envelope(Invalidation::MemoryUpserted {
            id: from.id,
            lsn: 20,
        });
        for _ in 0..2 {
            let delivered = super::prepare_for_subscriber(
                &cluster,
                &hydration,
                memory_env.clone(),
                Some(&visible),
            )
            .await
            .unwrap();
            let Some(exocortex_wire::sse::v1::invalidation::Kind::MemoryUpserted(snapshot)) =
                delivered.inv.unwrap().kind
            else {
                panic!("visible memory must be delivered as a snapshot")
            };
            let delivered_memory: Memory = serde_json::from_slice(&snapshot.snapshot_json).unwrap();
            assert!(
                delivered_memory.embedding.is_none(),
                "live SSE snapshots must strip stored embeddings before serialization"
            );
        }
        assert_eq!(
            storage.take_read_counts(),
            (1, 0),
            "subscriber count must not multiply backend reads"
        );

        let discovery_env = cluster.envelope(Invalidation::DiscoveryAvailable {
            record: record.clone(),
            lsn: 21,
        });
        let delivered = super::prepare_for_subscriber(
            &cluster,
            &hydration,
            discovery_env.clone(),
            Some(&visible),
        )
        .await
        .unwrap();
        assert!(matches!(
            delivered.inv.unwrap().kind,
            Some(exocortex_wire::sse::v1::invalidation::Kind::DiscoveryAvailable(_))
        ));
        let hidden =
            super::prepare_for_subscriber(&cluster, &hydration, discovery_env, Some(&hidden))
                .await
                .unwrap();
        assert!(matches!(
            hidden.inv.unwrap().kind,
            Some(exocortex_wire::sse::v1::invalidation::Kind::VisibilityAdvance(_))
        ));
    }

    #[tokio::test]
    async fn shared_hydration_retries_after_a_transient_failure() {
        let hydration = super::SharedEventHydration::default();
        let key = super::HydrationKey {
            lsn: 9,
            kind: 1,
            id: vec![1; 16],
        };
        let first = hydration
            .load_with(key.clone(), || async {
                Err(exocortex_storage::StorageError::Backend("temporary".into()))
            })
            .await;
        assert!(first.is_err());

        let second = hydration
            .load_with(key, || async { Ok(super::HydratedEvent::Memory(None)) })
            .await;
        assert!(
            second.is_ok(),
            "a transient lookup failure must not poison reconnects"
        );
    }

    #[test]
    fn live_stream_caps_are_per_principal_global_and_release_on_cancellation() {
        let admission = super::LiveStreamAdmission::new(2, 1);
        let first = admission.try_admit([1; 32]).unwrap();
        assert!(
            admission.try_admit([1; 32]).is_err(),
            "one credential cannot consume a second live stream"
        );
        let second = admission.try_admit([2; 32]).unwrap();
        assert!(
            admission.try_admit([3; 32]).is_err(),
            "the global cap applies across credentials"
        );

        drop(first); // models cancellation dropping the response body/stream.
        let replacement = admission.try_admit([1; 32]).unwrap();
        drop(second);
        drop(replacement);
        assert!(admission.try_admit([3; 32]).is_ok());
    }

    /// Issue #8: the anchor comment — and therefore the response headers
    /// and the 5s keepalives — must flush BEFORE the seed envelope
    /// builds. A slow scan (storage, the D46b post-boot quiesce window,
    /// a supervised store restart) must never withhold headers past the
    /// client's stall deadline; the latch holds the seed future while
    /// the first frame is polled. Pre-fix shape (scan awaited in the
    /// handler before the stream existed) cannot pass: the first frame
    /// poll blocks behind the latch.
    #[tokio::test]
    async fn seed_stream_flushes_the_anchor_before_a_slow_seed_scan() {
        use super::{
            event_stream, graph_reseed_envelope, LiveStreamAdmission, SharedEventHydration,
            SseState, MAX_CONCURRENT_RESEEDS,
        };

        let onto = Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        );
        let cluster = Arc::new(ClusterNode::new(
            Arc::new(InMemoryStorage::new(onto.clone())),
            "seed-flush".into(),
            onto.fingerprint,
            [11u8; 32],
        ));
        let state = Arc::new(SseState {
            cluster: cluster.clone(),
            reseeds: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_RESEEDS)),
            live_streams: LiveStreamAdmission::new(16, 16),
            hydration: SharedEventHydration::default(),
        });
        let (fire, fired) = tokio::sync::oneshot::channel::<()>();
        let seed_cluster = cluster.clone();
        let seed_build = Box::pin(async move {
            fired.await.expect("latch released");
            graph_reseed_envelope(&seed_cluster, None).await
        }) as super::SeedBuild;
        let live_permits = state.live_streams.try_admit([0u8; 32]).expect("admit");
        let rx = cluster.subscribe_local();
        let stream = event_stream(
            state,
            cluster,
            rx,
            None,
            None,
            false,
            vec![],
            Some(seed_build),
            "seed-flush".into(),
            live_permits,
            None,
        );
        use axum::response::sse::{KeepAlive, Sse};
        use axum::response::IntoResponse as _;
        let response = Sse::new(stream)
            .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(5)))
            .into_response();
        let mut body = response.into_body().into_data_stream();
        use futures::StreamExt as _;

        let first = tokio::time::timeout(std::time::Duration::from_secs(2), body.next())
            .await
            .expect("the anchor frame flushes while the seed scan is still held")
            .expect("body stays open")
            .expect("body frame decodes");
        let text = String::from_utf8_lossy(&first);
        assert!(
            text.contains(": exocortex seed-flush") && !text.contains("event: inv"),
            "the first frame is the anchor comment, not a seed event: {text:?}"
        );

        fire.send(()).expect("release the seed latch");
        let mut saw_seed = false;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            match tokio::time::timeout(std::time::Duration::from_secs(2), body.next()).await {
                Ok(Some(Ok(chunk))) if String::from_utf8_lossy(&chunk).contains("event: inv") => {
                    saw_seed = true;
                    break;
                }
                Ok(Some(Ok(_))) => continue,
                _ => break,
            }
        }
        assert!(
            saw_seed,
            "the seed envelope events must follow the latch release"
        );
    }

    /// Issue #10: the reseed permit caps concurrent seed SCANS, not live
    /// streams. D52 bound the acquired permit beside the live permits for
    /// the response stream's whole lifetime, so MAX_CONCURRENT_RESEEDS
    /// long-lived seeded clients starved every later hydration with a
    /// permanent `HTTP 429: SSE hydration concurrency limit reached` (the
    /// observed v0.5.3 repro: owner + one attached session hydrate; a
    /// third client 429s until one of them disconnects). Pre-fix shape
    /// fails here: the earlier streams are still open, both permits are
    /// still held, and the third acquisition is the permanent 429.
    #[tokio::test]
    async fn a_third_seeded_client_hydrates_while_earlier_streams_stay_open() {
        use super::{
            event_stream, graph_reseed_envelope, LiveStreamAdmission, SharedEventHydration,
            SseState, MAX_CONCURRENT_RESEEDS,
        };
        use axum::response::sse::{KeepAlive, Sse};
        use axum::response::IntoResponse as _;
        use futures::StreamExt as _;

        let onto = Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        );
        let cluster = Arc::new(ClusterNode::new(
            Arc::new(InMemoryStorage::new(onto.clone())),
            "permit-lifetime".into(),
            onto.fingerprint,
            [12u8; 32],
        ));
        let state = Arc::new(SseState {
            cluster: cluster.clone(),
            reseeds: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_RESEEDS)),
            live_streams: LiveStreamAdmission::new(16, 16),
            hydration: SharedEventHydration::default(),
        });

        // One seeded response body per permit slot, driven to its seed
        // events (hydration COMPLETE) and then kept open — the exact
        // attached-session shape from the issue.
        let mut earlier_bodies = Vec::new();
        for i in 0..MAX_CONCURRENT_RESEEDS {
            let permit = state
                .reseeds
                .clone()
                .try_acquire_owned()
                .expect("the handler path acquires a reseed permit");
            let live_permits = state
                .live_streams
                .try_admit([i as u8; 32])
                .expect("live admission");
            let rx = cluster.subscribe_local();
            let seed_cluster = cluster.clone();
            let seed_build =
                Box::pin(async move { graph_reseed_envelope(&seed_cluster, None).await })
                    as super::SeedBuild;
            let stream = event_stream(
                state.clone(),
                cluster.clone(),
                rx,
                None,
                None,
                false,
                vec![],
                Some(seed_build),
                format!("permit-lifetime-{i}"),
                live_permits,
                Some(permit),
            );
            let response = Sse::new(stream)
                .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(5)))
                .into_response();
            let mut body = response.into_body().into_data_stream();
            let mut saw_seed = false;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while std::time::Instant::now() < deadline {
                match tokio::time::timeout(std::time::Duration::from_secs(2), body.next()).await {
                    Ok(Some(Ok(chunk)))
                        if String::from_utf8_lossy(&chunk).contains("event: inv") =>
                    {
                        saw_seed = true;
                        break;
                    }
                    Ok(Some(Ok(_))) => continue,
                    _ => break,
                }
            }
            assert!(saw_seed, "earlier seeded client {i} must hydrate");
            earlier_bodies.push(body);
        }

        // The regression: every earlier stream is STILL OPEN, yet a third
        // seed client must acquire the permit and hydrate. Pre-fix, both
        // permits were still bound into the open streams and this expect
        // is the permanent 429.
        let permit = state.reseeds.clone().try_acquire_owned().expect(
            "the reseed permit is released once the seed scan completes, not held for the stream lifetime",
        );
        let live_permits = state
            .live_streams
            .try_admit([MAX_CONCURRENT_RESEEDS as u8; 32])
            .expect("live admission");
        let rx = cluster.subscribe_local();
        let seed_cluster = cluster.clone();
        let seed_build = Box::pin(async move { graph_reseed_envelope(&seed_cluster, None).await })
            as super::SeedBuild;
        let stream = event_stream(
            state,
            cluster,
            rx,
            None,
            None,
            false,
            vec![],
            Some(seed_build),
            "permit-lifetime-third".into(),
            live_permits,
            Some(permit),
        );
        let response = Sse::new(stream)
            .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(5)))
            .into_response();
        let mut body = response.into_body().into_data_stream();
        let mut saw_seed = false;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            match tokio::time::timeout(std::time::Duration::from_secs(2), body.next()).await {
                Ok(Some(Ok(chunk))) if String::from_utf8_lossy(&chunk).contains("event: inv") => {
                    saw_seed = true;
                    break;
                }
                Ok(Some(Ok(_))) => continue,
                _ => break,
            }
        }
        assert!(
            saw_seed,
            "the third client must hydrate while the earlier streams stay open"
        );
        drop(earlier_bodies);
    }

    /// D73: every attached client holds one live stream for its whole
    /// lifetime as its principal, so the per-principal cap is the
    /// concurrent-sessions-per-user ceiling. The pilot observed eight
    /// concurrent harness sessions on one shared node (2026-11-07,
    /// hours after a reboot — no leak, just real sessions), and the
    /// ninth connect answered `HTTP 429: SSE live-stream concurrency
    /// limit reached` until the client died at its 15s seed deadline:
    /// the harness session then had no exocortex tools at all. Nine
    /// admissions for ONE principal key must all succeed at the
    /// production limits; pre-fix (cap 8) the ninth is the permanent
    /// 429.
    #[test]
    fn nine_same_principal_sessions_all_admit_live_streams() {
        let admission = super::LiveStreamAdmission::new(
            super::MAX_LIVE_STREAMS_GLOBAL,
            super::MAX_LIVE_STREAMS_PER_PRINCIPAL,
        );
        let mut held = Vec::new();
        for _ in 0..9 {
            held.push(
                admission
                    .try_admit([7u8; 32])
                    .expect("nine concurrent sessions of one principal must all admit"),
            );
        }
        // The cap still bounds a single principal: at the limit itself
        // admission refuses (the runaway-client backstop D73 keeps).
        for _ in 9..super::MAX_LIVE_STREAMS_PER_PRINCIPAL {
            held.push(admission.try_admit([7u8; 32]).expect("fills to the cap"));
        }
        assert!(
            admission.try_admit([7u8; 32]).is_err(),
            "the per-principal cap must still refuse past its limit"
        );
        // A different principal is unaffected: the global cap, not
        // this principal's, governs it.
        assert!(admission.try_admit([9u8; 32]).is_ok());
    }

    /// D73: two never-resolving seed scans (the post-store-restart
    /// shape: a scan holding its slot while reseed churn runs) must
    /// not fence a third client out of the seed path. Pre-fix (2
    /// slots) the third acquisition is the permanent
    /// `SSE hydration concurrency limit reached` the live flail wore
    /// before the live-stream cap saturated.
    #[tokio::test]
    async fn a_third_seed_scan_admits_while_two_scans_stay_open() {
        use super::{LiveStreamAdmission, SharedEventHydration, SseState, MAX_CONCURRENT_RESEEDS};

        let onto = Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        );
        let cluster = Arc::new(ClusterNode::new(
            Arc::new(InMemoryStorage::new(onto.clone())),
            "seed-slot-capacity".into(),
            onto.fingerprint,
            [13u8; 32],
        ));
        let state = Arc::new(SseState {
            cluster: cluster.clone(),
            reseeds: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_RESEEDS)),
            live_streams: LiveStreamAdmission::new(16, 16),
            hydration: SharedEventHydration::default(),
        });

        // Two open scans that never resolve, each holding a reseed
        // permit exactly as the handler path acquires it.
        let mut held_scans = Vec::new();
        for _ in 0..2 {
            let permit = state
                .reseeds
                .clone()
                .try_acquire_owned()
                .expect("the handler path acquires a reseed permit");
            held_scans.push(permit);
        }

        // The regression: a third seed client must still acquire a
        // slot and hydrate while both slow scans stay open.
        let permit = state
            .reseeds
            .clone()
            .try_acquire_owned()
            .expect("a third concurrent seed scan must admit while two scans stay open");
        let live_permits = state
            .live_streams
            .try_admit([3u8; 32])
            .expect("live admission");
        let rx = cluster.subscribe_local();
        let seed_cluster = cluster.clone();
        let seed_build =
            Box::pin(async move { super::graph_reseed_envelope(&seed_cluster, None).await })
                as super::SeedBuild;
        let stream = super::event_stream(
            state,
            cluster,
            rx,
            None,
            None,
            false,
            vec![],
            Some(seed_build),
            "seed-slot-capacity-third".into(),
            live_permits,
            Some(permit),
        );
        use axum::response::sse::{KeepAlive, Sse};
        use axum::response::IntoResponse as _;
        use futures::StreamExt as _;
        let response = Sse::new(stream)
            .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(5)))
            .into_response();
        let mut body = response.into_body().into_data_stream();
        let mut saw_seed = false;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            match tokio::time::timeout(std::time::Duration::from_secs(2), body.next()).await {
                Ok(Some(Ok(chunk))) if String::from_utf8_lossy(&chunk).contains("event: inv") => {
                    saw_seed = true;
                    break;
                }
                Ok(Some(Ok(_))) => continue,
                _ => break,
            }
        }
        assert!(
            saw_seed,
            "the third seed client must hydrate while two scans hold their slots"
        );
        drop(held_scans);
    }
}
