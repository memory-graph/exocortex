//! MCP tool the harness calls at the end of a productive turn (§13.5,
//! agent-instructions PRD P8). Wraps 1-5 memory drafts into an
//! IngestBatch (§18.6) and submits over gRPC. Entities are NOT accepted
//! from the harness — the backend extracts them (R-T18).
//! Session-wrapup sends no ExternalSnapshotInfo (§18.3).
//!
//! r4: the tool self-preflights — the same local validation
//! `preflight_wrapup` runs executes BEFORE any wire dispatch, so an
//! invalid batch costs zero round-trips and comes back with
//! deterministic correction hints.
//! §4.5: edges may target existing memories by `to_memory_id`.
//! §4.8: the session id is client-owned; an explicit one (deliberate
//! multi-agent sharing) overrides the process-minted default.
//! D10b: the backend's advisory `similar_to` near-duplicate hints ride
//! the ack verbatim.

use rmcp::model::CallToolRequestParam;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use exocortex_wire::ingest::v1::{
    ingest_service_client::IngestServiceClient, IngestBatch, MemoryDraft as WireMemoryDraft,
    ProducerIdentity, RegisterSourceRequest,
};

/// D55: swappable backend state for standalone sessions. When the
/// supervised owner is replaced (SIGILL class, harness restart, reboot)
/// the new owner publishes a new endpoint and FRESH credentials in the
/// attach record; the submit path re-resolves on transport failure,
/// adopts them, and retries once — instead of failing `tcp connect
/// error` until the harness session itself restarts. Plain `--backend`
/// sessions keep the fixed channel (`None` here).
pub struct LiveBackend {
    rediscover: crate::sync::AttachRediscovery,
    state: std::sync::Mutex<LiveBackendState>,
}

struct LiveBackendState {
    backend: String,
    hmac_key: [u8; 32],
    auth_token: String,
    channel: Option<tonic::transport::Channel>,
}

impl LiveBackend {
    /// Seed with the boot-time owner's endpoint and credentials.
    pub fn new(
        rediscover: crate::sync::AttachRediscovery,
        backend: String,
        hmac_key: [u8; 32],
        auth_token: String,
    ) -> Self {
        Self {
            rediscover,
            state: std::sync::Mutex::new(LiveBackendState {
                backend,
                hmac_key,
                auth_token,
                channel: None,
            }),
        }
    }

    /// The current client + credentials, building the channel lazily
    /// (inside the caller's tokio runtime — `connect_lazy` needs one).
    fn acquire(
        &self,
    ) -> (
        IngestServiceClient<tonic::transport::Channel>,
        [u8; 32],
        String,
    ) {
        let mut state = self.state.lock().unwrap();
        if state.channel.is_none() {
            if let Ok(endpoint) = tonic::transport::Endpoint::from_shared(state.backend.clone()) {
                state.channel = Some(endpoint.connect_lazy());
            }
        }
        let channel = state
            .channel
            .clone()
            .expect("a live backend always resolves to a channel or the boot values were invalid");
        (
            IngestServiceClient::new(channel),
            state.hmac_key,
            state.auth_token.clone(),
        )
    }

    /// Re-read the attach record; when it names a DIFFERENT owner,
    /// adopt its endpoint and fresh credentials (dropping the cached
    /// channel). `true` only when state actually moved — an unchanged
    /// record, an absent one, or a foreign-org one returns `false` and
    /// the caller surfaces the original transport error.
    fn adopt_replacement(&self) -> bool {
        let Some(info) = self.rediscover.resolve() else {
            return false;
        };
        let mut state = self.state.lock().unwrap();
        if info.backend == state.backend {
            return false;
        }
        tracing::warn!(
            from = %state.backend,
            to = %info.backend,
            "D55: owner replaced; end_session adopts the new endpoint and credentials"
        );
        state.backend = info.backend;
        if let Ok(key) = exocortex_wire::signing::decode_hex32(&info.hmac_key) {
            state.hmac_key = key;
        }
        state.auth_token = info.auth_token;
        state.channel = None;
        true
    }
}

/// `exocortex.end_session` arguments (§13.5).
#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct EndSessionArgs {
    /// Session identifier. §4.8: OPTIONAL — the client stamps its
    /// process-minted conversation id when omitted. Pass an explicit id
    /// only when deliberately sharing a conversation group with another
    /// agent.
    #[serde(default)]
    pub session_id: Option<String>,
    /// Project identifier.
    pub project_id: String,
    /// Team identifier when writing team-visible memories.
    #[serde(default)]
    pub team_id: Option<String>,
    /// 1..=5 memory drafts. Anything else is rejected client-side before the wire.
    pub memories: Vec<MemoryDraftInput>,
    /// Optional edges between the memories in this batch, linked by draft_key.
    #[serde(default)]
    pub edges: Vec<EdgeHintInput>,
}

impl EndSessionArgs {
    /// D96: the scope the batch is written under — the `project_id` /
    /// `team_id` the wire `ClientMetadata` carries below — in the shape
    /// the preflight validator takes. An absent or empty team is no team.
    pub fn batch_scope(&self) -> crate::preflight::BatchScope<'_> {
        crate::preflight::BatchScope {
            project_id: &self.project_id,
            team_id: self.team_id.as_deref().unwrap_or(""),
        }
    }
}

/// One memory draft (§13.5). ONE shape with the registry's preflight
/// input (D2/CR-9): the MCP tool schema and the HTTP schema cannot
/// drift because they are the same type.
pub type MemoryDraftInput = crate::preflight::PreflightMemoryDraft;

/// One edge hint between drafts (§13.5) or to an existing memory (§4.5).
pub type EdgeHintInput = crate::preflight::PreflightEdgeHint;

/// Ack shape returned to the harness.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct EndSessionAck {
    /// Accepted row count.
    pub accepted: u32,
    /// Rejected row count.
    pub rejected: u32,
    /// Backend LSN of the commit (0 when nothing landed).
    pub assigned_lsn: u64,
    /// Rejection summaries.
    pub rejections: Vec<RejectionSummary>,
    /// r4: `true` when the LOCAL pass rejected the batch — nothing was
    /// sent; fixing the named rows and resubmitting costs no wire calls.
    pub local_validation_failed: bool,
    /// §3.2 r3: checks only the backend can run, named honestly.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unverified: Vec<crate::preflight::UnverifiedCheck>,
    /// D10b: advisory near-duplicate hints from the backend (or, offline,
    /// from the local pass). The producer decides whether to supersede.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub similar_to: Vec<SimilarToSummary>,
    /// D69: `true` when the submit deadline expired and the wrapup went
    /// into the local WAL instead (a session that keeps a WAL); it is
    /// being resubmitted in the background and is not readable yet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sync_pending: bool,
    /// D69: the WAL rows a buffered wrapup landed in.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_lsns: Vec<u64>,
    /// D69: what a buffered wrapup still owes and how to retry it safely.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
}

/// One rejection row.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct RejectionSummary {
    /// Producer-local key of the offending row.
    pub draft_key: String,
    /// RejectCode name.
    pub code: String,
    /// The backend's own explanation (W4: which kind, which from/to type,
    /// which bound — verbatim from the wire RejectRow).
    pub detail: String,
    /// P3: deterministic remediation text (the wire guidance table).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub correction: String,
}

/// D10b: one advisory near-duplicate hint (§4.10).
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct SimilarToSummary {
    /// The draft in this batch.
    pub draft_key: String,
    /// 32-hex id of the near neighbor.
    pub existing_memory_id: String,
    /// Its title.
    pub existing_title: String,
    /// "replaces" | "contradicts" | "duplicate" — advisory, never blocking.
    pub suggestion: String,
}

/// The tool: client-side validation (1..=5 + the full local pass), batch
/// construction with `source_uri = session://<id>`, `producer_id =
/// session-wrapup`, no snapshot, HMAC signing, and Submit.
pub struct EndSessionTool {
    /// gRPC client to the backend IngestService.
    pub client: IngestServiceClient<tonic::transport::Channel>,
    /// Owning org.
    pub org_id: String,
    /// The effective fingerprint.
    pub fingerprint: [u8; 32],
    /// Producer authentication key.
    pub hmac_key: [u8; 32],
    /// Node identity.
    pub node_id: String,
    /// Agent identity.
    pub agent_id: String,
    /// Bearer token for the backend (R-Sec7 / audit CL4): attached as
    /// `authorization` metadata on every call.
    pub auth_token: Option<String>,
    /// The effective ontology (self-preflight's rulebook, W2-shared).
    pub ontology: Arc<exocortex_kernel::Ontology>,
    /// The local cache (cross-batch triple lookups; `None` ⇒ those land
    /// in `unverified`).
    pub cache: Option<Arc<exocortex_cache::LocalCache>>,
    /// Caller visibility (cache lookups are caller-scoped, R-MT4).
    pub vc: exocortex_ops::VisibilityContext,
    /// D55: standalone sessions re-resolve a replaced owner here;
    /// `None` keeps the fixed `client`/credentials above.
    pub live: Option<Arc<LiveBackend>>,
    /// D69 (issue #13): the per-phase wire deadlines. Production
    /// defaults are the R-R3 budgets (20s register / 30s submit); a
    /// test shrinks them so a wedged submit is deterministic.
    pub timeouts: PhaseTimeouts,
    /// D69: the session's write-ahead log. A standalone session keeps
    /// one, so a wrapup whose submit deadline expires is buffered and
    /// resubmitted in the background instead of failing; a session
    /// without one still gets the deadline error.
    pub wal: Option<Arc<crate::wal::Wal>>,
}

/// D69: the end_session wire deadlines, per phase. The deadline ERROR
/// names its phase and states retry safety (the deterministic batch
/// id dedupes a verbatim retry); overridable so the regression test
/// can wedge a submit without a 30-second wall.
#[derive(Debug, Clone, Copy)]
pub struct PhaseTimeouts {
    pub register: std::time::Duration,
    pub submit: std::time::Duration,
    /// D69: the seconds before each retry of a wrapup buffered by a
    /// submit deadline (four sleeps, five attempts).
    pub resubmit_backoff: [u64; 4],
}

impl Default for PhaseTimeouts {
    fn default() -> Self {
        Self {
            register: std::time::Duration::from_secs(20),
            submit: std::time::Duration::from_secs(30),
            resubmit_backoff: [5, 15, 30, 30],
        }
    }
}

fn parse_visibility(s: &str) -> Result<i32, String> {
    match s.to_lowercase().as_str() {
        "private" => Ok(0),
        "project" => Ok(1),
        "team" => Ok(2),
        "org" => Ok(3),
        other => Err(format!("unknown visibility `{other}`")),
    }
}

impl EndSessionTool {
    /// r4 self-preflight: the SAME local pass `preflight_wrapup` runs.
    /// The validator judges every draft under the batch's own scope
    /// (D96) — the row as the server would store it — and the lookup
    /// scope is widened with that project/team, the way
    /// `preflight_wrapup`'s is, so a cross-batch edge target in the
    /// batch's own project resolves.
    fn self_preflight(&self, args: &EndSessionArgs) -> crate::preflight::PreflightResult {
        let cache = self.cache.clone();
        let org = self.org_id.clone();
        let mut vc = self.vc.clone();
        if !args.project_id.is_empty()
            && !vc
                .project_ids
                .iter()
                .any(|id| id.as_str() == args.project_id)
        {
            vc.project_ids.push(args.project_id.clone().into());
        }
        if let Some(team_id) = args.team_id.as_deref().filter(|id| !id.is_empty()) {
            if !vc.team_ids.iter().any(|id| id.as_str() == team_id) {
                vc.team_ids.push(team_id.into());
            }
        }
        crate::preflight::validate_batch(
            &self.ontology,
            &args.memories,
            &args.edges,
            args.batch_scope(),
            |id| {
                cache.as_ref().and_then(|c| {
                    let id = exocortex_kernel::MemoryId::parse_hex(id)?;
                    c.get_memory(&org, &id, &vc).map(|m| m.memory_type)
                })
            },
        )
    }

    /// Handle a call. `call_tool` dispatch from the MCP server feeds the
    /// parsed `EndSessionArgs` here.
    pub async fn handle(&self, args: EndSessionArgs) -> Result<EndSessionAck, rmcp::Error> {
        let session_id = args.session_id.clone().unwrap_or_default();
        if session_id.is_empty() {
            return Err(rmcp::Error::invalid_params(
                "session_id: the MCP layer must stamp the client-minted conversation id (§4.8)",
                None,
            ));
        }
        if args.edges.len() > exocortex_wire::limits::MAX_EDGES_PER_BATCH {
            return Err(rmcp::Error::invalid_params(
                "edges: at most 64 relationships per request",
                None,
            ));
        }
        for memory in &args.memories {
            if let Err(detail) =
                exocortex_wire::limits::validate_memory_fields(&memory.content, &memory.tags)
            {
                return Err(rmcp::Error::invalid_params(detail, None));
            }
        }
        // r4 self-preflight: the SAME local pass preflight_wrapup runs,
        // before any wire work. Invalid batches never leave the process.
        let pre = self.self_preflight(&args);
        if !pre.rejections.is_empty() {
            return Ok(EndSessionAck {
                accepted: 0,
                rejected: pre.would_reject,
                assigned_lsn: 0,
                rejections: pre
                    .rejections
                    .iter()
                    .map(|r| RejectionSummary {
                        draft_key: r.draft_key.clone(),
                        code: r.code.clone(),
                        detail: r.detail.clone(),
                        correction: r.correction.clone(),
                    })
                    .collect(),
                local_validation_failed: true,
                unverified: pre.unverified,
                similar_to: vec![],
                sync_pending: false,
                local_lsns: vec![],
                note: String::new(),
            });
        }
        let unverified = pre.unverified;
        // D69: the WAL row a submit deadline would write needs the
        // caller's input, which the wire conversion below consumes.
        let wal_args = self.wal.as_ref().map(|_| args.clone());

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let ts = prost_types::Timestamp {
            seconds: now.as_secs() as i64,
            nanos: now.subsec_nanos() as i32,
        };
        // W5 (audit): an edge is never more visible than the narrower of
        // its endpoints — derived here so org-visible memories no longer
        // get project-invisible edges.
        let draft_vis: std::collections::HashMap<String, i32> = args
            .memories
            .iter()
            .map(|m| {
                let v = match m.visibility.to_lowercase().as_str() {
                    "private" => 0,
                    "project" => 1,
                    "team" => 2,
                    _ => 3,
                };
                (m.draft_key.clone(), v)
            })
            .collect();
        let mut memories = Vec::with_capacity(args.memories.len());
        for m in args.memories {
            let vis = parse_visibility(&m.visibility)
                .map_err(|_| rmcp::Error::invalid_params("unknown visibility", None))?;
            memories.push(WireMemoryDraft {
                rights: None,
                draft_key: m.draft_key,
                id: uuid::Uuid::now_v7().simple().to_string(),
                memory_type: m.memory_type,
                title: m.title,
                content: m.content,
                tags: m.tags,
                visibility: vis,
                valid_from: Some(ts),
                valid_until: None,
                external_key: None, // never for session-wrapup (§18.3)
            });
        }
        let relationships: Vec<exocortex_wire::ingest::v1::RelationshipDraft> = args
            .edges
            .into_iter()
            .map(|e| exocortex_wire::ingest::v1::RelationshipDraft {
                from_draft_key: e.from_draft_key.clone(),
                to_draft_key: e.to_draft_key.clone(),
                kind: e.kind,
                strength: e.strength,
                confidence: 0.8,
                context: String::new(),
                visibility: if e.to_draft_key.is_empty() {
                    // Cross-batch edge: the target's visibility is unknown
                    // client-side; the server derives the narrower endpoint.
                    draft_vis
                        .get(&e.from_draft_key)
                        .copied()
                        .unwrap_or(1)
                        .min(3)
                } else {
                    draft_vis
                        .get(&e.from_draft_key)
                        .copied()
                        .unwrap_or(1)
                        .min(draft_vis.get(&e.to_draft_key).copied().unwrap_or(1))
                },
                to_memory_id: e.to_memory_id,
            })
            .collect();

        let mut batch = IngestBatch {
            org_id: self.org_id.clone(),
            source_uri: format!("session://{session_id}"),
            producer_id: "session-wrapup".into(),
            // IN7 (audit): the id is CONTENT-bound, so a retried wrapup
            // after a lost response hits the server's idempotency registry
            // instead of committing a duplicate.
            batch_id: crate::drain::content_batch_id(&session_id, &memories, &relationships),
            mapping_version: "session-wrapup:1.0.0".into(),
            ontology_fingerprint: self.fingerprint.to_vec(),
            ceiling: 3,              // registered ceiling (§18.2)
            checksum: String::new(), // set by prepare_batch below
            observed_at: Some(ts),
            recorded_at: Some(ts),
            snapshot: None, // no ExternalSnapshotInfo (§18.3)
            memories,
            relationships,
            producer: Some(ProducerIdentity {
                node_id: self.node_id.clone(),
                agent_id: self.agent_id.clone(),
                adapter_id: String::new(),
                hmac_signature: vec![],
                // §4.4: producer telemetry rides the signed identity.
                client_metadata: Some(exocortex_wire::ingest::v1::ClientMetadata {
                    playbook_version: crate::playbook::PLAYBOOK_VERSION.into(),
                    client_version: env!("CARGO_PKG_VERSION").into(),
                    harness_hint: String::new(),
                    project_id: args.project_id,
                    team_id: args.team_id.unwrap_or_default(),
                }),
            }),
        };
        // RegisterSource before the first Submit (R-I3); idempotent on the
        // server side. The registration is signed with the same producer
        // HMAC as the batch (audit WS1) — the server rejects unsigned
        // registry mutations. D8: declares the closed producer kind.
        //
        // D55: the wire phase runs as a bounded two-attempt loop. Each
        // attempt acquires the CURRENT transport (fixed for plain
        // --backend sessions; the attach record's for standalone), signs
        // with the CURRENT producer key — a replaced owner means a NEW
        // key, so signatures never ride stale credentials — and on a
        // transport-class failure with an adoptable replacement owner in
        // the attach record, retries once against it. Everything else
        // surfaces verbatim.
        let mut ack = None;
        for attempt in 0..2 {
            let (mut client, producer_key, bearer) = match &self.live {
                Some(live) => live.acquire(),
                None => (
                    self.client.clone(),
                    self.hmac_key,
                    self.auth_token.clone().unwrap_or_default(),
                ),
            };
            // Canonical checksum + HMAC from the single wire
            // implementation (PRD R3/R6 — no local copies), under the
            // key this attempt will actually present.
            exocortex_wire::signing::prepare_batch(&producer_key, &mut batch);
            let mut registration = RegisterSourceRequest {
                default_rights: None,
                org_id: self.org_id.clone(),
                source_uri: batch.source_uri.clone(),
                producer_id: "session-wrapup".into(),
                ceiling: 3,
                source_flavor: "session".into(),
                projection: None,
                producer_kind: exocortex_wire::ingest::v1::ProducerKind::CodingAgent.into(),
                producer: Some(ProducerIdentity {
                    node_id: self.node_id.clone(),
                    agent_id: self.agent_id.clone(),
                    adapter_id: String::new(),
                    hmac_signature: vec![],
                    client_metadata: batch
                        .producer
                        .as_ref()
                        .and_then(|p| p.client_metadata.clone()),
                }),
            };
            exocortex_wire::signing::sign_registration(&producer_key, &mut registration);
            // D69 (issue #13): a node swallowing a phase silently must
            // not hide WHICH phase was slow. Per-phase latency at INFO
            // past this bound; deadline errors name their phase below.
            const SLOW_PHASE: std::time::Duration = std::time::Duration::from_secs(2);
            let register_started = std::time::Instant::now();
            let mut reg_req = tonic::Request::new(registration);
            // R-R3 discipline (bug-prd-standalone-submit-hang): a lost or
            // wedged gRPC exchange must surface as DeadlineExceeded, never a
            // silently dropped tool response.
            reg_req.set_timeout(self.timeouts.register);
            if let Ok(v) = format!("Bearer {bearer}").parse() {
                reg_req.metadata_mut().insert("authorization", v);
            }
            if let Err(e) = client.register_source(reg_req).await {
                let deadline_hit = e.code() == tonic::Code::DeadlineExceeded
                    || (e.code() == tonic::Code::Cancelled
                        && e.message().contains("Timeout expired"));
                if deadline_hit {
                    tracing::warn!(
                        %e,
                        "end_session register phase exceeded its deadline (node slow or wedged); continuing to submit"
                    );
                } else {
                    tracing::warn!(%e, "register_source failed; submit will surface the cause");
                }
            }
            let register_elapsed = register_started.elapsed();
            if register_elapsed > SLOW_PHASE {
                tracing::info!(
                    phase = "register",
                    elapsed_ms = register_elapsed.as_millis() as u64,
                    "ingest phase exceeded the latency bound"
                );
            }

            let submit_started = std::time::Instant::now();
            let mut submit_req = tonic::Request::new(batch.clone());
            submit_req.set_timeout(self.timeouts.submit);
            if let Ok(v) = format!("Bearer {bearer}").parse() {
                submit_req.metadata_mut().insert("authorization", v);
            }
            match client.submit(submit_req).await {
                Ok(response) => {
                    let submit_elapsed = submit_started.elapsed();
                    if submit_elapsed > SLOW_PHASE {
                        tracing::info!(
                            phase = "submit",
                            elapsed_ms = submit_elapsed.as_millis() as u64,
                            "ingest phase exceeded the latency bound"
                        );
                    }
                    tracing::info!(
                        attempt,
                        accepted = response.get_ref().accepted,
                        assigned_lsn = response.get_ref().assigned_lsn,
                        "end_session submit acked"
                    );
                    ack = Some(response.into_inner());
                    break;
                }
                Err(e) => {
                    let submit_elapsed = submit_started.elapsed();
                    if submit_elapsed > SLOW_PHASE {
                        tracing::info!(
                            phase = "submit",
                            elapsed_ms = submit_elapsed.as_millis() as u64,
                            "ingest phase exceeded the latency bound"
                        );
                    }
                    tracing::warn!(attempt, code = ?e.code(), %e, "end_session submit failed");
                    let transport_dead = e.code() == tonic::Code::Unavailable;
                    let adopted = attempt == 0
                        && transport_dead
                        && self
                            .live
                            .as_ref()
                            .is_some_and(|live| live.adopt_replacement());
                    if !adopted {
                        // D69 (issue #13): a deadline must name its
                        // phase and state retry safety. The commit may
                        // have happened server-side before the response
                        // was lost to the timeout — the deterministic
                        // batch id (content digest over session id +
                        // drafts + edges) dedupes a verbatim retry at
                        // the idempotency registry, so resubmitting
                        // identical input is safe; changing the
                        // session_id or any draft writes a second copy.
                        // The client-side timeout surfaces as
                        // `Cancelled: Timeout expired` (issue #13's
                        // observed shape) or DeadlineExceeded when the
                        // budget propagates server-side — both are the
                        // deadline case.
                        let deadline_hit = e.code() == tonic::Code::DeadlineExceeded
                            || (e.code() == tonic::Code::Cancelled
                                && e.message().contains("Timeout expired"));
                        if deadline_hit {
                            let retry_safe = format!(
                                "ingest submit phase exceeded its {}s deadline: {e}. \
                                 The batch may already be committed server-side; retrying \
                                 end_session with the SAME session_id and drafts is safe \
                                 (the deterministic batch id dedupes server-side); changing \
                                 either writes a second copy",
                                self.timeouts.submit.as_secs()
                            );
                            if let Some(ack) = self.degrade_to_wal(
                                wal_args.as_ref(),
                                batch.clone(),
                                &retry_safe,
                                unverified,
                            ) {
                                return ack;
                            }
                            return Err(rmcp::Error::internal_error(retry_safe, None));
                        }
                        return Err(rmcp::Error::internal_error(format!("ingest: {e}"), None));
                    }
                }
            }
        }
        let ack = ack.expect("the loop returns, retries once, or errors — never falls through");

        Ok(EndSessionAck {
            accepted: ack.accepted,
            rejected: ack.rejected,
            assigned_lsn: ack.assigned_lsn,
            rejections: ack
                .rejections
                .iter()
                .map(|r| {
                    let code = exocortex_wire::ingest::v1::RejectCode::try_from(r.code)
                        .unwrap_or(exocortex_wire::ingest::v1::RejectCode::Unknown);
                    RejectionSummary {
                        draft_key: r.draft_key.clone(),
                        code: format!("{code:?}"),
                        detail: r.detail.clone(),
                        // P3: the ack's own explanation plus the table's fix.
                        correction: exocortex_wire::corrections::guidance(code)
                            .correction
                            .into(),
                    }
                })
                .collect(),
            local_validation_failed: false,
            unverified,
            similar_to: ack
                .similar_to
                .iter()
                .map(|h| SimilarToSummary {
                    draft_key: h.draft_key.clone(),
                    existing_memory_id: h.existing_memory_id.clone(),
                    existing_title: h.existing_title.clone(),
                    suggestion: h.suggestion.clone(),
                })
                .collect(),
            sync_pending: false,
            local_lsns: vec![],
            note: String::new(),
        })
    }

    /// D69: a submit deadline on a session that keeps a WAL does not lose
    /// the wrapup. The batch goes into the WAL under the id the failed
    /// submit carried, so the resubmit and a late server-side commit meet
    /// at one idempotency entry, and a bounded background resubmit carries
    /// it from there. `None` when the session keeps no WAL: the deadline
    /// stays an error. `Some(Err)` when the WAL itself refused the row:
    /// nothing was saved, and the error says so beside the retry guidance.
    fn degrade_to_wal(
        &self,
        args: Option<&EndSessionArgs>,
        batch: IngestBatch,
        retry_safe: &str,
        unverified: Vec<crate::preflight::UnverifiedCheck>,
    ) -> Option<Result<EndSessionAck, rmcp::Error>> {
        let wal = self.wal.as_ref()?;
        let args = args?;
        let row = match crate::mcp::wal_row_parts(
            &self.ontology,
            &self.org_id,
            self.vc.user_id.as_ref(),
            args,
        ) {
            Ok(row) => row,
            Err((code, detail)) => {
                return Some(Err(rmcp::Error::internal_error(
                    format!(
                        "{retry_safe}; the local WAL then refused the wrapup ({code}: {detail}); \
                         NOT saved locally, that retry is required"
                    ),
                    None,
                )));
            }
        };
        let local_lsn = match wal.append_batch_full_idempotent(
            &row.session_id,
            row.drafts,
            row.memory_ids,
            batch.batch_id.clone(),
            row.draft_keys,
            row.tags,
            &self.org_id,
            self.vc.user_id.as_ref(),
        ) {
            Ok(local_lsn) => local_lsn,
            Err(error) => {
                return Some(Err(rmcp::Error::internal_error(
                    format!(
                        "{retry_safe}; the local WAL then refused the wrapup ({error}); \
                         NOT saved locally, that retry is required"
                    ),
                    None,
                )));
            }
        };
        // The idempotent append answers with any row that carries this batch
        // id, whatever its state: one the server already committed, or one
        // it rejected for good and nobody retries. The ack says which.
        match wal.entry(local_lsn).ok().flatten().map(|entry| entry.state) {
            Some(crate::wal::WalState::Synced { backend_lsn }) => {
                return Some(Ok(EndSessionAck {
                    accepted: 0,
                    rejected: 0,
                    assigned_lsn: backend_lsn,
                    rejections: vec![],
                    local_validation_failed: false,
                    unverified,
                    similar_to: vec![],
                    sync_pending: false,
                    local_lsns: vec![local_lsn],
                    note: format!(
                        "This wrapup was already committed by an earlier attempt \
                         (backend LSN {backend_lsn}); nothing is owed."
                    ),
                }));
            }
            Some(crate::wal::WalState::Failed) => {
                return Some(Err(rmcp::Error::internal_error(
                    format!(
                        "{retry_safe}; an earlier buffered copy of this wrapup was \
                         rejected by the server and is not retried (its row is WAL LSN {local_lsn})"
                    ),
                    None,
                )));
            }
            _ => {}
        }
        BufferedSubmit::from_tool(self).spawn(wal.clone(), local_lsn, batch);
        tracing::warn!(
            local_lsn,
            "end_session submit deadline: the wrapup is in the local WAL and is resubmitted in the background"
        );
        Some(Ok(EndSessionAck {
            accepted: 0,
            rejected: 0,
            assigned_lsn: 0,
            rejections: vec![],
            local_validation_failed: false,
            unverified,
            similar_to: vec![],
            sync_pending: true,
            local_lsns: vec![local_lsn],
            note: "The submit deadline expired, so this wrapup is saved in the local WAL \
                   and resubmitted in the background; it is not readable yet. Retrying \
                   end_session with the SAME session_id and drafts is safe and never \
                   writes a second copy."
                .into(),
        }))
    }
}

/// D69: which sessions buffer a wrapup that outlived its submit deadline.
/// A live session does, unless it is an attached one: its WAL lives in a
/// directory of its own that no later process drains, so a buffered wrapup
/// would be lost where the deadline error tells the agent to retry.
pub fn session_buffers_deadlined_wrapups(is_live: bool, is_attached: bool) -> bool {
    is_live && !is_attached
}

/// D69: the bounded background resubmit of a wrapup that outlived its
/// submit deadline. At most five attempts; the WAL row settles through the
/// drain's own triage, a retry-class answer costs an attempt, and one left
/// Pending is retried by the boot drain.
struct BufferedSubmit {
    live: Option<Arc<LiveBackend>>,
    client: IngestServiceClient<tonic::transport::Channel>,
    hmac_key: [u8; 32],
    bearer: String,
    org_id: String,
    node_id: String,
    agent_id: String,
    register_timeout: std::time::Duration,
    submit_timeout: std::time::Duration,
    backoff: [u64; 4],
}

impl BufferedSubmit {
    fn from_tool(tool: &EndSessionTool) -> Self {
        Self {
            live: tool.live.clone(),
            client: tool.client.clone(),
            hmac_key: tool.hmac_key,
            bearer: tool.auth_token.clone().unwrap_or_default(),
            org_id: tool.org_id.clone(),
            node_id: tool.node_id.clone(),
            agent_id: tool.agent_id.clone(),
            register_timeout: tool.timeouts.register,
            submit_timeout: tool.timeouts.submit,
            backoff: tool.timeouts.resubmit_backoff,
        }
    }

    fn spawn(self, wal: Arc<crate::wal::Wal>, local_lsn: u64, mut batch: IngestBatch) {
        tokio::spawn(async move {
            for attempt in 0..=self.backoff.len() {
                if attempt > 0 {
                    tokio::time::sleep(std::time::Duration::from_secs(self.backoff[attempt - 1]))
                        .await;
                }
                // D55: a replaced owner means a new endpoint and key. The
                // record is re-read before every attempt, the first one too:
                // the owner may have been replaced while the deadline ran.
                if let Some(live) = &self.live {
                    live.adopt_replacement();
                }
                let (mut client, producer_key, bearer) = match &self.live {
                    Some(live) => live.acquire(),
                    None => (self.client.clone(), self.hmac_key, self.bearer.clone()),
                };
                exocortex_wire::signing::prepare_batch(&producer_key, &mut batch);
                let mut registration = RegisterSourceRequest {
                    default_rights: None,
                    org_id: self.org_id.clone(),
                    source_uri: batch.source_uri.clone(),
                    producer_id: "session-wrapup".into(),
                    ceiling: 3,
                    source_flavor: "session".into(),
                    projection: None,
                    producer_kind: exocortex_wire::ingest::v1::ProducerKind::CodingAgent.into(),
                    producer: Some(ProducerIdentity {
                        node_id: self.node_id.clone(),
                        agent_id: self.agent_id.clone(),
                        adapter_id: String::new(),
                        hmac_signature: vec![],
                        client_metadata: batch
                            .producer
                            .as_ref()
                            .and_then(|p| p.client_metadata.clone()),
                    }),
                };
                exocortex_wire::signing::sign_registration(&producer_key, &mut registration);
                let mut reg_req = tonic::Request::new(registration);
                reg_req.set_timeout(self.register_timeout);
                if let Ok(v) = format!("Bearer {bearer}").parse() {
                    reg_req.metadata_mut().insert("authorization", v);
                }
                // An unregistered producer's submit is refused for good and
                // would settle the row as Failed: a failed registration costs
                // the attempt and nothing is submitted, as the boot drain does.
                if let Err(e) = client.register_source(reg_req).await {
                    tracing::warn!(
                        attempt,
                        %e,
                        "buffered wrapup: registration failed; retrying without submitting"
                    );
                    continue;
                }
                let mut req = tonic::Request::new(batch.clone());
                req.set_timeout(self.submit_timeout);
                if let Ok(v) = format!("Bearer {bearer}").parse() {
                    req.metadata_mut().insert("authorization", v);
                }
                let response = match client.submit(req).await {
                    Ok(response) => response.into_inner(),
                    Err(e) => {
                        tracing::warn!(
                            attempt,
                            code = ?e.code(),
                            %e,
                            "end_session buffered wrapup resubmit failed; retrying"
                        );
                        continue;
                    }
                };
                let entry = match wal.entry(local_lsn) {
                    Ok(Some(entry)) => entry,
                    Ok(None) => {
                        tracing::warn!(
                            local_lsn,
                            "buffered wrapup: its WAL row is gone; nothing to settle"
                        );
                        return;
                    }
                    Err(error) => {
                        tracing::warn!(
                            local_lsn,
                            %error,
                            "buffered wrapup: its WAL row is unreadable; left as it is"
                        );
                        return;
                    }
                };
                let mut report = crate::drain::DrainReport::default();
                crate::drain::settle(&wal, &entry, response, &mut report);
                if report.synced > 0 {
                    tracing::info!(
                        local_lsn,
                        attempt,
                        "end_session buffered wrapup resubmitted and settled"
                    );
                    return;
                }
                if report.failed > 0 {
                    tracing::error!(
                        local_lsn,
                        attempt,
                        "end_session buffered wrapup was rejected for good; its WAL row is Failed"
                    );
                    return;
                }
                tracing::warn!(
                    local_lsn,
                    attempt,
                    "end_session buffered wrapup got a retry-class answer; retrying"
                );
            }
            tracing::error!(
                local_lsn,
                "end_session buffered wrapup is still Pending after five attempts; the boot drain retries it"
            );
        });
    }
}

/// Parse `EndSessionArgs` from a raw tool call (used by the MCP dispatch).
pub fn parse_args(request: CallToolRequestParam) -> Result<EndSessionArgs, rmcp::Error> {
    let tcc = ToolCallContextArgs { request };
    serde_json::from_value(serde_json::Value::Object(tcc.arguments()))
        .map_err(|_| rmcp::Error::invalid_params("bad end_session args", None))
}

struct ToolCallContextArgs {
    request: CallToolRequestParam,
}

impl ToolCallContextArgs {
    fn arguments(&self) -> serde_json::Map<String, serde_json::Value> {
        self.request.arguments.clone().unwrap_or_default()
    }
}

/// D96: the self-preflight judges every draft under the batch's scope.
#[cfg(test)]
mod scope_tests {
    use super::*;

    /// A tool whose backend is never reached: the self-preflight runs
    /// before any wire work, so a lazy channel to a dead port suffices.
    fn tool() -> EndSessionTool {
        let channel = tonic::transport::Endpoint::from_shared("http://127.0.0.1:9")
            .unwrap()
            .connect_lazy();
        EndSessionTool {
            client: IngestServiceClient::new(channel),
            org_id: "org".into(),
            fingerprint: [0u8; 32],
            hmac_key: [1u8; 32],
            node_id: "scope-test".into(),
            agent_id: "tester".into(),
            auth_token: None,
            ontology: Arc::new(
                exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                    .unwrap(),
            ),
            cache: None,
            vc: exocortex_ops::VisibilityContext {
                user_id: "tester".into(),
                org_id: "org".into(),
                project_ids: Default::default(),
                team_ids: Default::default(),
                max_visibility: exocortex_kernel::Visibility::Org,
            },
            live: None,
            timeouts: PhaseTimeouts::default(),
            wal: None,
        }
    }

    /// A project-visible draft under the given batch scope.
    fn args(project_id: &str, team_id: Option<&str>) -> EndSessionArgs {
        EndSessionArgs {
            session_id: Some("scope-session".into()),
            project_id: project_id.into(),
            team_id: team_id.map(Into::into),
            memories: vec![MemoryDraftInput {
                draft_key: "p1".into(),
                memory_type: "Problem".into(),
                title: "Pool exhausted".into(),
                content: "The pool ran dry under load.".into(),
                visibility: "project".into(),
                tags: vec![],
            }],
            edges: vec![],
        }
    }

    /// D96: the batch's project/team is what the self-preflight hands the
    /// validator — the same scope the wire batch carries. An absent or
    /// empty team is no team.
    #[tokio::test]
    async fn the_self_preflight_hands_the_batch_scope_to_the_validator() {
        let tool = tool();
        let none = args("", None);
        assert_eq!(none.batch_scope().project_id, "");
        assert_eq!(none.batch_scope().team_id, "");
        assert_eq!(args("", Some("")).batch_scope().team_id, "");

        let scoped = args("project-a", Some("team-a"));
        assert_eq!(scoped.batch_scope().project_id, "project-a");
        assert_eq!(scoped.batch_scope().team_id, "team-a");
        // The lookup scope is widened with the batch's project/team, as
        // `preflight_wrapup`'s is, and the pass itself is clean.
        let pre = tool.self_preflight(&scoped);
        assert!(pre.rejections.is_empty(), "{:?}", pre.rejections);
        assert_eq!(pre.would_accept, 1);
    }

    /// R-T11b: a project-visible draft is judged under the batch's scope.
    /// With its project the self-preflight is clean; without it the draft
    /// is refused, the missing scope named, before any wire work.
    #[tokio::test]
    async fn a_project_draft_without_its_project_is_refused_before_the_wire() {
        let tool = tool();
        let with_project = tool.self_preflight(&args("project-a", None));
        assert!(
            with_project.rejections.is_empty(),
            "{:?}",
            with_project.rejections
        );
        assert_eq!(with_project.would_accept, 1);

        let mut unscoped = args("", None);
        unscoped.memories[0].visibility = "project".into();
        let refused = tool.self_preflight(&unscoped);
        assert_eq!(refused.would_accept, 0);
        assert_eq!(refused.rejections.len(), 1, "{:?}", refused.rejections);
        assert_eq!(refused.rejections[0].draft_key, "p1");
        assert_eq!(refused.rejections[0].code, "Unknown");
        assert_eq!(
            refused.rejections[0].detail,
            "visibility project needs its project: set project_id (nobody could read the row otherwise)"
        );
        assert!(refused.rejections[0].correction.contains("project_id"));

        // The tool answers the local verdict and sends nothing: the
        // backend behind this tool is a dead port.
        let ack = tool.handle(unscoped).await.unwrap();
        assert!(ack.local_validation_failed, "{ack:?}");
        assert_eq!(ack.accepted, 0);
        assert_eq!(ack.rejected, 1);
        assert_eq!(ack.rejections[0].code, "Unknown");
        assert!(ack.rejections[0].detail.contains("needs its project"));
        assert!(ack.rejections[0].correction.contains("project_id"));
    }

    /// R-T11b: a team-visible draft needs the batch's team the same way.
    #[tokio::test]
    async fn a_team_draft_is_judged_under_the_batch_team() {
        let tool = tool();
        let mut team = args("", Some("team-a"));
        team.memories[0].visibility = "team".into();
        let with_team = tool.self_preflight(&team);
        assert!(
            with_team.rejections.is_empty(),
            "{:?}",
            with_team.rejections
        );

        team.team_id = None;
        let refused = tool.self_preflight(&team);
        assert_eq!(refused.rejections.len(), 1, "{:?}", refused.rejections);
        assert_eq!(refused.rejections[0].code, "Unknown");
        assert_eq!(
            refused.rejections[0].detail,
            "visibility team needs its team: set team_id (nobody could read the row otherwise)"
        );
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;
    use exocortex_wire::ingest::v1::ingest_service_server::IngestService;
    use exocortex_wire::ingest::v1::{
        FingerprintRequest, FingerprintResponse, IngestAck, ManifestRequest, ManifestResponse,
        RegisterSourceResponse, SubmitOne,
    };

    /// A node that accepts the connection, answers registration and
    /// fingerprint instantly, and WEDGES on Submit — the #13 shape (the
    /// redis restart cycle sitting under the deadline). It records each
    /// batch id it was asked to commit before wedging.
    #[derive(Clone)]
    struct WedgedIngest {
        seen: Arc<std::sync::Mutex<Vec<String>>>,
        /// `false` turns the wedge into an outright transport refusal.
        wedge: bool,
    }

    #[tonic::async_trait]
    impl IngestService for WedgedIngest {
        type SubmitStreamStream = std::pin::Pin<
            Box<
                dyn tonic::codegen::tokio_stream::Stream<
                        Item = Result<exocortex_wire::ingest::v1::SubmitAck, tonic::Status>,
                    > + Send,
            >,
        >;

        async fn submit(
            &self,
            request: tonic::Request<IngestBatch>,
        ) -> Result<tonic::Response<IngestAck>, tonic::Status> {
            self.seen
                .lock()
                .unwrap()
                .push(request.get_ref().batch_id.clone());
            if !self.wedge {
                return Err(tonic::Status::unavailable("node down"));
            }
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            unreachable!("the client deadline fires long before the wedge clears")
        }

        async fn submit_stream(
            &self,
            _request: tonic::Request<tonic::Streaming<SubmitOne>>,
        ) -> Result<tonic::Response<Self::SubmitStreamStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("not used by this test"))
        }

        async fn register_source(
            &self,
            _request: tonic::Request<RegisterSourceRequest>,
        ) -> Result<tonic::Response<RegisterSourceResponse>, tonic::Status> {
            Ok(tonic::Response::new(RegisterSourceResponse { ceiling: 3 }))
        }

        async fn fingerprint(
            &self,
            _request: tonic::Request<FingerprintRequest>,
        ) -> Result<tonic::Response<FingerprintResponse>, tonic::Status> {
            Ok(tonic::Response::new(FingerprintResponse {
                fingerprint: vec![],
                kernel_version: String::new(),
                packs: vec![],
            }))
        }

        async fn preflight(
            &self,
            _request: tonic::Request<IngestBatch>,
        ) -> Result<tonic::Response<IngestAck>, tonic::Status> {
            Err(tonic::Status::unimplemented("not used by this test"))
        }

        async fn get_validation_manifest(
            &self,
            _request: tonic::Request<ManifestRequest>,
        ) -> Result<tonic::Response<ManifestResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("not used by this test"))
        }
    }

    /// A tool wired to a wedged ingest server, with or without a WAL.
    async fn tool_against(
        addr: std::net::SocketAddr,
        wal: Option<Arc<crate::wal::Wal>>,
    ) -> EndSessionTool {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        EndSessionTool {
            client: IngestServiceClient::new(channel),
            org_id: "org".into(),
            fingerprint: [0u8; 32],
            hmac_key: [1u8; 32],
            node_id: "deadline-test".into(),
            agent_id: "tester".into(),
            auth_token: None,
            ontology: Arc::new(
                exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                    .unwrap(),
            ),
            cache: None,
            vc: exocortex_ops::VisibilityContext {
                user_id: "tester".into(),
                org_id: "org".into(),
                project_ids: Default::default(),
                team_ids: Default::default(),
                max_visibility: exocortex_kernel::Visibility::Org,
            },
            live: None,
            timeouts: PhaseTimeouts {
                register: std::time::Duration::from_secs(5),
                submit: std::time::Duration::from_millis(300),
                resubmit_backoff: [0; 4],
            },
            wal,
        }
    }

    fn wedged_args() -> EndSessionArgs {
        EndSessionArgs {
            session_id: Some("wedged-session".into()),
            project_id: "p".into(),
            team_id: None,
            memories: vec![MemoryDraftInput {
                draft_key: "d1".into(),
                memory_type: "Fix".into(),
                title: "Deadline message regression row".into(),
                content: "The submit deadline error must name its phase.".into(),
                visibility: "org".into(),
                tags: vec![],
            }],
            edges: vec![],
        }
    }

    /// D69: a submit deadline on a session that keeps a WAL buffers the
    /// wrapup instead of failing. The row carries the batch id the failed
    /// submit used, so the background resubmit and a late server-side
    /// commit meet at one idempotency entry.
    #[tokio::test]
    async fn submit_deadline_buffers_the_wrapup_when_the_session_keeps_a_wal() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_by_server = seen.clone();
        let server = tokio::spawn(async move {
            let incoming = async_stream::stream! {
                loop {
                    if let Ok((socket, _)) = listener.accept().await {
                        yield Ok::<_, std::io::Error>(socket);
                    }
                }
            };
            tonic::transport::Server::builder()
                .add_service(
                    exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(
                        WedgedIngest {
                            seen: seen_by_server,
                            wedge: true,
                        },
                    ),
                )
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let dir = std::env::temp_dir().join(format!("exocortex-degrade-{}", uuid::Uuid::new_v4()));
        let wal = Arc::new(crate::wal::Wal::open(&dir).unwrap());
        let tool = tool_against(addr, Some(wal.clone())).await;
        let ack = tool
            .handle(wedged_args())
            .await
            .expect("a session that keeps a WAL buffers the wrapup instead of failing");
        assert!(ack.sync_pending, "the ack says the wrapup is only buffered");
        assert_eq!(ack.local_lsns, vec![1], "one row, at the WAL's first LSN");
        assert_eq!(ack.accepted, 0, "nothing is claimed committed");
        assert_eq!(ack.assigned_lsn, 0, "no backend LSN is claimed");
        assert!(
            ack.note.contains("not readable yet"),
            "the note says what the agent still cannot see: {}",
            ack.note
        );
        assert!(
            ack.note.contains("SAME session_id and drafts"),
            "the note says how to retry safely: {}",
            ack.note
        );
        // What the harness receives: the fields survive serialization.
        let json = serde_json::to_string(&ack).unwrap();
        assert!(json.contains("\"sync_pending\":true"), "{json}");
        assert!(json.contains("\"local_lsns\":[1]"), "{json}");
        assert!(json.contains("\"note\":"), "{json}");
        let entry = wal.entry(1).unwrap().expect("the row is on disk");
        assert!(matches!(entry.state, crate::wal::WalState::Pending));
        assert_eq!(
            entry.batch_id,
            seen.lock().unwrap()[0],
            "the row carries the failed submit's own batch id"
        );
        server.abort();
        drop(tool);
        drop(wal);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// D69: the idempotent append answers with any row that carries the
    /// batch id, whatever its state. A copy the server already committed is
    /// not announced as pending, and one it rejected for good is an error
    /// that says so; only a pending row gets the buffered ack.
    #[tokio::test]
    async fn a_buffered_copy_the_server_settled_is_not_announced_as_pending() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let incoming = async_stream::stream! {
                loop {
                    if let Ok((socket, _)) = listener.accept().await {
                        yield Ok::<_, std::io::Error>(socket);
                    }
                }
            };
            tonic::transport::Server::builder()
                .add_service(
                    exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(
                        WedgedIngest {
                            seen: Default::default(),
                            wedge: true,
                        },
                    ),
                )
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let dir = std::env::temp_dir().join(format!(
            "exocortex-degrade-settled-{}",
            uuid::Uuid::new_v4()
        ));
        let wal = Arc::new(crate::wal::Wal::open(&dir).unwrap());
        let tool = tool_against(addr, Some(wal.clone())).await;
        let first = tool
            .handle(wedged_args())
            .await
            .expect("the first attempt is buffered");
        assert!(first.sync_pending, "a pending row is announced as pending");

        // The background resubmit settled the row meanwhile: a retry must
        // not call a committed wrapup pending.
        wal.mark_synced(1, 42).unwrap();
        let again = tool
            .handle(wedged_args())
            .await
            .expect("a committed copy is not an error");
        assert!(!again.sync_pending, "a committed row is not pending");
        assert_eq!(again.assigned_lsn, 42, "the ack names the earlier commit");
        assert_eq!(again.local_lsns, vec![1], "the same row, not a second one");

        // A copy the server rejected for good: the retry must not claim it
        // is saved and in flight.
        wal.mark_failed(1).unwrap();
        let err = tool
            .handle(wedged_args())
            .await
            .expect_err("a rejected copy is not announced as pending");
        let message = err.to_string();
        assert!(
            message.contains("rejected by the server"),
            "names what happened to the earlier copy: {message}"
        );
        assert!(
            message.contains("SAME session_id and drafts"),
            "keeps the retry guidance: {message}"
        );
        server.abort();
    }

    /// D69: an attached session's WAL lives in a directory of its own that
    /// no later process drains, so it must not be told a wrapup is saved
    /// there: only a session whose WAL outlives it buffers.
    #[test]
    fn only_a_live_session_that_is_not_attached_buffers() {
        assert!(session_buffers_deadlined_wrapups(true, false));
        assert!(
            !session_buffers_deadlined_wrapups(true, true),
            "an attached session keeps the deadline error"
        );
        assert!(!session_buffers_deadlined_wrapups(false, false));
    }

    /// D69: only a submit deadline buffers. A transport failure with no
    /// replacement owner to adopt is still the error it always was, and
    /// nothing is written to the WAL.
    #[tokio::test]
    async fn a_transport_failure_is_not_buffered() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let incoming = async_stream::stream! {
                loop {
                    if let Ok((socket, _)) = listener.accept().await {
                        yield Ok::<_, std::io::Error>(socket);
                    }
                }
            };
            tonic::transport::Server::builder()
                .add_service(
                    exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(
                        WedgedIngest {
                            seen: Arc::new(std::sync::Mutex::new(Vec::new())),
                            wedge: false,
                        },
                    ),
                )
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let dir = std::env::temp_dir().join(format!(
            "exocortex-degrade-transport-{}",
            uuid::Uuid::new_v4()
        ));
        let wal = Arc::new(crate::wal::Wal::open(&dir).unwrap());
        let tool = tool_against(addr, Some(wal.clone())).await;
        let err = tool
            .handle(wedged_args())
            .await
            .expect_err("a transport failure is an error, buffered or not");
        let message = err.to_string();
        assert!(message.contains("ingest:"), "the cause surfaces: {message}");
        assert!(
            !message.contains("submit phase exceeded"),
            "a transport failure is not named a deadline: {message}"
        );
        assert_eq!(
            wal.pending_count().unwrap(),
            0,
            "nothing was written to the WAL"
        );
        server.abort();
    }

    /// D69: when the WAL itself refuses the row (its budget is spent),
    /// the deadline error stays, says nothing was saved, and keeps the
    /// retry guidance; an ack that claimed `sync_pending` would lie.
    #[tokio::test]
    async fn a_full_wal_keeps_the_retry_safe_deadline_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let incoming = async_stream::stream! {
                loop {
                    if let Ok((socket, _)) = listener.accept().await {
                        yield Ok::<_, std::io::Error>(socket);
                    }
                }
            };
            tonic::transport::Server::builder()
                .add_service(
                    exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(
                        WedgedIngest {
                            seen: Default::default(),
                            wedge: true,
                        },
                    ),
                )
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let dir =
            std::env::temp_dir().join(format!("exocortex-degrade-full-{}", uuid::Uuid::new_v4()));
        let wal = Arc::new(crate::wal::Wal::open_with_budget(&dir, 1).unwrap());
        let tool = tool_against(addr, Some(wal)).await;
        let err = tool
            .handle(wedged_args())
            .await
            .expect_err("nothing was saved, so the deadline is still an error");
        let message = err.to_string();
        assert!(
            message.contains("submit phase exceeded"),
            "names the phase: {message}"
        );
        assert!(
            message.contains("SAME session_id and drafts"),
            "keeps the retry guidance: {message}"
        );
        assert!(
            message.contains("NOT saved locally"),
            "says the wrapup is not in the WAL: {message}"
        );
        server.abort();
    }

    #[tokio::test]
    async fn submit_deadline_names_the_phase_and_retry_safety() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let incoming = async_stream::stream! {
                loop {
                    if let Ok((socket, _)) = listener.accept().await {
                        yield Ok::<_, std::io::Error>(socket);
                    }
                }
            };
            tonic::transport::Server::builder()
                .add_service(
                    exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(
                        WedgedIngest {
                            seen: Default::default(),
                            wedge: true,
                        },
                    ),
                )
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });

        let tool = tool_against(addr, None).await;
        let err = tool
            .handle(EndSessionArgs {
                session_id: Some("wedged-session".into()),
                project_id: "p".into(),
                team_id: None,
                memories: vec![MemoryDraftInput {
                    draft_key: "d1".into(),
                    memory_type: "Fix".into(),
                    title: "Deadline message regression row".into(),
                    content: "The submit deadline error must name its phase.".into(),
                    visibility: "org".into(),
                    tags: vec![],
                }],
                edges: vec![],
            })
            .await
            .expect_err("the wedged submit must fail");
        let message = err.to_string();
        assert!(
            message.contains("submit phase exceeded"),
            "names the phase: {message}"
        );
        assert!(
            message.contains("dedupes"),
            "states retry safety via the dedupe key: {message}"
        );
        assert!(
            message.contains("SAME session_id and drafts"),
            "says exactly what a safe retry preserves: {message}"
        );
        server.abort();
    }
}
