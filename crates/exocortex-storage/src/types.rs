use chrono::{DateTime, Utc};
use exocortex_kernel::{
    EntityId, Memory, MemoryId, RelKindId, Relationship, RelationshipId, Visibility,
};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use smol_str::SmolStr;

/// The result of a committed mutation: a monotonic per-graph LSN plus commit
/// metadata (R-S3, CR-15).
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct CommitRecord {
    /// Monotonic per-graph log sequence number.
    pub lsn: u64,
    /// When the commit landed.
    pub committed_at: DateTime<Utc>,
    /// Backend-assigned node id, when available.
    pub node_id: Option<u64>,
    /// Backend-assigned edge id, when available.
    pub edge_id: Option<u64>,
}

/// Durable idempotency identity for one ingestion batch (R6-B09).
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct IngestBatchKey {
    /// Owning organization.
    pub org_id: SmolStr,
    /// Authenticated producer.
    pub producer_id: SmolStr,
    /// Producer-assigned stable batch identifier.
    pub batch_id: SmolStr,
}

/// Settled result retained with an ingestion dedup claim.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SettledIngestBatch {
    /// Number of accepted rows reported by the original commit.
    pub accepted: u32,
    /// Number of rejected rows reported by the original commit.
    pub rejected: u32,
    /// Last LSN assigned to the atomic batch.
    pub assigned_lsn: u64,
}

/// One region's durable post-ingest work delta.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IngestRegionDelta {
    /// Exact Dreams region affected by the committed batch.
    pub region: RegionKey,
    /// Newly committed session memories in this region.
    pub memories: u32,
    /// Newly committed relationship rows in this region.
    pub relationships: u32,
}

/// Durable post-commit work emitted atomically with ingest settlement.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PostIngestEffect {
    /// Stable retry identity derived from the ingest batch identity.
    pub effect_id: SmolStr,
    /// Session-memory identities reasoning must evaluate.
    #[serde(default)]
    pub session_memory_ids: Vec<MemoryId>,
    /// Exact regional write deltas delivered to Dreams.
    #[serde(default)]
    pub region_deltas: Vec<IngestRegionDelta>,
}

/// One leased post-ingest effect with its monotonic delivery fence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClaimedPostIngestEffect {
    /// Immutable effect payload.
    pub effect: PostIngestEffect,
    /// Monotonic claim generation used to reject delayed stale side effects.
    pub delivery_generation: u64,
    /// Preserve the finite pre-generation Redis marker because an old command
    /// cannot observe the generation high-water fence.
    pub retain_legacy_identity: bool,
}

/// Delivery attempts one post-ingest effect may fail before the drainer
/// parks it and moves on to later effects (D74). One undeliverable effect
/// must never hold the org's whole outbox behind it; parked work resumes
/// when a different build starts, so a shipped fix heals it.
pub const MAX_INGEST_EFFECT_ATTEMPTS: i64 = 5;

/// How long a failed post-ingest effect waits before it may be claimed
/// again (D79). Before this, the attempts were spaced only by the drainer's
/// backoff, so five attempts landed within seconds and a transient failure (a
/// store restart mid-delivery, a reasoning read that outlived the client's
/// response ceiling under load) parked a deliverable effect until the next
/// release. The retry wait is longer than a store restart and a Dreams
/// cycle; a parked effect is readmitted after its wait with a fresh round of
/// attempts, so parking delays an effect instead of losing it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EffectRetryPolicy {
    /// Wait after a failed attempt of an effect that is not parked yet.
    pub retry_after: std::time::Duration,
    /// Wait after the attempt that parks an effect, before it is admitted
    /// again.
    pub readmit_after: std::time::Duration,
}

impl Default for EffectRetryPolicy {
    fn default() -> Self {
        Self {
            retry_after: std::time::Duration::from_secs(60),
            readmit_after: std::time::Duration::from_secs(15 * 60),
        }
    }
}

impl EffectRetryPolicy {
    /// The wait that follows one failed delivery. `attempts_after` is the
    /// effect's attempt count including that failure.
    pub fn wait_after_failure(&self, attempts_after: i64) -> std::time::Duration {
        if attempts_after >= MAX_INGEST_EFFECT_ATTEMPTS {
            self.readmit_after
        } else {
            self.retry_after
        }
    }
}

/// D82: row count past which one compound batch can no longer be trusted to
/// commit inside the falkordb client's 500 ms response ceiling (D58). The
/// cost of a compound query grows faster than its row count: on FalkorDB
/// 4.18.11 over the personal graph, 200 relationship bodies took 0.39-0.47 s
/// and 400 took 1.26-1.43 s on Linux, and 500 took 0.56 s on the bundled
/// darwin runtime. Batches past this bound are counted and logged before
/// they are sent; they are not refused, because the ingest ceilings
/// (`MAX_MEMORIES_PER_BATCH` plus its edge allowance) fit under the hard
/// bound below and must keep working.
pub const CLIENT_SAFE_BATCH_ROWS: usize = 256;

/// D82: the largest compound batch the Falkor adapter will send at all.
/// Past the client-safe bound a batch merely fails at the caller; past this
/// one it cannot commit under the ceiling on any platform measured, and on
/// the bundled darwin runtime bodies in this band kill the store (500
/// bodies survived, 750 and 2000 raised SIGILL). The reasoning write-back's
/// 9,998-row batch, which crash-looped the owner's store, is the motivating
/// caller; it now chunks (D82), and this bound refuses whatever still
/// arrives oversized.
pub const MAX_COMPOUND_BATCH_ROWS: usize = 512;

/// D82: the largest number of relationship rows, inverse companions counted,
/// that a writer committing in chunks puts in one commit. One compound query
/// costs more per row as it grows, so a chunk this size sits well inside the
/// falkordb client's response ceiling on every supported runtime (64 bodies
/// measured at roughly 50-70 ms on FalkorDB 4.18.11, against 162 ms for
/// 100 and 435 ms for 200). The reasoning write-back commits by it.
pub const CHUNKED_COMMIT_ROWS: usize = 64;

/// How many store bodies a memory row costs against
/// [`CHUNKED_COMMIT_ROWS`]: about three times a relationship row on
/// FalkorDB (a 384-dimension vector and several more properties), so a
/// writer committing memory rows in chunks fits
/// `CHUNKED_COMMIT_ROWS / MEMORY_ROW_BODIES` of them in one commit. Dreams
/// plans its commits by it (D84) and so does the embedding reindex (D83).
pub const MEMORY_ROW_BODIES: usize = 3;

/// Unacknowledged post-ingest effects, split into claimable and parked.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IngestEffectBacklog {
    /// Unacknowledged effects, parked ones included.
    pub pending: u64,
    /// Effects that exhausted `MAX_INGEST_EFFECT_ATTEMPTS` and wait for a
    /// new build to resume.
    pub parked: u64,
}

/// Result of the atomic dedup-claim plus graph commit boundary.
#[derive(Clone, Debug)]
pub enum IngestCommitOutcome {
    /// This caller claimed the key and committed every supplied row.
    Committed {
        /// Per-row commit records in input order.
        records: Vec<CommitRecord>,
        /// Durable settled replay result.
        settled: SettledIngestBatch,
    },
    /// The same key was already settled; no supplied row was evaluated or
    /// written and the original result is returned.
    Duplicate(SettledIngestBatch),
}

/// Exact semantic identities committed by one fenced owner batch.
///
/// The identity maps let an owner journal the backend LSN of every row it
/// actually wrote, including storage-materialized inverse relationships.
#[derive(Clone, Debug, Default)]
pub struct FencedBatchCommit {
    /// Ordinary per-row commit metadata.
    pub records: Vec<CommitRecord>,
    /// Backend LSN assigned to each memory written by the batch.
    pub memory_lsns: std::collections::BTreeMap<MemoryId, std::collections::BTreeSet<u64>>,
    /// Backend LSN assigned to each relationship written by the batch.
    pub relationship_lsns:
        std::collections::BTreeMap<RelationshipId, std::collections::BTreeSet<u64>>,
}

/// Exact semantic preimage and cycle-created rows for one fenced rollback.
/// Restored rows receive fresh backend LSNs; every other field is restored
/// verbatim. Created ids are physically removed rather than soft-closed.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FencedRestore {
    /// Pre-existing memories changed by the failed owner cycle.
    pub memories: Vec<Memory>,
    /// Pre-existing relationships changed by the failed owner cycle.
    pub relationships: Vec<Relationship>,
    /// Memory rows absent before, but created by, this cycle.
    pub created_memories: Vec<Memory>,
    /// Relationship rows absent before, but created by, this cycle.
    pub created_relationships: Vec<Relationship>,
    /// Exact cycle-written memory version that may be compensated.
    #[serde(with = "memory_lsn_map")]
    pub owned_memory_lsns: std::collections::BTreeMap<MemoryId, std::collections::BTreeSet<u64>>,
    /// Exact cycle-written relationship version that may be compensated.
    #[serde(with = "relationship_lsn_map")]
    pub owned_relationship_lsns:
        std::collections::BTreeMap<RelationshipId, std::collections::BTreeSet<u64>>,
}

mod memory_lsn_map {
    use super::*;

    pub fn serialize<S>(
        value: &std::collections::BTreeMap<MemoryId, std::collections::BTreeSet<u64>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        value.iter().collect::<Vec<_>>().serialize(serializer)
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<std::collections::BTreeMap<MemoryId, std::collections::BTreeSet<u64>>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let rows = Vec::<(MemoryId, std::collections::BTreeSet<u64>)>::deserialize(deserializer)?;
        Ok(rows.into_iter().collect())
    }
}

mod relationship_lsn_map {
    use super::*;

    pub fn serialize<S>(
        value: &std::collections::BTreeMap<RelationshipId, std::collections::BTreeSet<u64>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        value.iter().collect::<Vec<_>>().serialize(serializer)
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<std::collections::BTreeMap<RelationshipId, std::collections::BTreeSet<u64>>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let rows =
            Vec::<(RelationshipId, std::collections::BTreeSet<u64>)>::deserialize(deserializer)?;
        Ok(rows.into_iter().collect())
    }
}

impl FencedRestore {
    /// Merge another prepared/committed cycle fragment into this journal.
    pub fn merge(&mut self, other: &Self) {
        for memory in &other.memories {
            if !self
                .memories
                .iter()
                .any(|existing| existing.id == memory.id)
            {
                self.memories.push(memory.clone());
            }
        }
        for relationship in &other.relationships {
            if !self
                .relationships
                .iter()
                .any(|existing| existing.id == relationship.id)
            {
                self.relationships.push(relationship.clone());
            }
        }
        for memory in &other.created_memories {
            if !self
                .created_memories
                .iter()
                .any(|existing| existing.id == memory.id)
            {
                self.created_memories.push(memory.clone());
            }
        }
        for relationship in &other.created_relationships {
            if !self
                .created_relationships
                .iter()
                .any(|existing| existing.id == relationship.id)
            {
                self.created_relationships.push(relationship.clone());
            }
        }
        for (id, lsns) in &other.owned_memory_lsns {
            self.owned_memory_lsns.entry(*id).or_default().extend(lsns);
        }
        for (id, lsns) in &other.owned_relationship_lsns {
            self.owned_relationship_lsns
                .entry(*id)
                .or_default()
                .extend(lsns);
        }
    }
}

/// Durable state of a fenced owner cycle journal.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CycleJournalState {
    /// The cycle may require successor recovery.
    Active,
    /// Recovery or the normal cycle completed. Successful fire identities are
    /// retained separately because multiple cycles per region must coexist.
    Completed,
}

/// Durable rollback material for one fenced owner cycle.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CycleJournalRecord {
    /// Stable cycle identity supplied by the owner.
    pub cycle_id: SmolStr,
    /// Lease scope whose successor is allowed to recover this cycle.
    pub lease_key: LeaseKey,
    /// Epoch that originally created the journal.
    pub lease_epoch: u64,
    /// Exact preimages, created identities, and cycle-owned backend LSNs.
    pub restore: FencedRestore,
    /// Recovery state.
    pub state: CycleJournalState,
}

/// Bounded traversal descriptor. Every field carries a hard cap enforced
/// server-side (CR-6: no unbounded traversal).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraversalSpec {
    /// Edge direction to follow.
    pub direction: Direction,
    /// Restrict to these kinds; empty = all kinds.
    pub kinds: SmallVec<[RelKindId; 8]>,
    /// Hard-capped at 4 by the validator.
    pub max_depth: u8,
    /// Hard-capped at 2048.
    pub max_nodes: u32,
    /// Identity + visibility scope for the traversal.
    pub visibility_ctx: VisibilityContext,
    /// Bi-temporal snapshot read, if any.
    pub as_of: Option<DateTime<Utc>>,
}

impl Default for VisibilityContext {
    /// The narrowest possible context: anonymous user, empty org, `Private`
    /// ceiling. Exists so `MemoryFilter: Default` (§6.3) compiles; production
    /// callers always construct a real context.
    fn default() -> Self {
        Self {
            user_id: SmolStr::new_inline(""),
            org_id: SmolStr::new_inline(""),
            project_ids: Default::default(),
            team_ids: Default::default(),
            max_visibility: Visibility::Private,
        }
    }
}

/// Traversal direction.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum Direction {
    /// Follow outgoing edges only.
    Out,
    /// Follow incoming edges only.
    In,
    /// Follow both.
    Both,
}

/// The per-request identity + visibility scope. Every read is filtered by this
/// at the storage boundary; there is no "unfiltered read" surface (CR-22).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct VisibilityContext {
    /// Calling user.
    pub user_id: SmolStr,
    /// Owning org.
    pub org_id: SmolStr,
    /// Projects the caller belongs to.
    pub project_ids: SmallVec<[SmolStr; 4]>,
    /// Teams the caller belongs to.
    pub team_ids: SmallVec<[SmolStr; 4]>,
    /// Effective ceiling.
    pub max_visibility: Visibility,
}

/// Immutable server-issued discovery proposal. Acceptance must match every
/// field and the exact caller scope that received the proposal (R6-B05).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DiscoveryProposal {
    /// Opaque server-issued discovery identifier.
    pub discovery_id: SmolStr,
    /// Exact graph region in which the proposal was discovered.
    pub region: RegionKey,
    /// Proposed source endpoint.
    pub from: MemoryId,
    /// Proposed destination endpoint.
    pub to: MemoryId,
    /// Proposed relationship kind.
    pub kind: RelKindId,
    /// Maximum visibility the accepted edge may carry.
    pub proposed_visibility: Visibility,
    /// Exact caller and authorization scope to which this proposal was issued.
    pub caller_scope: VisibilityContext,
    /// Server timestamp at issuance.
    pub issued_at: DateTime<Utc>,
}

/// Durable, unasserted candidate emitted by a Dreams discovery cycle. This is
/// presentation state only: it cannot become an edge until a caller receives
/// an immutable [`DiscoveryProposal`] and explicitly accepts it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DiscoveryRecord {
    /// Opaque discovery identity.
    pub discovery_id: SmolStr,
    /// Region in which the candidate was found.
    pub region: RegionKey,
    /// Candidate source endpoint.
    pub from: MemoryId,
    /// Candidate destination endpoint.
    pub to: MemoryId,
    /// Stable finder name.
    pub discovery_type: SmolStr,
    /// Quality stamped once by the finder.
    pub quality: f32,
    /// Relationship kinds on the supporting two-hop path.
    pub via_types: [u32; 2],
    /// Dreams cycle that emitted the candidate.
    pub discovery_cycle_id: SmolStr,
    /// Server timestamp at discovery.
    pub discovered_at: DateTime<Utc>,
}

/// Audit payload coupled to a protected mutation by storage (R6-B18).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuditEvent {
    /// Stable action name.
    pub action: SmolStr,
    /// Authenticated actor identity.
    pub actor: SmolStr,
    /// Owning organization.
    pub org_id: SmolStr,
    /// Digest of the canonical action input.
    pub input_digest: [u8; 32],
    /// Identifiers produced by the action.
    pub output_ids: SmallVec<[SmolStr; 8]>,
    /// Ontology fingerprint at execution.
    pub fingerprint: [u8; 32],
    /// Owner lease epoch, when applicable.
    pub lease_epoch: Option<u64>,
    /// Time the action was recorded.
    pub recorded_at: DateTime<Utc>,
}

/// Atomic discovery acceptance request.
#[derive(Clone, Debug)]
pub struct DiscoveryAcceptance {
    /// Exact proposal identifier.
    pub discovery_id: SmolStr,
    /// Exact issuing region.
    pub region: RegionKey,
    /// Current authenticated caller scope.
    pub caller_scope: VisibilityContext,
    /// Asserted edge built from the immutable proposal.
    pub relationship: exocortex_kernel::Relationship,
    /// Required immutable audit event.
    pub audit: AuditEvent,
}

/// §17.2 project membership with the every-project wildcard: a literal
/// `"*"` grant (the standalone principal's form — the same wildcard
/// `sse.rs`'s discovery filter already honors) matches any project row.
fn project_granted(project: &SmolStr, granted: &[SmolStr]) -> bool {
    granted.iter().any(|id| id == project || id == "*")
}

/// One authoritative §17.2 memory visibility decision, shared by storage and
/// cache. Project/team rows require an explicit row scope and membership;
/// missing scope never widens access. A literal `"*"` entry in
/// `project_ids` is the every-project grant (the standalone principal's
/// form — the same wildcard `sse.rs`'s discovery filter already honors).
pub fn memory_visible(memory: &exocortex_kernel::Memory, vc: &VisibilityContext) -> bool {
    if memory.context.tenant_id.as_deref() != Some(vc.org_id.as_str()) {
        return false;
    }
    let effective = match memory.visibility {
        Visibility::Public => Visibility::Org,
        other => other,
    };
    if effective > vc.max_visibility {
        return false;
    }
    match effective {
        Visibility::Private => memory.context.user_id.as_deref() == Some(vc.user_id.as_str()),
        Visibility::Project => memory
            .context
            .project_id
            .as_ref()
            .is_some_and(|project| project_granted(project, &vc.project_ids)),
        Visibility::Team => memory
            .context
            .team_id
            .as_ref()
            .is_some_and(|team| vc.team_ids.contains(team)),
        Visibility::Org | Visibility::Public => true,
    }
}

/// One authoritative relationship visibility decision. An edge is visible
/// only when its own label is within the caller's ceiling and both endpoint
/// memories are visible to that caller; endpoint contexts resolve the label's
/// project, team, private-author, and tenant subjects (§17.2).
pub fn relationship_visible(
    relationship: &exocortex_kernel::Relationship,
    from: &exocortex_kernel::Memory,
    to: &exocortex_kernel::Memory,
    vc: &VisibilityContext,
) -> bool {
    let effective = match relationship.visibility {
        Visibility::Public => Visibility::Org,
        other => other,
    };
    if effective > vc.max_visibility || !memory_visible(from, vc) || !memory_visible(to, vc) {
        return false;
    }
    let endpoints = [from, to];
    match effective {
        Visibility::Private => endpoints.iter().any(|memory| {
            memory.visibility == Visibility::Private
                && memory.context.user_id.as_deref() == Some(vc.user_id.as_str())
        }),
        Visibility::Project => endpoints.iter().any(|memory| {
            memory.visibility == Visibility::Project
                && memory
                    .context
                    .project_id
                    .as_ref()
                    .is_some_and(|project| project_granted(project, &vc.project_ids))
        }),
        Visibility::Team => endpoints.iter().any(|memory| {
            memory.visibility == Visibility::Team
                && memory
                    .context
                    .team_id
                    .as_ref()
                    .is_some_and(|team| vc.team_ids.contains(team))
        }),
        Visibility::Org | Visibility::Public => true,
    }
}

/// Server-side memory filter for point and entity queries.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MemoryFilter {
    /// Restrict to these memory types; empty = all types.
    pub memory_types: SmallVec<[u8; 8]>,
    /// Restrict to memories about any of these entities.
    pub entity_any_of: SmallVec<[EntityId; 8]>,
    /// Restrict to this project.
    pub project_id: Option<SmolStr>,
    /// Restrict to this session.
    pub session_id: Option<SmolStr>,
    /// Bi-temporal read, if any.
    pub valid_at: Option<DateTime<Utc>>,
    /// Hard-capped at 500.
    pub limit: u32,
    /// Identity + visibility scope.
    pub visibility_ctx: VisibilityContext,
}

/// Summary counts for a point-in-time graph reconstruction.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GraphSnapshot {
    /// The as-of instant.
    pub as_of: DateTime<Utc>,
    /// Backend LSN at snapshot time.
    pub backend_lsn: u64,
    /// Memories valid at `as_of`.
    pub memory_count: u64,
    /// Relationships valid at `as_of`.
    pub relationship_count: u64,
}

/// A registered, parameterized Cypher template invocation (§6.4). The
/// `template_id` must resolve in the compile-time catalogue.
#[derive(Clone, Debug)]
pub struct CypherQuery {
    /// Must match a registered template.
    pub template_id: &'static str,
    /// Parameter values; every `required_params` entry must be present.
    pub params: serde_json::Value,
    /// Whether the caller intends a read-only execution.
    pub read_only: bool,
    /// Deadline for server-side enforcement.
    pub deadline: DateTime<Utc>,
}

/// Rows returned by `Storage::query_cypher`.
#[derive(Clone, Debug)]
pub struct ResultSet {
    /// One JSON value per row.
    pub rows: Vec<serde_json::Value>,
    /// Rows scanned server-side.
    pub scanned_rows: u64,
}

/// Embedding vector alias (backend default: bge-small, 384 dims).
pub type Embedding = SmallVec<[f32; 384]>;

/// Chubby-style lease key. Every owner-only operation names its lease with one
/// of these; a lease holder never runs work outside the key it holds.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub enum LeaseKey {
    /// Dreams cycle owner for one region.
    Dreams {
        /// Owning org.
        org: SmolStr,
        /// Region key string (`{project}:{memory_type}`).
        region: SmolStr,
    },
    /// Retroactive backfill owner.
    Backfill {
        /// Owning org.
        org: SmolStr,
    },
    /// Cleanup cycle owner.
    Cleanup {
        /// Owning org.
        org: SmolStr,
    },
    /// Consolidation owner for one region.
    Consolidation {
        /// Owning org.
        org: SmolStr,
        /// Region key string (`{project}:{memory_type}`).
        region: SmolStr,
    },
}

/// A held owner lease with fencing epoch (§9.2, R-C3).
#[derive(Clone, Debug)]
pub struct OwnerLease {
    /// The lease key held.
    pub key: LeaseKey,
    /// Node holding the lease.
    pub owner_node_id: SmolStr,
    /// Monotonic per key.
    pub epoch: u64,
    /// When the lease was acquired.
    pub acquired_at: DateTime<Utc>,
    /// When the lease expires absent renewal.
    pub expires_at: DateTime<Utc>,
    /// Chubby-style grace window (§9.2).
    pub grace_period: chrono::Duration,
    /// Opaque to callers; echoed on writes as the fencing token.
    pub fencing_token: SmolStr,
}

/// A consolidation region: a stable slice of the org graph (§17.3).
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct RegionKey {
    /// Owning org.
    pub org: SmolStr,
    /// Project slice.
    pub project: SmolStr,
    /// Memory-type slice.
    pub memory_type: u8,
}

/// A change-feed event backing SSE clients and cache invalidation (§9.1).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Invalidation {
    /// A memory row was upserted.
    MemoryUpserted {
        /// The memory's id.
        id: MemoryId,
        /// Backend LSN of the commit.
        lsn: u64,
    },
    /// A memory was (soft-)deleted.
    MemoryDeleted {
        /// The memory's id.
        id: MemoryId,
        /// Backend LSN of the commit.
        lsn: u64,
    },
    /// A relationship row was upserted.
    RelationshipUpserted {
        /// The relationship's id.
        id: RelationshipId,
        /// Source memory.
        from: MemoryId,
        /// Target memory.
        to: MemoryId,
        /// Kind of the relationship.
        kind: RelKindId,
        /// Backend LSN of the commit.
        lsn: u64,
    },
    /// A relationship was (soft-)deleted.
    RelationshipDeleted {
        /// The relationship's id.
        id: RelationshipId,
        /// Backend LSN of the commit.
        lsn: u64,
    },
    /// A durable, unasserted Dreams discovery became available. This is
    /// presentation state only; it never implies an asserted relationship.
    DiscoveryAvailable {
        /// Complete durable discovery record, visibility-filtered above the
        /// storage seam before external delivery.
        record: DiscoveryRecord,
        /// Backend LSN allocated by the persistence commit.
        lsn: u64,
    },
    /// Identifier-free LSN advancement substituted for a row that is outside
    /// an authenticated change-feed subscriber's visibility context.
    VisibilityAdvance {
        /// Backend LSN of the hidden commit.
        lsn: u64,
    },
    /// A hydrated memory upsert carried by the client-facing SSE feed.
    MemorySnapshotUpserted {
        /// Complete row, already visibility-filtered by the server.
        memory: Box<exocortex_kernel::Memory>,
        /// Backend LSN of the commit.
        lsn: u64,
    },
    /// A hydrated relationship upsert carried by the client-facing SSE feed.
    RelationshipSnapshotUpserted {
        /// Complete row, already visibility-filtered by the server.
        relationship: Box<exocortex_kernel::Relationship>,
        /// Backend LSN of the commit.
        lsn: u64,
    },
    /// A serialized, caller-filtered full graph image for SSE reseeding.
    GraphReseed {
        /// JSON payload interpreted by the client sync layer.
        snapshot_json: Vec<u8>,
        /// Backend frontier represented by the image.
        lsn: u64,
    },
}

/// What a storage backend supports; drives capability-gated code paths.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct StorageCapabilities {
    /// Bi-temporal reads supported.
    pub bi_temporal: bool,
    /// Bulk streaming supported.
    pub streaming: bool,
    /// Owner leases supported.
    pub leases: bool,
    /// Change feed supported.
    pub change_feed: bool,
    /// Maximum traversal depth the backend enforces.
    pub max_traversal_depth: u8,
}

/// Identifies the backend implementation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum StorageBackendId {
    /// The FalkorDB adapter.
    FalkorDB,
    /// The in-memory test double.
    InMemory,
}

impl Invalidation {
    /// The backend LSN of the commit that produced this invalidation
    /// (CS6: every variant carries one).
    pub fn lsn_of(&self) -> u64 {
        match self {
            Invalidation::MemoryUpserted { lsn, .. }
            | Invalidation::MemoryDeleted { lsn, .. }
            | Invalidation::RelationshipUpserted { lsn, .. }
            | Invalidation::RelationshipDeleted { lsn, .. }
            | Invalidation::DiscoveryAvailable { lsn, .. }
            | Invalidation::VisibilityAdvance { lsn }
            | Invalidation::MemorySnapshotUpserted { lsn, .. }
            | Invalidation::RelationshipSnapshotUpserted { lsn, .. }
            | Invalidation::GraphReseed { lsn, .. } => *lsn,
        }
    }
}

/// Encode one Redis change-feed payload. `DiscoveryAvailable` deliberately
/// rides an old `MemoryUpserted` envelope with an additive field: pre-Round-6
/// consumers ignore the unknown field, refresh an existing endpoint, and still
/// advance their LSN; current consumers recover the complete discovery event.
pub(crate) fn encode_feed_invalidation(
    invalidation: &Invalidation,
) -> Result<String, serde_json::Error> {
    if let Invalidation::DiscoveryAvailable { record, lsn } = invalidation {
        let mut compatible = serde_json::to_value(Invalidation::MemoryUpserted {
            id: record.from,
            lsn: *lsn,
        })?;
        let fields = compatible
            .get_mut("MemoryUpserted")
            .and_then(serde_json::Value::as_object_mut)
            .ok_or_else(|| serde::ser::Error::custom("invalid compatibility envelope"))?;
        fields.insert("discovery_available".into(), serde_json::to_value(record)?);
        serde_json::to_string(&compatible)
    } else {
        serde_json::to_string(invalidation)
    }
}

/// Decode a Redis change-feed payload, including the additive compatibility
/// envelope emitted for discoveries during rolling upgrades.
pub(crate) fn decode_feed_invalidation(payload: &str) -> Result<Invalidation, serde_json::Error> {
    use serde::de::Error as _;

    let value: serde_json::Value = serde_json::from_str(payload)?;
    if let Some(fields) = value
        .get("MemoryUpserted")
        .and_then(serde_json::Value::as_object)
    {
        if let Some(discovery) = fields.get("discovery_available") {
            let record = serde_json::from_value(discovery.clone())?;
            let lsn = fields
                .get("lsn")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| serde_json::Error::custom("discovery envelope has invalid LSN"))?;
            return Ok(Invalidation::DiscoveryAvailable { record, lsn });
        }
    }
    serde_json::from_value(value)
}

#[cfg(test)]
mod visibility_wildcard_tests {
    use super::*;
    use exocortex_kernel::{
        MemoryContext, MemoryId, Provenance, RelKindId, Relationship, RelationshipId,
        RelationshipProperties, LSN,
    };

    fn project_memory(project: &str, user: &str, org: &str) -> exocortex_kernel::Memory {
        exocortex_kernel::Memory {
            rights: None,
            id: MemoryId::new_v7(),
            memory_type: 0,
            title: "row".into(),
            content: "probe".into(),
            summary: None,
            tags: Default::default(),
            visibility: Visibility::Project,
            provenance: Provenance::Asserted {
                author: "test".into(),
                producer_kind: None,
            },
            context: MemoryContext {
                timestamp: Utc::now(),
                project_id: Some(project.into()),
                project_path: None,
                team_id: None,
                tenant_id: Some(org.into()),
                session_id: None,
                user_id: Some(user.into()),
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
            valid_from: Utc::now(),
            valid_until: None,
            recorded_at: Utc::now(),
            invalidated_by: None,
            embedding: None,
            lsn: LSN::new_local(0),
        }
    }

    fn vc(user: &str, org: &str, projects: &[&str]) -> VisibilityContext {
        VisibilityContext {
            user_id: user.into(),
            org_id: org.into(),
            project_ids: projects.iter().map(|p| (*p).into()).collect(),
            team_ids: Default::default(),
            max_visibility: Visibility::Org,
        }
    }

    /// D51: the standalone principal's `"*"` grant must see a
    /// project-visibility row in ANY project — without the wildcard the
    /// exact-membership check hides every such row (the reported bug:
    /// written at the block's default visibility, never findable).
    #[test]
    fn wildcard_project_grant_sees_every_project_row() {
        let every = vc("u", "org", &["*"]);
        for project in ["edu", "loanlight", "memorygraph"] {
            let memory = project_memory(project, "u", "org");
            assert!(
                memory_visible(&memory, &every),
                "wildcard grant must see project {project}"
            );
        }
    }

    /// The wildcard is a grant form, not a mode change: exact lists keep
    /// exact semantics, and unrelated projects stay hidden.
    #[test]
    fn exact_grants_stay_exact_beside_the_wildcard() {
        let scoped = vc("u", "org", &["edu"]);
        assert!(memory_visible(&project_memory("edu", "u", "org"), &scoped));
        assert!(!memory_visible(
            &project_memory("other", "u", "org"),
            &scoped
        ));
        let empty = vc("u", "org", &[]);
        assert!(!memory_visible(&project_memory("edu", "u", "org"), &empty));
    }

    /// The wildcard never crosses tenants: another org's row stays
    /// invisible even under the every-project grant.
    #[test]
    fn wildcard_does_not_cross_tenants() {
        let every = vc("u", "org", &["*"]);
        assert!(!memory_visible(
            &project_memory("edu", "u", "other-org"),
            &every
        ));
    }

    /// Project-visibility EDGES ride the same grant: both endpoints and
    /// the relationship's own project arm must see the wildcard.
    #[test]
    fn wildcard_covers_project_visibility_relationships() {
        let from = project_memory("edu", "u", "org");
        let to = project_memory("edu", "u", "org");
        let kind = RelKindId(1);
        let edge = Relationship {
            id: RelationshipId::derive(from.id, kind, to.id, None),
            kind,
            from: from.id,
            to: to.id,
            visibility: Visibility::Project,
            provenance: Provenance::Asserted {
                author: "test".into(),
                producer_kind: None,
            },
            properties: RelationshipProperties {
                strength: 0.5,
                confidence: 0.8,
                context: None,
                evidence_count: 1,
                success_rate: None,
                validation_count: 0,
                counter_evidence_count: 0,
                last_validated: Utc::now(),
            },
            description: None,
            bidirectional: false,
            valid_from: Utc::now(),
            valid_until: None,
            recorded_at: Utc::now(),
            invalidated_by: None,
            lsn: LSN::new_local(0),
        };
        assert!(relationship_visible(
            &edge,
            &from,
            &to,
            &vc("u", "org", &["*"])
        ));
        assert!(!relationship_visible(
            &edge,
            &from,
            &to,
            &vc("u", "org", &["unrelated"])
        ));
    }
}

#[cfg(test)]
mod feed_compatibility_tests {
    use super::*;

    #[allow(dead_code)]
    #[derive(Debug, Deserialize)]
    enum LegacyInvalidation {
        MemoryUpserted {
            id: MemoryId,
            lsn: u64,
        },
        MemoryDeleted {
            id: MemoryId,
            lsn: u64,
        },
        RelationshipUpserted {
            id: RelationshipId,
            from: MemoryId,
            to: MemoryId,
            kind: RelKindId,
            lsn: u64,
        },
        RelationshipDeleted {
            id: RelationshipId,
            lsn: u64,
        },
    }

    #[test]
    fn discovery_feed_payload_preserves_legacy_progress_and_current_semantics() {
        let record = DiscoveryRecord {
            discovery_id: "rolling-discovery".into(),
            region: RegionKey {
                org: "org".into(),
                project: "project".into(),
                memory_type: 3,
            },
            from: MemoryId([1; 16]),
            to: MemoryId([2; 16]),
            discovery_type: "transitive".into(),
            quality: 0.75,
            via_types: [1, 2],
            discovery_cycle_id: "cycle".into(),
            discovered_at: Utc::now(),
        };
        let current = Invalidation::DiscoveryAvailable {
            record: record.clone(),
            lsn: 42,
        };
        let payload = encode_feed_invalidation(&current).unwrap();

        match serde_json::from_str::<LegacyInvalidation>(&payload).unwrap() {
            LegacyInvalidation::MemoryUpserted { id, lsn } => {
                assert_eq!(id, record.from);
                assert_eq!(lsn, 42);
            }
            other => panic!("unexpected legacy compatibility event: {other:?}"),
        }
        match decode_feed_invalidation(&payload).unwrap() {
            Invalidation::DiscoveryAvailable {
                record: decoded,
                lsn,
            } => {
                assert_eq!(decoded, record);
                assert_eq!(lsn, 42);
            }
            other => panic!("unexpected current event: {other:?}"),
        }
    }
}

#[cfg(test)]
mod effect_retry_policy_tests {
    use super::*;

    /// The drainer's default outlives a store restart and a Dreams cycle
    /// between attempts, and readmits a parked effect long after.
    #[test]
    fn default_policy_spaces_attempts_by_a_minute_and_readmits_after_a_quarter_hour() {
        let policy = EffectRetryPolicy::default();
        let one_attempt_short = MAX_INGEST_EFFECT_ATTEMPTS - 1;
        assert_eq!(
            policy.wait_after_failure(1),
            std::time::Duration::from_secs(60)
        );
        assert_eq!(
            policy.wait_after_failure(one_attempt_short),
            std::time::Duration::from_secs(60)
        );
        assert_eq!(
            policy.wait_after_failure(MAX_INGEST_EFFECT_ATTEMPTS),
            std::time::Duration::from_secs(15 * 60)
        );
    }
}
