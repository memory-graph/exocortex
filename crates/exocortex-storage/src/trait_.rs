// trait_.rs — the storage seam. Full signature in §6.1; support types in §6.3.
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use futures::stream::BoxStream;

use exocortex_kernel::{EntityId, Memory, MemoryId, Relationship, RelationshipId};

use crate::types::{
    AuditEvent, CommitRecord, CycleJournalRecord, CypherQuery, DiscoveryAcceptance,
    DiscoveryProposal, DiscoveryRecord, Embedding, FencedBatchCommit, FencedRestore, GraphSnapshot,
    IngestBatchKey, IngestCommitOutcome, Invalidation, LeaseKey, MemoryFilter, OwnerLease,
    PostIngestEffect, RegionKey, ResultSet, StorageBackendId, StorageCapabilities, TraversalSpec,
};

/// Errors surfaced by every `Storage` implementation.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    /// Backend/driver failure, with detail.
    #[error("backend error: {0}")]
    Backend(String),
    /// The caller may not read this row (R-MT4: distinct from NotFound —
    /// the row exists but is outside the caller's visibility).
    #[error("permission denied")]
    PermissionDenied,
    /// The runtime ontology fingerprint does not match the one pinned in
    /// storage (R-D5). Startup must fail fast.
    #[error("ontology fingerprint mismatch: storage={storage:?} runtime={runtime:?}")]
    FingerprintMismatch {
        /// Fingerprint persisted in the backend.
        storage: [u8; 32],
        /// Fingerprint of the running process.
        runtime: [u8; 32],
    },
    /// Persisted storage metadata exists but cannot be decoded safely.
    #[error("corrupt storage metadata `{key}`: {detail}")]
    CorruptMetadata {
        /// Stable metadata key.
        key: &'static str,
        /// Precise incompatibility/corruption detail.
        detail: String,
    },
    /// A write made under a lease that is no longer current (R-C3 fencing
    /// token): the lease expired or was re-acquired by another owner. The
    /// write is rejected before any row commits.
    #[error("fenced write rejected: lease epoch {lease_epoch} is stale")]
    FencedWriteRejected {
        /// Epoch of the stale lease presented with the write.
        lease_epoch: u64,
    },
    /// No unconsumed server-issued proposal exists for the supplied id.
    #[error("discovery proposal not found")]
    ProposalNotFound,
    /// Proposal fields or caller scope do not exactly match the persisted
    /// server-issued record.
    #[error("discovery proposal scope or fields do not match")]
    ProposalMismatch,
    /// A compound batch carried more rows than the store can commit (D82).
    /// Refused before any LSN is allocated; the caller must commit in
    /// smaller batches.
    #[error("compound batch refused: {rows} rows exceed the {max}-row bound")]
    BatchTooLarge {
        /// Row count the caller supplied (inverse companions included).
        rows: usize,
        /// The bound that was exceeded.
        max: usize,
    },
}

pub(crate) fn dreams_settlement_effect_digest(
    records: &[DiscoveryRecord],
) -> Result<String, StorageError> {
    let mut ordered = records.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| left.discovery_id.cmp(&right.discovery_id));
    if ordered
        .windows(2)
        .any(|pair| pair[0].discovery_id == pair[1].discovery_id)
    {
        return Err(StorageError::ProposalMismatch);
    }
    let encoded =
        serde_json::to_vec(&ordered).map_err(|error| StorageError::Backend(error.to_string()))?;
    Ok(exocortex_wire::signing::content_digest_hex(&encoded))
}

/// The one deliberate seam (§6.0): every subsystem above storage depends on
/// this trait, never on FalkorDB. Cypher stays inside implementations (CR-10).
#[async_trait]
pub trait Storage: Send + Sync + 'static {
    // ---- Memory + relationship writes ----

    /// Upsert one memory row; returns the commit record with a monotonic
    /// backend LSN (R-S3).
    async fn upsert_memory(&self, m: &Memory) -> crate::Result<CommitRecord>;
    /// Atomically upsert a batch of memories and relationships; on any
    /// per-row failure the whole batch fails (R-T17).
    async fn upsert_batch(
        &self,
        ms: &[Memory],
        rs: &[Relationship],
    ) -> crate::Result<Vec<CommitRecord>>;
    /// Atomically apply a batch at most once for a stable operation key.
    /// Replays append no temporal assertions and publish no invalidations.
    /// An attempt that lost graph commit ordering is retried by the
    /// adapter before this answers (D100), like every other compound write.
    async fn upsert_batch_once(
        &self,
        operation_key: &str,
        ms: &[Memory],
        rs: &[Relationship],
    ) -> crate::Result<bool> {
        let _ = (operation_key, ms, rs);
        Err(StorageError::Backend("idempotent batch unsupported".into()))
    }
    /// Atomically import a governed backup exactly once. `import_key` is a
    /// stable digest of the validated backup document. A repeated key is a
    /// durable no-op: it appends no assertion history and publishes nothing.
    async fn import_batch_once(
        &self,
        import_key: &str,
        ms: &[Memory],
        rs: &[Relationship],
    ) -> crate::Result<bool> {
        let _ = (import_key, ms, rs);
        Err(StorageError::Backend(
            "idempotent governed import unsupported".into(),
        ))
    }
    /// Whether `upsert_batch_once` already applied this operation key.
    /// A writer that applies one derived set in several commits asks this
    /// first, so a settled key never derives again from later graph state
    /// (D82). Adapters without governed imports answer `false`.
    async fn operation_key_applied(&self, operation_key: &str) -> crate::Result<bool> {
        let _ = operation_key;
        Ok(false)
    }
    /// Soft-delete a memory: close `valid_until`, never remove the node.
    async fn delete_memory(&self, id: &MemoryId) -> crate::Result<CommitRecord>;
    /// Upsert one relationship row (DELETE-then-CREATE, R-S2).
    async fn upsert_relationship(&self, r: &Relationship) -> crate::Result<CommitRecord>;
    /// Soft-delete a relationship: close `valid_until`.
    async fn delete_relationship(&self, id: &RelationshipId) -> crate::Result<CommitRecord>;
    /// Atomically claim one ingestion idempotency key, commit every supplied
    /// row, and settle the replay result. A crash/failure before commit leaves
    /// no claim; a retry may claim. Once settled, retries return the original
    /// result without evaluating or writing rows (R6-B09/R6-B24).
    async fn commit_ingest_batch(
        &self,
        key: &IngestBatchKey,
        memories: &[Memory],
        relationships: &[Relationship],
        accepted: u32,
    ) -> crate::Result<IngestCommitOutcome> {
        let _ = (key, memories, relationships, accepted);
        Err(StorageError::Backend("atomic ingest unsupported".into()))
    }
    /// Commit and settle ingest while atomically creating its durable
    /// post-commit work item. Retries return the original settlement and must
    /// not replace or duplicate the effect.
    async fn commit_ingest_batch_with_effect(
        &self,
        key: &IngestBatchKey,
        memories: &[Memory],
        relationships: &[Relationship],
        accepted: u32,
        effect: &PostIngestEffect,
    ) -> crate::Result<IngestCommitOutcome> {
        let _ = (key, memories, relationships, accepted, effect);
        Err(StorageError::Backend(
            "atomic ingest effect outbox unsupported".into(),
        ))
    }
    /// Oldest pending post-ingest effects, in stable effect-id order.
    async fn pending_ingest_effects(&self, limit: u32) -> crate::Result<Vec<PostIngestEffect>> {
        let _ = limit;
        Err(StorageError::Backend(
            "ingest effect outbox unsupported".into(),
        ))
    }
    /// Atomically claim the oldest retryable post-ingest effect for a
    /// storage-clock lease. An active claim is invisible to other workers.
    async fn claim_ingest_effect(
        &self,
        claim_token: &str,
        lease_ms: i64,
    ) -> crate::Result<Option<crate::ClaimedPostIngestEffect>> {
        let _ = (claim_token, lease_ms);
        Err(StorageError::Backend(
            "ingest effect claiming unsupported".into(),
        ))
    }
    /// Extend a live claim using the storage clock. False means ownership was
    /// lost and the caller must cancel delivery before performing more work.
    async fn renew_ingest_effect_claim(
        &self,
        effect_id: &str,
        claim_token: &str,
        lease_ms: i64,
    ) -> crate::Result<bool> {
        let _ = (effect_id, claim_token, lease_ms);
        Err(StorageError::Backend(
            "ingest effect claiming unsupported".into(),
        ))
    }
    /// Acknowledge one delivered post-ingest effect only for its active claim.
    async fn acknowledge_ingest_effect(
        &self,
        effect_id: &str,
        claim_token: &str,
    ) -> crate::Result<bool> {
        let _ = (effect_id, claim_token);
        Err(StorageError::Backend(
            "ingest effect outbox unsupported".into(),
        ))
    }
    /// Record one failed delivery under its active claim: release the
    /// claim, count the attempt, park the effect once it has failed
    /// [`MAX_INGEST_EFFECT_ATTEMPTS`](crate::MAX_INGEST_EFFECT_ATTEMPTS)
    /// times, and hold the effect until its retry wait under `retry` has
    /// passed (D79). A parked effect is admitted again once its wait ends.
    /// Returns whether this failure parked it; a lost claim records nothing.
    async fn fail_ingest_effect(
        &self,
        effect_id: &str,
        claim_token: &str,
        error: &str,
        retry: &crate::EffectRetryPolicy,
    ) -> crate::Result<bool> {
        let _ = (effect_id, claim_token, error, retry);
        Err(StorageError::Backend(
            "ingest effect parking unsupported".into(),
        ))
    }
    /// Make parked effects claimable again when `build` differs from the
    /// build that last resumed them, clearing their retry waits. Returns how
    /// many effects resumed.
    async fn resume_parked_ingest_effects(&self, build: &str) -> crate::Result<u32> {
        let _ = build;
        Err(StorageError::Backend(
            "ingest effect parking unsupported".into(),
        ))
    }
    /// Unacknowledged post-ingest effects, split into claimable and parked.
    async fn ingest_effect_backlog(&self) -> crate::Result<crate::IngestEffectBacklog> {
        Err(StorageError::Backend(
            "ingest effect outbox unsupported".into(),
        ))
    }
    /// Acknowledged effects whose external idempotency metadata still needs
    /// reclamation. Cleanup is idempotent and may be attempted concurrently.
    async fn pending_ingest_effect_cleanups(
        &self,
        limit: u32,
    ) -> crate::Result<Vec<crate::ClaimedPostIngestEffect>> {
        let _ = limit;
        Err(StorageError::Backend(
            "ingest effect cleanup unsupported".into(),
        ))
    }
    /// Mark external idempotency cleanup complete for an acknowledged effect.
    async fn complete_ingest_effect_cleanup(&self, effect_id: &str) -> crate::Result<bool> {
        let _ = effect_id;
        Err(StorageError::Backend(
            "ingest effect cleanup unsupported".into(),
        ))
    }
    /// Atomically upsert a protected memory mutation and its required audit
    /// event. Neither may commit without the other (R6-B18).
    async fn promote_memory_visibility_audited(
        &self,
        memory: &Memory,
        audit: &AuditEvent,
    ) -> crate::Result<CommitRecord> {
        let _ = (memory, audit);
        Err(StorageError::Backend(
            "audited mutations unsupported".into(),
        ))
    }
    /// Atomically close an open relationship (`valid_until`) and append
    /// the required audit event. Neither may commit without the other
    /// (PX6: the `RetractEdge` Action's storage boundary; R6-B18
    /// pattern). A missing or already-closed edge is an error, never a
    /// silent success.
    async fn delete_relationship_audited(
        &self,
        id: &RelationshipId,
        audit: &AuditEvent,
    ) -> crate::Result<CommitRecord> {
        let _ = (id, audit);
        Err(StorageError::Backend(
            "audited relationship deletion unsupported".into(),
        ))
    }
    /// Append one standalone immutable audit event (D21-d: the
    /// schema-extension verdict writes exactly one row). Storage assigns
    /// its LSN.
    async fn append_audit(&self, audit: &AuditEvent) -> crate::Result<CommitRecord> {
        let _ = audit;
        Err(StorageError::Backend(
            "standalone audit append unsupported".into(),
        ))
    }
    /// Atomically upsert a batch of memories and relationships AND append
    /// the required audit event in one storage operation (PX2: the
    /// pack-Action framework's commit boundary — the framework cannot
    /// commit rows without their audit row, R6-B18 discipline). On any
    /// per-row failure the whole batch plus the audit event fail.
    async fn upsert_batch_audited(
        &self,
        memories: &[Memory],
        relationships: &[Relationship],
        audit: &AuditEvent,
    ) -> crate::Result<Vec<CommitRecord>> {
        let _ = (memories, relationships, audit);
        Err(StorageError::Backend(
            "audited batch upsert unsupported".into(),
        ))
    }
    /// Persist one immutable server-issued discovery proposal. Reissuing the
    /// same id is idempotent only when every scoped field is identical.
    async fn create_discovery_proposal(&self, proposal: &DiscoveryProposal) -> crate::Result<()> {
        let _ = proposal;
        Err(StorageError::Backend(
            "discovery proposals unsupported".into(),
        ))
    }
    /// Persist an unasserted Dreams discovery for later presentation.
    async fn store_discovery(&self, discovery: &DiscoveryRecord) -> crate::Result<()> {
        let _ = discovery;
        Err(StorageError::Backend(
            "discovery records unsupported".into(),
        ))
    }
    /// Persist one Dreams discovery only while `lease` is the current owner.
    /// The fence check and durable creation are one atomic operation.
    async fn store_discovery_fenced(
        &self,
        discovery: &DiscoveryRecord,
        lease: &OwnerLease,
    ) -> crate::Result<()> {
        let _ = (discovery, lease);
        Err(StorageError::Backend(
            "fenced discovery records unsupported".into(),
        ))
    }
    /// Retry delivery of durable discovery-outbox rows. A delivery failure is
    /// never allowed to turn an already-committed owner-fenced Dreams cycle
    /// into failed work; production runtimes call this repair seam repeatedly.
    async fn repair_discovery_outbox(&self) -> crate::Result<()> {
        Ok(())
    }
    /// Load one durable unasserted discovery by id.
    async fn get_discovery(&self, discovery_id: &str) -> crate::Result<Option<DiscoveryRecord>> {
        let _ = discovery_id;
        Err(StorageError::Backend(
            "discovery records unsupported".into(),
        ))
    }
    /// List a bounded set of durable discoveries for an organization.
    async fn list_discoveries(
        &self,
        org_id: &str,
        limit: u32,
    ) -> crate::Result<Vec<DiscoveryRecord>> {
        let _ = (org_id, limit);
        Err(StorageError::Backend(
            "discovery records unsupported".into(),
        ))
    }
    /// Load an unconsumed proposal by id for validation and edge construction.
    async fn get_discovery_proposal(
        &self,
        discovery_id: &str,
    ) -> crate::Result<Option<DiscoveryProposal>> {
        let _ = discovery_id;
        Err(StorageError::Backend(
            "discovery proposals unsupported".into(),
        ))
    }
    /// Atomically consume a matching proposal, write its asserted edge, and
    /// append the required audit event. Any failure leaves all three unchanged.
    async fn accept_discovery(
        &self,
        acceptance: &DiscoveryAcceptance,
    ) -> crate::Result<CommitRecord> {
        let _ = acceptance;
        Err(StorageError::Backend(
            "discovery acceptance unsupported".into(),
        ))
    }
    /// Read durable audit rows for one organization after an LSN.
    async fn audit_range(
        &self,
        org_id: &str,
        since_lsn: u64,
        limit: u32,
    ) -> crate::Result<Vec<serde_json::Value>> {
        let _ = (org_id, since_lsn, limit);
        Err(StorageError::Backend("audit storage unsupported".into()))
    }

    // ---- Reads (interactive path) ----

    /// Point read at the historical `Visibility::Org` ceiling (kept for
    /// internal paths that re-check visibility above the seam).
    async fn get_memory(&self, id: &MemoryId) -> crate::Result<Option<Memory>>;
    /// Caller-visibility point read (R-MT4): filters at the caller's
    /// ceiling AND resolves `Private` against `vc.user_id`; a row the
    /// caller may not see yields `Err(StorageError::PermissionDenied)`
    /// (distinguishable from a missing row's `Ok(None)`).
    async fn get_memory_for(
        &self,
        id: &MemoryId,
        vc: &crate::VisibilityContext,
    ) -> crate::Result<Option<Memory>>;
    /// Point read of several memories; missing ids are omitted.
    async fn get_memories(&self, ids: &[MemoryId]) -> crate::Result<Vec<Memory>>;
    /// Batch-read current memories visible to one authenticated caller.
    /// Missing and forbidden ids are omitted; returned rows preserve input
    /// id order. Implementations must not widen beyond [`crate::memory_visible`].
    async fn get_visible_memories(
        &self,
        ids: &[MemoryId],
        vc: &crate::VisibilityContext,
    ) -> crate::Result<Vec<Memory>> {
        let rows = self.get_memories(ids).await?;
        let by_id: std::collections::HashMap<_, _> =
            rows.into_iter().map(|memory| (memory.id, memory)).collect();
        Ok(ids
            .iter()
            .filter_map(|id| by_id.get(id))
            .filter(|memory| crate::memory_visible(memory, vc))
            .cloned()
            .collect())
    }
    /// Indexed point read of one current relationship row.
    async fn get_relationship(&self, id: &RelationshipId) -> crate::Result<Option<Relationship>> {
        use futures::StreamExt;
        let mut rows = self.stream_all_relationships().await;
        while let Some(row) = rows.next().await {
            let row = row?;
            if row.id == *id {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
    /// Batch-read current relationships by deterministic id. Missing ids are
    /// omitted; production implementations must use one backend request.
    async fn get_relationships(&self, ids: &[RelationshipId]) -> crate::Result<Vec<Relationship>> {
        let mut rows = Vec::new();
        for id in ids {
            if let Some(relationship) = self.get_relationship(id).await? {
                rows.push(relationship);
            }
        }
        Ok(rows)
    }
    /// Bounded relationship rows touching any node in `frontier`. Production
    /// backends implement this with endpoint indexes; the default preserves
    /// compatibility for specialized test stores.
    async fn relationships_touching(
        &self,
        frontier: &[MemoryId],
        limit: u32,
    ) -> crate::Result<Vec<Relationship>> {
        use futures::StreamExt;
        let ids: std::collections::HashSet<_> = frontier.iter().copied().collect();
        let mut rows = self.stream_all_relationships().await;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await {
            let row = row?;
            if ids.contains(&row.from) || ids.contains(&row.to) {
                out.push(row);
                if out.len() >= limit as usize {
                    break;
                }
            }
        }
        Ok(out)
    }
    /// Current open relationships whose two endpoints both belong to the
    /// exact Dreams region. Results use canonical `(from,to,kind,id)` order.
    /// Implementations query at most `limit + 1` matching rows and reject an
    /// overflowing region instead of silently truncating discovery input.
    async fn relationships_in_region(
        &self,
        region: &RegionKey,
        limit: u32,
    ) -> crate::Result<Vec<Relationship>> {
        use futures::StreamExt;
        let mut stream = self.stream_all_relationships().await;
        let mut candidates = Vec::new();
        while let Some(row) = stream.next().await {
            let relationship = row?;
            if relationship.valid_until.is_none() && relationship.invalidated_by.is_none() {
                candidates.push(relationship);
            }
        }
        drop(stream);
        let endpoint_ids: Vec<_> = candidates
            .iter()
            .flat_map(|relationship| [relationship.from, relationship.to])
            .collect();
        let endpoints: std::collections::HashMap<_, _> = self
            .get_memories(&endpoint_ids)
            .await?
            .into_iter()
            .map(|memory| (memory.id, memory))
            .collect();
        let in_region = |memory: &Memory| {
            memory.memory_type == region.memory_type
                && (region.org == "*"
                    || memory.context.tenant_id.as_deref() == Some(region.org.as_str()))
                && (region.project == "*"
                    || memory.context.project_id.as_deref() == Some(region.project.as_str()))
        };
        candidates.retain(|relationship| {
            endpoints.get(&relationship.from).is_some_and(in_region)
                && endpoints.get(&relationship.to).is_some_and(in_region)
        });
        candidates.sort_by_key(|relationship| {
            (
                relationship.from,
                relationship.to,
                relationship.kind,
                relationship.id,
            )
        });
        if candidates.len() > limit as usize {
            return Err(StorageError::Backend(format!(
                "region relationship budget exceeded: more than {limit} rows"
            )));
        }
        Ok(candidates)
    }
    /// Bounded current memory rows in one exact Dreams region, in canonical
    /// id order. Implementations inspect at most `limit + 1` matching rows.
    async fn memories_in_region(
        &self,
        region: &RegionKey,
        limit: u32,
    ) -> crate::Result<Vec<Memory>> {
        use futures::StreamExt;
        let mut stream = self.stream_all_memories().await;
        let mut rows = Vec::new();
        while let Some(row) = stream.next().await {
            let memory = row?;
            let matches = memory.memory_type == region.memory_type
                && (region.org == "*"
                    || memory.context.tenant_id.as_deref() == Some(region.org.as_str()))
                && (region.project == "*"
                    || memory.context.project_id.as_deref() == Some(region.project.as_str()));
            if matches {
                rows.push(memory);
            }
        }
        rows.sort_by_key(|memory| memory.id);
        if rows.len() > limit as usize {
            return Err(StorageError::Backend(format!(
                "region memory budget exceeded: more than {limit} rows"
            )));
        }
        Ok(rows)
    }
    /// Bounded current relationship rows whose endpoints are both in one exact
    /// Dreams region. Unlike [`Storage::relationships_in_region`], this retains
    /// closed rows needed by consolidation and rollback diagnostics.
    async fn current_relationships_in_region(
        &self,
        region: &RegionKey,
        limit: u32,
    ) -> crate::Result<Vec<Relationship>> {
        use futures::StreamExt;
        let memories: std::collections::HashSet<_> = self
            .memories_in_region(region, limit)
            .await?
            .into_iter()
            .map(|memory| memory.id)
            .collect();
        let mut stream = self.stream_all_relationships().await;
        let mut rows = Vec::new();
        while let Some(row) = stream.next().await {
            let relationship = row?;
            if memories.contains(&relationship.from) && memories.contains(&relationship.to) {
                rows.push(relationship);
            }
        }
        rows.sort_by_key(|relationship| {
            (
                relationship.from,
                relationship.to,
                relationship.kind,
                relationship.id,
            )
        });
        if rows.len() > limit as usize {
            return Err(StorageError::Backend(format!(
                "region relationship budget exceeded: more than {limit} rows"
            )));
        }
        Ok(rows)
    }
    /// Bounded attribute-posting expansion for reasoning rules R7/R9.
    async fn memories_sharing_attributes(
        &self,
        tags: &[smol_str::SmolStr],
        entities: &[EntityId],
        limit: u32,
    ) -> crate::Result<Vec<Memory>> {
        use futures::StreamExt;
        let mut rows = self.stream_all_memories().await;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await {
            let row = row?;
            if row.tags.iter().any(|tag| tags.contains(tag))
                || row
                    .context
                    .entities
                    .iter()
                    .any(|entity| entities.contains(entity))
            {
                out.push(row);
                if out.len() >= limit as usize {
                    break;
                }
            }
        }
        Ok(out)
    }
    /// Bounded k-hop traversal (CR-6 hard caps).
    async fn traverse(&self, from: &MemoryId, spec: &TraversalSpec) -> crate::Result<Vec<Memory>>;
    /// Memories about an entity, filtered and bounded.
    async fn find_by_entity(
        &self,
        entity: &EntityId,
        filter: &MemoryFilter,
    ) -> crate::Result<Vec<Memory>>;

    // ---- Bi-temporal ----

    /// Count summary of the graph state valid at `t` (CR-4).
    async fn get_state_at(&self, t: DateTime<Utc>) -> crate::Result<GraphSnapshot>;

    /// The highest LSN the store has assigned: the frontier a reader
    /// captures before a scan. Defaults to the state snapshot; the Falkor
    /// adapter answers it without the snapshot's two count scans (D88).
    async fn backend_lsn_frontier(&self) -> crate::Result<u64> {
        Ok(self.get_state_at(Utc::now()).await?.backend_lsn)
    }
    /// Bi-temporal point read: the memory row valid at `at`.
    async fn valid_at(&self, id: &MemoryId, at: DateTime<Utc>) -> crate::Result<Option<Memory>>;

    // ---- Bulk / streaming (Dreams, backfill) ----

    /// Execute a registered Cypher template (§6.4); unregistered templates
    /// are refused. Cypher never leaks to callers (CR-10).
    async fn query_cypher(&self, q: &CypherQuery) -> crate::Result<ResultSet>;
    /// Stream every memory row (current versions).
    async fn stream_all_memories(&self) -> BoxStream<'_, crate::Result<Memory>>;
    /// Stream every relationship row (current versions).
    async fn stream_all_relationships(&self) -> BoxStream<'_, crate::Result<Relationship>>;

    // ---- Offline similarity (Dreams / ingest enrichment ONLY) ----
    // Never called on the interactive path. See principle 6 (§0.4).

    /// Offline k-NN over stored embeddings (Dreams-only, R-Mcr4).
    async fn find_similar_offline(
        &self,
        query: &Embedding,
        k: usize,
        filter: &MemoryFilter,
    ) -> crate::Result<Vec<(MemoryId, f32)>>;

    // ---- Leases + fencing (called from cluster code; §9.2) ----

    /// Acquire a Chubby-style owner lease: `SET NX EX` plus a monotonic
    /// fencing epoch (R-C1, R-C3).
    async fn acquire_lease(
        &self,
        key: &LeaseKey,
        ttl: std::time::Duration,
    ) -> crate::Result<OwnerLease>;
    /// Renew a held lease; errors if the lease was lost.
    async fn renew_lease(&self, lease: &OwnerLease) -> crate::Result<OwnerLease>;
    /// Release a held lease; safe to call after expiry.
    async fn release_lease(&self, lease: OwnerLease) -> crate::Result<()>;

    // ---- Fenced writes (R-C3: owner-only writes carry the fencing token) ----

    /// [`Storage::upsert_batch`](Self::upsert_batch), but the batch only
    /// commits while `lease` is still the current holder of its lease key.
    /// A stale lease (epoch bumped by re-election, or expiry) rejects with
    /// [`crate::StorageError::FencedWriteRejected`] before any row lands —
    /// the storage-side fencing guarantee for consolidation/Dreams writes.
    async fn upsert_batch_fenced(
        &self,
        ms: &[Memory],
        rs: &[Relationship],
        lease: &OwnerLease,
    ) -> crate::Result<FencedBatchCommit>;
    /// Atomically commit a fenced owner batch and merge its exact backend LSNs
    /// into the durable active cycle journal. Implementations must not expose
    /// the graph mutation without the matching journal ownership record.
    async fn upsert_batch_fenced_journaled(
        &self,
        ms: &[Memory],
        rs: &[Relationship],
        prepared_restore: &FencedRestore,
        cycle_id: &str,
        lease: &OwnerLease,
    ) -> crate::Result<FencedBatchCommit> {
        let _ = (ms, rs, prepared_restore, cycle_id, lease);
        Err(StorageError::Backend(
            "durable fenced cycle journals unsupported".into(),
        ))
    }
    /// Return the active cycle journal for a lease scope, if recovery is due.
    async fn get_active_cycle_journal(
        &self,
        key: &LeaseKey,
    ) -> crate::Result<Option<CycleJournalRecord>> {
        let _ = key;
        Err(StorageError::Backend(
            "durable fenced cycle journals unsupported".into(),
        ))
    }
    /// Atomically tombstone a recovered/completed cycle under the current fence.
    async fn complete_cycle_journal_fenced(
        &self,
        cycle_id: &str,
        lease: &OwnerLease,
    ) -> crate::Result<()> {
        let _ = (cycle_id, lease);
        Err(StorageError::Backend(
            "durable fenced cycle journals unsupported".into(),
        ))
    }
    /// Whether this exact cycle identity durably settled successfully. Success
    /// identities are retained indefinitely because queued fire messages have
    /// no expiry and may replay after arbitrarily many newer cycles.
    async fn cycle_succeeded(&self, key: &LeaseKey, cycle_id: &str) -> crate::Result<bool> {
        let _ = (key, cycle_id);
        Err(StorageError::Backend(
            "durable cycle settlement unsupported".into(),
        ))
    }
    /// Atomically verify that `lease` is current and read this cycle's durable
    /// success identity. Exact fire replays use this owner-only form so lease
    /// turnover cannot interleave between validation and the success result.
    async fn cycle_succeeded_fenced(
        &self,
        cycle_id: &str,
        lease: &OwnerLease,
    ) -> crate::Result<bool> {
        let _ = (cycle_id, lease);
        Err(StorageError::Backend(
            "fenced durable cycle settlement read unsupported".into(),
        ))
    }
    /// Atomically persist every discovery and mark the exact owner cycle and
    /// canonical discovery effect as successful. A crash before this operation
    /// leaves an active mutation journal; a crash after it leaves an idempotent
    /// effect-bound success tombstone. A replay with a different effect fails.
    async fn settle_dreams_cycle_fenced(
        &self,
        cycle_id: &str,
        discoveries: &[DiscoveryRecord],
        lease: &OwnerLease,
    ) -> crate::Result<()> {
        let _ = (cycle_id, discoveries, lease);
        Err(StorageError::Backend(
            "atomic Dreams cycle settlement unsupported".into(),
        ))
    }
    /// [`Storage::delete_memory`](Self::delete_memory) under the same
    /// fencing check (a rollback must not delete a newer owner's rows).
    async fn delete_memory_fenced(
        &self,
        id: &MemoryId,
        lease: &OwnerLease,
    ) -> crate::Result<CommitRecord>;
    /// Restore the semantic preimage of an owner cycle and physically
    /// remove only rows that cycle created. The Falkor adapter applies the
    /// restore as several small commits, each fenced by the lease check at
    /// its own time (R6-B10): every restore body is idempotent (it acts only
    /// on rows the cycle still owns), so a restore interrupted between
    /// commits is completed by its next attempt while the journal stays
    /// active.
    async fn restore_fenced(
        &self,
        restore: &FencedRestore,
        lease: &OwnerLease,
    ) -> crate::Result<Vec<CommitRecord>>;

    // ---- Change feed (backs SSE clients; §9.1, §9.6) ----

    /// Subscribe to invalidations for a region (or `"*"` wildcards).
    async fn subscribe_invalidations(
        &self,
        region: &RegionKey,
    ) -> crate::Result<BoxStream<'_, crate::Result<Invalidation>>>;

    // ---- Metadata ----

    /// Liveness probe for R-O4 readiness: a cheap round trip that fails
    /// when the backend is unreachable. Default `Ok(())` for doubles with
    /// no network hop.
    async fn ping(&self) -> crate::Result<()> {
        Ok(())
    }
    /// Backend capability set.
    fn capabilities(&self) -> StorageCapabilities;
    /// Backend identity: `"falkordb" | "in-memory"`.
    fn backend_id(&self) -> StorageBackendId;
    /// The pinned `OntologyFingerprint` (R-T21) — the compatibility
    /// level (OC-PRD D1).
    fn ontology_fingerprint(&self) -> [u8; 32];
    /// Compatibility fingerprints this backend still recognizes from
    /// producers (OC-PRD D2 ingest row): the current fingerprint first,
    /// then the pinned record's rolling-upgrade history, most recent
    /// first. Doubles without a pin return only the current value.
    fn recognized_ontology_fingerprints(&self) -> Vec<[u8; 32]>;
}

/// The Chubby-style grace window applied to leases (§9.2).
pub const LEASE_GRACE_PERIOD: std::time::Duration = std::time::Duration::from_secs(15);

/// `owner_grace_period_seconds` default from §16.
pub fn grace_duration() -> Duration {
    Duration::from_std(LEASE_GRACE_PERIOD).expect("15s fits in chrono::Duration")
}
