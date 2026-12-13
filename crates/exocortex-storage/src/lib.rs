//! The storage seam: the `Storage` trait, the FalkorDB adapter, and the
//! `InMemoryStorage` test double (§6). Cypher never leaves this crate (CR-10).

#![deny(unsafe_code)]
#![warn(missing_docs, rust_2018_idioms)]

/// Bounded JSON and crash-durable private-file replacement utilities.
pub mod bounded_io;
/// The compile-time Cypher template catalogue (§6.4, CR-10).
pub mod cypher;
/// The FalkorDB adapter (§6.5).
pub mod falkor;
/// The post-boot store quiesce window (D46b): the darwin index-GC
/// fork must meet an idle store.
pub mod fork_window;
/// The deterministic in-memory test double (§6.6).
pub mod in_memory;
/// The one deliberate seam: the `Storage` trait (§6.1) and `StorageError`.
pub mod trait_;
/// Support types referenced by the `Storage` signatures (§6.3).
pub mod types;

pub use falkor::{FalkorConfig, FalkorStorage};
pub use in_memory::InMemoryStorage;
pub use trait_::{Storage, StorageError};
pub use types::{
    memory_visible, relationship_visible, AuditEvent, ClaimedPostIngestEffect, CommitRecord,
    CycleJournalRecord, CycleJournalState, CypherQuery, Direction, DiscoveryAcceptance,
    DiscoveryProposal, DiscoveryRecord, EffectRetryPolicy, Embedding, FencedBatchCommit,
    FencedRestore, GraphSnapshot, IngestBatchKey, IngestCommitOutcome, IngestEffectBacklog,
    IngestRegionDelta, Invalidation, LeaseKey, MemoryFilter, OwnerLease, PostIngestEffect,
    RegionKey, ResultSet, SettledIngestBatch, StorageBackendId, StorageCapabilities, TraversalSpec,
    VisibilityContext, CHUNKED_COMMIT_ROWS, CLIENT_SAFE_BATCH_ROWS, MAX_COMPOUND_BATCH_ROWS,
    MAX_INGEST_EFFECT_ATTEMPTS, MEMORY_ROWS_PER_COMMIT, MEMORY_ROW_BODIES,
};

/// Result alias for storage operations (§6.1).
pub type Result<T> = std::result::Result<T, StorageError>;
