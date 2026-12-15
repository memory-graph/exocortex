// R-C3 fencing-token tests against a live FalkorDB: a write made under a
// lease that is no longer current must be rejected before any row commits;
// the current holder's writes go through. Requires FALKOR_URL (skips
// otherwise) — the docker-compose harness provides the backend.
#![cfg(feature = "integration")]

use chrono::Utc;
use exocortex_kernel::{
    Memory, MemoryContext, MemoryId, Provenance, Relationship, RelationshipId,
    RelationshipProperties, Visibility, LSN,
};
use exocortex_pack_dev_v1::pack_def;
use exocortex_storage::falkor::COMMIT_ORDERING_ATTEMPTS;
use exocortex_storage::types::LeaseKey;
use exocortex_storage::{
    CypherQuery, DiscoveryRecord, FalkorStorage, FencedBatchCommit, FencedRestore, RegionKey,
    Storage, StorageError, CHUNKED_COMMIT_ROWS, MEMORY_ROW_BODIES,
};
use std::sync::Arc;

#[path = "common/wall_clock.rs"]
mod wall_clock;

use wall_clock::{load_averages, scaled};

/// R18-8: the plan names four attempts; the exhausted test below counts
/// its rivals and retries in literals, so the constant is pinned here.
const _: () = assert!(COMMIT_ORDERING_ATTEMPTS == 4);

/// D90: wait for a rollback's first piece to pause. The wait scales like
/// every other wall-clock bound, but stays inside the lease the shortest
/// test holds (twenty seconds), and a timeout names the load.
async fn wait_for_the_first_paused_piece(s: &FalkorStorage) {
    let pause_bound =
        scaled(std::time::Duration::from_secs(10)).min(std::time::Duration::from_secs(15));
    tokio::time::timeout(pause_bound, s.wait_for_paused_restore_piece_for_testing())
        .await
        .unwrap_or_else(|elapsed| {
            panic!(
                "the rollback pauses between pieces, so it runs more than one: {elapsed:?} \
                 against a bound of {pause_bound:?}; load averages {}",
                load_averages()
            )
        });
}

fn falkor_url() -> Option<String> {
    std::env::var("FALKOR_URL").ok().filter(|u| !u.is_empty())
}

fn hex(bytes: &[u8; 16]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(32), |mut output, byte| {
            write!(output, "{byte:02x}").expect("writing to String cannot fail");
            output
        })
}

async fn falkor(tag: &str) -> FalkorStorage {
    let url = falkor_url().expect("FALKOR_URL set (checked by the itest gate)");
    falkor_on_graph(
        &url,
        &format!("fencing_live_{tag}_{}", std::process::id()),
        "fence-node",
    )
    .await
}

async fn falkor_on_graph(url: &str, graph_name: &str, node_id: &str) -> FalkorStorage {
    let onto = Arc::new(exocortex_kernel::Ontology::from_packs(vec![pack_def()]).unwrap());
    let redis = url.replacen("falkor://", "redis://", 1);
    FalkorStorage::connect(
        exocortex_storage::FalkorConfig {
            falkor_url: url.to_owned(),
            redis_url: redis,
            graph_name: graph_name.to_owned(),
            org_id: "org".into(),
            node_id: node_id.into(),
        },
        onto,
    )
    .await
    .expect("connect")
}

#[tokio::test(flavor = "multi_thread")]
async fn inflight_stale_dreams_write_is_fenced_after_takeover_live() {
    let Some(url) = falkor_url() else {
        eprintln!(
            "skipping inflight_stale_dreams_write_is_fenced_after_takeover_live: FALKOR_URL not set"
        );
        return;
    };
    let old_owner = std::env::var("CHAOS_OLD_OWNER").unwrap_or_else(|_| "old-owner".into());
    let new_owner = std::env::var("CHAOS_NEW_OWNER").unwrap_or_else(|_| "new-owner".into());
    assert_ne!(
        old_owner, new_owner,
        "takeover must change the owner identity"
    );
    let graph = format!(
        "fencing_live_dreams_takeover_{}_{}",
        std::process::id(),
        Utc::now().timestamp_micros()
    );
    let old = Arc::new(falkor_on_graph(&url, &graph, &old_owner).await);
    let successor = falkor_on_graph(&url, &graph, &new_owner).await;
    let key = LeaseKey::Dreams {
        org: "org".into(),
        region: "chaos-probe:3".into(),
    };
    let stale_lease = old
        .acquire_lease(&key, std::time::Duration::ZERO)
        .await
        .expect("old Dreams owner acquires the probe epoch");
    let probe = mem(91);
    let prepared = FencedRestore {
        created_memories: vec![probe.clone()],
        ..FencedRestore::default()
    };

    old.pause_next_lsn_for_testing();
    let stale_attempt = {
        let old = old.clone();
        let stale_lease = stale_lease.clone();
        let probe = probe.clone();
        tokio::spawn(async move {
            old.upsert_batch_fenced_journaled(
                &[probe],
                &[],
                &prepared,
                "chaos-stale-cycle",
                &stale_lease,
            )
            .await
        })
    };
    old.wait_for_paused_lsn_for_testing().await;

    let current_lease = successor
        .acquire_lease(&key, std::time::Duration::from_secs(60))
        .await
        .expect("successor acquires a newer Dreams epoch while the stale write is paused");
    assert!(current_lease.epoch > stale_lease.epoch);
    assert_eq!(current_lease.owner_node_id.as_str(), new_owner);

    old.release_paused_lsn_for_testing();
    let stale_result = stale_attempt.await.expect("stale task joins");
    assert!(
        matches!(
            stale_result,
            Err(StorageError::FencedWriteRejected { lease_epoch })
                if lease_epoch == stale_lease.epoch
        ),
        "paused old-owner write must be rejected after takeover, got {stale_result:?}"
    );
    assert!(successor.get_memory(&probe.id).await.unwrap().is_none());
    assert!(
        successor
            .valid_at(&probe.id, Utc::now())
            .await
            .unwrap()
            .is_none(),
        "no historical version may leak from the stale Dreams write"
    );
    let assertions = successor
        .query_cypher(&CypherQuery {
            template_id: "integration_memory_assertion_count",
            params: serde_json::json!({ "id": hex(&probe.id.0) }),
            read_only: true,
            deadline: Utc::now() + chrono::Duration::seconds(5),
        })
        .await
        .unwrap();
    assert_eq!(assertions.rows, vec![serde_json::json!([0])]);
    assert!(
        successor
            .get_active_cycle_journal(&key)
            .await
            .unwrap()
            .is_none(),
        "no stale cycle journal may survive the rejected write"
    );
    successor.release_lease(current_lease).await.unwrap();
    println!(
        "no-zombie-write PASS: paused {old_owner} Dreams mutation rejected after {new_owner} takeover; current/history/journal residue=0"
    );
}

fn mem(seed: u8) -> Memory {
    Memory {
        rights: None,
        id: MemoryId::new_v7(),
        memory_type: 3,
        title: format!("fencing probe {seed}").into(),
        content: "probe".into(),
        summary: None,
        tags: Default::default(),
        visibility: Visibility::Org,
        provenance: Provenance::Asserted {
            author: "fence".into(),
            producer_kind: None,
        },
        context: MemoryContext {
            timestamp: Utc::now(),
            project_id: None,
            project_path: None,
            team_id: None,
            tenant_id: None,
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
        valid_from: Utc::now(),
        valid_until: None,
        recorded_at: Utc::now(),
        invalidated_by: None,
        embedding: None,
        lsn: LSN::new_local(0),
    }
}

fn rel(from: MemoryId, to: MemoryId) -> Relationship {
    Relationship {
        id: RelationshipId::derive(from, exocortex_kernel::kinds::SOLVES, to, None),
        kind: exocortex_kernel::kinds::SOLVES,
        from,
        to,
        visibility: Visibility::Org,
        provenance: Provenance::Asserted {
            author: "fence".into(),
            producer_kind: None,
        },
        properties: RelationshipProperties {
            strength: 0.8,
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
    }
}

#[tokio::test]
async fn live_cycle_journal_survives_reconnect_and_accumulates_owned_lsns() {
    let s = falkor("cycle_journal").await;
    let original = mem(41);
    s.upsert_memory(&original).await.unwrap();
    let key = LeaseKey::Dreams {
        org: "org".into(),
        region: "journal".into(),
    };
    let lease = s
        .acquire_lease(&key, std::time::Duration::from_secs(60))
        .await
        .unwrap();
    let prepared = FencedRestore {
        memories: vec![original.clone()],
        ..FencedRestore::default()
    };
    let mut changed = original.clone();
    changed.title = "journaled".into();
    let committed = s
        .upsert_batch_fenced_journaled(&[changed], &[], &prepared, "cycle-live", &lease)
        .await
        .unwrap();

    let recovered = s
        .get_active_cycle_journal(&key)
        .await
        .unwrap()
        .expect("active journal is durable in Falkor");
    assert!(recovered.restore.owned_memory_lsns[&original.id].contains(&committed.records[0].lsn));
    s.restore_fenced(&recovered.restore, &lease).await.unwrap();
    s.complete_cycle_journal_fenced("cycle-live", &lease)
        .await
        .unwrap();
    assert!(s.get_active_cycle_journal(&key).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_lease_write_is_fenced_live() {
    if falkor_url().is_none() {
        eprintln!("skipping stale_lease_write_is_fenced_live: FALKOR_URL not set");
        return;
    }
    let s = falkor("stale").await;
    let key = LeaseKey::Consolidation {
        org: "org".into(),
        region: "*".into(),
    };
    let old = s
        .acquire_lease(&key, std::time::Duration::from_secs(60))
        .await
        .unwrap();
    // Re-election: release, then a new owner acquires (epoch bumps).
    s.release_lease(old.clone()).await.unwrap();
    let new = s
        .acquire_lease(&key, std::time::Duration::from_secs(60))
        .await
        .unwrap();
    assert!(new.epoch > old.epoch, "epoch must be monotonic");

    // The stale owner attempts its consolidation write.
    let m = mem(1);
    let err = s.upsert_batch_fenced(&[m.clone()], &[], &old).await;
    assert!(
        matches!(err, Err(StorageError::FencedWriteRejected { lease_epoch }) if lease_epoch == old.epoch),
        "stale write must be fenced, got {err:?}"
    );
    assert!(
        s.get_memory(&m.id).await.unwrap().is_none(),
        "no row may land from a fenced write"
    );

    // The current holder writes fine.
    s.upsert_batch_fenced(&[mem(2)], &[], &new).await.unwrap();
    s.release_lease(new).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn expired_lease_write_is_fenced_live() {
    if falkor_url().is_none() {
        eprintln!("skipping expired_lease_write_is_fenced_live: FALKOR_URL not set");
        return;
    }
    let s = falkor("expired").await;
    let key = LeaseKey::Backfill { org: "org".into() };
    let lease = s
        .acquire_lease(&key, std::time::Duration::from_millis(1))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let err = s.upsert_batch_fenced(&[mem(3)], &[], &lease).await;
    assert!(matches!(err, Err(StorageError::FencedWriteRejected { .. })));
}

#[tokio::test(flavor = "multi_thread")]
async fn held_lease_blocks_second_holder_live() {
    if falkor_url().is_none() {
        eprintln!("skipping held_lease_blocks_second_holder_live: FALKOR_URL not set");
        return;
    }
    let s = falkor("held").await;
    let key = LeaseKey::Cleanup { org: "org".into() };
    let a = s
        .acquire_lease(&key, std::time::Duration::from_secs(60))
        .await
        .unwrap();
    assert!(
        s.acquire_lease(&key, std::time::Duration::from_secs(60))
            .await
            .is_err(),
        "the graph lease must refuse a second holder while the TTL lives"
    );
    // Renewal under the matching token succeeds; a mutated token fails.
    assert!(s.renew_lease(&a).await.is_ok());
    let mut forged = a.clone();
    forged.fencing_token = "someone-else:99".into();
    assert!(s.renew_lease(&forged).await.is_err());
    s.release_lease(a).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn later_graph_row_failure_rolls_back_earlier_rows_live() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping later_graph_row_failure_rolls_back_earlier_rows_live: FALKOR_URL not set"
        );
        return;
    }
    let s = falkor("rollback").await;
    let staged = mem(4);
    let missing = MemoryId::new_v7();
    let err = s
        .upsert_batch(&[staged.clone()], &[rel(staged.id, missing)])
        .await;
    assert!(err.is_err(), "missing endpoint must reject the batch");
    assert!(
        s.get_memory(&staged.id).await.unwrap().is_none(),
        "the single modifying GRAPH.QUERY rolls every row back"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn fenced_restore_brings_the_whole_preimage_back_live() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping fenced_restore_brings_the_whole_preimage_back_live: FALKOR_URL not set"
        );
        return;
    }
    use futures::StreamExt;
    let s = falkor("restore").await;
    let mut preclosed = mem(20);
    preclosed.valid_until = Some(Utc::now());
    preclosed.invalidated_by = Some(MemoryId([0x55; 16]));
    let mut existing = mem(21);
    existing.tags.push("before-cycle".into());
    let target = mem(22);
    let mut preclosed_edge = rel(preclosed.id, target.id);
    preclosed_edge.valid_until = preclosed.valid_until;
    let existing_edge = rel(existing.id, target.id);
    s.upsert_batch(
        &[preclosed.clone(), existing.clone(), target.clone()],
        &[preclosed_edge.clone(), existing_edge.clone()],
    )
    .await
    .unwrap();
    let lease = s
        .acquire_lease(
            &LeaseKey::Dreams {
                org: "org".into(),
                region: "*:*".into(),
            },
            std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();
    let mut reopened = preclosed.clone();
    reopened.valid_until = None;
    let mut changed = existing.clone();
    changed.title = "changed".into();
    changed.tags.clear();
    changed.tags.push("during-cycle".into());
    let mut changed_edge = existing_edge.clone();
    changed_edge.properties.evidence_count += 4;
    let mut created = mem(23);
    created.tags.push("created-during-cycle".into());
    let mut created_edge = rel(created.id, target.id);
    created_edge.kind = exocortex_kernel::RelKindId(0x8000_0024);
    created_edge.id =
        RelationshipId::derive(created_edge.from, created_edge.kind, created_edge.to, None);
    let ontology = exocortex_kernel::Ontology::from_packs(vec![pack_def()]).unwrap();
    let mut created_relationships = vec![created_edge.clone()];
    if let Some(inverse) = exocortex_kernel::materialize_inverse(&ontology, &created_edge) {
        created_relationships.push(inverse);
    }
    let cycle_commit = s
        .upsert_batch_fenced(
            &[reopened, changed, created.clone()],
            &[changed_edge, created_edge.clone()],
            &lease,
        )
        .await
        .unwrap();
    s.restore_fenced(
        &FencedRestore {
            memories: vec![preclosed.clone(), existing.clone()],
            relationships: vec![preclosed_edge.clone(), existing_edge.clone()],
            created_memories: vec![created.clone()],
            created_relationships,
            owned_memory_lsns: cycle_commit.memory_lsns,
            owned_relationship_lsns: cycle_commit.relationship_lsns,
        },
        &lease,
    )
    .await
    .unwrap();
    let restored_preclosed = s.get_memory(&preclosed.id).await.unwrap().unwrap();
    assert_eq!(restored_preclosed.valid_until, preclosed.valid_until);
    assert_eq!(restored_preclosed.invalidated_by, preclosed.invalidated_by);
    let assertion = s
        .query_cypher(&CypherQuery {
            template_id: "integration_current_memory_assertion_temporal_fields",
            params: serde_json::json!({ "id": hex(&preclosed.id.0) }),
            read_only: true,
            deadline: Utc::now() + chrono::Duration::seconds(5),
        })
        .await
        .unwrap();
    assert_eq!(
        assertion.rows,
        vec![serde_json::json!([
            hex(&preclosed.invalidated_by.unwrap().0),
            preclosed.valid_until.unwrap().to_rfc3339(),
            preclosed.recorded_at.to_rfc3339(),
        ])],
        "rollback must restore the assertion's indexed temporal scalars, not only props_json"
    );
    assert_eq!(
        s.get_memory(&existing.id).await.unwrap().unwrap().title,
        existing.title
    );
    assert!(s.get_memory(&created.id).await.unwrap().is_none());
    assert_eq!(
        s.memories_sharing_attributes(&["before-cycle".into()], &[], 10)
            .await
            .unwrap()
            .iter()
            .map(|memory| memory.id)
            .collect::<Vec<_>>(),
        [existing.id]
    );
    for rolled_back_tag in ["during-cycle", "created-during-cycle"] {
        assert!(
            s.memories_sharing_attributes(&[rolled_back_tag.into()], &[], 10)
                .await
                .unwrap()
                .is_empty(),
            "rollback must remove the {rolled_back_tag} posting in the fenced transaction"
        );
    }
    let mut relationships = s.stream_all_relationships().await;
    let mut by_id = std::collections::HashMap::new();
    while let Some(row) = relationships.next().await {
        let relationship = row.unwrap();
        by_id.insert(relationship.id, relationship);
    }
    assert_eq!(
        by_id[&preclosed_edge.id].valid_until,
        preclosed_edge.valid_until
    );
    assert_eq!(
        by_id[&existing_edge.id].properties.evidence_count,
        existing_edge.properties.evidence_count
    );
    assert!(!by_id.contains_key(&created_edge.id));
    let state = s
        .get_state_at(Utc::now() + chrono::Duration::seconds(1))
        .await
        .unwrap();
    assert_eq!(state.memory_count, 2, "only existing and target are live");
    assert_eq!(
        state.relationship_count, 2,
        "only existing edge and its required inverse are live"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn fenced_restore_preserves_live_concurrent_versions() {
    if falkor_url().is_none() {
        eprintln!("skipping fenced_restore_preserves_live_concurrent_versions: FALKOR_URL not set");
        return;
    }
    use futures::StreamExt;
    let s = falkor("conditional_restore").await;
    let original = mem(30);
    let target = mem(31);
    let original_edge = rel(original.id, target.id);
    s.upsert_batch(
        &[original.clone(), target.clone()],
        &[original_edge.clone()],
    )
    .await
    .unwrap();
    let lease = s
        .acquire_lease(
            &LeaseKey::Dreams {
                org: "org".into(),
                region: "*:*".into(),
            },
            std::time::Duration::from_secs(60),
        )
        .await
        .unwrap();
    let mut cycle_memory = original.clone();
    cycle_memory.title = "cycle".into();
    let mut cycle_edge = original_edge.clone();
    cycle_edge.properties.evidence_count = 2;
    let mut cycle_commit = s
        .upsert_batch_fenced(&[cycle_memory], &[cycle_edge], &lease)
        .await
        .unwrap();

    let mut concurrent_memory = original.clone();
    concurrent_memory.title = "concurrent".into();
    let mut concurrent_edge = original_edge.clone();
    concurrent_edge.properties.evidence_count = 99;
    s.upsert_batch(&[concurrent_memory], &[concurrent_edge])
        .await
        .unwrap();
    // Model a still-running pre-history node: its current-row overwrite has a
    // valid LSN but no matching assertion row. The next new-node write must
    // preserve that outgoing current value atomically before replacing it.
    s.query_cypher(&CypherQuery {
        template_id: "integration_remove_current_memory_assertion",
        params: serde_json::json!({ "id": hex(&original.id.0) }),
        read_only: false,
        deadline: Utc::now() + chrono::Duration::seconds(5),
    })
    .await
    .unwrap();
    s.query_cypher(&CypherQuery {
        template_id: "integration_remove_current_relationship_assertion",
        params: serde_json::json!({ "rel_id": hex(&original_edge.id.0) }),
        read_only: false,
        deadline: Utc::now() + chrono::Duration::seconds(5),
    })
    .await
    .unwrap();
    let mut later_cycle_memory = original.clone();
    later_cycle_memory.title = "later-cycle".into();
    let mut later_cycle_edge = original_edge.clone();
    later_cycle_edge.properties.evidence_count = 3;
    let later_commit = s
        .upsert_batch_fenced(&[later_cycle_memory], &[later_cycle_edge], &lease)
        .await
        .unwrap();
    for (id, lsns) in later_commit.memory_lsns {
        cycle_commit.memory_lsns.entry(id).or_default().extend(lsns);
    }
    for (id, lsns) in later_commit.relationship_lsns {
        cycle_commit
            .relationship_lsns
            .entry(id)
            .or_default()
            .extend(lsns);
    }
    s.restore_fenced(
        &FencedRestore {
            memories: vec![original.clone()],
            relationships: vec![original_edge.clone()],
            owned_memory_lsns: cycle_commit.memory_lsns,
            owned_relationship_lsns: cycle_commit.relationship_lsns,
            ..Default::default()
        },
        &lease,
    )
    .await
    .unwrap();

    assert_eq!(
        s.get_memory(&original.id).await.unwrap().unwrap().title,
        "concurrent"
    );
    let mut relationships = s.stream_all_relationships().await;
    let mut found = None;
    while let Some(row) = relationships.next().await {
        let relationship = row.unwrap();
        if relationship.id == original_edge.id {
            found = Some(relationship);
        }
    }
    assert_eq!(found.unwrap().properties.evidence_count, 99);
}

async fn lease_for(
    s: &FalkorStorage,
    tag: &str,
    ttl: std::time::Duration,
) -> exocortex_storage::OwnerLease {
    s.acquire_lease(
        &LeaseKey::Dreams {
            org: "org".into(),
            region: tag.into(),
        },
        ttl,
    )
    .await
    .unwrap()
}

/// A graph whose cycle strengthened two hundred edges under a lease, with
/// the preimages and owned versions a rollback needs.
async fn strengthened_graph(
    tag: &str,
    ttl: std::time::Duration,
) -> (
    Arc<FalkorStorage>,
    Vec<Relationship>,
    FencedRestore,
    exocortex_storage::OwnerLease,
) {
    let url = falkor_url().expect("FALKOR_URL set (checked by the itest gate)");
    let s = Arc::new(
        falkor_on_graph(
            &url,
            &format!("fencing_live_{tag}_{}", std::process::id()),
            "fence-node",
        )
        .await,
    );
    const ROWS: usize = 200;
    let ontology = exocortex_kernel::Ontology::from_packs(vec![pack_def()]).unwrap();
    let target_memory = mem(250);
    let target = target_memory.id;
    let mut seed_memories: Vec<Memory> = (0..ROWS).map(|index| mem(index as u8)).collect();
    seed_memories.push(target_memory);
    let mut preimages: Vec<Relationship> = Vec::new();
    for endpoint in &seed_memories[..ROWS] {
        let edge = rel(endpoint.id, target);
        preimages.push(edge.clone());
        preimages.push(exocortex_kernel::materialize_inverse(&ontology, &edge).unwrap());
    }
    for chunk in seed_memories.chunks(25) {
        s.upsert_batch(chunk, &[]).await.unwrap();
    }
    for chunk in preimages.chunks(64) {
        s.upsert_batch(&[], chunk).await.unwrap();
    }
    let lease = lease_for(&s, tag, ttl).await;
    let changed: Vec<Relationship> = preimages
        .iter()
        .map(|edge| {
            let mut edge = edge.clone();
            edge.properties.evidence_count += 5;
            edge
        })
        .collect();
    let mut owned_relationship_lsns =
        std::collections::BTreeMap::<RelationshipId, std::collections::BTreeSet<u64>>::new();
    for chunk in changed.chunks(64) {
        let cycle = s.upsert_batch_fenced(&[], chunk, &lease).await.unwrap();
        owned_relationship_lsns.extend(cycle.relationship_lsns);
    }
    let restore = FencedRestore {
        relationships: preimages.clone(),
        owned_relationship_lsns,
        ..FencedRestore::default()
    };
    (s, preimages, restore, lease)
}

async fn rollback_in_a_task(
    s: Arc<FalkorStorage>,
    restore: &FencedRestore,
    lease: &exocortex_storage::OwnerLease,
) -> tokio::task::JoinHandle<Result<Vec<exocortex_storage::CommitRecord>, StorageError>> {
    let (restore, lease) = (restore.clone(), lease.clone());
    tokio::spawn(async move { s.restore_fenced(&restore, &lease).await })
}

/// R15: a rollback reserves its LSNs per piece. One block reserved for the
/// whole rollback was overtaken by any concurrent write's higher LSN, and
/// the ordering guard then dropped every later piece as a stale lease.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_between_rollback_pieces_does_not_reject_the_restore() {
    if falkor_url().is_none() {
        eprintln!("skipping a_write_between_rollback_pieces_does_not_reject_the_restore: FALKOR_URL not set");
        return;
    }
    let (s, preimages, restore, lease) =
        strengthened_graph("rollback_pieces", std::time::Duration::from_secs(60)).await;
    s.pause_restore_after_piece_for_testing(1);
    let rollback = rollback_in_a_task(s.clone(), &restore, &lease).await;
    wait_for_the_first_paused_piece(&s).await;
    s.upsert_batch(&[mem(251)], &[])
        .await
        .expect("a concurrent write commits a higher LSN");
    s.release_paused_restore_piece_for_testing();
    rollback
        .await
        .unwrap()
        .expect("a write between two pieces does not reject the rollback");

    let ids: Vec<RelationshipId> = preimages.iter().map(|edge| edge.id).collect();
    let restored = s.get_relationships(&ids).await.unwrap();
    assert_eq!(restored.len(), preimages.len(), "every row is back");
    for edge in &restored {
        assert_eq!(edge.properties.evidence_count, 1, "at its preimage");
    }
}

/// A rollback piece checks the lease against its own time, not the time the
/// rollback started: a lease that expires between pieces rejects the rest.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_piece_after_lease_expiry_is_rejected() {
    if falkor_url().is_none() {
        eprintln!("skipping a_rollback_piece_after_lease_expiry_is_rejected: FALKOR_URL not set");
        return;
    }
    let (s, _preimages, restore, lease) =
        strengthened_graph("rollback_lease_clock", std::time::Duration::from_secs(20)).await;
    s.pause_restore_after_piece_for_testing(1);
    let rollback = rollback_in_a_task(s.clone(), &restore, &lease).await;
    wait_for_the_first_paused_piece(&s).await;
    let left = (lease.expires_at - Utc::now())
        .to_std()
        .expect("the lease is still live after one piece");
    tokio::time::sleep(left + std::time::Duration::from_millis(300)).await;
    s.release_paused_restore_piece_for_testing();
    let error = rollback
        .await
        .unwrap()
        .expect_err("a piece after the lease expired is rejected");
    assert!(
        matches!(error, StorageError::FencedWriteRejected { .. }),
        "as a stale lease, got {error:?}"
    );
}

/// A rollback piece is cut by the body budget: forty memory restores land
/// four bodies apart, sixteen to a piece.
#[tokio::test(flavor = "multi_thread")]
async fn rollback_pieces_weigh_memory_rows_at_the_body_budget() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping rollback_pieces_weigh_memory_rows_at_the_body_budget: FALKOR_URL not set"
        );
        return;
    }
    let url = falkor_url().expect("FALKOR_URL set (checked by the itest gate)");
    let s = Arc::new(
        falkor_on_graph(
            &url,
            &format!("fencing_live_rollback_weight_{}", std::process::id()),
            "fence-node",
        )
        .await,
    );
    const ROWS: usize = 40;
    const PER_PIECE: usize = CHUNKED_COMMIT_ROWS / (MEMORY_ROW_BODIES + 1);
    let preimages: Vec<Memory> = (0..ROWS).map(|index| mem(index as u8)).collect();
    for chunk in preimages.chunks(21) {
        s.upsert_batch(chunk, &[]).await.unwrap();
    }
    let lease = lease_for(&s, "rollback-weight", std::time::Duration::from_secs(60)).await;
    let changed: Vec<Memory> = preimages
        .iter()
        .map(|memory| {
            let mut memory = memory.clone();
            memory.recorded_at += chrono::Duration::hours(1);
            memory
        })
        .collect();
    let cycle = s.upsert_batch_fenced(&changed, &[], &lease).await.unwrap();
    let restore = FencedRestore {
        memories: preimages.clone(),
        owned_memory_lsns: cycle.memory_lsns,
        ..FencedRestore::default()
    };

    s.pause_restore_after_piece_for_testing(1);
    let rollback = rollback_in_a_task(s.clone(), &restore, &lease).await;
    wait_for_the_first_paused_piece(&s).await;
    for (index, memory) in preimages.iter().enumerate() {
        let stored = s.get_memory(&memory.id).await.unwrap().unwrap();
        assert_eq!(
            stored.recorded_at == memory.recorded_at,
            index < PER_PIECE,
            "after one piece only its {PER_PIECE} rows are restored"
        );
    }
    s.release_paused_restore_piece_for_testing();
    rollback.await.unwrap().unwrap();
    for memory in &preimages {
        let stored = s.get_memory(&memory.id).await.unwrap().unwrap();
        assert_eq!(stored.recorded_at, memory.recorded_at, "every row restored");
    }
}

// ---- D95: an ordering loss is named and retried, never a stale lease ----

/// A graph with a sixty-second Dreams lease the caller holds. The lease
/// scales like every wall-clock bound (R18-9): the pause waits scale too,
/// and four of them used to be able to outlive a fixed lease under
/// `EXOCORTEX_TIMING_MULTIPLIER=2`, failing the exhausted test as if D95
/// regressed.
async fn ordering_graph(tag: &str) -> (Arc<FalkorStorage>, exocortex_storage::OwnerLease) {
    let url = falkor_url().expect("FALKOR_URL set (checked by the itest gate)");
    let s = Arc::new(
        falkor_on_graph(
            &url,
            &format!("fencing_live_{tag}_{}", std::process::id()),
            "fence-node",
        )
        .await,
    );
    let lease = lease_for(&s, tag, scaled(std::time::Duration::from_secs(60))).await;
    (s, lease)
}

fn journaled_write(
    s: Arc<FalkorStorage>,
    memories: Vec<Memory>,
    prepared: FencedRestore,
    cycle_id: &'static str,
    lease: exocortex_storage::OwnerLease,
) -> tokio::task::JoinHandle<Result<FencedBatchCommit, StorageError>> {
    tokio::spawn(async move {
        s.upsert_batch_fenced_journaled(&memories, &[], &prepared, cycle_id, &lease)
            .await
    })
}

/// Wait for the armed write to reserve its LSNs, or name the load.
async fn wait_for_paused_reservation(s: &FalkorStorage) {
    tokio::time::timeout(
        scaled(std::time::Duration::from_secs(10)),
        s.wait_for_paused_lsn_for_testing(),
    )
    .await
    .unwrap_or_else(|elapsed| {
        panic!(
            "the armed write reserves its LSNs before its query: {elapsed:?}; load averages {}",
            load_averages()
        )
    });
}

async fn one_count(s: &FalkorStorage, template_id: &'static str, params: serde_json::Value) -> u64 {
    s.query_cypher(&CypherQuery {
        template_id,
        params,
        read_only: true,
        deadline: Utc::now() + chrono::Duration::seconds(5),
    })
    .await
    .unwrap()
    .rows
    .first()
    .and_then(|row| row.get(0))
    .and_then(serde_json::Value::as_u64)
    .unwrap_or_else(|| panic!("{template_id} answers one count"))
}

async fn journal_fragment_count(s: &FalkorStorage, key: &LeaseKey) -> u64 {
    one_count(
        s,
        "integration_cycle_journal_fragments",
        serde_json::json!({ "lease_key": serde_json::to_string(key).unwrap() }),
    )
    .await
}

async fn assertion_count(s: &FalkorStorage, id: &MemoryId) -> u64 {
    one_count(
        s,
        "integration_memory_assertion_count",
        serde_json::json!({ "id": hex(&id.0) }),
    )
    .await
}

/// D95: a concurrent write that commits between a Dreams write's LSN
/// reservation and its query makes the ordering guard refuse that write.
/// The lease is current throughout, so the write re-reserves its LSNs and
/// commits on its retry. It used to be rejected as a stale lease, which
/// failed the whole cycle.
#[tokio::test(flavor = "multi_thread")]
async fn a_dreams_write_that_lost_commit_ordering_is_retried_under_its_lease() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_dreams_write_that_lost_commit_ordering_is_retried_under_its_lease: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("ordering_retry").await;
    let probe = mem(92);
    let prepared = FencedRestore {
        created_memories: vec![probe.clone()],
        ..FencedRestore::default()
    };

    s.pause_next_lsn_for_testing();
    let paused = journaled_write(
        s.clone(),
        vec![probe.clone()],
        prepared,
        "ordering-cycle",
        lease.clone(),
    );
    wait_for_paused_reservation(&s).await;
    let rival = s.upsert_batch(&[mem(93)], &[]).await.expect(
        "a concurrent write commits a higher LSN while the Dreams write holds its reservation",
    );
    s.release_paused_lsn_for_testing();

    let committed = paused
        .await
        .expect("the paused write joins")
        .expect("a write that lost ordering under a current lease commits on its retry");
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        1,
        "the ordering guard refused exactly the first attempt"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        3,
        "the refused attempt, its one retry, and the rival's own batch (R18-5)"
    );
    let lsn = committed.records[0].lsn;
    assert!(lsn > rival[0].lsn, "the retry re-reserved a later LSN");
    // The lease was current through the refusal: its holder still renews it.
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");
    // Exactly what the one committed attempt wrote landed.
    let stored = s
        .get_memory(&probe.id)
        .await
        .unwrap()
        .expect("the retried write landed");
    assert_eq!(stored.lsn.value, lsn);
    assert_eq!(
        assertion_count(&s, &probe.id).await,
        1,
        "one row from one commit"
    );
    let journal = s
        .get_active_cycle_journal(&lease.key)
        .await
        .unwrap()
        .expect("the journal is durable");
    assert_eq!(journal.cycle_id.as_str(), "ordering-cycle");
    assert_eq!(journal.lease_epoch, lease.epoch);
    assert!(
        journal.restore.owned_memory_lsns[&probe.id].contains(&lsn),
        "the journal names the committed attempt's LSN"
    );
    assert_eq!(
        journal_fragment_count(&s, &lease.key).await,
        1,
        "the refused attempt left no fragment"
    );
    s.restore_fenced(&journal.restore, &lease).await.unwrap();
    s.complete_cycle_journal_fenced("ordering-cycle", &lease)
        .await
        .unwrap();
    s.release_lease(lease).await.unwrap();
}

/// D95: the retry is bounded. When every attempt is overtaken the write
/// gives up with the ordering error — still never a stale lease — and
/// nothing from any attempt landed.
#[tokio::test(flavor = "multi_thread")]
async fn an_exhausted_ordering_retry_answers_the_ordering_error_not_a_stale_lease() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping an_exhausted_ordering_retry_answers_the_ordering_error_not_a_stale_lease: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("ordering_exhausted").await;
    let probe = mem(94);
    let prepared = FencedRestore {
        created_memories: vec![probe.clone()],
        ..FencedRestore::default()
    };
    s.pause_next_lsn_for_testing();
    let paused = journaled_write(
        s.clone(),
        vec![probe.clone()],
        prepared.clone(),
        "exhausted-cycle",
        lease.clone(),
    );
    // Four literal rivals and three literal retries (R18-8): derived from
    // the constant, this passed whatever the constant said.
    for overtaken in 0..4 {
        wait_for_paused_reservation(&s).await;
        s.upsert_batch(&[mem(90 + overtaken as u8)], &[])
            .await
            .expect("a concurrent write takes the ordering");
        if overtaken + 1 < 4 {
            // Arm the next pause before releasing, so the retry's own
            // reservation pauses too.
            s.pause_next_lsn_for_testing();
        }
        s.release_paused_lsn_for_testing();
    }
    let error = paused
        .await
        .expect("the paused write joins")
        .expect_err("a write overtaken on every attempt gives up");
    assert!(
        matches!(
            &error,
            StorageError::Backend(detail) if detail.contains("lost graph commit ordering")
        ),
        "the ordering guard is named, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        3,
        "every attempt but the last was retried"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        8,
        "four attempts of the write and four rival batches (R18-5)"
    );
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");
    assert!(
        s.get_memory(&probe.id).await.unwrap().is_none(),
        "no attempt committed"
    );
    assert_eq!(assertion_count(&s, &probe.id).await, 0);
    assert!(s
        .get_active_cycle_journal(&lease.key)
        .await
        .unwrap()
        .is_none());
    assert_eq!(journal_fragment_count(&s, &lease.key).await, 0);
    // With the store quiet again, the same write commits under the same lease.
    s.upsert_batch_fenced_journaled(&[probe.clone()], &[], &prepared, "exhausted-cycle", &lease)
        .await
        .expect("the next write commits");
    let journal = s
        .get_active_cycle_journal(&lease.key)
        .await
        .unwrap()
        .expect("the journal is durable");
    s.restore_fenced(&journal.restore, &lease).await.unwrap();
    s.complete_cycle_journal_fenced("exhausted-cycle", &lease)
        .await
        .unwrap();
    s.release_lease(lease).await.unwrap();
}

/// D95: the lease is asked before the ordering guard. A write under a lease
/// that lost its epoch is rejected as a stale lease even when it also lost
/// ordering, and is never retried.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_lease_is_never_retried_for_a_lost_ordering() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_stale_lease_is_never_retried_for_a_lost_ordering: FALKOR_URL not set"
        );
        return;
    }
    let (s, stale) = ordering_graph("ordering_stale").await;
    // Re-election: release, then a new epoch acquires.
    s.release_lease(stale.clone()).await.unwrap();
    let current = s
        .acquire_lease(&stale.key, std::time::Duration::from_secs(60))
        .await
        .unwrap();
    assert!(current.epoch > stale.epoch);
    let probe = mem(97);
    let prepared = FencedRestore {
        created_memories: vec![probe.clone()],
        ..FencedRestore::default()
    };

    s.pause_next_lsn_for_testing();
    let paused = journaled_write(
        s.clone(),
        vec![probe.clone()],
        prepared,
        "stale-cycle",
        stale.clone(),
    );
    wait_for_paused_reservation(&s).await;
    s.upsert_batch(&[mem(98)], &[])
        .await
        .expect("the stale write loses ordering as well");
    s.release_paused_lsn_for_testing();

    let error = paused
        .await
        .expect("the paused write joins")
        .expect_err("a stale lease is rejected");
    assert!(
        matches!(
            error,
            StorageError::FencedWriteRejected { lease_epoch } if lease_epoch == stale.epoch
        ),
        "a stale lease stays a fencing rejection, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "a stale lease is never retried"
    );
    // R18-5: counted per attempt, whatever the verdict — the retry counter
    // above only moves on the ordering branch, so a retried stale verdict
    // never showed in it. The rival's own unfenced batch counts too.
    assert_eq!(
        s.take_write_attempts_for_testing(),
        2,
        "the stale write was sent exactly once (and the rival's batch once)"
    );
    assert!(s.get_memory(&probe.id).await.unwrap().is_none());
    s.release_lease(current).await.unwrap();
}

/// D95: the rollback's pieces get the same treatment. A write between a
/// piece's reservation and its query used to reject the whole rollback as a
/// stale lease; the piece now re-reserves and the rollback completes.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_piece_that_lost_commit_ordering_is_retried() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_rollback_piece_that_lost_commit_ordering_is_retried: FALKOR_URL not set"
        );
        return;
    }
    let (s, preimages, restore, lease) =
        strengthened_graph("rollback_ordering", std::time::Duration::from_secs(60)).await;
    let ids: Vec<RelationshipId> = preimages.iter().map(|edge| edge.id).collect();
    // R18-7: the restore is read from the store, not from the returned
    // bookkeeping, which cannot tell a landed restore from an empty one.
    // Before it, every row carries two relationship assertions — the
    // seed's and the cycle's owned change — and the current edge is the
    // cycle's version.
    let before = relationship_assertion_counts(&s, &ids).await;
    assert!(
        before.iter().all(|&count| count == 2),
        "the seed and the cycle's change: {before:?}"
    );
    s.pause_next_lsn_for_testing();
    let rollback = rollback_in_a_task(s.clone(), &restore, &lease).await;
    wait_for_paused_reservation(&s).await;
    s.upsert_batch(&[mem(252)], &[])
        .await
        .expect("a concurrent write takes the ordering");
    s.release_paused_lsn_for_testing();

    let records = rollback
        .await
        .unwrap()
        .expect("a piece that lost ordering is retried, not rejected");
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        1,
        "the first piece alone was refused"
    );
    assert_eq!(records.len(), preimages.len(), "a record for every row");
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");
    let restored = s.get_relationships(&ids).await.unwrap();
    assert_eq!(restored.len(), preimages.len());
    for edge in &restored {
        assert_eq!(edge.properties.evidence_count, 1, "at its preimage");
    }
    // The restore purges the cycle's owned assertion from every row and
    // leaves exactly the preimage's — one assertion per id, where there
    // were two.
    let after = relationship_assertion_counts(&s, &ids).await;
    assert!(
        after.iter().all(|&count| count == 1),
        "every row restored: the assertion counts went {before:?} -> {after:?}"
    );
}

/// R18-7: the relationship-assertion count per id, read from the store.
async fn relationship_assertion_counts(s: &FalkorStorage, ids: &[RelationshipId]) -> Vec<u64> {
    let mut counts = Vec::with_capacity(ids.len());
    for id in ids {
        counts.push(
            one_count(
                s,
                "integration_relationship_assertion_count",
                serde_json::json!({ "id": hex(&id.0) }),
            )
            .await,
        );
    }
    counts
}

/// D95: the journal writes carry no ordering guard, so under a current lease
/// an empty result is the journal's own guard. It is named too, not
/// reported as a stale lease.
#[tokio::test(flavor = "multi_thread")]
async fn a_current_lease_is_not_reported_stale_when_the_journal_guard_refuses() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_current_lease_is_not_reported_stale_when_the_journal_guard_refuses: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("journal_guard").await;
    let error = s
        .complete_cycle_journal_fenced("never-journaled", &lease)
        .await
        .expect_err("no cycle journaled anything under this lease");
    assert!(
        matches!(
            &error,
            StorageError::Backend(detail) if detail.contains("journal is not active")
        ),
        "the journal guard is named, got {error:?}"
    );

    // Another cycle's journal is active for this region: settling a new
    // cycle is refused by the journal, while the lease is current.
    let probe = mem(99);
    let prepared = FencedRestore {
        created_memories: vec![probe.clone()],
        ..FencedRestore::default()
    };
    s.upsert_batch_fenced_journaled(
        &[probe.clone()],
        &[],
        &prepared,
        "journal-guard-cycle",
        &lease,
    )
    .await
    .unwrap();
    let record = DiscoveryRecord {
        discovery_id: "journal-guard-discovery".into(),
        region: RegionKey {
            org: "org".into(),
            project: "journal".into(),
            memory_type: 3,
        },
        from: MemoryId([0x41; 16]),
        to: MemoryId([0x42; 16]),
        discovery_type: "transitive".into(),
        quality: 0.6,
        via_types: [1, 2],
        discovery_cycle_id: "a-new-cycle".into(),
        discovered_at: Utc::now(),
    };
    let error = s
        .settle_dreams_cycle_fenced("a-new-cycle", std::slice::from_ref(&record), &lease)
        .await
        .expect_err("a settlement over another cycle's active journal is refused");
    assert!(
        matches!(
            &error,
            StorageError::Backend(detail) if detail.contains("another cycle's journal is still active")
        ),
        "the journal guard is named, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "a journal refusal is deterministic and is not retried"
    );
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");
    // Recovery runs first on every acquisition; once it has, the
    // settlement commits under the same lease.
    let journal = s
        .get_active_cycle_journal(&lease.key)
        .await
        .unwrap()
        .expect("the old cycle's journal is still active");
    assert_eq!(journal.cycle_id.as_str(), "journal-guard-cycle");
    s.restore_fenced(&journal.restore, &lease).await.unwrap();
    s.complete_cycle_journal_fenced("journal-guard-cycle", &lease)
        .await
        .unwrap();
    s.settle_dreams_cycle_fenced("a-new-cycle", std::slice::from_ref(&record), &lease)
        .await
        .unwrap();
    s.release_lease(lease).await.unwrap();
}

// ---- D99: a journaled batch refused by its journal guard writes nothing ----

/// D99: the text a journaled batch answers when the region's journal is
/// active under another cycle.
const JOURNAL_GUARD_REJECTED: &str =
    "atomic batch rejected: the region's journal is active under another cycle; nothing committed";

/// D99: under a held lease whose region carries cycle A's Active journal, a
/// batch journaled for cycle B is refused by the journal guard — and
/// nothing of it lands. The guard used to be the fragment write's own
/// WHERE clause, composed after the row parts; the store kept the rows the
/// earlier clauses had written and landed no fragment, so the batch was
/// durable, unjournaled, and believed refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_journaled_batch_refused_by_the_journal_guard_writes_nothing() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_journaled_batch_refused_by_the_journal_guard_writes_nothing: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("journal_fragment_guard").await;
    let ontology = exocortex_kernel::Ontology::from_packs(vec![pack_def()]).unwrap();
    // Cycle A journals one row and stays Active under the lease.
    let a_probe = mem(71);
    let a_prepared = FencedRestore {
        created_memories: vec![a_probe.clone()],
        ..FencedRestore::default()
    };
    s.upsert_batch_fenced_journaled(&[a_probe.clone()], &[], &a_prepared, "cycle-a", &lease)
        .await
        .unwrap();
    let journal_a = s
        .get_active_cycle_journal(&lease.key)
        .await
        .unwrap()
        .expect("cycle A's journal is active");
    assert_eq!(journal_a.cycle_id.as_str(), "cycle-a");
    let fragments_before = journal_fragment_count(&s, &lease.key).await;
    assert_eq!(fragments_before, 1, "cycle A's one fragment");

    // Cycle B's batch: one memory and one edge to an endpoint that exists
    // (the edge's inverse companion rides along, R-T4).
    let anchor = mem(72);
    s.upsert_batch(&[anchor.clone()], &[]).await.unwrap();
    let b_probe = mem(73);
    let b_edge = rel(b_probe.id, anchor.id);
    let b_inverse = exocortex_kernel::materialize_inverse(&ontology, &b_edge)
        .expect("SOLVES carries an inverse companion");
    let b_ids = [b_edge.id, b_inverse.id];
    let b_prepared = FencedRestore {
        created_memories: vec![b_probe.clone()],
        ..FencedRestore::default()
    };
    s.take_ordering_retries_for_testing();
    s.take_write_attempts_for_testing();

    let error = s
        .upsert_batch_fenced_journaled(
            &[b_probe.clone()],
            &[b_edge.clone()],
            &b_prepared,
            "cycle-b",
            &lease,
        )
        .await
        .expect_err("a batch under another cycle's Active journal is refused");

    // Nothing of the batch landed: no row, no assertion, no edge.
    assert!(
        s.get_memory(&b_probe.id).await.unwrap().is_none(),
        "the refused batch's memory row landed"
    );
    assert_eq!(
        assertion_count(&s, &b_probe.id).await,
        0,
        "no memory assertion"
    );
    assert!(
        s.get_relationships(&b_ids).await.unwrap().is_empty(),
        "no relationship row"
    );
    assert_eq!(
        relationship_assertion_counts(&s, &b_ids).await,
        [0, 0],
        "no relationship assertion"
    );
    // No fragment of cycle B's landed: the lease still carries cycle A's.
    assert_eq!(
        journal_fragment_count(&s, &lease.key).await,
        fragments_before,
        "no fragment of the refused batch landed"
    );
    let journal_after = s
        .get_active_cycle_journal(&lease.key)
        .await
        .unwrap()
        .expect("cycle A's journal is still the active one");
    assert_eq!(journal_after.cycle_id.as_str(), "cycle-a");
    assert!(!journal_after
        .restore
        .owned_memory_lsns
        .contains_key(&b_probe.id));
    assert!(!journal_after
        .restore
        .owned_relationship_lsns
        .contains_key(&b_edge.id));
    // The refusal is the journal guard's own, not a stale lease, and the
    // batch was sent exactly once.
    assert!(
        matches!(&error, StorageError::Backend(detail) if detail == JOURNAL_GUARD_REJECTED),
        "the journal guard is named and a current lease is not reported stale, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "a journal refusal is deterministic and is not retried"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        1,
        "the refused batch was sent exactly once (R18-5)"
    );
    // The premise the verdict rests on: the ordering guard passed and left
    // the watermark at the batch's own last LSN.
    assert_eq!(
        s.graph_committed_lsn_for_testing().await.unwrap(),
        s.last_reserved_lsn_for_testing(),
        "a passed ordering guard leaves the watermark at the batch's own last LSN"
    );
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");

    // The happy path is unchanged: once cycle A completes, the same batch
    // under its own cycle writes its rows and its fragment.
    s.restore_fenced(&journal_after.restore, &lease)
        .await
        .unwrap();
    s.complete_cycle_journal_fenced("cycle-a", &lease)
        .await
        .unwrap();
    let committed = s
        .upsert_batch_fenced_journaled(
            &[b_probe.clone()],
            &[b_edge.clone()],
            &b_prepared,
            "cycle-b",
            &lease,
        )
        .await
        .expect("a batch under the region's own journal commits");
    let stored = s
        .get_memory(&b_probe.id)
        .await
        .unwrap()
        .expect("its memory row landed");
    assert_eq!(stored.lsn.value, committed.records[0].lsn);
    assert_eq!(
        assertion_count(&s, &b_probe.id).await,
        1,
        "one row from one commit"
    );
    assert_eq!(
        s.get_relationships(&b_ids).await.unwrap().len(),
        2,
        "its edge and the companion landed"
    );
    let journal_b = s
        .get_active_cycle_journal(&lease.key)
        .await
        .unwrap()
        .expect("cycle B's journal is active");
    assert_eq!(journal_b.cycle_id.as_str(), "cycle-b");
    assert!(
        journal_b.restore.owned_memory_lsns[&b_probe.id].contains(&committed.records[0].lsn),
        "the fragment names the committed attempt's LSN"
    );
    assert_eq!(
        journal_fragment_count(&s, &lease.key).await,
        1,
        "its fragment landed, and cycle A's went with its completion"
    );
    s.restore_fenced(&journal_b.restore, &lease).await.unwrap();
    s.complete_cycle_journal_fenced("cycle-b", &lease)
        .await
        .unwrap();
    s.release_lease(lease).await.unwrap();
}

/// D99: the journal guard's twin names the journal only when the journal
/// is another cycle's. A journaled batch with a missing endpoint, under no
/// journal at all, keeps the endpoint text the unfenced batch answers, and
/// lands nothing — no row and no journal.
#[tokio::test(flavor = "multi_thread")]
async fn a_journaled_batch_refused_by_its_endpoint_guard_keeps_the_endpoint_text() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_journaled_batch_refused_by_its_endpoint_guard_keeps_the_endpoint_text: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("journal_guard_endpoint").await;
    let staged = mem(74);
    let missing = MemoryId::new_v7();
    let prepared = FencedRestore {
        created_memories: vec![staged.clone()],
        ..FencedRestore::default()
    };
    let error = s
        .upsert_batch_fenced_journaled(
            &[staged.clone()],
            &[rel(staged.id, missing)],
            &prepared,
            "endpoint-cycle",
            &lease,
        )
        .await
        .expect_err("a relationship to a missing endpoint refuses the journaled batch");
    assert!(
        matches!(&error, StorageError::Backend(detail) if detail == BATCH_ROW_GUARD_REJECTED),
        "the endpoint guard is named, not the journal, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "a row guard's refusal is never retried"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        1,
        "the refused batch was sent exactly once (R18-5)"
    );
    assert!(
        s.get_memory(&staged.id).await.unwrap().is_none(),
        "nothing from the refused batch landed"
    );
    assert_eq!(assertion_count(&s, &staged.id).await, 0);
    assert!(
        s.get_active_cycle_journal(&lease.key)
            .await
            .unwrap()
            .is_none(),
        "the refused batch created no journal"
    );
    assert_eq!(journal_fragment_count(&s, &lease.key).await, 0);
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");
    s.release_lease(lease).await.unwrap();
}

/// R19: the twin names the journal only when the journal is another
/// cycle's. Under the batch's own Active journal a journaled batch with a
/// missing endpoint keeps the endpoint text, and lands nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_journaled_batch_refused_by_its_endpoint_guard_keeps_the_endpoint_text_under_its_own_journal(
) {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_journaled_batch_refused_by_its_endpoint_guard_keeps_the_endpoint_text_under_its_own_journal: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("journal_twin_own_journal").await;
    // The batch's own cycle journals one row and stays Active under the
    // lease: a journal exists under the lease, and it is this cycle's.
    let journaled = mem(75);
    let prepared = FencedRestore {
        created_memories: vec![journaled.clone()],
        ..FencedRestore::default()
    };
    s.upsert_batch_fenced_journaled(&[journaled.clone()], &[], &prepared, "cycle-b", &lease)
        .await
        .unwrap();
    let fragments_before = journal_fragment_count(&s, &lease.key).await;
    let staged = mem(76);
    let missing = MemoryId::new_v7();
    s.take_ordering_retries_for_testing();
    s.take_write_attempts_for_testing();
    let refused = FencedRestore {
        created_memories: vec![staged.clone()],
        ..FencedRestore::default()
    };
    let error = s
        .upsert_batch_fenced_journaled(
            &[staged.clone()],
            &[rel(staged.id, missing)],
            &refused,
            "cycle-b",
            &lease,
        )
        .await
        .expect_err("a relationship to a missing endpoint refuses the journaled batch");
    assert!(
        matches!(&error, StorageError::Backend(detail) if detail == BATCH_ROW_GUARD_REJECTED),
        "the endpoint guard is named under the batch's own journal, not the journal, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "a row guard's refusal is never retried"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        1,
        "the refused batch was sent exactly once"
    );
    assert!(
        s.get_memory(&staged.id).await.unwrap().is_none(),
        "nothing from the refused batch landed"
    );
    assert_eq!(assertion_count(&s, &staged.id).await, 0);
    assert_eq!(
        journal_fragment_count(&s, &lease.key).await,
        fragments_before,
        "the refused batch added no fragment"
    );
    s.release_lease(lease).await.unwrap();
}

// ---- R18-1: a row guard's refusal is named, never retried as an ordering loss ----

/// The text the unfenced batch has always answered for a missing endpoint.
const BATCH_ROW_GUARD_REJECTED: &str = "atomic batch rejected: relationship endpoint missing";

/// R18-1: the ordering guard runs before the row guards and, when it
/// passes, advances the watermark to the batch's own LSN. A refusal by the
/// endpoint guard therefore reads "watermark at my LSN" too, and D95 read
/// that as an ordering loss: the batch was re-reserved three times and
/// answered `mutation LSN N lost graph commit ordering` instead of the
/// endpoint text.
#[tokio::test(flavor = "multi_thread")]
async fn an_unfenced_batch_refused_by_a_row_guard_is_not_retried_as_an_ordering_loss() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping an_unfenced_batch_refused_by_a_row_guard_is_not_retried_as_an_ordering_loss: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("row_guard_unfenced").await;
    let staged = mem(80);
    let missing = MemoryId::new_v7();
    let error = s
        .upsert_batch(&[staged.clone()], &[rel(staged.id, missing)])
        .await
        .expect_err("a relationship to a missing endpoint refuses the batch");
    assert!(
        matches!(&error, StorageError::Backend(detail) if detail == BATCH_ROW_GUARD_REJECTED),
        "the endpoint guard is named, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "a row guard's refusal is never retried"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        1,
        "the refused batch was sent exactly once (R18-5)"
    );
    assert!(
        s.get_memory(&staged.id).await.unwrap().is_none(),
        "nothing from the refused batch landed"
    );
    assert_eq!(assertion_count(&s, &staged.id).await, 0);
    s.release_lease(lease).await.unwrap();
}

/// R18-1: the same batch fenced under a current lease answers the same
/// row-guard text — no retry, not `FencedWriteRejected` — and the store
/// shows the premise the verdict rests on: the passed ordering guard left
/// the watermark equal to the batch's reserved LSN, not above it.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_batch_refused_by_a_row_guard_under_a_current_lease_is_named_not_retried() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_fenced_batch_refused_by_a_row_guard_under_a_current_lease_is_named_not_retried: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("row_guard_fenced").await;
    let staged = mem(81);
    let missing = MemoryId::new_v7();
    let error = s
        .upsert_batch_fenced(&[staged.clone()], &[rel(staged.id, missing)], &lease)
        .await
        .expect_err("a relationship to a missing endpoint refuses the fenced batch");
    assert!(
        matches!(&error, StorageError::Backend(detail) if detail == BATCH_ROW_GUARD_REJECTED),
        "the endpoint guard is named, not a stale lease, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "a row guard's refusal is never retried"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        1,
        "the refused batch was sent exactly once (R18-5)"
    );
    let watermark = s.graph_committed_lsn_for_testing().await.unwrap();
    assert_eq!(
        watermark,
        s.last_reserved_lsn_for_testing(),
        "a passed ordering guard leaves the watermark at the batch's own last LSN"
    );
    assert!(
        s.get_memory(&staged.id).await.unwrap().is_none(),
        "nothing from the refused batch landed"
    );
    assert_eq!(assertion_count(&s, &staged.id).await, 0);
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");
    s.release_lease(lease).await.unwrap();
}

/// R18-1: a fenced delete of an absent row is the delete's own row guard
/// refusing. It used to be retried as an ordering loss and answered
/// `mutation LSN N lost graph commit ordering`.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_delete_of_an_absent_row_is_named_not_retried() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_fenced_delete_of_an_absent_row_is_named_not_retried: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("row_guard_delete").await;
    let absent = MemoryId::new_v7();
    let error = s
        .delete_memory_fenced(&absent, &lease)
        .await
        .expect_err("an absent row refuses the delete");
    assert!(
        matches!(
            &error,
            StorageError::Backend(detail)
                if detail == "fenced delete rejected: the memory row is absent; nothing committed"
        ),
        "the absent-row guard is named, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "a row guard's refusal is never retried"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        1,
        "the refused delete was sent exactly once (R18-5)"
    );
    assert!(s.get_memory(&absent).await.unwrap().is_none());
    assert_eq!(assertion_count(&s, &absent).await, 0);
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");
    s.release_lease(lease).await.unwrap();
}

// ---- R18-6: the other retrying fenced writes, and the stale journal completion ----

/// R18-6: the fenced discovery write carries the ordering guard inline, so
/// a write that lands between its reservation and its query is re-reserved
/// and sent again under the current lease, and the discovery is durable.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_discovery_write_that_lost_commit_ordering_is_retried() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_fenced_discovery_write_that_lost_commit_ordering_is_retried: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("ordering_discovery").await;
    let record = DiscoveryRecord {
        discovery_id: "ordering-discovery".into(),
        region: RegionKey {
            org: "org".into(),
            project: "ordering".into(),
            memory_type: 3,
        },
        from: MemoryId([0x41; 16]),
        to: MemoryId([0x42; 16]),
        discovery_type: "transitive".into(),
        quality: 0.6,
        via_types: [1, 2],
        discovery_cycle_id: "ordering-cycle".into(),
        discovered_at: Utc::now(),
    };
    s.pause_next_lsn_for_testing();
    let writer = {
        let (s, lease, record) = (s.clone(), lease.clone(), record.clone());
        tokio::spawn(async move { s.store_discovery_fenced(&record, &lease).await })
    };
    wait_for_paused_reservation(&s).await;
    s.upsert_batch(&[mem(95)], &[])
        .await
        .expect("a concurrent write takes the ordering");
    s.release_paused_lsn_for_testing();

    writer
        .await
        .expect("the paused write joins")
        .expect("a fenced discovery write that lost ordering commits on its retry");
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        1,
        "the ordering guard refused exactly the first attempt"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        3,
        "the refused attempt, its one retry, and the rival's own batch"
    );
    assert_eq!(
        s.get_discovery("ordering-discovery").await.unwrap(),
        Some(record),
        "the discovery is durable exactly as proposed"
    );
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");
    s.release_lease(lease).await.unwrap();
}

/// R18-6: the fenced delete re-reserves and resends the delete when a
/// write lands between its reservation and its query, and the row is
/// tombstoned exactly once.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_delete_that_lost_commit_ordering_is_retried() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_fenced_delete_that_lost_commit_ordering_is_retried: FALKOR_URL not set"
        );
        return;
    }
    let (s, lease) = ordering_graph("ordering_delete").await;
    let victim = mem(96);
    s.upsert_batch(&[victim.clone()], &[]).await.unwrap();
    assert_eq!(assertion_count(&s, &victim.id).await, 1, "the seed version");
    s.pause_next_lsn_for_testing();
    let writer = {
        let (s, lease, id) = (s.clone(), lease.clone(), victim.id);
        tokio::spawn(async move { s.delete_memory_fenced(&id, &lease).await })
    };
    wait_for_paused_reservation(&s).await;
    s.upsert_batch(&[mem(97)], &[])
        .await
        .expect("a concurrent write takes the ordering");
    s.release_paused_lsn_for_testing();

    let record = writer
        .await
        .expect("the paused write joins")
        .expect("a fenced delete that lost ordering commits on its retry");
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        1,
        "the ordering guard refused exactly the first attempt"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        4,
        "the refused attempt, its one retry, the seed batch and the rival's"
    );
    let deleted = s
        .get_memory(&victim.id)
        .await
        .unwrap()
        .expect("the tombstoned row is still readable history");
    assert!(deleted.valid_until.is_some(), "the row is tombstoned");
    assert_eq!(
        deleted.lsn.value, record.lsn,
        "by the committed attempt alone"
    );
    assert_eq!(
        assertion_count(&s, &victim.id).await,
        2,
        "the seed and exactly one tombstone"
    );
    s.renew_lease(&lease)
        .await
        .expect("the lease was never stale");
    s.release_lease(lease).await.unwrap();
}

/// R18-6: the journal completion has no ordering guard, so under a lease
/// that lost its epoch its empty result is `FencedWriteRejected` — never
/// the journal-guard text a current lease answers, and never retried.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_lease_completing_the_journal_is_fenced_not_a_journal_refusal() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_stale_lease_completing_the_journal_is_fenced_not_a_journal_refusal: FALKOR_URL not set"
        );
        return;
    }
    let (s, stale) = ordering_graph("journal_stale").await;
    // Re-election: release, then a new epoch acquires.
    s.release_lease(stale.clone()).await.unwrap();
    let current = s
        .acquire_lease(&stale.key, std::time::Duration::from_secs(60))
        .await
        .unwrap();
    assert!(current.epoch > stale.epoch);
    let error = s
        .complete_cycle_journal_fenced("never-journaled", &stale)
        .await
        .expect_err("a stale lease is rejected");
    assert!(
        matches!(
            error,
            StorageError::FencedWriteRejected { lease_epoch } if lease_epoch == stale.epoch
        ),
        "a stale lease stays a fencing rejection, got {error:?}"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        0,
        "the journal completion is never retried"
    );
    s.release_lease(current).await.unwrap();
}

// ---- D100: the keyed path classifies and retries an ordering loss ----

/// The reasoning write-back's keying (D82): a derived chunk is keyed by
/// its run, and the pass settles under its own key once every commit is in.
fn write_back_key(effect_id: &str, run: &[RelationshipId]) -> String {
    format!(
        "reasoning:{effect_id}:wb:{}",
        RelationshipId::derive_run(run).to_hex()
    )
}

/// D100: the keyed path used to answer an empty result unclassified, so a
/// keyed batch that lost commit ordering to a concurrent write was refused
/// by its own marker's release path and left to the effect drainer's next
/// delivery — the reasoning write-back's first delivery in every release
/// check's log. It now commits on its retry: one row, one assertion row.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_batch_that_lost_commit_ordering_commits_on_its_retry() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_keyed_batch_that_lost_commit_ordering_commits_on_its_retry: FALKOR_URL not set"
        );
        return;
    }
    let s = Arc::new(falkor("keyed_ordering").await);
    let from = mem(61);
    let to = mem(62);
    s.upsert_batch(&[from.clone(), to.clone()], &[])
        .await
        .unwrap();
    let edge = rel(from.id, to.id);
    let ids = [edge.id];
    let key = write_back_key("d100-ordering", &ids);

    s.pause_next_lsn_for_testing();
    let writer = {
        let (s, edge, key) = (s.clone(), edge.clone(), key.clone());
        tokio::spawn(async move { s.upsert_batch_once(&key, &[], &[edge]).await })
    };
    wait_for_paused_reservation(&s).await;
    let rival = s
        .upsert_batch(&[mem(63)], &[])
        .await
        .expect("a concurrent write takes the ordering");
    s.release_paused_lsn_for_testing();

    let committed = writer
        .await
        .expect("the paused write joins")
        .expect("a keyed batch that lost ordering commits on its retry");
    assert!(committed, "this delivery wrote the rows");
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        1,
        "the ordering guard refused exactly the first attempt"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        4,
        "the seed batch, the refused attempt, its one retry, and the rival's own batch (R18-5)"
    );
    let stored = s.get_relationships(&ids).await.unwrap();
    assert_eq!(stored.len(), 1, "the relationship row landed");
    assert!(
        stored[0].lsn.value > rival[0].lsn,
        "the retry re-reserved a later LSN"
    );
    assert_eq!(
        relationship_assertion_counts(&s, &ids).await,
        [1],
        "one assertion row from one commit"
    );
    // The marker is applied and its publication settled: a replay answers
    // false and appends nothing.
    assert!(
        !s.upsert_batch_once(&key, &[], &[]).await.unwrap(),
        "a replay of the applied key is a no-op"
    );
    assert_eq!(relationship_assertion_counts(&s, &ids).await, [1]);
    assert_eq!(
        one_count(
            &s,
            "integration_idempotent_publication_payload_count",
            serde_json::json!({ "operation_key": key })
        )
        .await,
        0,
        "the publication completed and released its payload"
    );
}

/// R19 (D100's second half): when the marker a lost keyed attempt wrote is
/// not this claim's to give back, the retry does not run and the caller
/// reads the refusal it always read, never a commit: nothing landed, and
/// the next delivery commits once.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_batch_whose_marker_is_not_its_own_to_give_back_is_answered_uncommitted() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_keyed_batch_whose_marker_is_not_its_own_to_give_back_is_answered_uncommitted: FALKOR_URL not set"
        );
        return;
    }
    let s = Arc::new(falkor("keyed_marker_not_ours").await);
    let from = mem(66);
    let to = mem(67);
    s.upsert_batch(&[from.clone(), to.clone()], &[])
        .await
        .unwrap();
    let edge = rel(from.id, to.id);
    let ids = [edge.id];
    let key = write_back_key("r19-marker-not-ours", &ids);

    s.pause_next_lsn_for_testing();
    let writer = {
        let (s, edge, key) = (s.clone(), edge.clone(), key.clone());
        tokio::spawn(async move { s.upsert_batch_once(&key, &[], &[edge]).await })
    };
    wait_for_paused_reservation(&s).await;
    // The release on the retry path answers "not this claim's", as it would
    // for a marker another worker applied meanwhile.
    s.refuse_next_keyed_marker_release_for_testing();
    let _rival = s
        .upsert_batch(&[mem(68)], &[])
        .await
        .expect("a concurrent write takes the ordering");
    s.release_paused_lsn_for_testing();

    let error = writer
        .await
        .expect("the paused write joins")
        .expect_err("a keyed batch whose marker it cannot give back is not retried");
    let refused = format!("idempotent batch {key} was refused by a store guard; nothing committed");
    assert!(
        matches!(&error, StorageError::Backend(detail) if *detail == refused),
        "the caller reads the refusal, never a commit: {error:?}"
    );
    assert!(
        s.get_relationships(&ids).await.unwrap().is_empty(),
        "nothing from the refused delivery landed"
    );
    assert_eq!(relationship_assertion_counts(&s, &ids).await, [0]);
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "no retry ran: the marker was not this claim's to give back"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        3,
        "the seed batch, the refused attempt and the rival's own batch, and no retry"
    );
    // The marker went back with the refusal: the next delivery commits once.
    assert!(
        s.upsert_batch_once(&key, &[], &[edge]).await.unwrap(),
        "the next delivery commits"
    );
    assert_eq!(
        relationship_assertion_counts(&s, &ids).await,
        [1],
        "one assertion row from one commit"
    );
}

/// D100: every other keyed verdict is still the empty result
/// `upsert_batch_once` reads itself (R15-8). A keyed batch refused by the
/// endpoint guard answers the store-guard refusal, sent once, with nothing
/// written; the refused attempt gives its marker back, so the same key
/// commits on the next delivery and a replay then settles as applied.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_batch_refused_by_a_row_guard_keeps_the_refusal_its_caller_reads() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_keyed_batch_refused_by_a_row_guard_keeps_the_refusal_its_caller_reads: FALKOR_URL not set"
        );
        return;
    }
    let s = falkor("keyed_row_guard").await;
    let staged = mem(64);
    let mut endpoint = mem(65);
    let missing = MemoryId::new_v7();
    endpoint.id = missing;
    let key = write_back_key("d100-row-guard", &[]);
    let error = s
        .upsert_batch_once(&key, &[staged.clone()], &[rel(staged.id, missing)])
        .await
        .expect_err("a relationship to a missing endpoint refuses the keyed batch");
    let refused = format!("idempotent batch {key} was refused by a store guard; nothing committed");
    assert!(
        matches!(&error, StorageError::Backend(detail) if *detail == refused),
        "the R15-8 refusal, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        0,
        "a row guard's refusal is never retried"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        1,
        "the refused batch was sent exactly once (R18-5)"
    );
    assert!(
        s.get_memory(&staged.id).await.unwrap().is_none(),
        "nothing from the refused batch landed"
    );
    assert_eq!(assertion_count(&s, &staged.id).await, 0);
    // The refused attempt gave its marker back: the next delivery of the
    // same key commits once the endpoint exists.
    s.upsert_batch(&[endpoint], &[]).await.unwrap();
    assert!(
        s.upsert_batch_once(&key, &[staged.clone()], &[rel(staged.id, missing)])
            .await
            .unwrap(),
        "the next delivery commits"
    );
    assert_eq!(
        assertion_count(&s, &staged.id).await,
        1,
        "one row from one commit"
    );
    assert!(
        !s.upsert_batch_once(&key, &[], &[]).await.unwrap(),
        "and a replay settles as applied"
    );
    assert_eq!(assertion_count(&s, &staged.id).await, 1);
}

/// D100: the keyed retry is bounded like the others. Overtaken on every
/// attempt, the keyed batch answers the refusal its caller reads — never
/// the raw ordering error — and nothing landed. The last attempt's marker
/// went back with that refusal, so the next delivery commits.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_batch_overtaken_on_every_attempt_keeps_the_refusal_its_caller_reads() {
    if falkor_url().is_none() {
        eprintln!(
            "skipping a_keyed_batch_overtaken_on_every_attempt_keeps_the_refusal_its_caller_reads: FALKOR_URL not set"
        );
        return;
    }
    let s = Arc::new(falkor("keyed_exhausted").await);
    let probe = mem(66);
    let key = write_back_key("d100-exhausted", &[]);
    s.pause_next_lsn_for_testing();
    let writer = {
        let (s, probe, key) = (s.clone(), probe.clone(), key.clone());
        tokio::spawn(async move { s.upsert_batch_once(&key, &[probe], &[]).await })
    };
    // Four literal rivals and three literal retries (R18-8).
    for overtaken in 0..4 {
        wait_for_paused_reservation(&s).await;
        s.upsert_batch(&[mem(90 + overtaken as u8)], &[])
            .await
            .expect("a concurrent write takes the ordering");
        if overtaken + 1 < 4 {
            // Arm the next pause before releasing, so the retry's own
            // reservation pauses too.
            s.pause_next_lsn_for_testing();
        }
        s.release_paused_lsn_for_testing();
    }
    let error = writer
        .await
        .expect("the paused write joins")
        .expect_err("overtaken on every attempt");
    let refused = format!("idempotent batch {key} was refused by a store guard; nothing committed");
    assert!(
        matches!(&error, StorageError::Backend(detail) if *detail == refused),
        "the R15-8 refusal after the bound, got {error:?}"
    );
    assert_eq!(
        s.take_ordering_retries_for_testing(),
        3,
        "every attempt but the last was retried"
    );
    assert_eq!(
        s.take_write_attempts_for_testing(),
        8,
        "four attempts of the batch and four rival batches (R18-5)"
    );
    assert!(
        s.get_memory(&probe.id).await.unwrap().is_none(),
        "no attempt committed"
    );
    assert_eq!(assertion_count(&s, &probe.id).await, 0);
    // With the store quiet again, the next delivery of the same key commits.
    assert!(
        s.upsert_batch_once(&key, &[probe.clone()], &[])
            .await
            .expect("the next delivery commits"),
        "the refused deliveries gave their markers back"
    );
    assert_eq!(
        assertion_count(&s, &probe.id).await,
        1,
        "one row from one commit"
    );
}
