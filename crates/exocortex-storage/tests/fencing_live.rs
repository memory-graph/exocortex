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
use exocortex_storage::types::LeaseKey;
use exocortex_storage::{
    CypherQuery, FalkorStorage, FencedRestore, Storage, StorageError, CHUNKED_COMMIT_ROWS,
    MEMORY_ROW_BODIES,
};
use std::sync::Arc;

/// D90: how long a rollback test waits for its first piece to pause. It
/// scales like every other wall-clock bound, but stays inside the lease
/// the shortest test holds (twenty seconds).
fn pause_wait() -> std::time::Duration {
    scaled(std::time::Duration::from_secs(10)).min(std::time::Duration::from_secs(15))
}

/// D90: a wall-clock bound in this suite scales with
/// `EXOCORTEX_TIMING_MULTIPLIER` (the bench gate's `SLO_MULTIPLIER`
/// precedent), so a loaded machine can run the suite without hiding a
/// regression; a failure reports the load it ran under.
fn scaled(bound: std::time::Duration) -> std::time::Duration {
    bound.mul_f64(timing_multiplier())
}

fn timing_multiplier() -> f64 {
    std::env::var("EXOCORTEX_TIMING_MULTIPLIER")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|multiplier| *multiplier > 0.0)
        .unwrap_or(1.0)
}

/// D90: the machine's load averages, for a failure message.
fn load_averages() -> String {
    std::process::Command::new("uptime")
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| {
            let text = String::from_utf8_lossy(&output.stdout).to_string();
            text.split("load average")
                .nth(1)
                .map(|tail| tail.trim_start_matches(['s', ':']).trim().to_string())
        })
        .unwrap_or_else(|| "unknown".into())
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
    let pause_bound = pause_wait();
    tokio::time::timeout(pause_bound, s.wait_for_paused_restore_piece_for_testing())
        .await
        .unwrap_or_else(|elapsed| {
            panic!(
                "the rollback pauses between pieces, so it runs more than one: {elapsed:?} \
                 against a bound of {pause_bound:?}; load averages {}",
                load_averages()
            )
        });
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
    let pause_bound = pause_wait();
    tokio::time::timeout(pause_bound, s.wait_for_paused_restore_piece_for_testing())
        .await
        .unwrap_or_else(|elapsed| {
            panic!(
                "the rollback pauses between pieces, so it runs more than one: {elapsed:?} \
                 against a bound of {pause_bound:?}; load averages {}",
                load_averages()
            )
        });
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
    let pause_bound = pause_wait();
    tokio::time::timeout(pause_bound, s.wait_for_paused_restore_piece_for_testing())
        .await
        .unwrap_or_else(|elapsed| {
            panic!(
                "the rollback pauses between pieces, so it runs more than one: {elapsed:?} \
                 against a bound of {pause_bound:?}; load averages {}",
                load_averages()
            )
        });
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
