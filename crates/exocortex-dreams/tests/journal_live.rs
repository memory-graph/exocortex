//! Dreams' cycle journal over a live FalkorDB. The adapter expands a row's
//! inverse companion with every pack it ships, so a cycle's journal records
//! companions with the same ontology; otherwise a rollback leaves them as
//! the cycle wrote them (R15-7). Requires FALKOR_URL (skips otherwise).
#![cfg(feature = "integration")]

use exocortex_dreams::trigger::DreamsTrigger;
use exocortex_dreams::DreamsEngine;
use exocortex_kernel::memory::F01;
use exocortex_kernel::{
    Embedding, EmbeddingModel, Memory, MemoryContext, MemoryId, Ontology, Provenance, RelKindId,
    Relationship, RelationshipId, RelationshipProperties, Visibility, LSN,
};
use exocortex_storage::{CypherQuery, FalkorConfig, FalkorStorage, LeaseKey, RegionKey, Storage};
use std::sync::Arc;

fn memory(index: usize, vector: Vec<f32>) -> Memory {
    Memory {
        rights: None,
        id: MemoryId::new_v7(),
        memory_type: 3,
        title: format!("journal-{index}").into(),
        content: format!("journal-{index}"),
        summary: None,
        tags: Default::default(),
        visibility: Visibility::Org,
        provenance: Provenance::Asserted {
            author: "dreams".into(),
            producer_kind: None,
        },
        context: MemoryContext {
            timestamp: chrono::Utc::now(),
            project_id: Some("p".into()),
            project_path: None,
            team_id: None,
            tenant_id: Some("o".into()),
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
        importance: F01::new(0.5).unwrap(),
        confidence: F01::new(0.8).unwrap(),
        effectiveness: None,
        usage_count: 0,
        valid_from: chrono::Utc::now(),
        valid_until: None,
        recorded_at: chrono::Utc::now(),
        invalidated_by: None,
        embedding: Some(Embedding {
            model: EmbeddingModel {
                name: "bge-small".into(),
                version: "v1".into(),
            },
            vector,
        }),
        lsn: LSN::new_local(0),
    }
}

fn unit(index: usize) -> Vec<f32> {
    let mut vector = vec![0.0; 64];
    vector[index % 64] = 1.0;
    vector
}

fn relationship(from: MemoryId, to: MemoryId, kind: RelKindId) -> Relationship {
    Relationship {
        id: RelationshipId::derive(from, kind, to, None),
        kind,
        from,
        to,
        visibility: Visibility::Org,
        provenance: Provenance::Asserted {
            author: "dreams".into(),
            producer_kind: None,
        },
        properties: RelationshipProperties {
            strength: 0.6,
            confidence: 0.8,
            context: None,
            evidence_count: 1,
            success_rate: None,
            validation_count: 0,
            counter_evidence_count: 0,
            last_validated: chrono::Utc::now(),
        },
        description: None,
        bidirectional: false,
        valid_from: chrono::Utc::now(),
        valid_until: None,
        recorded_at: chrono::Utc::now(),
        invalidated_by: None,
        lsn: LSN::new_local(0),
    }
}

/// A cycle that strengthens a study-pack edge re-opens the companion the
/// store expands from it. The journal must carry that companion, or the
/// rollback leaves it open once the cycle is undone.
#[tokio::test(flavor = "multi_thread")]
async fn rollback_closes_the_companion_a_cycle_reopened_for_another_packs_edge() {
    let Ok(url) = std::env::var("FALKOR_URL") else {
        eprintln!("SKIP journal_live: FALKOR_URL is absent; live Falkor suite unexecuted");
        return;
    };
    let store_ontology = Arc::new(
        Ontology::from_packs(vec![
            exocortex_pack_dev_v1::pack_def(),
            exocortex_pack_study_v1::pack_def(),
        ])
        .unwrap(),
    );
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let storage = Arc::new(
        FalkorStorage::connect(
            FalkorConfig {
                falkor_url: url.clone(),
                redis_url: url.replacen("falkor://", "redis://", 1),
                graph_name: format!("exocortex_test_dreams_journal_{nanos}"),
                org_id: "o".into(),
                node_id: "dreams-journal".into(),
            },
            store_ontology.clone(),
        )
        .await
        .expect("connect"),
    );
    let kind = store_ontology.kind_id("Reinforces").unwrap();
    let left = memory(0, unit(1));
    let right = memory(1, unit(2));
    let edge = relationship(left.id, right.id, kind);
    let companion = exocortex_kernel::materialize_inverse(&store_ontology, &edge).unwrap();
    storage
        .upsert_batch(&[left, right], &[edge.clone()])
        .await
        .unwrap();
    storage
        .delete_relationship(&companion.id)
        .await
        .expect("close the companion");
    let engine = DreamsEngine::new(
        storage.clone(),
        DreamsTrigger::default(),
        0.01,
        0.05,
        false,
        "pack-companion".into(),
    )
    .with_ontology(store_ontology.clone())
    .with_cycle_fault_after(1);
    let region = RegionKey {
        org: "o".into(),
        project: "p".into(),
        memory_type: 3,
    };

    assert!(
        engine.try_consolidate(&region).await.is_err(),
        "the cycle fails right after it strengthened the edge"
    );
    let rows = storage
        .get_relationships(&[edge.id, companion.id])
        .await
        .unwrap();
    let forward = rows
        .iter()
        .find(|row| row.id == edge.id)
        .expect("the edge survives its own rollback");
    assert_eq!(forward.properties.evidence_count, 1, "back at its preimage");
    let reopened = rows.iter().find(|row| row.id == companion.id);
    assert!(
        reopened.is_none_or(|row| row.valid_until.is_some()),
        "the companion the cycle re-opened is closed again: {reopened:?}"
    );
    assert_eq!(
        journal_fragments(&storage, &lease_key()).await,
        0,
        "a completed journal leaves no fragments behind"
    );
}

fn lease_key() -> LeaseKey {
    LeaseKey::Dreams {
        org: "o".into(),
        region: "p:3".into(),
    }
}

async fn journal_fragments(storage: &FalkorStorage, key: &LeaseKey) -> i64 {
    let rows = storage
        .query_cypher(&CypherQuery {
            template_id: "integration_cycle_journal_fragments",
            params: serde_json::json!({ "lease_key": serde_json::to_string(key).unwrap() }),
            read_only: true,
            deadline: chrono::Utc::now() + chrono::Duration::seconds(5),
        })
        .await
        .expect("count the journal's fragments");
    rows.rows[0][0]
        .as_i64()
        .expect("a count comes back as an integer")
}

/// A cycle whose steps commit in pieces settles and drops every fragment it
/// wrote; fragments used to stay for the life of the graph, each one a copy
/// of the cycle's whole preimage (D84, R15-2).
#[tokio::test(flavor = "multi_thread")]
async fn a_settled_cycle_leaves_no_journal_fragments() {
    let Ok(url) = std::env::var("FALKOR_URL") else {
        eprintln!("SKIP journal_live: FALKOR_URL is absent; live Falkor suite unexecuted");
        return;
    };
    let onto = Arc::new(
        Ontology::from_packs(vec![
            exocortex_pack_dev_v1::pack_def(),
            exocortex_pack_study_v1::pack_def(),
        ])
        .unwrap(),
    );
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let storage = Arc::new(
        FalkorStorage::connect(
            FalkorConfig {
                falkor_url: url.clone(),
                redis_url: url.replacen("falkor://", "redis://", 1),
                graph_name: format!("exocortex_test_dreams_settle_{nanos}"),
                org_id: "o".into(),
                node_id: "dreams-settle".into(),
            },
            onto.clone(),
        )
        .await
        .expect("connect"),
    );
    const MEMBERS: usize = 40;
    const EDGES: usize = 200;
    let kind = onto.kind_id("RelatedTo").unwrap();
    let members: Vec<Memory> = (0..MEMBERS)
        .map(|index| memory(index, unit(index)))
        .collect();
    let mut edges = Vec::with_capacity(EDGES);
    'pairs: for from in &members {
        for to in &members {
            if from.id != to.id {
                edges.push(relationship(from.id, to.id, kind));
                if edges.len() == EDGES {
                    break 'pairs;
                }
            }
        }
    }
    for chunk in members.chunks(25) {
        storage.upsert_batch(chunk, &[]).await.unwrap();
    }
    for chunk in edges.chunks(64) {
        storage.upsert_batch(&[], chunk).await.unwrap();
    }
    let engine = DreamsEngine::new(
        storage.clone(),
        DreamsTrigger::default(),
        0.01,
        0.05,
        false,
        "pack-settle".into(),
    )
    .with_ontology(onto);
    let region = RegionKey {
        org: "o".into(),
        project: "p".into(),
        memory_type: 3,
    };

    let result = engine.try_consolidate(&region).await.expect("cycle");
    assert!(
        result.strengthened.len() >= EDGES,
        "a step large enough to commit in pieces ran"
    );
    assert_eq!(
        journal_fragments(&storage, &lease_key()).await,
        0,
        "the settled cycle leaves no fragments behind"
    );
}
