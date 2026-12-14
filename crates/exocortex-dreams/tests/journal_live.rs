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

/// The first `count` ordered pairs among `rows`; a row never pairs with itself.
fn first_pairs(rows: &[Memory], count: usize) -> Vec<(MemoryId, MemoryId)> {
    let mut pairs = Vec::with_capacity(count);
    'pairs: for from in rows {
        for to in rows {
            if from.id != to.id {
                pairs.push((from.id, to.id));
                if pairs.len() == count {
                    break 'pairs;
                }
            }
        }
    }
    pairs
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
    let edges: Vec<_> = first_pairs(&members, EDGES)
        .into_iter()
        .map(|(from, to)| relationship(from, to, kind))
        .collect();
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

/// Unset, unparsable, not positive or not finite means one (D90).
fn timing_multiplier_from(value: Option<&str>) -> f64 {
    value
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|multiplier| *multiplier > 0.0 && f64::is_finite(*multiplier))
        .unwrap_or(1.0)
}

/// Two places set, so any two members share at most one place (cosine
/// 0.5): a cycle strengthens their edges instead of merging near-duplicates.
fn two_place(index: usize) -> Vec<f32> {
    let mut vector = vec![0.0; 64];
    vector[(index / 16) % 16] = 1.0;
    vector[32 + (index % 16)] = 1.0;
    vector
}

/// Puts back the two slowlog settings a measurement changes when it drops,
/// so a failed assertion does not leave them behind on the store.
struct SlowlogSettings {
    conn: redis::aio::ConnectionManager,
    threshold: Option<i64>,
    max_len: Option<i64>,
}

impl SlowlogSettings {
    async fn capture(conn: redis::aio::ConnectionManager) -> Self {
        let read = |setting: &'static str| {
            let mut conn = conn.clone();
            async move {
                let reply: redis::Value = redis::cmd("CONFIG")
                    .arg("GET")
                    .arg(setting)
                    .query_async(&mut conn)
                    .await
                    .expect("read a slowlog setting");
                match reply {
                    redis::Value::Array(values) => values.last().and_then(|value| match value {
                        redis::Value::BulkString(text) => {
                            String::from_utf8_lossy(text).parse::<i64>().ok()
                        }
                        redis::Value::Int(number) => Some(*number),
                        _ => None,
                    }),
                    _ => None,
                }
            }
        };
        Self {
            threshold: read("slowlog-log-slower-than").await,
            max_len: read("slowlog-max-len").await,
            conn,
        }
    }
}

impl SlowlogSettings {
    /// Put the settings back now; the drop guard covers a panic before this.
    async fn restore(&mut self, conn: &mut redis::aio::ConnectionManager) {
        for (setting, value) in [
            ("slowlog-log-slower-than", self.threshold.take()),
            ("slowlog-max-len", self.max_len.take()),
        ] {
            if let Some(value) = value {
                let _: Result<(), redis::RedisError> = redis::cmd("CONFIG")
                    .arg("SET")
                    .arg(setting)
                    .arg(value)
                    .query_async(conn)
                    .await;
            }
        }
    }
}

impl Drop for SlowlogSettings {
    fn drop(&mut self) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        for (setting, value) in [
            ("slowlog-log-slower-than", &self.threshold),
            ("slowlog-max-len", &self.max_len),
        ] {
            if let Some(value) = *value {
                let mut conn = self.conn.clone();
                runtime.spawn(async move {
                    let _: Result<(), redis::RedisError> = redis::cmd("CONFIG")
                        .arg("SET")
                        .arg(setting)
                        .arg(value)
                        .query_async(&mut conn)
                        .await;
                });
            }
        }
    }
}

async fn record_queries_over(conn: &mut redis::aio::ConnectionManager, micros: i64) {
    let _: () = redis::cmd("CONFIG")
        .arg("SET")
        .arg("slowlog-log-slower-than")
        .arg(micros)
        .query_async(conn)
        .await
        .expect("set the slowlog threshold");
    let _: () = redis::cmd("SLOWLOG")
        .arg("RESET")
        .query_async(conn)
        .await
        .expect("reset the slowlog");
}

/// The slowest query the slowlog holds for one graph: its duration in
/// milliseconds, the start of its Cypher, and how many of the graph's queries
/// the slowlog recorded.
async fn slowest_graph_query_ms(
    conn: &mut redis::aio::ConnectionManager,
    graph: &str,
) -> (f64, String, usize) {
    let reply: redis::Value = redis::cmd("SLOWLOG")
        .arg("GET")
        .arg(4096)
        .query_async(conn)
        .await
        .expect("read the slowlog");
    let redis::Value::Array(entries) = reply else {
        return (0.0, String::new(), 0);
    };
    let mut slowest_ms: f64 = 0.0;
    let mut slowest_cypher = String::new();
    let mut recorded = 0;
    for entry in entries {
        let redis::Value::Array(fields) = entry else {
            continue;
        };
        let Some(redis::Value::Array(args)) = fields.get(3) else {
            continue;
        };
        let on_this_graph = matches!(
            args.get(1),
            Some(redis::Value::BulkString(name)) if name.as_slice() == graph.as_bytes()
        );
        if !on_this_graph {
            continue;
        }
        let Some(redis::Value::Int(micros)) = fields.get(2) else {
            continue;
        };
        recorded += 1;
        let millis = *micros as f64 / 1000.0;
        if millis > slowest_ms {
            slowest_ms = millis;
            slowest_cypher = match args.get(2) {
                Some(redis::Value::BulkString(cypher)) => String::from_utf8_lossy(cypher)
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .chars()
                    .take(110)
                    .collect(),
                _ => String::new(),
            };
        }
    }
    (slowest_ms, slowest_cypher, recorded)
}

/// Round 15's carried check: which query in a cycle grows with its working
/// set. A piece journals only its own rows since R15-2, so no query of a
/// cycle should scale with the rows it strengthens; the first one that does
/// marks the step size at which a piece outlives the client's response
/// ceiling. Opt-in through `EXOCORTEX_SIZE_SWEEP=5000,20000,50000` (any list
/// of sizes works; sizes under 1,000 are ignored); it seeds up to 50,000 edges.
#[tokio::test(flavor = "multi_thread")]
async fn a_cycles_slowest_query_stays_under_the_client_ceiling_at_every_working_set_size() {
    let Ok(url) = std::env::var("FALKOR_URL") else {
        eprintln!("SKIP journal_live: FALKOR_URL is absent; live Falkor suite unexecuted");
        return;
    };
    if std::env::var("EXOCORTEX_SIZE_SWEEP").is_err() {
        eprintln!(
            "SKIP a_cycles_slowest_query_stays_under_the_client_ceiling_at_every_working_set_size: \
             EXOCORTEX_SIZE_SWEEP is unset; the size sweep is opt-in"
        );
        return;
    }
    let multiplier =
        timing_multiplier_from(std::env::var("EXOCORTEX_TIMING_MULTIPLIER").ok().as_deref());
    let onto = Arc::new(
        Ontology::from_packs(vec![
            exocortex_pack_dev_v1::pack_def(),
            exocortex_pack_study_v1::pack_def(),
        ])
        .unwrap(),
    );
    let mut conn = redis::Client::open(url.replacen("falkor://", "redis://", 1))
        .expect("a Redis URL")
        .get_connection_manager()
        .await
        .expect("connect to live FalkorDB");
    let region = RegionKey {
        org: "o".into(),
        project: "p".into(),
        memory_type: 3,
    };
    let mut restore_slowlog = SlowlogSettings::capture(conn.clone()).await;
    let _: () = redis::cmd("CONFIG")
        .arg("SET")
        .arg("slowlog-max-len")
        .arg(4096)
        .query_async(&mut conn)
        .await
        .expect("room for a whole cycle on the slowlog");
    let kind = onto.kind_id("RelatedTo").unwrap();
    let mut sizes: Vec<usize> = std::env::var("EXOCORTEX_SIZE_SWEEP")
        .unwrap_or_default()
        .split(',')
        .filter_map(|size| size.trim().parse::<usize>().ok())
        .filter(|size| *size >= 1_000)
        .collect();
    if sizes.is_empty() {
        sizes = vec![5_000, 20_000, 50_000];
    }
    let mut failures = Vec::new();
    for &edges in &sizes {
        let members = (edges as f64).sqrt() as usize + 1;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let graph = format!("exocortex_test_dreams_sweep_{edges}_{nanos}");
        let storage = Arc::new(
            FalkorStorage::connect(
                FalkorConfig {
                    falkor_url: url.clone(),
                    redis_url: url.replacen("falkor://", "redis://", 1),
                    graph_name: graph.clone(),
                    org_id: "o".into(),
                    node_id: "dreams-sweep".into(),
                },
                onto.clone(),
            )
            .await
            .expect("connect"),
        );
        let rows: Vec<Memory> = (0..members)
            .map(|index| memory(index, two_place(index)))
            .collect();
        let relationships: Vec<_> = first_pairs(&rows, edges)
            .into_iter()
            .map(|(from, to)| relationship(from, to, kind))
            .collect();
        for chunk in rows.chunks(25) {
            storage.upsert_batch(chunk, &[]).await.unwrap();
        }
        for chunk in relationships.chunks(64) {
            storage.upsert_batch(&[], chunk).await.unwrap();
        }
        let engine = DreamsEngine::new(
            storage.clone(),
            DreamsTrigger::default(),
            0.01,
            0.05,
            false,
            "pack-sweep".into(),
        )
        .with_ontology(onto.clone());

        record_queries_over(&mut conn, 20_000).await;
        let started = std::time::Instant::now();
        let cycle = engine.try_consolidate(&region).await;
        let (slowest_ms, slowest_cypher, recorded) =
            slowest_graph_query_ms(&mut conn, &graph).await;
        let strengthened = cycle
            .as_ref()
            .map(|result| result.strengthened.len())
            .unwrap_or(0);
        eprintln!(
            "SIZE_SWEEP edges={edges} members={members} strengthened={strengthened} cycle_ok={} \
             queries_over_20ms={recorded} slowest_query_ms={slowest_ms:.1} cycle_s={:.1} slowest={slowest_cypher:?}",
            cycle.is_ok(),
            started.elapsed().as_secs_f64()
        );
        match cycle {
            Ok(result) => {
                assert!(
                    result.strengthened.len() >= edges.min(1_000),
                    "a cycle large enough to commit in many pieces ran"
                );
                assert!(
                    recorded < 4000,
                    "the slowlog must hold a whole cycle ({recorded} of its 4096 entries \
                     used): a query evicted before it was read would pass as cheap"
                );
                assert_eq!(
                    journal_fragments(&storage, &lease_key()).await,
                    0,
                    "the settled cycle leaves no fragments behind"
                );
            }
            Err(error) => failures.push(format!(
                "the {edges}-edge cycle failed ({error}); its slowest query took {slowest_ms:.0} ms: {slowest_cypher}"
            )),
        }
        if slowest_ms >= 500.0 * multiplier {
            failures.push(format!(
                "a query of the {edges}-edge cycle took {slowest_ms:.0} ms, past the client's 500 ms ceiling: {slowest_cypher}"
            ));
        }
    }
    restore_slowlog.restore(&mut conn).await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
