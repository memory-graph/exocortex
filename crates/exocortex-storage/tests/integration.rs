//! Live-FalkorDB integration tests (§6.7 steps 6-11). Behind
//! `--features integration`; skipped (not failed) when `FALKOR_URL` is unset
//! so CI without the docker harness stays green.
//!
//! Bring the harness up with:
//!   docker compose -f tests/docker-compose.yml up -d
//!   FALKOR_URL=falkor://127.0.0.1:6379 cargo test -p exocortex-storage --features integration --test integration

#![cfg(feature = "integration")]

use chrono::{Duration, Utc};
use exocortex_kernel::{
    Embedding, EmbeddingModel, EntityId, Memory, MemoryContext, MemoryId, Provenance, Relationship,
    RelationshipId, Visibility, LSN,
};
use exocortex_pack_dev_v1::pack_def;
use exocortex_storage::{
    AuditEvent, CypherQuery, DiscoveryAcceptance, DiscoveryProposal, DiscoveryRecord,
    EffectRetryPolicy, FalkorConfig, FalkorStorage, FencedRestore, IngestBatchKey,
    IngestCommitOutcome, IngestEffectBacklog, IngestRegionDelta, Invalidation, LeaseKey,
    MemoryFilter, OwnerLease, PostIngestEffect, RegionKey, Storage, StorageError, TraversalSpec,
    VisibilityContext, CHUNKED_COMMIT_ROWS, MAX_COMPOUND_BATCH_ROWS, MAX_INGEST_EFFECT_ATTEMPTS,
    MEMORY_ROWS_PER_COMMIT,
};
use futures::StreamExt;
use std::sync::Arc;
use std::time::Duration as StdDuration;

#[path = "common/wall_clock.rs"]
mod wall_clock;

use wall_clock::{load_averages, scaled, timing_multiplier};

fn ontology() -> Arc<exocortex_kernel::Ontology> {
    Arc::new(exocortex_kernel::Ontology::from_packs(vec![pack_def()]).unwrap())
}

/// The chaos fixtures join the PRODUCTION graph, whose nodes pin the
/// composed pack set (dev-v1 + mortgage-v1 + study-v1) — a dev-only runtime is a
/// subset of that pin and is refused (NotASuperset). The harness links
/// exactly what production links.
fn composed_ontology() -> Arc<exocortex_kernel::Ontology> {
    Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![
            pack_def(),
            exocortex_pack_mortgage_v1::pack_def(),
            exocortex_pack_study_v1::pack_def(),
        ])
        .unwrap(),
    )
}

fn falkor_url() -> Option<String> {
    std::env::var("FALKOR_URL").ok().filter(|u| !u.is_empty())
}

/// A unique graph name per run so tests are order-independent.
fn graph_suffix() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    format!("it{}", std::process::id() as u64 % 100_000).to_string()
        + &N.fetch_add(1, Ordering::SeqCst).to_string()
}

fn id_hex(bytes: &[u8; 16]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(32), |mut output, byte| {
            write!(output, "{byte:02x}").expect("writing to String cannot fail");
            output
        })
}

async fn connect(node: &str) -> FalkorStorage {
    connect_graph(node, format!("exocortex_test_{}", graph_suffix())).await
}

async fn connect_graph(node: &str, graph_name: String) -> FalkorStorage {
    let url = falkor_url().expect("FALKOR_URL set (checked by runner)");
    let cfg = FalkorConfig {
        falkor_url: url.clone(),
        redis_url: std::env::var("REDIS_URL")
            .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
        graph_name,
        org_id: "test-org".into(),
        node_id: node.into(),
    };
    FalkorStorage::connect(cfg, ontology())
        .await
        .expect("connect + fingerprint pin")
}

fn mem(title: &str, mt: u8, vis: Visibility) -> Memory {
    Memory {
        rights: None,
        id: MemoryId::new_v7(),
        memory_type: mt,
        title: title.into(),
        content: format!("content of {title}"),
        summary: None,
        tags: Default::default(),
        visibility: vis,
        provenance: Provenance::Asserted {
            author: "it".into(),
            producer_kind: None,
        },
        context: MemoryContext {
            timestamp: Utc::now(),
            project_id: Some("proj".into()),
            project_path: None,
            team_id: None,
            tenant_id: Some("test-org".into()),
            session_id: Some("sess".into()),
            user_id: Some("user-1".into()),
            created_by: None,
            files_involved: Default::default(),
            languages: Default::default(),
            frameworks: Default::default(),
            technologies: Default::default(),
            git_commit: None,
            git_branch: None,
            working_directory: None,
            entities: Default::default(),
            additional_metadata: serde_json::json!({"k": "v"}),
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

#[tokio::test(flavor = "multi_thread")]
async fn stale_visibility_promotion_cannot_narrow_live_current_row() {
    if falkor_url().is_none() {
        eprintln!("SKIP: FALKOR_URL not set");
        return;
    }
    let graph = format!("exocortex_test_{}", graph_suffix());
    let first = connect_graph("promotion-a", graph.clone()).await;
    let second = connect_graph("promotion-b", graph).await;
    let mut memory = mem("private", 3, Visibility::Private);
    memory.context.tenant_id = Some("test-org".into());
    first.upsert_memory(&memory).await.unwrap();
    let audit = || AuditEvent {
        action: "promote_visibility".into(),
        actor: "user".into(),
        org_id: "test-org".into(),
        input_digest: [7; 32],
        output_ids: Default::default(),
        fingerprint: first.ontology_fingerprint(),
        lease_epoch: None,
        recorded_at: Utc::now(),
    };
    let mut to_org = memory.clone();
    to_org.visibility = Visibility::Org;
    let mut stale_to_team = memory.clone();
    stale_to_team.visibility = Visibility::Team;
    first
        .promote_memory_visibility_audited(&to_org, &audit())
        .await
        .unwrap();
    let error = second
        .promote_memory_visibility_audited(&stale_to_team, &audit())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("would narrow"), "{error}");
    assert_eq!(
        second
            .get_memory(&memory.id)
            .await
            .unwrap()
            .unwrap()
            .visibility,
        Visibility::Org
    );
    assert_eq!(
        second.audit_range("test-org", 0, 10).await.unwrap().len(),
        1
    );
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

fn rel(from: MemoryId, to: MemoryId, kind: u32) -> Relationship {
    Relationship {
        id: RelationshipId::derive(from, exocortex_kernel::RelKindId(kind), to, None),
        kind: exocortex_kernel::RelKindId(kind),
        from,
        to,
        visibility: Visibility::Org,
        provenance: Provenance::Asserted {
            author: "it".into(),
            producer_kind: None,
        },
        properties: exocortex_kernel::RelationshipProperties {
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

fn spec(depth: u8, nodes: u32) -> TraversalSpec {
    TraversalSpec {
        direction: exocortex_storage::Direction::Out,
        kinds: Default::default(),
        max_depth: depth,
        max_nodes: nodes,
        visibility_ctx: VisibilityContext {
            user_id: "user-1".into(),
            org_id: "test-org".into(),
            project_ids: Default::default(),
            team_ids: Default::default(),
            max_visibility: Visibility::Org,
        },
        as_of: None,
    }
}

macro_rules! itest {
    ($name:ident, $body:block) => {
        #[tokio::test(flavor = "multi_thread")]
        async fn $name() {
            if falkor_url().is_none() {
                eprintln!("skipping {}: FALKOR_URL not set", stringify!($name));
                return;
            }
            $body
        }
    };
}

#[tokio::test(flavor = "multi_thread")]
async fn seed_actual_production_dreams_barrier_fixture() {
    if std::env::var("CHAOS_DREAMS_SEED").as_deref() != Ok("1") {
        eprintln!("SKIP: CHAOS_DREAMS_SEED=1 is required for the deployment-only fixture");
        return;
    }
    let url = falkor_url().expect("FALKOR_URL set by the chaos harness");
    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1));
    let storage = FalkorStorage::connect(
        FalkorConfig {
            falkor_url: url,
            redis_url: redis_url.clone(),
            graph_name: "exocortex-org".into(),
            org_id: "org".into(),
            node_id: "chaos-seeder".into(),
        },
        composed_ontology(),
    )
    .await
    .expect("connect to the production-node graph");
    let mut first = mem("chaos-duplicate-a", 3, Visibility::Org);
    first.id = MemoryId([0xd1; 16]);
    first.context.tenant_id = Some("org".into());
    first.context.project_id = Some("chaos-r6".into());
    first.embedding = Some(Embedding {
        model: EmbeddingModel {
            name: "chaos-model".into(),
            version: "v1".into(),
        },
        vector: vec![1.0, 0.0, 0.0],
    });
    let mut second = first.clone();
    second.id = MemoryId([0xd2; 16]);
    second.title = "chaos-duplicate-b".into();
    storage
        .upsert_batch(&[first, second], &[])
        .await
        .expect("seed two mergeable production Dreams anchors");

    let client = redis::Client::open(redis_url).unwrap();
    let mut redis = client.get_multiplexed_async_connection().await.unwrap();
    let barrier = "exocortex:chaos:dreams-r6";
    redis::cmd("DEL")
        .arg(format!("{barrier}:claimed"))
        .arg(format!("{barrier}:reached"))
        .arg(format!("{barrier}:successor"))
        .arg(format!("{barrier}:release"))
        .query_async::<()>(&mut redis)
        .await
        .unwrap();
    let region = RegionKey {
        org: "org".into(),
        project: "chaos-r6".into(),
        memory_type: 3,
    };
    let queue = format!(
        "exocortex:dreams:queue:org:{}",
        serde_json::to_string("org").unwrap()
    );
    let counters = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    redis::cmd("DEL")
        .arg(&queue)
        .arg(format!("{queue}:processing"))
        .arg(format!("{queue}:deferred"))
        .arg(&counters)
        .query_async::<()>(&mut redis)
        .await
        .unwrap();
    let fire_id = "round-6-production-barrier";
    redis::cmd("HSET")
        .arg(&counters)
        .arg("memories")
        .arg(1)
        .arg("edges")
        .arg(0)
        .arg("last_success")
        .arg(0)
        .arg("pending")
        .arg(fire_id)
        .query_async::<u64>(&mut redis)
        .await
        .expect("seed production Dreams counters and pending token");
    let fire = serde_json::json!({
        "region": region,
        "fired_by": "round-6-chaos",
        "fired_at": {
            "memories_since_last_cycle": 1,
            "edges_since_last_cycle": 0,
            "seconds_since_last_cycle": 0
        },
        "fire_id": fire_id,
        "quiet_deferred": false,
    });
    redis::cmd("RPUSH")
        .arg(queue)
        .arg(fire.to_string())
        .query_async::<i64>(&mut redis)
        .await
        .expect("enqueue production Dreams fire");
    eprintln!(
        "CHAOS_FIXTURE_READY ids={} {}",
        "d1".repeat(16),
        "d2".repeat(16)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn assert_actual_production_dreams_barrier_fixture() {
    if std::env::var("CHAOS_DREAMS_ASSERT").as_deref() != Ok("1") {
        eprintln!("SKIP: CHAOS_DREAMS_ASSERT=1 is required for the deployment-only assertion");
        return;
    }
    let url = falkor_url().expect("FALKOR_URL set by the chaos harness");
    let storage = FalkorStorage::connect(
        FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: "exocortex-org".into(),
            org_id: "org".into(),
            node_id: "chaos-assertion".into(),
        },
        composed_ontology(),
    )
    .await
    .expect("connect to the production-node graph");
    let lsn_start = std::env::var("CHAOS_OLD_LSN_START")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let lsn_end = std::env::var("CHAOS_OLD_LSN_END")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let old_epoch = std::env::var("CHAOS_OLD_EPOCH")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1));
    let client = redis::Client::open(redis_url).unwrap();
    let mut redis = client.get_multiplexed_async_connection().await.unwrap();
    let barrier = "exocortex:chaos:dreams-r6";
    let reached: String = redis::cmd("GET")
        .arg(format!("{barrier}:reached"))
        .query_async(&mut redis)
        .await
        .expect("read killed-owner barrier evidence");
    let successor: String = redis::cmd("GET")
        .arg(format!("{barrier}:successor"))
        .query_async(&mut redis)
        .await
        .expect("read successor mutation evidence");
    let reached: serde_json::Value = serde_json::from_str(&reached).unwrap();
    let successor: serde_json::Value = serde_json::from_str(&successor).unwrap();
    assert_ne!(successor["node_id"], reached["node_id"]);
    assert!(successor["lease_epoch"].as_u64().unwrap() > old_epoch);
    assert!(successor["lsn_start"].as_u64().unwrap() >= lsn_end);
    let queue = format!(
        "exocortex:dreams:queue:org:{}",
        serde_json::to_string("org").unwrap()
    );
    let (ready, processing): (u64, u64) = redis::pipe()
        .cmd("LLEN")
        .arg(&queue)
        .cmd("LLEN")
        .arg(format!("{queue}:processing"))
        .query_async(&mut redis)
        .await
        .expect("read durable Dreams queue completion state");
    assert_eq!(
        (ready, processing),
        (0, 0),
        "the successor must acknowledge the recovered fire only after a successful cycle"
    );
    let evidence = storage
        .query_cypher(&CypherQuery {
            template_id: "integration_production_dreams_barrier_evidence",
            params: serde_json::json!({
                "lsn_start": lsn_start,
                "lsn_end": lsn_end,
                "old_epoch": old_epoch,
                "fixture_ids": ["d1".repeat(16), "d2".repeat(16)],
            }),
            read_only: true,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .expect("read authoritative old-LSN and successor state");
    assert_eq!(
        evidence.rows,
        vec![serde_json::json!([0, 0, 0, 1])],
        "the killed node's reserved LSNs must leave no assertion/journal residue, and the successor must complete the recovered duplicate merge"
    );
}

itest!(roundtrip_memory, {
    let s = connect("node-1").await;
    let m = mem("roundtrip", 3, Visibility::Org);
    s.upsert_memory(&m).await.expect("upsert");
    let got = s.get_memory(&m.id).await.expect("get").expect("present");
    // Storage re-serializes from props_json; compare the JSON projection.
    assert_eq!(got.title, m.title);
    assert_eq!(got.content, m.content);
    assert_eq!(got.visibility, m.visibility);
    assert_eq!(got.context.project_id, m.context.project_id);
    assert_eq!(got.provenance, m.provenance);
});

itest!(
    batch_relationship_lookup_returns_existing_ids_in_one_call,
    {
        let s = connect("batch-relationship-lookup").await;
        let a = mem("batch-rel-a", 3, Visibility::Org);
        let b = mem("batch-rel-b", 3, Visibility::Org);
        let c = mem("batch-rel-c", 3, Visibility::Org);
        let first = rel(a.id, b.id, exocortex_kernel::kinds::SOLVES.0);
        let second = rel(b.id, c.id, exocortex_kernel::kinds::SOLVES.0);
        s.upsert_batch(&[a, b, c], &[first.clone(), second.clone()])
            .await
            .unwrap();
        let missing = RelationshipId([0xff; 16]);
        let rows = s
            .get_relationships(&[second.id, missing, first.id])
            .await
            .expect("one production batch relationship query");
        let ids = rows
            .into_iter()
            .map(|relationship| relationship.id)
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(ids, [first.id, second.id].into_iter().collect());
    }
);

// D74: twenty rows in this shape blocked the owner's whole post-ingest
// outbox, because the reasoning writeback asked for their ids.
itest!(
    batch_relationship_lookup_adopts_a_shifted_pre_canonical_row,
    {
        let s = connect("shifted-relationship-row").await;
        let a = mem("shifted-a", 3, Visibility::Org);
        let b = mem("shifted-b", 3, Visibility::Org);
        let edge = rel(a.id, b.id, exocortex_kernel::kinds::SOLVES.0);
        s.upsert_batch(&[a, b], &[edge.clone()]).await.unwrap();
        let canonical = serde_json::to_value(
            s.get_relationships(&[edge.id])
                .await
                .unwrap()
                .pop()
                .unwrap(),
        )
        .unwrap();

        // Rewind the row to the 2026-09-29 shape: every value one column
        // to the right, the JSON under `lsn`, no `props_json`.
        s.query_cypher(&CypherQuery {
            template_id: "integration_shift_relationship_row",
            params: serde_json::json!({ "rel_id": id_hex(&edge.id.0) }),
            read_only: false,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
        let rows = s
            .get_relationships(&[edge.id])
            .await
            .expect("the shifted row is adopted instead of failing the whole read");
        assert_eq!(rows.len(), 1);
        assert_eq!(serde_json::to_value(&rows[0]).unwrap(), canonical);
    }
);

itest!(governed_import_is_durable_and_does_not_duplicate_history, {
    let first = connect("governed-import-a").await;
    let graph = first.graph_name_clone();
    let memory = mem("governed-import", 3, Visibility::Org);
    let import_key = format!("backup:{}", graph_suffix());
    assert!(first
        .import_batch_once(&import_key, &[memory.clone()], &[])
        .await
        .unwrap());
    drop(first);

    let url = falkor_url().unwrap();
    let restarted = FalkorStorage::connect(
        FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: graph,
            org_id: "test-org".into(),
            node_id: "governed-import-b".into(),
        },
        ontology(),
    )
    .await
    .unwrap();
    assert!(!restarted
        .import_batch_once(&import_key, &[memory.clone()], &[])
        .await
        .unwrap());
    let assertions = restarted
        .query_cypher(&CypherQuery {
            template_id: "integration_memory_assertion_count",
            params: serde_json::json!({ "id": id_hex(&memory.id.0) }),
            read_only: true,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
    assert_eq!(assertions.rows, vec![serde_json::json!([1])]);
    assert_eq!(
        restarted.get_memory(&memory.id).await.unwrap().unwrap().id,
        memory.id
    );
});

itest!(
    migration_compare_and_set_preserves_a_concurrent_current_write,
    {
        let storage = connect("migration-cas").await;
        let memory = mem("migration-old", 3, Visibility::Org);
        storage.upsert_memory(&memory).await.unwrap();
        let captured = storage.get_memory(&memory.id).await.unwrap().unwrap();
        let captured_lsn = captured.lsn.value;

        let mut concurrent = captured.clone();
        concurrent.title = "migration-concurrent".into();
        storage.upsert_memory(&concurrent).await.unwrap();
        let migration = storage
        .query_cypher(&CypherQuery {
            template_id: "migrate_memory_schema_v1",
            params: serde_json::json!({
                "id": id_hex(&captured.id.0),
                "memory_type_label": ontology().memory_type_names[captured.memory_type as usize],
                "memory_type_id": captured.memory_type,
                "props_json": serde_json::to_string(&captured).unwrap(),
                "tags": Vec::<String>::new(),
                "entity_ids": Vec::<String>::new(),
                "tenant_id": captured.context.tenant_id,
                "user_id": captured.context.user_id,
                "project_id": captured.context.project_id,
                "team_id": captured.context.team_id,
                "visibility": captured.visibility as u8,
                "valid_from": captured.valid_from.to_rfc3339(),
                "valid_until": captured.valid_until.map(|time| time.to_rfc3339()),
                "invalidated_by": captured.invalidated_by.map(|id| id_hex(&id.0)),
                "recorded_at": captured.recorded_at.to_rfc3339(),
                "lsn": captured_lsn,
                "expected_schema_version": 1,
                "migration_token": "",
            }),
            read_only: false,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
        assert!(
            migration.rows.is_empty(),
            "stale captured LSN must lose the CAS"
        );
        let current = storage.get_memory(&memory.id).await.unwrap().unwrap();
        assert_eq!(current.title.as_str(), "migration-concurrent");
        assert!(current.lsn.value > captured_lsn);
    }
);

itest!(
    future_schema_transition_blocks_every_stale_v0_migration_write,
    {
        let storage = connect("migration-future-race").await;
        let memory = mem("future-owned", 3, Visibility::Org);
        storage.upsert_memory(&memory).await.unwrap();
        storage.make_legacy_schema_for_testing().await.unwrap();
        let captured = storage.get_memory(&memory.id).await.unwrap().unwrap();
        storage
            .query_cypher(&CypherQuery {
                template_id: "claim_schema_v0",
                params: serde_json::json!({ "migration_token": "future-test-owner" }),
                read_only: false,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        storage
            .query_cypher(&CypherQuery {
                template_id: "integration_make_future_schema_without_fingerprint",
                params: serde_json::json!({ "version": 2 }),
                read_only: false,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        let attempted = storage
        .query_cypher(&CypherQuery {
            template_id: "migrate_memory_schema_v1",
            params: serde_json::json!({
                "id": id_hex(&captured.id.0),
                "memory_type_label": ontology().memory_type_names[captured.memory_type as usize],
                "memory_type_id": captured.memory_type,
                "props_json": serde_json::to_string(&captured).unwrap(),
                "tags": Vec::<String>::new(),
                "entity_ids": Vec::<String>::new(),
                "tenant_id": "wrong-future-overwrite",
                "user_id": captured.context.user_id,
                "project_id": captured.context.project_id,
                "team_id": captured.context.team_id,
                "visibility": captured.visibility as u8,
                "valid_from": captured.valid_from.to_rfc3339(),
                "valid_until": captured.valid_until.map(|time| time.to_rfc3339()),
                "invalidated_by": captured.invalidated_by.map(|id| id_hex(&id.0)),
                "recorded_at": captured.recorded_at.to_rfc3339(),
                "lsn": captured.lsn.value,
                "expected_schema_version": 0,
                "migration_token": "future-test-owner",
            }),
            read_only: false,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
        assert!(attempted.rows.is_empty());
        let finish = storage
            .query_cypher(&CypherQuery {
                template_id: "finish_schema_migration_v1",
                params: serde_json::json!({
                    "from_version": 0,
                    "to_version": 1,
                    "migration_token": "future-test-owner",
                }),
                read_only: false,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert!(finish.rows.is_empty());
        assert_ne!(
            storage
                .get_memory(&memory.id)
                .await
                .unwrap()
                .unwrap()
                .context
                .tenant_id
                .as_deref(),
            Some("wrong-future-overwrite")
        );
        let schema = storage
            .query_cypher(&CypherQuery {
                template_id: "read_schema_version",
                params: serde_json::json!({}),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert_eq!(schema.rows, vec![serde_json::json!([2])]);
    }
);

itest!(
    regional_relationship_order_uses_persisted_relationship_id_tiebreaker,
    {
        let storage = connect("regional-order").await;
        let mut from = mem("regional-from", 3, Visibility::Org);
        from.id = MemoryId([1; 16]);
        let mut to = mem("regional-to", 3, Visibility::Org);
        to.id = MemoryId([2; 16]);
        storage
            .upsert_batch(&[from.clone(), to.clone()], &[])
            .await
            .unwrap();
        let kind = exocortex_kernel::kinds::FIXES;
        let mut left = rel(from.id, to.id, kind.0);
        left.id = RelationshipId([0x10; 16]);
        let mut right = left.clone();
        right.id = RelationshipId([0x20; 16]);
        storage
            .upsert_batch(&[], &[right.clone(), left.clone()])
            .await
            .unwrap();

        let rows = storage
            .relationships_in_region(
                &RegionKey {
                    org: "test-org".into(),
                    project: "proj".into(),
                    memory_type: 3,
                },
                10,
            )
            .await
            .unwrap();
        let tuples: Vec<_> = rows
            .iter()
            .map(|row| (row.from, row.to, row.kind, row.id))
            .collect();
        assert!(tuples.windows(2).all(|pair| pair[0] < pair[1]));
        let forward: Vec<_> = rows
            .iter()
            .filter(|row| row.from == from.id && row.to == to.id && row.kind == kind)
            .map(|row| row.id)
            .collect();
        assert_eq!(forward, vec![left.id, right.id]);
    }
);

itest!(
    soft_delete_serializes_the_new_recorded_time_for_both_row_kinds,
    {
        let s = connect("delete-recorded-at").await;
        let from = mem("delete-from", 3, Visibility::Org);
        let to = mem("delete-to", 3, Visibility::Org);
        let relationship = rel(from.id, to.id, exocortex_kernel::kinds::FIXES.0);
        s.upsert_batch(&[from.clone(), to], std::slice::from_ref(&relationship))
            .await
            .unwrap();
        s.delete_memory(&from.id).await.unwrap();
        s.delete_relationship(&relationship.id).await.unwrap();

        let closed_memory = s.get_memory(&from.id).await.unwrap().unwrap();
        let closed_relationship = s.get_relationship(&relationship.id).await.unwrap().unwrap();
        assert!(closed_memory.valid_until.is_some());
        assert!(closed_memory.recorded_at > from.recorded_at);
        assert!(closed_relationship.valid_until.is_some());
        assert!(closed_relationship.recorded_at > relationship.recorded_at);
    }
);

itest!(find_by_entity_reads_persisted_memory_entity_ids, {
    let s = connect("entity-query").await;
    let entity = EntityId([9; 16]);
    let mut matching = mem("matching-entity", 3, Visibility::Org);
    matching.context.entities.push(entity);
    let other = mem("other-entity", 3, Visibility::Org);
    s.upsert_batch(&[matching.clone(), other], &[])
        .await
        .expect("persist canonical memory contexts");

    let rows = s
        .find_by_entity(
            &entity,
            &MemoryFilter {
                limit: 10,
                visibility_ctx: VisibilityContext {
                    user_id: "user-1".into(),
                    org_id: "test-org".into(),
                    project_ids: ["proj".into()].into_iter().collect(),
                    max_visibility: Visibility::Org,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("entity lookup");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, matching.id);
});

itest!(
    attribute_cohort_uses_scalar_index_and_tracks_replacements,
    {
        let graph = format!("exocortex_test_{}", graph_suffix());
        let s = connect_graph("attribute-index", graph.clone()).await;
        let mut matching = mem("attribute-indexed", 3, Visibility::Org);
        matching.tags.push("needle".into());
        s.upsert_memory(&matching)
            .await
            .expect("atomically persist row and attribute posting");

        let rows = s
            .memories_sharing_attributes(&["needle".into()], &[], 10)
            .await
            .expect("indexed tag lookup");
        assert_eq!(
            rows.iter().map(|row| row.id).collect::<Vec<_>>(),
            [matching.id]
        );

        matching.tags.clear();
        matching.tags.push("replacement".into());
        s.upsert_memory(&matching)
            .await
            .expect("atomically replace row and attribute posting");
        assert!(s
            .memories_sharing_attributes(&["needle".into()], &[], 10)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            s.memories_sharing_attributes(&["replacement".into()], &[], 10)
                .await
                .unwrap()
                .len(),
            1
        );

        let redis_url = std::env::var("REDIS_URL")
            .unwrap_or_else(|_| falkor_url().unwrap().replacen("falkor://", "redis://", 1));
        let client = redis::Client::open(redis_url).expect("profile client");
        let mut connection = client
            .get_multiplexed_async_connection()
            .await
            .expect("profile connection");
        let profile: redis::Value = redis::cmd("GRAPH.PROFILE")
        .arg(&graph)
        .arg("UNWIND ['t:replacement'] AS key MATCH (attribute:_MemoryAttribute {key: key})-[:_INDEXES_MEMORY]->(m:Memory) RETURN DISTINCT m ORDER BY m.lsn ASC LIMIT 10")
        .query_async(&mut connection)
        .await
        .expect("profile production query shape");
        let plan = format!("{profile:?}");
        assert!(plan.contains("Node By Index Scan"), "{plan}");
        assert!(!plan.contains("Node By Label Scan"), "{plan}");
    }
);

itest!(find_by_entity_filters_tenant_before_limit, {
    let s = connect("entity-tenant-limit").await;
    let entity = EntityId([10; 16]);
    let mut matching = mem("matching-tenant", 3, Visibility::Org);
    matching.context.entities.push(entity);
    let mut tenantless = mem("tenantless", 3, Visibility::Org);
    tenantless.context.entities.push(entity);
    tenantless.context.tenant_id = None;
    tenantless.recorded_at = matching.recorded_at + Duration::seconds(1);
    s.upsert_batch(&[matching.clone(), tenantless], &[])
        .await
        .unwrap();

    let rows = s
        .find_by_entity(
            &entity,
            &MemoryFilter {
                limit: 1,
                visibility_ctx: VisibilityContext {
                    user_id: "user-1".into(),
                    org_id: "test-org".into(),
                    project_ids: ["proj".into()].into_iter().collect(),
                    max_visibility: Visibility::Org,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        rows.iter().map(|memory| memory.id).collect::<Vec<_>>(),
        [matching.id]
    );
});

itest!(
    startup_migrates_legacy_entity_index_and_temporal_assertions,
    {
        let first = connect("legacy-schema-a").await;
        let graph = first.graph_name_clone();
        let entity = EntityId([11; 16]);
        let mut from = mem("legacy-from", 3, Visibility::Org);
        from.context.tenant_id = None;
        from.context.entities.push(entity);
        let mut to = mem("legacy-to", 3, Visibility::Org);
        to.context.tenant_id = None;
        let relationship = rel(from.id, to.id, exocortex_kernel::kinds::FIXES.0);
        first
            .upsert_batch(&[from.clone(), to.clone()], &[relationship])
            .await
            .expect("seed current rows and v1 assertions");
        first
            .make_legacy_schema_for_testing()
            .await
            .expect("downgrade graph to the pre-v1 shape");
        drop(first);

        let url = falkor_url().unwrap();
        let restarted = FalkorStorage::connect(
            FalkorConfig {
                falkor_url: url.clone(),
                redis_url: std::env::var("REDIS_URL")
                    .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
                graph_name: graph,
                org_id: "test-org".into(),
                node_id: "legacy-schema-b".into(),
            },
            ontology(),
        )
        .await
        .expect("startup migration succeeds");
        assert_eq!(
            restarted.migration_peak_rows_for_testing(),
            1,
            "migration retains only the row currently being transformed"
        );

        let rows = restarted
            .find_by_entity(
                &entity,
                &MemoryFilter {
                    limit: 10,
                    visibility_ctx: VisibilityContext {
                        user_id: "user-1".into(),
                        org_id: "test-org".into(),
                        project_ids: ["proj".into()].into_iter().collect(),
                        max_visibility: Visibility::Org,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .expect("legacy entity ids are denormalized at startup");
        assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), [from.id]);
        assert_eq!(
            rows[0].context.tenant_id.as_deref(),
            Some("test-org"),
            "genuine pre-tenant canonical JSON is adopted by the configured graph org"
        );
        let state = restarted
            .get_state_at(Utc::now() + Duration::seconds(1))
            .await
            .expect("bootstrapped temporal state");
        assert_eq!(state.memory_count, 2);
        assert_eq!(state.relationship_count, 2, "edge plus required inverse");
    }
);

itest!(
    concurrent_compatible_migrators_share_one_recoverable_owner,
    {
        let graph = format!("exocortex_test_{}", graph_suffix());
        let first = connect_graph("migration-owner-seed", graph.clone()).await;
        let memory = mem("migration-owner-row", 3, Visibility::Org);
        first.upsert_memory(&memory).await.unwrap();
        first.make_legacy_schema_for_testing().await.unwrap();
        drop(first);

        let url = falkor_url().unwrap();
        let config = |node: &str| FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: graph.clone(),
            org_id: "test-org".into(),
            node_id: node.into(),
        };
        let (left, right) = tokio::join!(
            FalkorStorage::connect(config("migration-owner-left"), ontology()),
            FalkorStorage::connect(config("migration-owner-right"), ontology()),
        );
        let left = left.expect("first compatible connector succeeds");
        let right = right.expect("waiting compatible connector accepts target schema");
        assert_eq!(
            left.get_memory(&memory.id).await.unwrap().unwrap().id,
            memory.id
        );
        assert_eq!(
            right.get_memory(&memory.id).await.unwrap().unwrap().id,
            memory.id
        );
        let assertions = left
            .query_cypher(&CypherQuery {
                template_id: "integration_memory_assertion_count",
                params: serde_json::json!({ "id": id_hex(&memory.id.0) }),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert_eq!(assertions.rows, vec![serde_json::json!([1])]);
        let schema = right
            .query_cypher(&CypherQuery {
                template_id: "read_schema_version",
                params: serde_json::json!({}),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert_eq!(schema.rows, vec![serde_json::json!([1])]);
    }
);

itest!(snapshot_frontier_failure_is_not_reported_as_lsn_zero, {
    let storage = connect("snapshot-frontier-failure").await;
    storage.fail_next_backend_lsn_for_testing();
    let result = storage.get_state_at(Utc::now()).await;
    assert!(matches!(
        result,
        Err(StorageError::Backend(detail))
            if detail == "injected backend LSN frontier failure"
    ));
});

itest!(ingest_settlement_survives_backend_reconnect, {
    let first = connect("ingest-restart-a").await;
    let graph = first.graph_name_clone();
    let key = IngestBatchKey {
        org_id: "test-org".into(),
        producer_id: "producer".into(),
        batch_id: format!("restart-{}", graph_suffix()).into(),
    };
    let committed = mem("first-ingest", 3, Visibility::Org);
    let outcome = first
        .commit_ingest_batch(&key, &[committed.clone()], &[], 1)
        .await
        .expect("first atomic ingest");
    let original = match outcome {
        IngestCommitOutcome::Committed { settled, .. } => settled,
        other => panic!("expected first commit, got {other:?}"),
    };
    drop(first);

    let url = falkor_url().unwrap();
    let restarted = FalkorStorage::connect(
        FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: graph,
            org_id: "test-org".into(),
            node_id: "ingest-restart-b".into(),
        },
        ontology(),
    )
    .await
    .expect("reconnect same durable graph");
    let must_not_commit = mem("second-ingest", 3, Visibility::Org);
    let replay = restarted
        .commit_ingest_batch(&key, &[must_not_commit.clone()], &[], 1)
        .await
        .expect("settled replay");
    let replay = match replay {
        IngestCommitOutcome::Duplicate(settled) => settled,
        other => panic!("expected durable duplicate, got {other:?}"),
    };
    assert_eq!(
        replay, original,
        "reconnect returns the exact settled result"
    );
    assert!(restarted.get_memory(&committed.id).await.unwrap().is_some());
    assert!(restarted
        .get_memory(&must_not_commit.id)
        .await
        .unwrap()
        .is_none());
});

itest!(
    ingest_effect_outbox_survives_reconnect_and_acknowledges_once,
    {
        let first = connect("ingest-outbox-a").await;
        let graph = first.graph_name_clone();
        let key = IngestBatchKey {
            org_id: "test-org".into(),
            producer_id: "producer".into(),
            batch_id: format!("outbox-{}", graph_suffix()).into(),
        };
        let memory = mem("outbox-memory", 3, Visibility::Org);
        let effect = PostIngestEffect {
            effect_id: format!("{}/{}/{}", key.org_id, key.producer_id, key.batch_id).into(),
            session_memory_ids: vec![memory.id],
            region_deltas: vec![IngestRegionDelta {
                region: RegionKey {
                    org: "test-org".into(),
                    project: "proj".into(),
                    memory_type: memory.memory_type,
                },
                memories: 1,
                relationships: 0,
            }],
        };
        assert!(matches!(
            first
                .commit_ingest_batch_with_effect(&key, &[memory.clone()], &[], 1, &effect)
                .await
                .unwrap(),
            IngestCommitOutcome::Committed { .. }
        ));
        drop(first);

        let url = falkor_url().unwrap();
        let restarted = Arc::new(
            FalkorStorage::connect(
                FalkorConfig {
                    falkor_url: url.clone(),
                    redis_url: std::env::var("REDIS_URL")
                        .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
                    graph_name: graph,
                    org_id: "test-org".into(),
                    node_id: "ingest-outbox-b".into(),
                },
                ontology(),
            )
            .await
            .unwrap(),
        );
        let contender = FalkorStorage::connect(
            FalkorConfig {
                falkor_url: url.clone(),
                redis_url: std::env::var("REDIS_URL")
                    .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
                graph_name: restarted.graph_name_clone(),
                org_id: "test-org".into(),
                node_id: "ingest-outbox-c".into(),
            },
            ontology(),
        )
        .await
        .unwrap();
        assert_eq!(
            restarted.pending_ingest_effects(10).await.unwrap(),
            [effect.clone()]
        );
        assert!(matches!(
            restarted
                .commit_ingest_batch_with_effect(&key, &[memory.clone()], &[], 1, &effect)
                .await
                .unwrap(),
            IngestCommitOutcome::Duplicate(_)
        ));
        assert_eq!(
            restarted.pending_ingest_effects(10).await.unwrap(),
            [effect.clone()]
        );
        let peer = mem("outbox-peer", 3, Visibility::Org);
        let derived = rel(memory.id, peer.id, 1);
        let first_memories = [peer.clone()];
        let second_memories = [peer.clone()];
        let first_relationships = [derived.clone()];
        let second_relationships = [derived.clone()];
        let (first_once, second_once) = tokio::join!(
            restarted.upsert_batch_once(
                "reasoning:live-effect",
                &first_memories,
                &first_relationships,
            ),
            contender.upsert_batch_once(
                "reasoning:live-effect",
                &second_memories,
                &second_relationships,
            ),
        );
        assert_eq!(
            usize::from(matches!(first_once, Ok(true)))
                + usize::from(matches!(second_once, Ok(true))),
            1,
            "exactly one independent live client commits; a publication owner may make the loser retry"
        );
        let assertion_count = restarted
            .query_cypher(&CypherQuery {
                template_id: "integration_relationship_assertion_count",
                params: serde_json::json!({ "id": id_hex(&derived.id.0) }),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert_eq!(assertion_count.rows, vec![serde_json::json!([1])]);
        assert!(restarted
            .upsert_batch_once("reasoning:live-no-output", &[], &[])
            .await
            .unwrap());
        assert!(!contender
            .upsert_batch_once("reasoning:live-no-output", &[], &[])
            .await
            .unwrap());
        let repair_peer = mem("outbox-repair-peer", 3, Visibility::Org);
        let repair_edge = rel(memory.id, repair_peer.id, 1);
        let region = RegionKey {
            org: "test-org".into(),
            project: "proj".into(),
            memory_type: 3,
        };
        let mut feed = contender.subscribe_invalidations(&region).await.unwrap();
        restarted.fail_next_publish_for_testing();
        assert!(restarted
            .upsert_batch_once(
                "reasoning:publish-repair",
                &[repair_peer.clone()],
                &[repair_edge.clone()],
            )
            .await
            .is_err());
        assert!(!contender
            .upsert_batch_once("reasoning:publish-repair", &[], &[])
            .await
            .unwrap());
        tokio::time::timeout(scaled(StdDuration::from_secs(2)), async {
            loop {
                if matches!(feed.next().await, Some(Ok(Invalidation::RelationshipUpserted { id, .. })) if id == repair_edge.id) {
                    break;
                }
            }
        })
        .await
        .unwrap_or_else(|elapsed| {
            panic!("marker replay republishes the committed relationship invalidation: {elapsed:?}; load averages {}", load_averages())
        });
        let retained_payloads = restarted
            .query_cypher(&CypherQuery {
                template_id: "integration_idempotent_publication_payload_count",
                params: serde_json::json!({ "operation_key": "reasoning:publish-repair" }),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert_eq!(
            retained_payloads.rows,
            vec![serde_json::json!([0])],
            "completed marker releases its no-longer-needed publication payload"
        );
        let lease_peer = mem("outbox-lease-peer", 3, Visibility::Org);
        let lease_edge = rel(memory.id, lease_peer.id, 1);
        restarted.pause_next_publish_for_testing();
        let owner_storage = restarted.clone();
        let owner_edge = lease_edge.clone();
        let owner = tokio::spawn(async move {
            owner_storage
                .upsert_batch_once("reasoning:lease-loss", &[lease_peer], &[owner_edge])
                .await
        });
        restarted.wait_for_paused_publish_for_testing().await;
        contender
            .query_cypher(&CypherQuery {
                template_id: "integration_expire_idempotent_publication_claim",
                params: serde_json::json!({ "operation_key": "reasoning:lease-loss" }),
                read_only: false,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        restarted.release_paused_publish_for_testing();
        assert!(
            owner.await.unwrap().is_err(),
            "expired owner cannot report publication success before takeover"
        );
        assert!(!contender
            .upsert_batch_once("reasoning:lease-loss", &[], &[])
            .await
            .unwrap());
        let (claim_a, claim_b) = tokio::join!(
            restarted.claim_ingest_effect("worker-a", 2_000),
            contender.claim_ingest_effect("worker-b", 2_000),
        );
        let (winner, loser, first_generation) = match (claim_a.unwrap(), claim_b.unwrap()) {
            (Some(claimed), None) => {
                assert_eq!(claimed.effect, effect);
                ("worker-a", "worker-b", claimed.delivery_generation)
            }
            (None, Some(claimed)) => {
                assert_eq!(claimed.effect, effect);
                ("worker-b", "worker-a", claimed.delivery_generation)
            }
            claims => panic!("exactly one simultaneous live claimant must win: {claims:?}"),
        };
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(restarted
            .renew_ingest_effect_claim(effect.effect_id.as_str(), winner, 3_000)
            .await
            .unwrap());
        assert!(!restarted
            .renew_ingest_effect_claim(effect.effect_id.as_str(), loser, 3_000)
            .await
            .unwrap());
        tokio::time::sleep(std::time::Duration::from_millis(2_000)).await;
        assert!(
            contender
                .claim_ingest_effect(loser, 30_000)
                .await
                .unwrap()
                .is_none(),
            "renewal must exclude live contenders beyond the original lease"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
        assert!(
            !restarted
                .acknowledge_ingest_effect(effect.effect_id.as_str(), winner)
                .await
                .unwrap(),
            "an expired live owner cannot acknowledge before reclaim"
        );
        let reclaimed = contender
            .claim_ingest_effect(loser, 30_000)
            .await
            .unwrap()
            .expect("an abandoned claim becomes retryable after its deadline");
        assert_eq!(reclaimed.effect, effect);
        assert!(reclaimed.delivery_generation > first_generation);
        assert!(!restarted
            .acknowledge_ingest_effect(effect.effect_id.as_str(), winner)
            .await
            .unwrap());
        assert!(restarted
            .acknowledge_ingest_effect(effect.effect_id.as_str(), loser)
            .await
            .unwrap());
        restarted
            .query_cypher(&CypherQuery {
                template_id: "integration_clear_ingest_effect_generation",
                params: serde_json::json!({ "effect_id": effect.effect_id }),
                read_only: false,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert!(restarted
            .pending_ingest_effects(10)
            .await
            .unwrap()
            .is_empty());
        let cleanups = restarted.pending_ingest_effect_cleanups(10).await.unwrap();
        assert_eq!(cleanups.len(), 1);
        assert_eq!(cleanups[0].effect, effect);
        assert!(cleanups[0].delivery_generation > reclaimed.delivery_generation);
        assert!(cleanups[0].retain_legacy_identity);
        assert!(restarted
            .claim_ingest_effect("worker-after-ack", 30_000)
            .await
            .unwrap()
            .is_none());
        assert!(restarted
            .complete_ingest_effect_cleanup(effect.effect_id.as_str())
            .await
            .unwrap());
        assert!(restarted
            .pending_ingest_effect_cleanups(10)
            .await
            .unwrap()
            .is_empty());
    }
);

itest!(distinct_ingest_effect_claims_are_globally_serialized, {
    let store = connect("distinct-effect-claims").await;
    for suffix in ["a", "b"] {
        let key = IngestBatchKey {
            org_id: "test-org".into(),
            producer_id: "producer".into(),
            batch_id: suffix.into(),
        };
        let effect = PostIngestEffect {
            effect_id: format!("effect-{suffix}").into(),
            session_memory_ids: vec![],
            region_deltas: vec![],
        };
        assert!(matches!(
            store
                .commit_ingest_batch_with_effect(&key, &[], &[], 0, &effect)
                .await
                .unwrap(),
            IngestCommitOutcome::Committed { .. }
        ));
    }

    let first = store
        .claim_ingest_effect("first-worker", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.effect.effect_id.as_str(), "effect-a");
    assert!(!first.retain_legacy_identity);
    assert!(store
        .claim_ingest_effect("blocked-worker", 30_000)
        .await
        .unwrap()
        .is_none());
    assert!(store
        .acknowledge_ingest_effect(first.effect.effect_id.as_str(), "first-worker")
        .await
        .unwrap());
    let second = store
        .claim_ingest_effect("second-worker", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.effect.effect_id.as_str(), "effect-b");
    assert!(!second.retain_legacy_identity);
    assert!(second.delivery_generation > first.delivery_generation);
});

// D74: one effect that can never be delivered must not hold every later
// effect behind its expired claim.
itest!(poison_effect_parks_and_only_a_new_build_resumes_it, {
    let store = connect("parked-effect").await;
    for effect_id in ["0000-poison", "ffff-healthy"] {
        let key = IngestBatchKey {
            org_id: "test-org".into(),
            producer_id: "producer".into(),
            batch_id: format!("parked-{effect_id}-{}", graph_suffix()).into(),
        };
        let effect = PostIngestEffect {
            effect_id: effect_id.into(),
            session_memory_ids: vec![],
            region_deltas: vec![],
        };
        assert!(matches!(
            store
                .commit_ingest_batch_with_effect(&key, &[], &[], 0, &effect)
                .await
                .unwrap(),
            IngestCommitOutcome::Committed { .. }
        ));
    }
    assert_eq!(
        store.resume_parked_ingest_effects("1.0.0").await.unwrap(),
        0
    );

    // Every failure releases the claim at once, so the bound is five quick
    // attempts rather than five expired 30s leases.
    for attempt in 1..=MAX_INGEST_EFFECT_ATTEMPTS {
        let claimed = store
            .claim_ingest_effect("worker", 30_000)
            .await
            .unwrap()
            .expect("a claimable effect");
        assert_eq!(claimed.effect.effect_id.as_str(), "0000-poison");
        let parked = store
            .fail_ingest_effect("0000-poison", "worker", "boom", &immediate_retry())
            .await
            .unwrap();
        assert_eq!(parked, attempt == MAX_INGEST_EFFECT_ATTEMPTS);
    }

    let healthy = store
        .claim_ingest_effect("worker", 30_000)
        .await
        .unwrap()
        .expect("the effect behind the parked one is claimable");
    assert_eq!(healthy.effect.effect_id.as_str(), "ffff-healthy");
    assert!(store
        .acknowledge_ingest_effect("ffff-healthy", "worker")
        .await
        .unwrap());
    assert_eq!(
        store.ingest_effect_backlog().await.unwrap(),
        IngestEffectBacklog {
            pending: 1,
            parked: 1
        }
    );

    // The same build leaves parked work parked.
    assert_eq!(
        store.resume_parked_ingest_effects("1.0.0").await.unwrap(),
        0
    );
    assert!(store
        .claim_ingest_effect("worker", 30_000)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        store.resume_parked_ingest_effects("1.0.1").await.unwrap(),
        1
    );
    assert_eq!(
        store.ingest_effect_backlog().await.unwrap(),
        IngestEffectBacklog {
            pending: 1,
            parked: 0
        }
    );

    // A lost claim records nothing.
    let resumed = store
        .claim_ingest_effect("worker", 30_000)
        .await
        .unwrap()
        .expect("the resumed effect is claimable");
    assert_eq!(resumed.effect.effect_id.as_str(), "0000-poison");
    assert!(!store
        .fail_ingest_effect("0000-poison", "not-the-worker", "boom", &immediate_retry(),)
        .await
        .unwrap());
    assert!(
        store
            .claim_ingest_effect("other-worker", 30_000)
            .await
            .unwrap()
            .is_none(),
        "the rightful claim is still held"
    );
});

itest!(reclaim_of_pre_generation_claim_retains_legacy_identity, {
    let store = connect("legacy-reclaim").await;
    let key = IngestBatchKey {
        org_id: "test-org".into(),
        producer_id: "producer".into(),
        batch_id: format!("legacy-reclaim-{}", graph_suffix()).into(),
    };
    let effect = PostIngestEffect {
        effect_id: format!("{}/{}/{}", key.org_id, key.producer_id, key.batch_id).into(),
        session_memory_ids: vec![],
        region_deltas: vec![],
    };
    assert!(matches!(
        store
            .commit_ingest_batch_with_effect(&key, &[], &[], 0, &effect)
            .await
            .unwrap(),
        IngestCommitOutcome::Committed { .. }
    ));
    assert!(
        !store
            .claim_ingest_effect("pre-generation-worker", 1)
            .await
            .unwrap()
            .unwrap()
            .retain_legacy_identity
    );
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    store
        .query_cypher(&CypherQuery {
            template_id: "integration_clear_ingest_effect_generation",
            params: serde_json::json!({ "effect_id": effect.effect_id }),
            read_only: false,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
    let reclaimed = store
        .claim_ingest_effect("current-worker", 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reclaimed.effect, effect);
    assert!(
        reclaimed.retain_legacy_identity,
        "a row claimed before delivery generations existed must keep its Redis marker"
    );
    assert!(store
        .acknowledge_ingest_effect(effect.effect_id.as_str(), "current-worker")
        .await
        .unwrap());
    let cleanups = store.pending_ingest_effect_cleanups(10).await.unwrap();
    assert_eq!(cleanups.len(), 1);
    assert!(cleanups[0].retain_legacy_identity);
    assert!(store
        .complete_ingest_effect_cleanup(effect.effect_id.as_str())
        .await
        .unwrap());
    assert!(store
        .pending_ingest_effect_cleanups(10)
        .await
        .unwrap()
        .is_empty());
});

itest!(corrupt_ingest_settlement_fails_closed_on_retry, {
    for (case, accepted, rejected, assigned_lsn) in [
        (
            "wrong-type",
            serde_json::json!("1"),
            serde_json::json!(0),
            serde_json::json!(1),
        ),
        (
            "negative",
            serde_json::json!(1),
            serde_json::json!(-1),
            serde_json::json!(1),
        ),
        (
            "overflow",
            serde_json::json!(u64::from(u32::MAX) + 1),
            serde_json::json!(0),
            serde_json::json!(1),
        ),
    ] {
        let storage = connect(&format!("ingest-corrupt-{case}")).await;
        let key = IngestBatchKey {
            org_id: "test-org".into(),
            producer_id: "producer".into(),
            batch_id: format!("corrupt-{case}-{}", graph_suffix()).into(),
        };
        let committed = mem(&format!("committed-{case}"), 3, Visibility::Org);
        storage
            .commit_ingest_batch(&key, &[committed.clone()], &[], 1)
            .await
            .unwrap();
        storage
            .query_cypher(&CypherQuery {
                template_id: "integration_corrupt_ingest_settlement",
                params: serde_json::json!({
                    "org_id": key.org_id,
                    "producer_id": key.producer_id,
                    "batch_id": key.batch_id,
                    "accepted": accepted,
                    "rejected": rejected,
                    "assigned_lsn": assigned_lsn,
                }),
                read_only: false,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();

        let must_not_commit = mem(&format!("must-not-commit-{case}"), 3, Visibility::Org);
        assert!(matches!(
            storage
                .commit_ingest_batch(&key, &[must_not_commit.clone()], &[], 1)
                .await,
            Err(StorageError::CorruptMetadata {
                key: "ingest_settlement",
                ..
            })
        ));
        assert!(storage.get_memory(&committed.id).await.unwrap().is_some());
        assert!(storage
            .get_memory(&must_not_commit.id)
            .await
            .unwrap()
            .is_none());
    }
});

itest!(credential_bearing_backend_url_errors_are_redacted, {
    const SENTINEL: &str = "R6_Q3_URL_CREDENTIAL_SENTINEL_8d92e4";
    let live_falkor = falkor_url().unwrap();
    let cases = [
        (
            format!("falkor://sentinel:{SENTINEL}@["),
            "redis://127.0.0.1:1".to_string(),
        ),
        (
            live_falkor.clone(),
            format!("redis://sentinel:{SENTINEL}@["),
        ),
        (
            live_falkor,
            format!("redis://sentinel:{SENTINEL}@127.0.0.1:1"),
        ),
    ];
    for (index, (falkor_url, redis_url)) in cases.into_iter().enumerate() {
        let error = match FalkorStorage::connect(
            FalkorConfig {
                falkor_url,
                redis_url,
                graph_name: format!("credential_redaction_{}_{}", graph_suffix(), index),
                org_id: "test-org".into(),
                node_id: "credential-redaction".into(),
            },
            ontology(),
        )
        .await
        {
            Ok(_) => panic!("malformed or unreachable credential-bearing URL must fail"),
            Err(error) => error,
        };
        let diagnostic = format!("{error}\n{error:?}");
        assert!(
            !diagnostic.contains(SENTINEL),
            "backend diagnostic reproduced URL credential: {diagnostic}"
        );
    }
});

itest!(fingerprint_mismatch_aborts_startup, {
    // First process pins the fingerprint.
    let s = connect("node-1").await;
    let graph = s.graph_name_clone();
    drop(s);
    // Second process with a MEANING-CHANGED ontology (an existing kind
    // renamed: stored rows labelled by the old name would silently
    // re-resolve) must refuse. Since OC-PRD D3, an APPENDED kind at an
    // unused id is a non-event instead — see
    // appended_kind_boots_as_a_superset below.
    let mut altered = pack_def();
    altered.kinds[4].display_name = "DriftedRenamedKind".into();
    let onto2 = Arc::new(exocortex_kernel::Ontology::from_packs(vec![altered]).unwrap());
    let url = falkor_url().unwrap();
    let cfg = FalkorConfig {
        falkor_url: url.clone(),
        redis_url: std::env::var("REDIS_URL")
            .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
        graph_name: graph,
        org_id: "test-org".into(),
        node_id: "node-2".into(),
    };
    let err = match FalkorStorage::connect(cfg, onto2).await {
        Ok(_) => panic!("expected fingerprint mismatch"),
        Err(e) => e,
    };
    assert!(
        matches!(
            err,
            exocortex_storage::StorageError::FingerprintMismatch { .. }
        ),
        "expected FingerprintMismatch, got {err:?}"
    );
});

itest!(appended_kind_boots_as_a_superset, {
    // OC-PRD D3: appending a kind at an unused id cannot reinterpret
    // stored rows, so booting it against the pinned graph is allowed
    // and advances the pin (retaining the prior fingerprint for the
    // producer rolling window).
    let s = connect("superset-1").await;
    let graph = s.graph_name_clone();
    let prior = s.recognized_ontology_fingerprints();
    assert_eq!(prior.len(), 1);
    drop(s);
    let mut grown = pack_def();
    grown.kinds.push(exocortex_kernel::RelMeta {
        id: exocortex_kernel::RelKindId(0x8000_0000 | 0x0200),
        display_name: "FutureKind".into(),
        bucket: exocortex_kernel::RelBucket::Extension(9),
        inverse: None,
        bidirectional: false,
        default_strength: 0.5,
        computed_only: false,
    });
    let onto2 = Arc::new(exocortex_kernel::Ontology::from_packs(vec![grown]).unwrap());
    let url = falkor_url().unwrap();
    let cfg = FalkorConfig {
        falkor_url: url.clone(),
        redis_url: std::env::var("REDIS_URL")
            .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
        graph_name: graph,
        org_id: "test-org".into(),
        node_id: "superset-2".into(),
    };
    let s2 = FalkorStorage::connect(cfg, onto2.clone())
        .await
        .expect("superset runtime boots");
    let recognized = s2.recognized_ontology_fingerprints();
    assert_eq!(
        recognized,
        vec![onto2.fingerprint.0, prior[0]],
        "advance retains the prior fingerprint"
    );
});

itest!(
    concurrent_initializers_cannot_overwrite_the_winning_fingerprint,
    {
        let url = falkor_url().unwrap();
        let graph_name = format!("fingerprint-cas-{}", graph_suffix());
        let config = |node: &str| FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: graph_name.clone(),
            org_id: "test-org".into(),
            node_id: node.into(),
        };
        let first_ontology = ontology();
        // Structurally incompatible (an existing kind renamed), not a
        // forged hash: since OC-PRD the pin compares ontology
        // structure, which is strictly stronger than hash equality.
        let mut incompatible_pack = pack_def();
        incompatible_pack.kinds[4].display_name = "OtherName".into();
        let incompatible =
            Arc::new(exocortex_kernel::Ontology::from_packs(vec![incompatible_pack]).unwrap());
        let (first, second) = tokio::join!(
            FalkorStorage::connect(config("fingerprint-cas-a"), first_ontology),
            FalkorStorage::connect(config("fingerprint-cas-b"), incompatible),
        );
        assert_eq!(
            usize::from(first.is_ok()) + usize::from(second.is_ok()),
            1,
            "exactly one incompatible initializer may pin the empty graph"
        );
        let loser = match (first, second) {
            (Err(error), Ok(_)) | (Ok(_), Err(error)) => error,
            _ => unreachable!("success count checked above"),
        };
        assert!(matches!(loser, StorageError::FingerprintMismatch { .. }));
    }
);

itest!(
    reconnect_repairs_post_migration_legacy_write_without_steady_read_queries,
    {
        let s = connect("legacy-after-migration").await;
        let graph = s.graph_name_clone();
        let mut legacy = mem("legacy-after-v1", 3, Visibility::Org);
        legacy.context.tenant_id = None;
        s.upsert_memory(&legacy).await.unwrap();
        let vc = VisibilityContext {
            user_id: "user-1".into(),
            org_id: "test-org".into(),
            project_ids: ["proj".into()].into_iter().collect(),
            max_visibility: Visibility::Org,
            ..Default::default()
        };
        assert!(matches!(
            s.get_memory_for(&legacy.id, &vc).await,
            Err(exocortex_storage::StorageError::PermissionDenied)
        ));

        s.query_cypher(&CypherQuery {
            template_id: "integration_remove_current_memory_assertion",
            params: serde_json::json!({ "id": id_hex(&legacy.id.0) }),
            read_only: false,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
        drop(s);
        let url = falkor_url().unwrap();
        let restarted = FalkorStorage::connect(
            FalkorConfig {
                falkor_url: url.clone(),
                redis_url: std::env::var("REDIS_URL")
                    .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
                graph_name: graph,
                org_id: "test-org".into(),
                node_id: "legacy-after-migration-restart".into(),
            },
            ontology(),
        )
        .await
        .expect("connect-time compatibility repair");
        assert!(
            restarted.take_legacy_repair_query_count() > 0,
            "compatibility probes execute during connection"
        );
        let repaired = restarted
            .get_memory_for(&legacy.id, &vc)
            .await
            .unwrap()
            .expect("legacy-shaped row is repaired during reconnect");
        assert_eq!(repaired.context.tenant_id.as_deref(), Some("test-org"));
        restarted.get_memories(&[legacy.id]).await.unwrap();
        restarted
            .find_by_entity(
                &EntityId([99; 16]),
                &MemoryFilter {
                    limit: 1,
                    visibility_ctx: vc.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut memory_stream = restarted.stream_all_memories().await;
        while memory_stream.next().await.is_some() {}
        drop(memory_stream);
        let mut relationship_stream = restarted.stream_all_relationships().await;
        while relationship_stream.next().await.is_some() {}
        drop(relationship_stream);
        assert_eq!(
            restarted.take_legacy_repair_query_count(),
            0,
            "canonical point reads must not run compatibility repair templates"
        );
    }
);

itest!(malformed_fingerprint_fails_closed_without_rewrite, {
    let s = connect("corrupt-fingerprint").await;
    let graph = s.graph_name_clone();
    let malformed = "0".repeat(63);
    s.query_cypher(&CypherQuery {
        template_id: "write_fingerprint",
        params: serde_json::json!({ "fp": malformed }),
        read_only: false,
        deadline: Utc::now() + Duration::seconds(5),
    })
    .await
    .unwrap();

    let url = falkor_url().unwrap();
    let cfg = FalkorConfig {
        falkor_url: url.clone(),
        redis_url: std::env::var("REDIS_URL")
            .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
        graph_name: graph,
        org_id: "test-org".into(),
        node_id: "corrupt-reader".into(),
    };
    let err = match FalkorStorage::connect(cfg, ontology()).await {
        Ok(_) => panic!("malformed fingerprint must fail startup"),
        Err(err) => err,
    };
    assert!(matches!(
        err,
        exocortex_storage::StorageError::CorruptMetadata {
            key: "ontology_fingerprint",
            ..
        }
    ));

    let persisted = s
        .query_cypher(&CypherQuery {
            template_id: "read_fingerprint",
            params: serde_json::json!({}),
            read_only: true,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
    assert_eq!(persisted.rows, vec![serde_json::json!([malformed])]);
});

itest!(
    future_schema_is_rejected_before_absent_fingerprint_is_pinned,
    {
        let first = connect("future-schema-a").await;
        let graph = first.graph_name_clone();
        first
            .make_future_schema_without_fingerprint_for_testing()
            .await
            .unwrap();
        let url = falkor_url().unwrap();
        let result = FalkorStorage::connect(
            FalkorConfig {
                falkor_url: url.clone(),
                redis_url: std::env::var("REDIS_URL")
                    .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
                graph_name: graph.clone(),
                org_id: "test-org".into(),
                node_id: "future-schema-b".into(),
            },
            ontology(),
        )
        .await;
        assert!(matches!(
            result,
            Err(StorageError::CorruptMetadata {
                key: "schema_version",
                ..
            })
        ));

        let fingerprint = first
            .query_cypher(&CypherQuery {
                template_id: "read_fingerprint",
                params: serde_json::json!({}),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert!(
            fingerprint.rows.is_empty(),
            "rejected startup did not pin a fingerprint"
        );
        let schema = first
            .query_cypher(&CypherQuery {
                template_id: "read_schema_version",
                params: serde_json::json!({}),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert_eq!(schema.rows, vec![serde_json::json!([2])]);
    }
);

itest!(atomic_schema_guard_refuses_fingerprint_mutation_directly, {
    let storage = connect("direct-schema-guard").await;
    storage
        .make_future_schema_without_fingerprint_for_testing()
        .await
        .unwrap();
    storage
        .query_cypher(&CypherQuery {
            template_id: "write_fingerprint_if_schema_compatible",
            params: serde_json::json!({
                "fp": "direct-guard-must-not-persist",
                "max_schema": 1,
            }),
            read_only: false,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
    let fingerprint = storage
        .query_cypher(&CypherQuery {
            template_id: "read_fingerprint",
            params: serde_json::json!({}),
            read_only: true,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
    assert!(
        fingerprint.rows.is_empty(),
        "atomic guard left fingerprint state unchanged"
    );
    let schema = storage
        .query_cypher(&CypherQuery {
            template_id: "read_schema_version",
            params: serde_json::json!({}),
            read_only: true,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
    assert_eq!(schema.rows, vec![serde_json::json!([2])]);
});

itest!(a_wildcard_scope_reads_project_rows_through_the_store, {
    let s = connect("wildcard-project-read").await;
    let mut row = mem("wildcard-project-row", 0, Visibility::Project);
    row.context.project_id = Some("project-1".into());
    s.upsert_memory(&row).await.unwrap();
    let mut wildcard = VisibilityContext {
        user_id: "alice".into(),
        org_id: "test-org".into(),
        project_ids: Default::default(),
        team_ids: Default::default(),
        max_visibility: Visibility::Org,
    };
    wildcard.project_ids.push("*".into());
    let visible = s.get_visible_memories(&[row.id], &wildcard).await.unwrap();
    assert_eq!(
        visible.len(),
        1,
        "the every-project wildcard reads a project row through the store"
    );
    let mut outsider = wildcard.clone();
    outsider.project_ids.clear();
    outsider.project_ids.push("project-2".into());
    assert_eq!(
        s.get_visible_memories(&[row.id], &outsider)
            .await
            .unwrap()
            .len(),
        0,
        "another project's member still does not see it"
    );
});

itest!(
    discovery_acceptance_is_scoped_consumed_and_audited_atomically,
    {
        let s = connect("discovery-atomic").await;
        let from = mem("proposal-from", 0, Visibility::Org);
        let to = mem("proposal-to", 2, Visibility::Org);
        s.upsert_memory(&from).await.unwrap();
        s.upsert_memory(&to).await.unwrap();
        let kind = exocortex_kernel::kinds::CAUSES;
        let scope = VisibilityContext {
            user_id: "alice".into(),
            org_id: "test-org".into(),
            project_ids: Default::default(),
            team_ids: Default::default(),
            max_visibility: Visibility::Org,
        };
        let region = RegionKey {
            org: "test-org".into(),
            project: "*".into(),
            memory_type: from.memory_type,
        };
        let proposal = DiscoveryProposal {
            discovery_id: "live-proposal".into(),
            region: region.clone(),
            from: from.id,
            to: to.id,
            kind,
            proposed_visibility: Visibility::Project,
            caller_scope: scope.clone(),
            issued_at: Utc::now(),
        };
        s.store_discovery(&DiscoveryRecord {
            discovery_id: proposal.discovery_id.clone(),
            region: region.clone(),
            from: from.id,
            to: to.id,
            discovery_type: "transitive".into(),
            quality: 0.6,
            via_types: [1, 2],
            discovery_cycle_id: "live-cycle".into(),
            discovered_at: proposal.issued_at,
        })
        .await
        .unwrap();
        s.create_discovery_proposal(&proposal).await.unwrap();
        s.create_discovery_proposal(&proposal).await.unwrap();
        let proposed_reissue = s
            .store_discovery(&DiscoveryRecord {
                discovery_id: proposal.discovery_id.clone(),
                region: proposal.region.clone(),
                from: proposal.from,
                to: proposal.to,
                discovery_type: "transitive".into(),
                quality: 0.6,
                via_types: [1, 2],
                discovery_cycle_id: "live-cycle".into(),
                discovered_at: proposal.issued_at,
            })
            .await;
        assert!(
            matches!(proposed_reissue, Err(StorageError::ProposalMismatch)),
            "proposed discovery reissue result: {proposed_reissue:?}"
        );
        assert!(s.get_discovery("live-proposal").await.unwrap().is_none());
        assert!(s.list_discoveries("test-org", 10).await.unwrap().is_empty());
        let mut conflicting = proposal.clone();
        conflicting.to = MemoryId::new_v7();
        assert!(matches!(
            s.create_discovery_proposal(&conflicting).await,
            Err(StorageError::ProposalMismatch)
        ));
        let mut relationship = rel(from.id, to.id, kind.0);
        relationship.visibility = Visibility::Project;
        relationship.id = RelationshipId::derive(from.id, kind, to.id, Some("live-proposal"));
        let acceptance = DiscoveryAcceptance {
            discovery_id: proposal.discovery_id.clone(),
            region,
            caller_scope: scope,
            relationship: relationship.clone(),
            audit: AuditEvent {
                action: "accept_discovery".into(),
                actor: "alice".into(),
                org_id: "test-org".into(),
                input_digest: [9; 32],
                output_ids: ["edge".into()].into_iter().collect(),
                fingerprint: s.ontology_fingerprint(),
                lease_epoch: None,
                recorded_at: Utc::now(),
            },
        };
        let committed = s.accept_discovery(&acceptance).await.unwrap();
        assert!(committed.lsn > 0);
        assert!(s
            .get_discovery_proposal("live-proposal")
            .await
            .unwrap()
            .is_none());
        assert!(matches!(
            s.accept_discovery(&acceptance).await,
            Err(StorageError::ProposalMismatch)
        ));
        assert!(matches!(
            s.create_discovery_proposal(&proposal).await,
            Err(StorageError::ProposalNotFound)
        ));
        assert!(matches!(
            s.store_discovery(&DiscoveryRecord {
                discovery_id: proposal.discovery_id.clone(),
                region: proposal.region.clone(),
                from: proposal.from,
                to: proposal.to,
                discovery_type: "transitive".into(),
                quality: 0.6,
                via_types: [1, 2],
                discovery_cycle_id: "live-cycle".into(),
                discovered_at: proposal.issued_at,
            })
            .await,
            Err(StorageError::ProposalMismatch)
        ));
        let audits = s.audit_range("test-org", 0, 10).await.unwrap();
        assert_eq!(audits.len(), 1);
        assert_eq!(audits[0]["action"], "accept_discovery");
    }
);

itest!(
    malformed_discovery_proposal_fails_closed_without_consumption,
    {
        let s = connect("malformed-proposal").await;
        let from = mem("malformed-from", 3, Visibility::Org);
        let to = mem("malformed-to", 3, Visibility::Org);
        s.upsert_batch(&[from.clone(), to.clone()], &[])
            .await
            .unwrap();
        let region = RegionKey {
            org: "test-org".into(),
            project: "*".into(),
            memory_type: from.memory_type,
        };
        let record = DiscoveryRecord {
            discovery_id: "malformed-proposal".into(),
            region: region.clone(),
            from: from.id,
            to: to.id,
            discovery_type: "transitive".into(),
            quality: 0.6,
            via_types: [1, 2],
            discovery_cycle_id: "malformed-cycle".into(),
            discovered_at: Utc::now(),
        };
        s.store_discovery(&record).await.unwrap();
        let scope = VisibilityContext {
            user_id: "user-1".into(),
            org_id: "test-org".into(),
            max_visibility: Visibility::Org,
            ..Default::default()
        };
        let kind = exocortex_kernel::kinds::FIXES;
        let proposal = DiscoveryProposal {
            discovery_id: record.discovery_id.clone(),
            region: region.clone(),
            from: from.id,
            to: to.id,
            kind,
            proposed_visibility: Visibility::Org,
            caller_scope: scope.clone(),
            issued_at: Utc::now(),
        };
        s.create_discovery_proposal(&proposal).await.unwrap();
        s.query_cypher(&CypherQuery {
            template_id: "integration_corrupt_discovery_proposal",
            params: serde_json::json!({
                "discovery_id": proposal.discovery_id,
                "props_json": "not-json",
            }),
            read_only: false,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
        assert!(matches!(
            s.get_discovery_proposal(&proposal.discovery_id).await,
            Err(StorageError::CorruptMetadata {
                key: "discovery_proposal",
                ..
            })
        ));
        let relationship = rel(from.id, to.id, kind.0);
        assert!(matches!(
            s.accept_discovery(&DiscoveryAcceptance {
                discovery_id: proposal.discovery_id.clone(),
                region,
                caller_scope: scope,
                relationship: relationship.clone(),
                audit: AuditEvent {
                    action: "accept_discovery".into(),
                    actor: "user-1".into(),
                    org_id: "test-org".into(),
                    input_digest: [5; 32],
                    output_ids: Default::default(),
                    fingerprint: s.ontology_fingerprint(),
                    lease_epoch: None,
                    recorded_at: Utc::now(),
                },
            })
            .await,
            Err(StorageError::CorruptMetadata {
                key: "discovery_proposal",
                ..
            })
        ));
        let persisted = s
            .query_cypher(&CypherQuery {
                template_id: "discovery_proposal_get",
                params: serde_json::json!({ "discovery_id": proposal.discovery_id }),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert_eq!(
            persisted.rows,
            vec![serde_json::json!(["not-json"])],
            "failed acceptance preserves the unconsumed corrupt proposal verbatim"
        );
        assert!(s
            .get_relationship(&relationship.id)
            .await
            .unwrap()
            .is_none());
        assert!(s.audit_range("test-org", 0, 10).await.unwrap().is_empty());
    }
);

itest!(
    wrong_type_discovery_proposal_fails_closed_without_mutation,
    {
        let s = connect("wrong-type-proposal").await;
        let from = mem("wrong-type-from", 3, Visibility::Org);
        let to = mem("wrong-type-to", 3, Visibility::Org);
        s.upsert_batch(&[from.clone(), to.clone()], &[])
            .await
            .unwrap();
        let region = RegionKey {
            org: "test-org".into(),
            project: "*".into(),
            memory_type: from.memory_type,
        };
        let record = DiscoveryRecord {
            discovery_id: "wrong-type-proposal".into(),
            region: region.clone(),
            from: from.id,
            to: to.id,
            discovery_type: "transitive".into(),
            quality: 0.6,
            via_types: [1, 2],
            discovery_cycle_id: "wrong-type-cycle".into(),
            discovered_at: Utc::now(),
        };
        s.store_discovery(&record).await.unwrap();
        let scope = VisibilityContext {
            user_id: "user-1".into(),
            org_id: "test-org".into(),
            max_visibility: Visibility::Org,
            ..Default::default()
        };
        let kind = exocortex_kernel::kinds::FIXES;
        let proposal = DiscoveryProposal {
            discovery_id: record.discovery_id.clone(),
            region: region.clone(),
            from: from.id,
            to: to.id,
            kind,
            proposed_visibility: Visibility::Org,
            caller_scope: scope.clone(),
            issued_at: Utc::now(),
        };
        s.create_discovery_proposal(&proposal).await.unwrap();
        s.query_cypher(&CypherQuery {
            template_id: "integration_corrupt_discovery_proposal",
            params: serde_json::json!({
                "discovery_id": proposal.discovery_id,
                "props_json": 17,
            }),
            read_only: false,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
        assert!(matches!(
            s.get_discovery_proposal(&proposal.discovery_id).await,
            Err(StorageError::CorruptMetadata {
                key: "discovery_proposal",
                ..
            })
        ));
        let relationship = rel(from.id, to.id, kind.0);
        assert!(matches!(
            s.accept_discovery(&DiscoveryAcceptance {
                discovery_id: proposal.discovery_id.clone(),
                region,
                caller_scope: scope,
                relationship: relationship.clone(),
                audit: AuditEvent {
                    action: "accept_discovery".into(),
                    actor: "user-1".into(),
                    org_id: "test-org".into(),
                    input_digest: [6; 32],
                    output_ids: Default::default(),
                    fingerprint: s.ontology_fingerprint(),
                    lease_epoch: None,
                    recorded_at: Utc::now(),
                },
            })
            .await,
            Err(StorageError::CorruptMetadata {
                key: "discovery_proposal",
                ..
            })
        ));
        let persisted = s
            .query_cypher(&CypherQuery {
                template_id: "discovery_proposal_get",
                params: serde_json::json!({ "discovery_id": proposal.discovery_id }),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert_eq!(
            persisted.rows,
            vec![serde_json::json!([17])],
            "failed acceptance preserves the unconsumed wrong-type proposal verbatim"
        );
        assert!(s
            .get_relationship(&relationship.id)
            .await
            .unwrap()
            .is_none());
        assert!(s.audit_range("test-org", 0, 10).await.unwrap().is_empty());
    }
);

itest!(three_hop_traverse, {
    let s = connect("node-1").await;
    let a = mem("A", 4, Visibility::Org);
    let b = mem("B", 5, Visibility::Org);
    let c = mem("C", 6, Visibility::Org);
    let d = mem("D", 7, Visibility::Org);
    for m in [&a, &b, &c, &d] {
        s.upsert_memory(m).await.unwrap();
    }
    let kind = exocortex_kernel::kinds::SOLVES;
    s.upsert_relationship(&rel(a.id, b.id, kind.0))
        .await
        .unwrap();
    s.upsert_relationship(&rel(b.id, c.id, kind.0))
        .await
        .unwrap();
    s.upsert_relationship(&rel(c.id, d.id, kind.0))
        .await
        .unwrap();

    let out = s.traverse(&a.id, &spec(3, 100)).await.expect("traverse");
    let mut titles: Vec<_> = out.iter().map(|m| m.title.to_string()).collect();
    titles.sort();
    assert_eq!(titles, vec!["B", "C", "D"], "3-hop chain reachable");

    let one = s.traverse(&a.id, &spec(1, 100)).await.unwrap();
    assert_eq!(one.len(), 1, "depth bound respected");
});

itest!(traverse_applies_exact_caller_visibility, {
    let s = connect("traverse-visibility").await;
    let seed = mem("seed", 4, Visibility::Org);
    let mut private_ok = mem("private-ok", 4, Visibility::Private);
    private_ok.context.user_id = Some("user-1".into());
    let mut private_foreign = mem("private-foreign", 4, Visibility::Private);
    private_foreign.context.user_id = Some("user-2".into());
    let mut project_ok = mem("project-ok", 4, Visibility::Project);
    project_ok.context.project_id = Some("allowed-project".into());
    let mut project_foreign = mem("project-foreign", 4, Visibility::Project);
    project_foreign.context.project_id = Some("other-project".into());
    let mut team_ok = mem("team-ok", 4, Visibility::Team);
    team_ok.context.team_id = Some("allowed-team".into());
    let mut team_foreign = mem("team-foreign", 4, Visibility::Team);
    team_foreign.context.team_id = Some("other-team".into());
    let mut tenant_foreign = mem("tenant-foreign", 4, Visibility::Org);
    tenant_foreign.context.tenant_id = Some("other-org".into());
    let rows = [
        seed.clone(),
        private_ok.clone(),
        private_foreign.clone(),
        project_ok.clone(),
        project_foreign.clone(),
        team_ok.clone(),
        team_foreign.clone(),
        tenant_foreign.clone(),
    ];
    s.upsert_batch(&rows, &[]).await.unwrap();
    let kind = exocortex_kernel::kinds::SOLVES;
    let edges: Vec<_> = rows
        .iter()
        .skip(1)
        .map(|target| rel(seed.id, target.id, kind.0))
        .collect();
    s.upsert_batch(&[], &edges).await.unwrap();
    let mut traversal = spec(1, 100);
    traversal.visibility_ctx.project_ids = ["allowed-project".into()].into_iter().collect();
    traversal.visibility_ctx.team_ids = ["allowed-team".into()].into_iter().collect();
    let visible = s.traverse(&seed.id, &traversal).await.unwrap();
    let titles: std::collections::HashSet<_> =
        visible.iter().map(|memory| memory.title.as_str()).collect();
    assert_eq!(
        titles,
        ["private-ok", "project-ok", "team-ok"]
            .into_iter()
            .collect()
    );
});

itest!(
    traverse_never_crosses_hidden_intermediates_and_honors_direction,
    {
        let s = connect("traverse-hidden-intermediates").await;
        let seed = mem("seed", 4, Visibility::Org);
        let visible_out = mem("visible-out", 4, Visibility::Org);
        let visible_in = mem("visible-in", 4, Visibility::Org);
        let scoped_edge_target = mem("scoped-edge-target", 4, Visibility::Org);
        let mut hidden = vec![
            mem("private-hidden", 4, Visibility::Private),
            mem("project-hidden", 4, Visibility::Project),
            mem("team-hidden", 4, Visibility::Team),
            mem("tenant-hidden", 4, Visibility::Org),
        ];
        hidden[0].context.user_id = Some("other-user".into());
        hidden[1].context.project_id = Some("other-project".into());
        hidden[2].context.team_id = Some("other-team".into());
        hidden[3].context.tenant_id = Some("other-org".into());
        let terminals: Vec<_> = (0..hidden.len())
            .map(|index| mem(&format!("terminal-{index}"), 4, Visibility::Org))
            .collect();
        let mut memories = vec![
            seed.clone(),
            visible_out.clone(),
            visible_in.clone(),
            scoped_edge_target.clone(),
        ];
        memories.extend(hidden.iter().cloned());
        memories.extend(terminals.iter().cloned());
        s.upsert_batch(&memories, &[]).await.unwrap();
        let kind = exocortex_kernel::kinds::SOLVES;
        let mut edges = vec![
            rel(seed.id, visible_out.id, kind.0),
            rel(visible_in.id, seed.id, kind.0),
        ];
        let mut subjectless_project_edge = rel(seed.id, scoped_edge_target.id, kind.0);
        subjectless_project_edge.visibility = Visibility::Project;
        edges.push(subjectless_project_edge);
        for (intermediate, terminal) in hidden.iter().zip(&terminals) {
            edges.push(rel(seed.id, intermediate.id, kind.0));
            edges.push(rel(intermediate.id, terminal.id, kind.0));
        }
        s.upsert_batch(&[], &edges).await.unwrap();
        let mut traversal = spec(2, 100);
        traversal.kinds.push(kind);
        traversal.visibility_ctx.project_ids = ["proj".into()].into_iter().collect();

        traversal.direction = exocortex_storage::Direction::Out;
        let out = s.traverse(&seed.id, &traversal).await.unwrap();
        assert_eq!(
            out.iter().map(|memory| memory.id).collect::<Vec<_>>(),
            [visible_out.id]
        );

        traversal.direction = exocortex_storage::Direction::In;
        let incoming = s.traverse(&seed.id, &traversal).await.unwrap();
        assert_eq!(
            incoming.iter().map(|memory| memory.id).collect::<Vec<_>>(),
            [visible_in.id]
        );

        traversal.direction = exocortex_storage::Direction::Both;
        let both: std::collections::HashSet<_> = s
            .traverse(&seed.id, &traversal)
            .await
            .unwrap()
            .into_iter()
            .map(|memory| memory.id)
            .collect();
        assert_eq!(both, [visible_out.id, visible_in.id].into_iter().collect());
    }
);

itest!(
    discovery_records_survive_reconnect_and_fail_closed_on_corruption,
    {
        let graph = format!("exocortex_test_{}", graph_suffix());
        let s = connect_graph("discovery-record-writer", graph.clone()).await;
        let now = Utc::now();
        let make_record = |id: &str, org: &str, seconds: i64| DiscoveryRecord {
            discovery_id: id.into(),
            region: RegionKey {
                org: org.into(),
                project: "proj".into(),
                memory_type: 3,
            },
            from: MemoryId::new_v7(),
            to: MemoryId::new_v7(),
            discovery_type: "transitive".into(),
            quality: 0.6,
            via_types: [1, 2],
            discovery_cycle_id: "cycle".into(),
            discovered_at: now + Duration::seconds(seconds),
        };
        let old = make_record("record-old", "test-org", 0);
        let new = make_record("record-new", "test-org", 1);
        let foreign = make_record("record-foreign", "foreign-org", 2);
        for record in [&old, &new, &foreign] {
            s.store_discovery(record).await.unwrap();
        }
        s.store_discovery(&old).await.unwrap();
        let mut conflict = old.clone();
        conflict.quality = 0.9;
        assert!(matches!(
            s.store_discovery(&conflict).await,
            Err(StorageError::ProposalMismatch)
        ));
        drop(s);

        let reconnected = connect_graph("discovery-record-reader", graph).await;
        assert_eq!(
            reconnected.get_discovery("record-old").await.unwrap(),
            Some(old)
        );
        let listed = reconnected.list_discoveries("test-org", 1).await.unwrap();
        assert_eq!(listed, vec![new]);
        assert!(reconnected
            .list_discoveries("missing-org", 10)
            .await
            .unwrap()
            .is_empty());
        reconnected
            .query_cypher(&CypherQuery {
                template_id: "integration_corrupt_discovery_record",
                params: serde_json::json!({
                    "discovery_id": "record-new",
                    "props_json": "not-json",
                }),
                read_only: false,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        assert!(matches!(
            reconnected.get_discovery("record-new").await,
            Err(StorageError::CorruptMetadata {
                key: "discovery_record",
                ..
            })
        ));
        assert!(matches!(
            reconnected.list_discoveries("test-org", 10).await,
            Err(StorageError::CorruptMetadata {
                key: "discovery_record",
                ..
            })
        ));
    }
);

itest!(discovery_publish_is_durable_ordered_and_idempotent_live, {
    let storage = connect("discovery-publication").await;
    let region = RegionKey {
        org: "test-org".into(),
        project: "proj".into(),
        memory_type: 3,
    };
    let mut feed = storage.subscribe_invalidations(&region).await.unwrap();
    tokio::time::sleep(StdDuration::from_millis(150)).await;
    let record = DiscoveryRecord {
        discovery_id: format!("discovery-event-{}", graph_suffix()).into(),
        region: region.clone(),
        from: MemoryId::new_v7(),
        to: MemoryId::new_v7(),
        discovery_type: "transitive".into(),
        quality: 0.7,
        via_types: [1, 2],
        discovery_cycle_id: "publication-cycle".into(),
        discovered_at: Utc::now(),
    };

    storage.store_discovery(&record).await.unwrap();
    let event_lsn = tokio::time::timeout(scaled(StdDuration::from_secs(2)), async {
        loop {
            match feed
                .next()
                .await
                .expect("publication stream remains open")
                .expect("publication decodes")
            {
                Invalidation::DiscoveryAvailable {
                    record: published,
                    lsn,
                } if published.discovery_id == record.discovery_id => {
                    assert_eq!(published, record);
                    break lsn;
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap_or_else(|elapsed| {
        panic!(
            "new discovery publishes: {elapsed:?}; load averages {}",
            load_averages()
        )
    });
    assert_eq!(
        storage.get_discovery(&record.discovery_id).await.unwrap(),
        Some(record.clone()),
        "the durable record is readable when publication is observed"
    );
    let persisted_lsn = storage
        .query_cypher(&CypherQuery {
            template_id: "integration_get_discovery_lsn",
            params: serde_json::json!({ "discovery_id": record.discovery_id }),
            read_only: true,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
    assert_eq!(persisted_lsn.rows, vec![serde_json::json!([event_lsn])]);

    storage.store_discovery(&record).await.unwrap();
    assert!(
        tokio::time::timeout(scaled(StdDuration::from_millis(100)), async {
            loop {
                if matches!(
                    feed.next().await,
                    Some(Ok(Invalidation::DiscoveryAvailable { record: published, .. }))
                        if published.discovery_id == record.discovery_id
                ) {
                    break;
                }
            }
        })
        .await
        .is_err(),
        "an immutable exact retry must not publish a duplicate event"
    );
});

itest!(discovery_outbox_retries_after_live_publication_failure, {
    let storage = connect("discovery-outbox-retry").await;
    let region = RegionKey {
        org: "test-org".into(),
        project: "proj".into(),
        memory_type: 3,
    };
    let graph = storage.graph_name_clone();
    let record = DiscoveryRecord {
        discovery_id: format!("discovery-retry-{}", graph_suffix()).into(),
        region: region.clone(),
        from: MemoryId::new_v7(),
        to: MemoryId::new_v7(),
        discovery_type: "transitive".into(),
        quality: 0.7,
        via_types: [1, 2],
        discovery_cycle_id: "retry-cycle".into(),
        discovered_at: Utc::now(),
    };
    let lease = storage
        .acquire_lease(
            &LeaseKey::Dreams {
                org: region.org.clone(),
                region: format!("{}:{}", region.project, region.memory_type).into(),
            },
            StdDuration::from_secs(60),
        )
        .await
        .unwrap();
    storage.fail_next_publish_for_testing();
    storage
        .store_discovery_fenced(&record, &lease)
        .await
        .expect("durable fenced creation settles even when publication is pending");
    assert_eq!(
        storage.get_discovery(&record.discovery_id).await.unwrap(),
        Some(record.clone()),
        "publication failure neither rolls back nor duplicates the durable outbox record"
    );

    let url = falkor_url().unwrap();
    let recovery = FalkorStorage::connect(
        FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: graph,
            org_id: "test-org".into(),
            node_id: "discovery-recovery".into(),
        },
        ontology(),
    )
    .await
    .unwrap();
    let mut feed = recovery.subscribe_invalidations(&region).await.unwrap();
    let published = tokio::time::timeout(scaled(StdDuration::from_secs(2)), async {
        loop {
            if let Some(Ok(Invalidation::DiscoveryAvailable {
                record: observed,
                lsn,
            })) = feed.next().await
            {
                if observed.discovery_id == record.discovery_id {
                    break lsn;
                }
            }
        }
    })
    .await
    .unwrap_or_else(|elapsed| {
        panic!(
            "durable pending event is retried: {elapsed:?}; load averages {}",
            load_averages()
        )
    });
    let persisted = storage
        .query_cypher(&CypherQuery {
            template_id: "integration_get_discovery_lsn",
            params: serde_json::json!({ "discovery_id": record.discovery_id }),
            read_only: true,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
    assert_eq!(persisted.rows, vec![serde_json::json!([published])]);
});

itest!(
    relationships_in_region_is_exact_ordered_and_budgeted_live,
    {
        let s = connect("region-relationships").await;
        let mut a = mem("region-a", 3, Visibility::Org);
        let mut b = mem("region-b", 3, Visibility::Org);
        let mut foreign_project = mem("region-foreign-project", 3, Visibility::Org);
        foreign_project.context.project_id = Some("other".into());
        let foreign_type = mem("region-foreign-type", 4, Visibility::Org);
        for memory in [&mut a, &mut b] {
            memory.context.project_id = Some("proj".into());
        }
        s.upsert_batch(
            &[
                a.clone(),
                b.clone(),
                foreign_project.clone(),
                foreign_type.clone(),
            ],
            &[],
        )
        .await
        .unwrap();
        s.upsert_batch(
            &[],
            &[
                rel(a.id, foreign_project.id, 1),
                rel(a.id, foreign_type.id, 1),
                rel(a.id, b.id, 1),
            ],
        )
        .await
        .unwrap();
        let region = RegionKey {
            org: "test-org".into(),
            project: "proj".into(),
            memory_type: 3,
        };
        let rows = s.relationships_in_region(&region, 2).await.unwrap();
        assert_eq!(rows.len(), 2, "forward plus inverse in-region edge");
        assert!(rows.windows(2).all(|pair| {
            (pair[0].from, pair[0].to, pair[0].kind, pair[0].id)
                <= (pair[1].from, pair[1].to, pair[1].kind, pair[1].id)
        }));
        assert!(s.relationships_in_region(&region, 1).await.is_err());
    }
);

itest!(region_reads_come_in_pages_and_keep_their_limit_live, {
    let s = connect("region-pages").await;
    // Past one page of each read (500 rows). One query for a whole
    // region outlived the store client's response ceiling at about ten
    // thousand rows, although the store answered in tens of
    // milliseconds (D91).
    const MEMORIES: usize = 520;
    const EDGES: usize = 1_100;
    let mut rows: Vec<Memory> = (0..MEMORIES)
        .map(|index| mem(&format!("region-page-{index}"), 3, Visibility::Org))
        .collect();
    for memory in &mut rows {
        memory.context.project_id = Some("proj".into());
    }
    for chunk in rows.chunks(21) {
        s.upsert_batch(chunk, &[]).await.unwrap();
    }
    let edges: Vec<_> = first_pairs(&rows, EDGES)
        .into_iter()
        .map(|(from, to)| rel(from, to, 1))
        .collect();
    for chunk in edges.chunks(64) {
        s.upsert_batch(&[], chunk).await.unwrap();
    }
    let region = RegionKey {
        org: "test-org".into(),
        project: "proj".into(),
        memory_type: 3,
    };
    // Every edge arrives with its inverse companion in the region.
    let in_region = 2 * EDGES as u32;

    s.take_region_read_page_count();
    let memories = s
        .memories_in_region(&region, MEMORIES as u32 + 10)
        .await
        .unwrap();
    assert_eq!(memories.len(), MEMORIES, "the whole region, paged");
    assert!(
        memories.windows(2).all(|pair| pair[0].id < pair[1].id),
        "in id order"
    );
    assert_eq!(
        s.take_region_read_page_count(),
        2,
        "read page by page, one page for the last twenty rows"
    );

    s.take_region_read_page_count();
    let current = s
        .current_relationships_in_region(&region, in_region)
        .await
        .unwrap();
    assert_eq!(
        current.len(),
        in_region as usize,
        "forward rows and their companions"
    );
    assert!(current.windows(2).all(|pair| {
        (pair[0].from, pair[0].to, pair[0].kind, pair[0].id)
            <= (pair[1].from, pair[1].to, pair[1].kind, pair[1].id)
    }));
    assert_eq!(
        s.take_region_read_page_count(),
        u64::from((in_region + 1).div_ceil(500)),
        "one page per five hundred rows of the budget, and no more"
    );
    let error = s
        .current_relationships_in_region(&region, in_region - 1)
        .await
        .expect_err("a region one row over its budget is refused");
    assert!(
        error.to_string().contains("budget exceeded"),
        "named as the budget, got {error}"
    );

    s.take_region_read_page_count();
    let open = s.relationships_in_region(&region, in_region).await.unwrap();
    assert_eq!(open.len(), in_region as usize, "the same rows, still open");
    assert_eq!(
        s.take_region_read_page_count(),
        u64::from((in_region + 1).div_ceil(500))
    );
    assert!(s.relationships_in_region(&region, 7).await.is_err());
    let error = s
        .memories_in_region(&region, MEMORIES as u32 - 1)
        .await
        .expect_err("a region one memory over its budget is refused");
    assert!(
        error.to_string().contains("budget exceeded"),
        "named as the budget, got {error}"
    );
});

#[tokio::test(flavor = "multi_thread")]
async fn bi_temporal_valid_at() {
    if falkor_url().is_none() {
        eprintln!("skipping bi_temporal_valid_at: FALKOR_URL not set");
        return;
    }
    let s = connect("node-1").await;
    let t0 = Utc::now() - Duration::hours(2);
    let t1 = Utc::now() - Duration::hours(1);
    let mut windowed = mem("vt", 2, Visibility::Org);
    windowed.valid_from = t0;
    windowed.valid_until = Some(t1);
    windowed.recorded_at = t0;
    s.upsert_memory(&windowed).await.unwrap();

    let at0 = s
        .valid_at(&windowed.id, t0)
        .await
        .unwrap()
        .expect("valid inside window");
    assert_eq!(at0.id, windowed.id);
    assert!(
        s.valid_at(&windowed.id, t1).await.unwrap().is_none(),
        "window closed at t1"
    );
    assert!(
        s.valid_at(&windowed.id, t0 - Duration::hours(1))
            .await
            .unwrap()
            .is_none(),
        "not valid before t0"
    );

    // A later external snapshot of the same identity appends an assertion;
    // it must not destroy the earlier validity window.
    let mut successor = windowed.clone();
    successor.content = "later snapshot".into();
    successor.valid_from = t1;
    successor.valid_until = None;
    successor.recorded_at = t1;
    s.upsert_memory(&successor).await.unwrap();
    let old = s
        .valid_at(&windowed.id, t0)
        .await
        .unwrap()
        .expect("earlier assertion remains addressable");
    assert_ne!(old.content, successor.content);
    let at1 = s
        .valid_at(&successor.id, t1)
        .await
        .unwrap()
        .expect("successor valid at t1");
    assert_eq!(at1.id, successor.id);
    assert_eq!(at1.content, successor.content);
    let t2 = t1 + Duration::seconds(1);
    let mut correction = successor.clone();
    correction.content = "later correction".into();
    correction.valid_from = t0;
    correction.recorded_at = t2;
    s.upsert_memory(&correction).await.unwrap();
    assert_eq!(
        s.valid_at(&successor.id, t1)
            .await
            .unwrap()
            .unwrap()
            .content,
        successor.content,
        "future-recorded correction must not leak into an earlier knowledge cut"
    );
    assert_eq!(
        s.valid_at(&successor.id, t2)
            .await
            .unwrap()
            .unwrap()
            .content,
        correction.content
    );
    assert_eq!(
        s.get_memory(&successor.id).await.unwrap().unwrap().content,
        correction.content,
        "ordinary reads expose only the current row"
    );
}

itest!(lease_race_single_winner, {
    let a = connect("node-A").await;
    // Cluster peers for one org share the data graph. The lease lives in that
    // graph so its epoch guard and the owner mutation can be one atomic query.
    let url = falkor_url().unwrap();
    let b = FalkorStorage::connect(
        FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: a.graph_name_clone(),
            org_id: "test-org".into(),
            node_id: "node-B".into(),
        },
        ontology(),
    )
    .await
    .expect("connect peer to shared graph");
    let key = LeaseKey::Dreams {
        org: format!("race-{}", graph_suffix()).into(),
        region: "p:1".into(),
    };
    let first: OwnerLease = a
        .acquire_lease(&key, StdDuration::from_secs(30))
        .await
        .expect("A wins");
    assert!(
        b.acquire_lease(&key, StdDuration::from_secs(30))
            .await
            .is_err(),
        "B must lose the race"
    );
    a.release_lease(first).await.unwrap();
    let second = b
        .acquire_lease(&key, StdDuration::from_secs(30))
        .await
        .expect("B wins after release");
    assert!(second.epoch > 0, "epoch fencing increments");
});

itest!(dreams_cycle_settlement_is_atomic_and_idempotent, {
    let s = connect("settlement-node").await;
    let region = RegionKey {
        org: "test-org".into(),
        project: "settlement".into(),
        memory_type: 3,
    };
    let lease_key = LeaseKey::Dreams {
        org: region.org.clone(),
        region: format!("{}:{}", region.project, region.memory_type).into(),
    };
    let lease = s
        .acquire_lease(&lease_key, StdDuration::from_secs(30))
        .await
        .unwrap();
    let cycle_id = format!("dream-fire:{}", graph_suffix());
    let record = DiscoveryRecord {
        discovery_id: format!("discovery:{}", graph_suffix()).into(),
        region,
        from: MemoryId([0x71; 16]),
        to: MemoryId([0x72; 16]),
        discovery_type: "transitive".into(),
        quality: 0.8,
        via_types: [1, 2],
        discovery_cycle_id: cycle_id.clone().into(),
        discovered_at: Utc::now(),
    };
    s.settle_dreams_cycle_fenced(&cycle_id, std::slice::from_ref(&record), &lease)
        .await
        .unwrap();
    assert!(s.cycle_succeeded_fenced(&cycle_id, &lease).await.unwrap());
    assert!(s.cycle_succeeded(&lease_key, &cycle_id).await.unwrap());
    assert_eq!(
        s.get_discovery(record.discovery_id.as_str()).await.unwrap(),
        Some(record.clone())
    );
    let frontier_after_first = s.graph_committed_lsn_for_testing().await.unwrap();
    let late_record = DiscoveryRecord {
        discovery_id: format!("discovery:{}", graph_suffix()).into(),
        discovery_cycle_id: cycle_id.clone().into(),
        ..record.clone()
    };
    assert!(matches!(
        s.settle_dreams_cycle_fenced(&cycle_id, std::slice::from_ref(&late_record), &lease)
            .await,
        Err(StorageError::ProposalMismatch)
    ));
    assert!(s
        .get_discovery(late_record.discovery_id.as_str())
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        s.graph_committed_lsn_for_testing().await.unwrap(),
        frontier_after_first,
        "a rejected changed replay must allocate no graph LSN"
    );
    let mut changed_replay = record.clone();
    changed_replay.quality = 0.7;
    assert!(matches!(
        s.settle_dreams_cycle_fenced(&cycle_id, &[changed_replay], &lease)
            .await,
        Err(StorageError::ProposalMismatch)
    ));
    let newer_cycle_id = format!("dream-fire:{}", graph_suffix());
    s.settle_dreams_cycle_fenced(&newer_cycle_id, &[], &lease)
        .await
        .unwrap();
    assert!(s.cycle_succeeded(&lease_key, &cycle_id).await.unwrap());
    assert!(s
        .cycle_succeeded(&lease_key, &newer_cycle_id)
        .await
        .unwrap());
    s.settle_dreams_cycle_fenced(&cycle_id, std::slice::from_ref(&record), &lease)
        .await
        .unwrap();
    assert_eq!(
        s.graph_committed_lsn_for_testing().await.unwrap(),
        frontier_after_first,
        "an exact successful replay must not allocate an unpublishable LSN"
    );
    assert_eq!(
        s.list_discoveries("test-org", 100)
            .await
            .unwrap()
            .into_iter()
            .filter(|candidate| candidate.discovery_id == record.discovery_id)
            .count(),
        1
    );

    let mut conflicting = record.clone();
    conflicting.quality = 0.9;
    let conflict_cycle = format!("dream-fire:{}", graph_suffix());
    assert!(matches!(
        s.settle_dreams_cycle_fenced(&conflict_cycle, &[conflicting], &lease)
            .await,
        Err(StorageError::ProposalMismatch)
    ));
    assert!(!s
        .cycle_succeeded(&lease_key, &conflict_cycle)
        .await
        .unwrap());

    let proposal_record = DiscoveryRecord {
        discovery_id: format!("discovery:{}", graph_suffix()).into(),
        discovery_cycle_id: "proposal-source".into(),
        ..record.clone()
    };
    s.store_discovery(&proposal_record).await.unwrap();
    s.create_discovery_proposal(&DiscoveryProposal {
        discovery_id: proposal_record.discovery_id.clone(),
        region: proposal_record.region.clone(),
        from: proposal_record.from,
        to: proposal_record.to,
        kind: exocortex_kernel::kinds::CAUSES,
        proposed_visibility: Visibility::Project,
        caller_scope: VisibilityContext {
            user_id: "settlement-user".into(),
            org_id: "test-org".into(),
            project_ids: ["settlement".into()].into_iter().collect(),
            team_ids: Default::default(),
            max_visibility: Visibility::Org,
        },
        issued_at: proposal_record.discovered_at,
    })
    .await
    .unwrap();
    let proposal_cycle = format!("dream-fire:{}", graph_suffix());
    assert!(matches!(
        s.settle_dreams_cycle_fenced(&proposal_cycle, &[proposal_record], &lease)
            .await,
        Err(StorageError::ProposalMismatch)
    ));
    assert!(!s
        .cycle_succeeded(&lease_key, &proposal_cycle)
        .await
        .unwrap());

    let duplicate = DiscoveryRecord {
        discovery_id: format!("discovery:{}", graph_suffix()).into(),
        discovery_cycle_id: "duplicate-cycle".into(),
        ..record.clone()
    };
    let mut conflicting_duplicate = duplicate.clone();
    conflicting_duplicate.quality = 0.9;
    let duplicate_cycle = format!("dream-fire:{}", graph_suffix());
    assert!(matches!(
        s.settle_dreams_cycle_fenced(
            &duplicate_cycle,
            &[duplicate.clone(), conflicting_duplicate],
            &lease,
        )
        .await,
        Err(StorageError::ProposalMismatch)
    ));
    assert!(s
        .get_discovery(duplicate.discovery_id.as_str())
        .await
        .unwrap()
        .is_none());
    assert!(!s
        .cycle_succeeded(&lease_key, &duplicate_cycle)
        .await
        .unwrap());
    s.release_lease(lease.clone()).await.unwrap();
    let current = s
        .acquire_lease(&lease_key, StdDuration::from_secs(30))
        .await
        .unwrap();
    assert!(matches!(
        s.cycle_succeeded_fenced(&cycle_id, &lease).await,
        Err(StorageError::FencedWriteRejected { .. })
    ));
    assert!(matches!(
        s.settle_dreams_cycle_fenced(&cycle_id, std::slice::from_ref(&record), &lease)
            .await,
        Err(StorageError::FencedWriteRejected { .. })
    ));
    s.release_lease(current).await.unwrap();
});

itest!(demoted_owner_cannot_persist_a_discovery, {
    let storage = connect("discovery-fence").await;
    let key = LeaseKey::Dreams {
        org: format!("discovery-fence-{}", graph_suffix()).into(),
        region: "project:3".into(),
    };
    let stale = storage
        .acquire_lease(&key, StdDuration::from_secs(30))
        .await
        .unwrap();
    storage.release_lease(stale.clone()).await.unwrap();
    let current = storage
        .acquire_lease(&key, StdDuration::from_secs(30))
        .await
        .unwrap();
    assert!(current.epoch > stale.epoch);
    let current_record = DiscoveryRecord {
        discovery_id: format!("current-discovery-{}", graph_suffix()).into(),
        region: RegionKey {
            org: "test-org".into(),
            project: "project".into(),
            memory_type: 3,
        },
        from: MemoryId([0x21; 16]),
        to: MemoryId([0x22; 16]),
        discovery_type: "transitive".into(),
        quality: 0.6,
        via_types: [1, 2],
        discovery_cycle_id: "current-cycle".into(),
        discovered_at: Utc::now(),
    };
    storage
        .store_discovery_fenced(&current_record, &current)
        .await
        .unwrap();
    assert_eq!(
        storage
            .get_discovery(current_record.discovery_id.as_str())
            .await
            .unwrap(),
        Some(current_record)
    );
    let record = DiscoveryRecord {
        discovery_id: format!("stale-discovery-{}", graph_suffix()).into(),
        region: RegionKey {
            org: "test-org".into(),
            project: "project".into(),
            memory_type: 3,
        },
        from: MemoryId([0x31; 16]),
        to: MemoryId([0x32; 16]),
        discovery_type: "transitive".into(),
        quality: 0.6,
        via_types: [1, 2],
        discovery_cycle_id: "stale-cycle".into(),
        discovered_at: Utc::now(),
    };

    let stale_write = storage.store_discovery_fenced(&record, &stale).await;
    assert!(
        matches!(stale_write, Err(StorageError::FencedWriteRejected { .. })),
        "stale discovery write result: {stale_write:?}"
    );
    assert!(storage
        .get_discovery(record.discovery_id.as_str())
        .await
        .unwrap()
        .is_none());
});

itest!(
    cross_node_durable_mutations_cannot_commit_below_graph_frontier,
    {
        let a = Arc::new(connect("ordered-node-a").await);
        let url = falkor_url().unwrap();
        let b = FalkorStorage::connect(
            FalkorConfig {
                falkor_url: url.clone(),
                redis_url: std::env::var("REDIS_URL")
                    .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
                graph_name: a.graph_name_clone(),
                org_id: "test-org".into(),
                node_id: "ordered-node-b".into(),
            },
            ontology(),
        )
        .await
        .unwrap();
        let lower = mem("lower-lsn", 3, Visibility::Org);
        let mut higher = lower.clone();
        higher.title = "higher-lsn".into();

        a.pause_next_lsn_for_testing();
        let delayed = {
            let a = a.clone();
            tokio::spawn(async move { a.upsert_memory(&lower).await })
        };
        a.wait_for_paused_lsn_for_testing().await;
        let high_commit = b.upsert_memory(&higher).await.unwrap();
        a.release_paused_lsn_for_testing();
        let low_result = delayed.await.unwrap();
        assert!(
            low_result.is_err(),
            "a lower allocated LSN cannot commit late"
        );
        let current = b.get_memory(&higher.id).await.unwrap().unwrap();
        assert_eq!(current.title, higher.title);
        assert_eq!(current.lsn.value, high_commit.lsn);
    }
);

itest!(invalidation_end_to_end, {
    let sub = connect("sub-node").await;
    let publisher_graph = sub.graph_name_clone();
    let org = format!("inv-{}", graph_suffix());
    // Rebind the publisher to the SAME graph/org so the channel matches.
    let url = falkor_url().unwrap();
    let publisher = FalkorStorage::connect(
        FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: publisher_graph,
            org_id: org.clone().into(),
            node_id: "pub-node".into(),
        },
        ontology(),
    )
    .await
    .unwrap();
    let _ = org;

    let region = RegionKey {
        org: "test-org".into(),
        project: "*".into(),
        memory_type: 0,
    };
    let mut stream = publisher
        .subscribe_invalidations(&region)
        .await
        .expect("subscribe");
    // Give the subscription a moment to establish.
    tokio::time::sleep(StdDuration::from_millis(150)).await;
    let m = mem("invalidated", 1, Visibility::Org);
    publisher.upsert_memory(&m).await.expect("upsert");

    let deadline = std::time::Instant::now() + scaled(StdDuration::from_secs(5));
    let mut got = None;
    while std::time::Instant::now() < deadline {
        match tokio::time::timeout(StdDuration::from_millis(500), stream.next()).await {
            Ok(Some(Ok(inv))) => {
                got = Some(inv);
                break;
            }
            Ok(Some(Err(e))) => panic!("stream error: {e:?}"),
            Ok(None) => break,
            Err(_) => continue,
        }
    }
    let observed =
        got.unwrap_or_else(|| panic!("invalidation observed; load averages {}", load_averages()));
    match observed {
        Invalidation::MemoryUpserted { id, lsn } => {
            assert_eq!(id, m.id);
            assert!(lsn > 0);
        }
        other => panic!("expected MemoryUpserted, got {other:?}"),
    }
});

itest!(batch_invalidation_publish_uses_one_redis_round_trip, {
    let url = falkor_url().unwrap();
    let org = format!("batch-publish-{}", graph_suffix());
    let publisher = FalkorStorage::connect(
        FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: format!("exocortex_test_{}", graph_suffix()),
            org_id: org.clone().into(),
            node_id: "batch-publisher".into(),
        },
        ontology(),
    )
    .await
    .unwrap();
    let region = RegionKey {
        org: org.into(),
        project: "*".into(),
        memory_type: 0,
    };
    let mut stream = publisher
        .subscribe_invalidations(&region)
        .await
        .expect("subscribe before batch commit");
    publisher.take_publish_round_trips_for_testing();
    let memories = (0..64)
        .map(|index| mem(&format!("publish-batch-{index}"), 3, Visibility::Org))
        .collect::<Vec<_>>();
    publisher.upsert_batch(&memories, &[]).await.unwrap();
    assert_eq!(
        publisher.take_publish_round_trips_for_testing(),
        1,
        "all compatible feed frames must share one Redis pipeline request"
    );

    let expected = memories
        .iter()
        .map(|memory| memory.id)
        .collect::<std::collections::HashSet<_>>();
    let mut observed = std::collections::HashSet::new();
    let receive = async {
        while observed.len() < expected.len() {
            match stream.next().await {
                Some(Ok(Invalidation::MemoryUpserted { id, .. })) => {
                    observed.insert(id);
                }
                Some(Ok(other)) => panic!("unexpected batch invalidation: {other:?}"),
                Some(Err(error)) => panic!("batch stream error: {error:?}"),
                None => panic!("batch stream ended early"),
            }
        }
    };
    tokio::time::timeout(scaled(StdDuration::from_secs(5)), receive)
        .await
        .unwrap_or_else(|elapsed| {
            panic!(
                "every pipelined compatibility frame is delivered: {elapsed:?}; load averages {}",
                load_averages()
            )
        });
    assert_eq!(observed, expected);
});

itest!(stream_memories_roundtrip, {
    let s = connect("node-1").await;
    for i in 0..10 {
        s.upsert_memory(&mem(&format!("stream-{i}"), i % 13, Visibility::Org))
            .await
            .unwrap();
    }
    let mut n = 0;
    let mut stream = s.stream_all_memories().await;
    while let Some(row) = stream.next().await {
        row.expect("row");
        n += 1;
    }
    assert_eq!(n, 10, "stream returns every upserted memory");
});

itest!(bulk_streams_fetch_pages_only_when_consumed, {
    let s = connect("lazy-streams").await;
    let a = mem("lazy-a", 3, Visibility::Org);
    let b = mem("lazy-b", 3, Visibility::Org);
    s.upsert_batch(&[a.clone(), b.clone()], &[rel(a.id, b.id, 1)])
        .await
        .unwrap();
    s.take_stream_page_counts();

    let mut memories = s.stream_all_memories().await;
    memories.next().await.unwrap().unwrap();
    drop(memories);
    assert_eq!(
        s.take_stream_page_counts(),
        (1, 0),
        "dropping an early memory consumer must not fetch the terminal page"
    );

    // Two relationship types (a kind and its inverse), each with more rows
    // than one page holds: the first row must cost one page per type, and
    // no type's later page may be fetched while a first page still has rows.
    let wide: Vec<Memory> = (0..32)
        .map(|index| mem(&format!("lazy-wide-{index}"), 3, Visibility::Org))
        .collect();
    for chunk in wide.chunks(21) {
        s.upsert_batch(chunk, &[]).await.unwrap();
    }
    let pairs: Vec<_> = first_pairs(&wide, 501)
        .into_iter()
        .map(|(from, to)| rel(from, to, 1))
        .collect();
    for chunk in pairs.chunks(64) {
        s.upsert_batch(&[], chunk).await.unwrap();
    }

    s.take_stream_page_counts();
    let mut relationships = s.stream_all_relationships().await;
    relationships.next().await.unwrap().unwrap();
    drop(relationships);
    assert_eq!(
        s.take_stream_page_counts(),
        (0, 2),
        "one row costs the first page of each type and nothing else"
    );

    let mut relationships = s.stream_all_relationships().await;
    let mut served = 0;
    while let Some(row) = relationships.next().await {
        row.expect("row");
        served += 1;
        if served == 1_000 {
            assert_eq!(
                s.take_stream_page_counts(),
                (0, 2),
                "no later page is fetched while a first page still has rows"
            );
        }
    }
    // With the two rows of the memory half above: 1,002 here, 1,004 in all.
    assert_eq!(served, 1_004);
    assert_eq!(
        s.take_stream_page_counts(),
        (0, 2),
        "then each type's last page, once its first is consumed"
    );
});

itest!(
    relationship_stream_reads_each_type_through_its_lsn_index_live,
    {
        let s = connect("stream-types").await;
        use exocortex_kernel::kinds::{CAUSES, FIXES, SOLVES};
        // One kind with more rows than a page holds, two with a single row,
        // written between its chunks so the types' LSNs interleave.
        const MEMBERS: usize = 25;
        const WIDE: usize = 600;
        let rows: Vec<Memory> = (0..MEMBERS)
            .map(|index| mem(&format!("stream-type-{index}"), 3, Visibility::Org))
            .collect();
        for chunk in rows.chunks(21) {
            s.upsert_batch(chunk, &[]).await.unwrap();
        }
        let wide = first_pairs(&rows, WIDE);
        let narrow = [rows[0].id, rows[1].id];
        for (index, chunk) in wide.chunks(64).enumerate() {
            let relationships: Vec<_> = chunk
                .iter()
                .map(|(from, to)| rel(*from, *to, SOLVES.0))
                .collect();
            s.upsert_batch(&[], &relationships).await.unwrap();
            if index == 0 {
                s.upsert_batch(&[], &[rel(narrow[0], narrow[1], FIXES.0)])
                    .await
                    .unwrap();
            }
            if index == 4 {
                s.upsert_batch(&[], &[rel(narrow[1], narrow[0], CAUSES.0)])
                    .await
                    .unwrap();
            }
        }
        let expected_types = [
            "Solves", "SolvedBy", "Fixes", "FixedBy", "Causes", "CausedBy",
        ];
        s.take_stream_page_counts();
        let mut stream = s.stream_all_relationships().await;
        let mut streamed = Vec::new();
        while let Some(row) = stream.next().await {
            streamed.push(row.expect("every row decodes"));
        }
        let listed = indexed_labels(&s).await;
        for name in expected_types {
            assert!(
                listed.contains(&serde_json::json!([name, ["lsn"]])),
                "{name} carries an index on its LSN: {listed:?}"
            );
        }

        let types = s.relationship_types_for_testing().await.unwrap();
        let empty_types = types
            .iter()
            .filter(|name| !expected_types.contains(&name.as_str()))
            .count() as u64;
        assert_eq!(
            s.take_stream_page_counts().1,
            8 + empty_types,
            "two pages for each wide type, one for each narrow type and one for each type without rows"
        );

        let untyped = s
            .query_cypher(&CypherQuery {
                template_id: "integration_untyped_relationship_rows",
                params: serde_json::json!({}),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        let mut expected_lsns: Vec<u64> = untyped
            .rows
            .iter()
            .map(|row| row[1].as_u64().expect("a row LSN"))
            .collect();
        expected_lsns.sort_unstable();
        let streamed_lsns: Vec<u64> = streamed.iter().map(|row| row.lsn.value).collect();
        assert_eq!(streamed_lsns, expected_lsns, "every row, in LSN order");
        assert!(
            streamed
                .windows(2)
                .all(|pair| { (pair[0].lsn.value, pair[0].id) <= (pair[1].lsn.value, pair[1].id) }),
            "the merge keeps global LSN order"
        );
        let kinds: std::collections::HashSet<_> = streamed.iter().map(|row| row.kind).collect();
        assert_eq!(kinds.len(), 6, "both directions of all three kinds");
        let fixes = streamed
            .iter()
            .position(|row| row.kind == FIXES)
            .expect("the narrow Fixes row is in the stream");
        assert!(
            fixes >= 64 && fixes + 64 < streamed.len(),
            "a narrow type's row is served between the wide type's (at {fixes} of {})",
            streamed.len()
        );

        let refused = s
            .query_cypher(&CypherQuery {
                template_id: "stream_relationships_page",
                params: serde_json::json!({
                    "after_lsn": 0, "limit": 5,
                    "rel_type": "Solves)->() MATCH (n) DELETE n //",
                }),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await;
        assert!(
            refused
                .as_ref()
                .is_err_and(|error| error.to_string().contains("not a plain identifier")),
            "a type name is only ever an identifier, got {refused:?}"
        );
        let without_a_type = s
            .query_cypher(&CypherQuery {
                template_id: "stream_relationships_page",
                params: serde_json::json!({ "after_lsn": 0, "limit": 5 }),
                read_only: true,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await;
        assert!(
            without_a_type.is_err(),
            "a page template is unusable without a type name, got {without_a_type:?}"
        );
    }
);

itest!(
    bulk_streams_validate_entire_cursor_page_before_yielding_rows,
    {
        let s = connect("corrupt-stream-cursor").await;
        let from = mem("cursor-from", 3, Visibility::Org);
        let to = mem("cursor-to", 3, Visibility::Org);
        let relationship = rel(from.id, to.id, exocortex_kernel::kinds::FIXES.0);
        // Same kind, so both rows share one type's page; this one keeps its LSN.
        let earlier = rel(to.id, from.id, exocortex_kernel::kinds::FIXES.0);
        s.upsert_batch(
            &[from.clone(), to.clone()],
            &[earlier.clone(), relationship.clone()],
        )
        .await
        .unwrap();
        let first_lsn = s
            .get_relationships(&[earlier.id])
            .await
            .expect("read back")
            .remove(0)
            .lsn
            .value;
        for (template_id, params) in [
            (
                "integration_corrupt_memory_stream_lsn",
                serde_json::json!({ "id": id_hex(&from.id.0), "lsn": 1 }),
            ),
            (
                "integration_corrupt_memory_stream_lsn",
                serde_json::json!({ "id": id_hex(&to.id.0), "lsn": 1 }),
            ),
            (
                "integration_corrupt_relationship_stream_lsn",
                serde_json::json!({ "rel_id": id_hex(&relationship.id.0), "lsn": first_lsn }),
            ),
        ] {
            s.query_cypher(&CypherQuery {
                template_id,
                params,
                read_only: false,
                deadline: Utc::now() + Duration::seconds(5),
            })
            .await
            .unwrap();
        }
        let mut memories = s.stream_all_memories().await;
        assert!(matches!(
            memories.next().await,
            Some(Err(StorageError::CorruptMetadata {
                key: "stream_cursor",
                ..
            }))
        ));
        drop(memories);
        let mut relationships = s.stream_all_relationships().await;
        // Two rows of one type share an LSN: whichever sorts first, the
        // other does not advance the cursor, and the error must come before
        // any row of that page.
        assert!(matches!(
            relationships.next().await,
            Some(Err(StorageError::CorruptMetadata {
                key: "stream_cursor",
                ..
            }))
        ));
        assert!(
            relationships.next().await.is_none(),
            "an error ends the relationship stream"
        );
    }
);

itest!(
    a_non_positive_relationship_lsn_stops_the_relationship_stream,
    {
        use exocortex_kernel::kinds::FIXES;
        let s = connect("cursor-negative").await;
        let from = mem("cursor-neg-from", 3, Visibility::Org);
        let to = mem("cursor-neg-to", 3, Visibility::Org);
        let relationship = rel(from.id, to.id, FIXES.0);
        s.upsert_batch(&[from, to], std::slice::from_ref(&relationship))
            .await
            .unwrap();
        s.query_cypher(&CypherQuery {
            template_id: "integration_corrupt_relationship_stream_lsn",
            params: serde_json::json!({ "rel_id": id_hex(&relationship.id.0), "lsn": -1 }),
            read_only: false,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .unwrap();
        let mut relationships = s.stream_all_relationships().await;
        assert!(
            matches!(
                relationships.next().await,
                Some(Err(StorageError::CorruptMetadata {
                    key: "stream_cursor",
                    ..
                }))
            ),
            "a non-positive LSN reaches the cursor check, which refuses it"
        );
        assert!(relationships.next().await.is_none(), "and ends the stream");
    }
);

itest!(
    relationship_stream_meets_a_type_first_written_during_the_walk,
    {
        use exocortex_kernel::kinds::{CAUSES, FIXES};
        let s = connect("stream-late-type").await;
        let rows: Vec<Memory> = (0..4)
            .map(|index| mem(&format!("late-{index}"), 3, Visibility::Org))
            .collect();
        s.upsert_batch(&rows, &[]).await.unwrap();
        s.upsert_batch(&[], &[rel(rows[0].id, rows[1].id, FIXES.0)])
            .await
            .unwrap();

        let mut stream = s.stream_all_relationships().await;
        let mut kinds = std::collections::HashSet::new();
        kinds.insert(stream.next().await.unwrap().unwrap().kind);
        // A kind the graph never held, written after the walk had opened
        // its cursors. The untyped page met such a row on its next page.
        s.upsert_batch(&[], &[rel(rows[2].id, rows[3].id, CAUSES.0)])
            .await
            .unwrap();
        while let Some(row) = stream.next().await {
            kinds.insert(row.expect("every row decodes").kind);
        }
        assert!(
            kinds.contains(&FIXES) && kinds.contains(&CAUSES),
            "the walk serves the late type too: {kinds:?}"
        );
    }
);

itest!(count_state_stays_sublinear_under_thousands_of_assertions, {
    // D56: the aggregate-then-rescan count shape was O(rows^2) in FalkorDB;
    // at ~2.5k relationship assertions it crossed the 500ms default
    // response timeout of the redis 1.x client the falkordb crate rides,
    // and every hydration on the real loanlight-org graph died as an
    // opaque connection error. This seeds that scale — including
    // superseded versions, so the max-lsn-per-id window logic carries
    // real weight — and expects get_state_at to stay correct and fast.
    let s = connect("count-state").await;
    let now = Utc::now();
    let yesterday = now - Duration::hours(24);
    const BATCH: usize = 25;
    const MEMORIES: usize = 2101;
    const RELS: usize = 2100;
    const CLOSED_LATEST: usize = 100;
    for chunk in (0..MEMORIES).collect::<Vec<_>>().chunks(BATCH) {
        let rows: Vec<Memory> = chunk
            .iter()
            .map(|i| {
                let mut row = mem(&format!("count-state-{i}"), 3, Visibility::Org);
                row.id = MemoryId([
                    0xA0,
                    *i as u8,
                    (*i >> 8) as u8,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                    0xC1,
                ]);
                row
            })
            .collect();
        s.upsert_batch(&rows, &[]).await.expect("seed memories");
    }
    for chunk in (0..RELS).collect::<Vec<_>>().chunks(BATCH) {
        let mut rows = Vec::new();
        for i in chunk {
            let from = MemoryId([
                0xA0,
                *i as u8,
                (*i >> 8) as u8,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
            ]);
            let to = MemoryId([
                0xA0,
                (*i + 1) as u8,
                ((*i + 1) >> 8) as u8,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
                0xC1,
            ]);
            // A superseded predecessor for every relationship: same id,
            // closed yesterday, so the count must resolve max(lsn) per id.
            let mut old = rel(from, to, 0);
            old.valid_until = Some(yesterday);
            let mut current = rel(from, to, 0);
            if i % (RELS / CLOSED_LATEST) == 0 {
                // The latest version itself is closed: excluded entirely.
                current.valid_until = Some(yesterday);
            }
            rows.push(old);
            rows.push(current);
        }
        s.upsert_batch(&[], &rows)
            .await
            .expect("seed relationships");
    }
    let started = std::time::Instant::now();
    let snapshot = s.get_state_at(Utc::now()).await.expect("state at scale");
    let elapsed = started.elapsed();
    assert_eq!(snapshot.memory_count, MEMORIES as u64);
    assert_eq!(snapshot.relationship_count, (RELS - CLOSED_LATEST) as u64);
    assert!(
        elapsed < scaled(StdDuration::from_millis(400)),
        "get_state_at took {elapsed:?}; the count queries have regressed past the \
         falkordb client's 500ms response timeout (D56); load averages {}",
        load_averages()
    );
});

/// A relationship row with a caller-chosen identity, for batches whose
/// rows must not collapse onto one derived id.
fn numbered_rel(
    from: MemoryId,
    to: MemoryId,
    kind: exocortex_kernel::RelKindId,
    index: usize,
) -> Relationship {
    let mut row = rel(from, to, kind.0);
    let mut id = [0xD8u8; 16];
    id[14] = u8::try_from(index >> 8).expect("index fits two bytes");
    id[15] = u8::try_from(index & 0xff).expect("low byte fits");
    row.id = RelationshipId(id);
    row
}

/// A graph name no earlier run can have used. The suite's usual pid-based
/// suffix repeats across container runs, and a shared live store keeps the
/// graphs those runs left behind.
fn fresh_graph(tag: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_nanos();
    format!("exocortex_test_{tag}_{}_{}", graph_suffix(), nanos)
}

itest!(
    oversized_compound_batches_are_refused_before_any_row_commits,
    {
        // One compound query grows faster than its row count and a large
        // enough batch kills the store: the seam refuses it before an LSN is
        // spent, on the plain, idempotent and ingest commit paths alike.
        let s = connect_graph("oversized-batch", fresh_graph("oversized")).await;
        let kind = ontology().kind_id("RelatedTo").expect("pack kind");
        let from = mem("oversized-from", 3, Visibility::Org);
        let to = mem("oversized-to", 3, Visibility::Org);
        s.upsert_batch(&[from.clone(), to.clone()], &[])
            .await
            .expect("seed endpoints");
        let rows = |count: usize| -> Vec<Relationship> {
            (0..count)
                .map(|index| numbered_rel(from.id, to.id, kind, index))
                .collect()
        };
        let ids = |count: usize| -> Vec<RelationshipId> {
            rows(count).into_iter().map(|row| row.id).collect()
        };

        let oversized = MAX_COMPOUND_BATCH_ROWS + 1;
        assert!(matches!(
            s.upsert_batch(&[], &rows(oversized)).await,
            Err(StorageError::BatchTooLarge { rows, max })
                if rows == oversized && max == MAX_COMPOUND_BATCH_ROWS
        ));
        assert!(
            s.get_relationships(&ids(oversized))
                .await
                .expect("read back")
                .is_empty(),
            "a refused batch must not reach the store"
        );

        assert!(matches!(
            s.upsert_batch_once("reasoning:oversized", &[], &rows(oversized))
                .await,
            Err(StorageError::BatchTooLarge { .. })
        ));
        assert!(
            !s.operation_key_applied("reasoning:oversized")
                .await
                .expect("read the marker"),
            "a refused batch leaves its operation key unapplied"
        );
        assert!(s
            .upsert_batch_once("reasoning:oversized", &[], &rows(3))
            .await
            .expect("the refused key is still unused, so the chunked retry commits"));
        assert_eq!(
            s.get_relationships(&ids(3)).await.expect("read back").len(),
            3
        );
        assert!(
            s.operation_key_applied("reasoning:oversized")
                .await
                .expect("read the marker"),
            "an applied key reads applied, so a chunked writer can gate on it (D82)"
        );
        assert!(!s
            .operation_key_applied("reasoning:never-applied")
            .await
            .expect("read the marker"));
        assert!(!s
            .upsert_batch_once("reasoning:oversized", &[], &rows(3))
            .await
            .expect("the replay of an applied chunk is a no-op"));

        let key = IngestBatchKey {
            org_id: "test-org".into(),
            producer_id: "producer".into(),
            batch_id: format!("oversized-{}", graph_suffix()).into(),
        };
        let memories: Vec<Memory> = (0..MAX_COMPOUND_BATCH_ROWS / 2 + 1)
            .map(|index| mem(&format!("oversized-{index}"), 3, Visibility::Org))
            .collect();
        let edges = rows(MAX_COMPOUND_BATCH_ROWS / 2);
        let offered = (memories.len() + edges.len()) as u32;
        assert!(matches!(
            s.commit_ingest_batch(&key, &memories, &edges, offered)
                .await,
            Err(StorageError::BatchTooLarge { .. })
        ));
        assert!(matches!(
            s.commit_ingest_batch(&key, &memories[..2], &[], 2)
                .await
                .expect("a legal batch still claims the key"),
            IngestCommitOutcome::Committed { .. }
        ));

        // Nothing was spent on the refused calls: an allocation would have
        // stopped at the armed pause instead of answering at once.
        s.pause_next_lsn_for_testing();
        let refused = tokio::time::timeout(
            scaled(StdDuration::from_secs(5)),
            s.upsert_batch(&[], &rows(oversized)),
        )
        .await;
        assert!(
            matches!(refused, Ok(Err(StorageError::BatchTooLarge { .. }))),
            "the refusal comes before any LSN is spent: {refused:?}"
        );
    }
);

async fn indexed_labels(s: &FalkorStorage) -> Vec<serde_json::Value> {
    s.query_cypher(&CypherQuery {
        template_id: "integration_indexed_labels",
        params: serde_json::json!({}),
        read_only: true,
        deadline: Utc::now() + Duration::seconds(5),
    })
    .await
    .expect("list the graph's indexes")
    .rows
}

itest!(
    two_thousand_rows_commit_in_bounded_chunks_under_the_client_ceiling,
    {
        // The timing bound at the seam: 2,000 rows go in commits of 64 and
        // every commit stays well inside the client's response ceiling.
        const ROWS: usize = 2_000;
        const ENDPOINTS: usize = 128;
        let s = connect_graph("chunked-write-back", fresh_graph("chunked_write_back")).await;
        let kind = ontology().kind_id("RelatedTo").expect("pack kind");
        let endpoints: Vec<Memory> = (0..ENDPOINTS)
            .map(|index| mem(&format!("chunked-{index}"), 3, Visibility::Org))
            .collect();
        for chunk in endpoints.chunks(25) {
            s.upsert_batch(chunk, &[]).await.expect("seed endpoints");
        }
        let rows: Vec<Relationship> = (0..ROWS)
            .map(|index| {
                numbered_rel(
                    endpoints[index % ENDPOINTS].id,
                    endpoints[(index * 7 + 3) % ENDPOINTS].id,
                    kind,
                    index,
                )
            })
            .collect();
        let mut slowest = StdDuration::ZERO;
        let mut commits = 0;
        for (index, chunk) in rows.chunks(CHUNKED_COMMIT_ROWS).enumerate() {
            let started = std::time::Instant::now();
            assert!(
                s.upsert_batch_once(&format!("reasoning:chunked:{index}"), &[], chunk)
                    .await
                    .expect("the chunk commits"),
                "chunk {index} is fresh"
            );
            slowest = slowest.max(started.elapsed());
            commits += 1;
        }
        assert_eq!(commits, ROWS.div_ceil(CHUNKED_COMMIT_ROWS));
        assert!(
            slowest < scaled(StdDuration::from_millis(200)),
            "the slowest commit took {slowest:?}; a chunked commit has regressed past the bound (D82); \
             load averages {}",
            load_averages()
        );
        eprintln!("chunked commits: {commits}, slowest {slowest:?}");
        let ids: Vec<RelationshipId> = rows.iter().map(|row| row.id).collect();
        assert_eq!(
            s.get_relationships(&ids).await.expect("read back").len(),
            ROWS
        );
    }
);

// The batch relationship body looks its assertion up by id once per row,
// and every keyed commit looks its marker up by key: without an index each
// is a scan of the whole label. Connect creates the index, and a reconnect
// finds it in place instead of failing.
async fn index_survives_reconnect(tag: &str, expected: serde_json::Value) {
    let graph = fresh_graph(tag);
    let first = connect_graph(&format!("{tag}-a"), graph.clone()).await;
    let listed = indexed_labels(&first).await;
    assert!(
        listed.contains(&expected),
        "the index is missing after connect: {expected:?} in {listed:?}"
    );
    let second = connect_graph(&format!("{tag}-b"), graph).await;
    let listed = indexed_labels(&second).await;
    assert_eq!(
        listed.iter().filter(|row| *row == &expected).count(),
        1,
        "a reconnect must find the index, not add a second one: {listed:?}"
    );
}

itest!(connect_ensures_the_relationship_assertion_id_index_once, {
    index_survives_reconnect(
        "assertion_index",
        serde_json::json!(["_RelationshipAssertion", ["id"]]),
    )
    .await;
});

itest!(connect_ensures_the_governed_import_key_index_once, {
    index_survives_reconnect(
        "governed_import_index",
        serde_json::json!(["_GovernedImport", ["key"]]),
    )
    .await;
});

itest!(connect_ensures_each_relationship_types_lsn_index_once, {
    let graph = fresh_graph("lsn_index_connect");
    let first = connect_graph("lsn_index_connect-a", graph.clone()).await;
    let from = mem("lsn-index-from", 3, Visibility::Org);
    let to = mem("lsn-index-to", 3, Visibility::Org);
    first
        .upsert_batch(&[from.clone(), to.clone()], &[rel(from.id, to.id, 1)])
        .await
        .unwrap();
    // The first connection walked no stream, so the type's index does not
    // exist until a connection makes it.
    let second = connect_graph("lsn_index_connect-b", graph.clone()).await;
    let listed = indexed_labels(&second).await;
    for name in ["Fixes", "FixedBy"] {
        assert!(
            listed.contains(&serde_json::json!([name, ["lsn"]])),
            "connect must index {name}'s LSN: {listed:?}"
        );
    }
    assert_eq!(
        second.take_relationship_index_creations(),
        2,
        "one index per relationship type the graph holds"
    );
    let third = connect_graph("lsn_index_connect-c", graph).await;
    let listed = indexed_labels(&third).await;
    for name in ["Fixes", "FixedBy"] {
        assert_eq!(
            listed
                .iter()
                .filter(|row| *row == &serde_json::json!([name, ["lsn"]]))
                .count(),
            1,
            "a reconnect must find the index, not add a second one: {listed:?}"
        );
    }
    assert_eq!(
        third.take_relationship_index_creations(),
        0,
        "a reconnect reads the store's index list and creates nothing"
    );
});

/// D79: attempts follow at once, for the tests that count them; a parked
/// effect then stays parked for an hour, so only a new build resumes it.
fn immediate_retry() -> EffectRetryPolicy {
    EffectRetryPolicy {
        retry_after: StdDuration::ZERO,
        readmit_after: StdDuration::from_secs(3600),
    }
}

async fn commit_named_effect(store: &FalkorStorage, effect_id: &str) {
    let key = IngestBatchKey {
        org_id: "test-org".into(),
        producer_id: "producer".into(),
        batch_id: format!("retry-{effect_id}-{}", graph_suffix()).into(),
    };
    let effect = PostIngestEffect {
        effect_id: effect_id.into(),
        session_memory_ids: vec![],
        region_deltas: vec![],
    };
    assert!(matches!(
        store
            .commit_ingest_batch_with_effect(&key, &[], &[], 0, &effect)
            .await
            .unwrap(),
        IngestCommitOutcome::Committed { .. }
    ));
}

// D79: a failed delivery holds its effect for the retry wait, and the claim
// passes over it for the next effect until the wait has passed.
itest!(
    a_failed_effect_waits_out_its_retry_before_it_is_claimed_again,
    {
        let store = connect("retry-spacing").await;
        commit_named_effect(&store, "0000-flaky").await;
        commit_named_effect(&store, "ffff-healthy").await;
        let spaced = EffectRetryPolicy {
            retry_after: StdDuration::from_millis(2_000),
            readmit_after: StdDuration::from_secs(3600),
        };

        let flaky = store
            .claim_ingest_effect("worker", 30_000)
            .await
            .unwrap()
            .expect("a claimable effect");
        assert_eq!(flaky.effect.effect_id.as_str(), "0000-flaky");
        assert!(!store
            .fail_ingest_effect("0000-flaky", "worker", "boom", &spaced)
            .await
            .unwrap());
        let healthy = store
            .claim_ingest_effect("worker", 30_000)
            .await
            .unwrap()
            .expect("the effect behind the waiting one is claimable");
        assert_eq!(healthy.effect.effect_id.as_str(), "ffff-healthy");
        assert!(store
            .acknowledge_ingest_effect("ffff-healthy", "worker")
            .await
            .unwrap());
        assert!(store
            .claim_ingest_effect("worker", 30_000)
            .await
            .unwrap()
            .is_none());

        tokio::time::sleep(StdDuration::from_millis(2_100)).await;
        let again = store
            .claim_ingest_effect("worker", 30_000)
            .await
            .unwrap()
            .expect("the wait over, the failed effect is claimable again");
        assert_eq!(again.effect.effect_id.as_str(), "0000-flaky");
    }
);

// D79: a parked effect is readmitted after its longer wait with a fresh
// round of attempts, without a build change.
itest!(
    a_parked_effect_is_readmitted_after_its_wait_without_a_build_change,
    {
        let store = connect("retry-readmission").await;
        commit_named_effect(&store, "0000-poison").await;
        assert_eq!(
            store.resume_parked_ingest_effects("1.0.0").await.unwrap(),
            0
        );
        let spaced = EffectRetryPolicy {
            retry_after: StdDuration::ZERO,
            readmit_after: StdDuration::from_millis(300),
        };
        for attempt in 1..=MAX_INGEST_EFFECT_ATTEMPTS {
            let claimed = store
                .claim_ingest_effect("worker", 30_000)
                .await
                .unwrap()
                .expect("a claimable effect");
            let parked = store
                .fail_ingest_effect(claimed.effect.effect_id.as_str(), "worker", "boom", &spaced)
                .await
                .unwrap();
            assert_eq!(parked, attempt == MAX_INGEST_EFFECT_ATTEMPTS);
        }
        assert_eq!(
            store.ingest_effect_backlog().await.unwrap(),
            IngestEffectBacklog {
                pending: 1,
                parked: 1
            }
        );
        assert!(store
            .claim_ingest_effect("worker", 30_000)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            store.resume_parked_ingest_effects("1.0.0").await.unwrap(),
            0
        );

        tokio::time::sleep(StdDuration::from_millis(350)).await;
        let readmitted = store
            .claim_ingest_effect("worker", 30_000)
            .await
            .unwrap()
            .expect("the parked effect is readmitted once its wait has passed");
        assert_eq!(readmitted.effect.effect_id.as_str(), "0000-poison");
        assert!(!store
            .fail_ingest_effect("0000-poison", "worker", "boom", &spaced)
            .await
            .unwrap());
        assert_eq!(
            store.ingest_effect_backlog().await.unwrap(),
            IngestEffectBacklog {
                pending: 1,
                parked: 0
            }
        );
    }
);

/// A memory row shaped like the ones on the owner's graph: a summary,
/// three tags and a 384-dimension vector, about eight attributes in all.
fn embedded_mem(title: &str) -> Memory {
    let mut row = mem(title, 3, Visibility::Org);
    row.summary = Some(format!("summary of {title}").into());
    row.tags = smallvec::smallvec!["tag-a".into(), "tag-b".into(), "tag-c".into()];
    stamp(&mut row, 0.5);
    row
}

fn stamp(row: &mut Memory, value: f32) {
    row.embedding = Some(exocortex_kernel::Embedding {
        model: exocortex_kernel::EmbeddingModel {
            name: "bge-small".into(),
            version: "v1".into(),
        },
        vector: vec![value; 384],
    });
}

// The timing bound at the seam for memory rows: pieces sized like a
// reindex commit stay well inside the client's response ceiling.
itest!(reindex_sized_memory_pieces_stay_under_the_client_ceiling, {
    const ROWS: usize = 1_500;
    const EDGES: usize = 12_000;
    const PIECE: usize = MEMORY_ROWS_PER_COMMIT;
    let bound = scaled(StdDuration::from_millis(200));
    let s = connect_graph("chunked-reindex", fresh_graph("chunked_reindex")).await;
    let rows: Vec<Memory> = (0..ROWS)
        .map(|index| embedded_mem(&format!("reindex-{index}")))
        .collect();
    for chunk in rows.chunks(CHUNKED_COMMIT_ROWS) {
        s.upsert_batch(chunk, &[]).await.expect("seed memories");
    }
    let kind = ontology().kind_id("RelatedTo").expect("pack kind");
    let edges: Vec<Relationship> = (0..EDGES)
        .map(|index| {
            numbered_rel(
                rows[index % ROWS].id,
                rows[(index * 7 + 3) % ROWS].id,
                kind,
                index,
            )
        })
        .collect();
    for chunk in edges.chunks(CHUNKED_COMMIT_ROWS) {
        s.upsert_batch(&[], chunk).await.expect("seed edges");
    }
    let audit = AuditEvent {
        action: "reindex_embeddings".into(),
        actor: "it".into(),
        org_id: "test-org".into(),
        input_digest: [7; 32],
        output_ids: Default::default(),
        fingerprint: s.ontology_fingerprint(),
        lease_epoch: None,
        recorded_at: Utc::now(),
    };
    let mut slowest = StdDuration::ZERO;
    let mut pieces = 0;
    for (number, piece) in rows.chunks(PIECE).enumerate() {
        let mut piece: Vec<Memory> = piece.to_vec();
        for row in piece.iter_mut() {
            stamp(row, number as f32 + 0.25);
        }
        let started = std::time::Instant::now();
        s.upsert_batch_audited(&piece, &[], &audit)
            .await
            .expect("the piece commits");
        slowest = slowest.max(started.elapsed());
        pieces += 1;
    }
    assert_eq!(pieces, ROWS.div_ceil(PIECE));
    assert!(
            slowest < bound,
            "the slowest piece took {slowest:?}; a reindex-sized memory commit has regressed past the bound (D83); \
             load averages {}",
            load_averages()
        );
    eprintln!("reindex-sized memory pieces: {pieces}, slowest {slowest:?}");
    let last = (pieces - 1) as f32 + 0.25;
    for (index, expected) in [(0usize, 0.25f32), (ROWS - 1, last)] {
        let row = s
            .get_memory(&rows[index].id)
            .await
            .expect("read back")
            .expect("row present");
        let vector = row.embedding.expect("vector present").vector;
        assert_eq!(vector.first().copied(), Some(expected), "the piece landed");
    }
});

// A storage call cancelled while its query is in flight must give its
// connection back: the store client only returns one when the query future
// runs to completion, and eight lost connections silence the node for good.
itest!(a_cancelled_query_gives_its_connection_back, {
    const EDGES: usize = 12_000;
    const ENDPOINTS: usize = 128;
    const IDS: usize = 1_500;
    let s = connect_graph("cancel-safety", fresh_graph("cancel_safety")).await;
    let kind = ontology().kind_id("RelatedTo").expect("pack kind");
    let endpoints: Vec<Memory> = (0..ENDPOINTS)
        .map(|index| mem(&format!("cancel-{index}"), 3, Visibility::Org))
        .collect();
    for chunk in endpoints.chunks(25) {
        s.upsert_batch(chunk, &[]).await.expect("seed endpoints");
    }
    let edges: Vec<Relationship> = (0..EDGES)
        .map(|index| {
            numbered_rel(
                endpoints[index % ENDPOINTS].id,
                endpoints[(index * 7 + 3) % ENDPOINTS].id,
                kind,
                index,
            )
        })
        .collect();
    for chunk in edges.chunks(CHUNKED_COMMIT_ROWS) {
        s.upsert_batch(&[], chunk).await.expect("seed edges");
    }
    let ids: Vec<RelationshipId> = edges[..IDS].iter().map(|row| row.id).collect();

    // Calibrate: cancel a read a quarter of the way through. A read that
    // finishes inside its budget was not in flight long enough and does not
    // count towards the cancellations.
    let started = std::time::Instant::now();
    let rows = s.get_relationships(&ids).await.expect("the read answers");
    let whole = started.elapsed();
    let quarter = whole / 4;
    assert_eq!(rows.len(), IDS, "every requested relationship comes back");
    assert!(
        quarter >= StdDuration::from_millis(2),
        "the read must be long enough to cancel mid-flight (took {whole:?})"
    );
    eprintln!("the calibration read took {whole:?}");
    // More cancellations than the pool holds connections.
    let mut cancelled = 0;
    let mut tries = 0;
    while cancelled < 12 {
        tries += 1;
        assert!(
            tries <= 40,
            "only {cancelled} of 12 reads could be cancelled in flight"
        );
        if tokio::time::timeout(quarter, s.get_relationships(&ids))
            .await
            .is_err()
        {
            cancelled += 1;
        }
    }
    // What a cancelled caller left running still finishes, so give the
    // store a moment before asking whether the pool answers again.
    tokio::time::sleep(StdDuration::from_secs(5)).await;
    // A read that reaches the store and outlives the client's response
    // ceiling answers with an error (D88's class, not a lost connection):
    // only a pool that never lends again runs out the whole allowance.
    let deadline = tokio::time::Instant::now() + scaled(StdDuration::from_secs(20));
    let again = loop {
        match tokio::time::timeout_at(deadline, s.get_relationships(&ids)).await {
            Ok(Ok(rows)) => break rows,
            Ok(Err(error)) => {
                eprintln!("the read after cancelled reads errored, retrying: {error}");
                tokio::time::sleep(StdDuration::from_millis(200)).await;
            }
            Err(_) => panic!("the pool still answers after cancelled reads (D87)"),
        }
    };
    assert_eq!(again.len(), IDS);
    eprintln!(
        "cancelled reads cost nothing: the next read answered in {:?}",
        started.elapsed()
    );
});

// Reading must not open store connections of its own: a fresh graph handle
// per query made the client re-read the schema over new connections for
// nearly every row it parsed.
itest!(repeated_reads_reuse_the_graphs_schema_cache, {
    const ROWS: usize = 64;
    let s = connect_graph("schema-cache", fresh_graph("schema_cache")).await;
    let rows: Vec<Memory> = (0..ROWS)
        .map(|index| mem(&format!("schema-{index}"), 3, Visibility::Org))
        .collect();
    for chunk in rows.chunks(CHUNKED_COMMIT_ROWS) {
        s.upsert_batch(chunk, &[]).await.expect("seed memories");
    }
    // The first read may fetch the schema.
    s.get_memory(&rows[0].id)
        .await
        .expect("warm read")
        .expect("row present");
    // The count is the store's, so another test's connections can land in
    // any one window; the smallest of three windows is this storage's own.
    let mut smallest = u64::MAX;
    for _ in 0..3 {
        let before = s.connections_received().await.expect("connection count");
        for row in &rows {
            s.get_memory(&row.id)
                .await
                .expect("read")
                .expect("row present");
        }
        let after = s.connections_received().await.expect("connection count");
        smallest = smallest.min(after.saturating_sub(before));
    }
    eprintln!("{ROWS} reads opened at least {smallest} store connections");
    assert!(
        smallest <= 4,
        "{ROWS} reads opened at least {smallest} store connections; a kept schema cache should serve them (D87)"
    );
});

// A keyed commit writes its marker before its row bodies. When a store
// guard then stops every row (here the LSN order: a higher LSN committed
// first), the call must not read as a replay: the rows were never written.
itest!(
    a_keyed_commit_a_store_guard_stops_does_not_read_as_applied,
    {
        let a = Arc::new(connect("keyed-guard-a").await);
        let url = falkor_url().unwrap();
        let b = FalkorStorage::connect(
            FalkorConfig {
                falkor_url: url.clone(),
                redis_url: std::env::var("REDIS_URL")
                    .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
                graph_name: a.graph_name_clone(),
                org_id: "test-org".into(),
                node_id: "keyed-guard-b".into(),
            },
            ontology(),
        )
        .await
        .unwrap();
        let kind = ontology().kind_id("RelatedTo").expect("pack kind");
        let from = mem("keyed-guard-from", 3, Visibility::Org);
        let to = mem("keyed-guard-to", 3, Visibility::Org);
        b.upsert_batch(&[from.clone(), to.clone()], &[])
            .await
            .expect("seed endpoints");
        let rows: Vec<Relationship> = (0..3)
            .map(|index| numbered_rel(from.id, to.id, kind, index))
            .collect();
        let ids: Vec<RelationshipId> = rows.iter().map(|row| row.id).collect();
        let key = "reasoning:guard-stopped";

        a.pause_next_lsn_for_testing();
        let stopped = {
            let (a, rows) = (a.clone(), rows.clone());
            tokio::spawn(async move { a.upsert_batch_once(key, &[], &rows).await })
        };
        tokio::time::timeout(
            scaled(StdDuration::from_secs(10)),
            a.wait_for_paused_lsn_for_testing(),
        )
        .await
        .unwrap_or_else(|elapsed| {
            panic!("the keyed commit allocates its LSN before its marker: {elapsed:?}; load averages {}", load_averages())
        });
        let higher = mem("keyed-guard-higher", 3, Visibility::Org);
        b.upsert_memory(&higher)
            .await
            .expect("a higher LSN commits");
        a.release_paused_lsn_for_testing();

        let refused = stopped.await.unwrap();
        assert!(
            matches!(
                refused.as_ref().err(),
                Some(StorageError::Backend(detail)) if detail.contains("refused by a store guard")
            ),
            "the stopped commit is reported, not read as a replay: {refused:?}"
        );
        assert!(
            !a.operation_key_applied(key).await.unwrap(),
            "the refused attempt does not leave an applied marker"
        );
        assert!(
            a.get_relationships(&ids).await.unwrap().is_empty(),
            "nothing was committed"
        );
        assert!(
            a.upsert_batch_once(key, &[], &rows).await.unwrap(),
            "the next attempt commits"
        );
        assert_eq!(a.get_relationships(&ids).await.unwrap().len(), 3);
    }
);

// D84: the restore and purge bodies find the current edge between its own
// endpoints. Unanchored, each body walked every relationship in the graph:
// on the owner's graph sixteen restore bodies took 764 ms and 37 ms anchored.
itest!(anchored_restore_bodies_stay_inside_the_client_ceiling, {
    const EDGES: usize = 24_000;
    const ENDPOINTS: usize = 128;
    const RESTORED: usize = 16;
    let s = connect_graph("anchored-restore", fresh_graph("anchored_restore")).await;
    let kind = ontology().kind_id("RelatedTo").expect("pack kind");
    let endpoints: Vec<Memory> = (0..ENDPOINTS)
        .map(|index| mem(&format!("anchored-{index}"), 3, Visibility::Org))
        .collect();
    for chunk in endpoints.chunks(25) {
        s.upsert_batch(chunk, &[]).await.expect("seed endpoints");
    }
    let edges: Vec<Relationship> = (0..EDGES)
        .map(|index| {
            numbered_rel(
                endpoints[index % ENDPOINTS].id,
                endpoints[(index * 7 + 3) % ENDPOINTS].id,
                kind,
                index,
            )
        })
        .collect();
    for chunk in edges.chunks(CHUNKED_COMMIT_ROWS) {
        s.upsert_batch(&[], chunk).await.expect("seed edges");
    }
    let lease = s
        .acquire_lease(
            &LeaseKey::Dreams {
                org: "org".into(),
                region: "anchored-restore".into(),
            },
            StdDuration::from_secs(60),
        )
        .await
        .expect("lease");
    let changed: Vec<Relationship> = edges[..RESTORED]
        .iter()
        .map(|edge| {
            let mut edge = edge.clone();
            edge.properties.evidence_count += 5;
            edge
        })
        .collect();
    let cycle = s
        .upsert_batch_fenced(&[], &changed, &lease)
        .await
        .expect("the cycle's write");
    let restore = FencedRestore {
        relationships: edges[..RESTORED].to_vec(),
        owned_relationship_lsns: cycle.relationship_lsns,
        ..FencedRestore::default()
    };

    let started = std::time::Instant::now();
    s.restore_fenced(&restore, &lease)
        .await
        .expect("the rollback answers inside the ceiling");
    let took = started.elapsed();
    eprintln!("{RESTORED} anchored restore bodies took {took:?}");
    assert!(
        took < scaled(StdDuration::from_millis(200)),
        "{RESTORED} restore bodies took {took:?}; an unanchored body walked the whole graph; \
         load averages {}",
        load_averages()
    );
    let ids: Vec<RelationshipId> = edges[..RESTORED].iter().map(|edge| edge.id).collect();
    let restored = s.get_relationships(&ids).await.expect("read back");
    assert_eq!(restored.len(), RESTORED);
    for edge in restored {
        assert_eq!(edge.properties.evidence_count, 1, "back at its preimage");
    }
});

// A journal's fragments go when it completes, and connect reclaims those a
// graph written earlier still carries; an active journal keeps its own.
async fn journal_fragments(s: &FalkorStorage, key: &LeaseKey) -> i64 {
    let rows = s
        .query_cypher(&CypherQuery {
            template_id: "integration_cycle_journal_fragments",
            params: serde_json::json!({ "lease_key": serde_json::to_string(key).unwrap() }),
            read_only: true,
            deadline: Utc::now() + Duration::seconds(5),
        })
        .await
        .expect("count the journal's fragments");
    rows.rows[0][0]
        .as_i64()
        .expect("a count comes back as an integer")
}

itest!(connect_reclaims_journal_fragments_no_active_journal_owns, {
    let old_key = LeaseKey::Dreams {
        org: "org".into(),
        region: "orphan-old".into(),
    };
    let live_key = LeaseKey::Dreams {
        org: "org".into(),
        region: "orphan-live".into(),
    };
    let graph = fresh_graph("orphan_fragments");
    let s = connect_graph("orphan-a", graph.clone()).await;
    let old_lease = s
        .acquire_lease(&old_key, StdDuration::from_secs(60))
        .await
        .unwrap();
    let row = mem("orphan-row", 3, Visibility::Org);
    s.upsert_batch_fenced_journaled(
        std::slice::from_ref(&row),
        &[],
        &FencedRestore::default(),
        "old-cycle",
        &old_lease,
    )
    .await
    .unwrap();
    assert_eq!(journal_fragments(&s, &old_key).await, 1);
    s.complete_cycle_journal_fenced("old-cycle", &old_lease)
        .await
        .unwrap();
    assert_eq!(
        journal_fragments(&s, &old_key).await,
        0,
        "a completed journal leaves nothing"
    );

    s.query_cypher(&CypherQuery {
        template_id: "integration_seed_orphan_journal_fragment",
        params: serde_json::json!({
            "lease_key": serde_json::to_string(&old_key).unwrap(),
            "cycle_id": "ancient-cycle",
        }),
        read_only: false,
        deadline: Utc::now() + Duration::seconds(5),
    })
    .await
    .unwrap();
    let live_lease = s
        .acquire_lease(&live_key, StdDuration::from_secs(60))
        .await
        .unwrap();
    s.upsert_batch_fenced_journaled(
        std::slice::from_ref(&row),
        &[],
        &FencedRestore::default(),
        "live-cycle",
        &live_lease,
    )
    .await
    .unwrap();

    let again = connect_graph("orphan-b", graph).await;
    assert_eq!(
        journal_fragments(&again, &old_key).await,
        0,
        "connect reclaims a fragment no active journal owns"
    );
    assert_eq!(
        journal_fragments(&again, &live_key).await,
        1,
        "an active journal keeps its fragments"
    );
    let active = again
        .get_active_cycle_journal(&live_key)
        .await
        .unwrap()
        .expect("the active journal still recovers");
    assert_eq!(active.cycle_id.as_str(), "live-cycle");
});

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

/// D88's measurement, opt-in: `EXOCORTEX_REAL_GRAPH_FALKOR_URL` names a
/// store holding a copy of a real graph under its live name. Connecting
/// creates each type's LSN index; the test then walks the relationship
/// stream and reads every page's store time from the slowlog. No page may
/// cost what the untyped page did, a scan and sort of every edge.
#[tokio::test(flavor = "multi_thread")]
async fn relationship_stream_page_cost_on_a_real_graph_copy() {
    let Ok(url) = std::env::var("EXOCORTEX_REAL_GRAPH_FALKOR_URL") else {
        eprintln!(
            "SKIP relationship_stream_page_cost_on_a_real_graph_copy: \
             EXOCORTEX_REAL_GRAPH_FALKOR_URL is unset; the measurement is opt-in"
        );
        return;
    };
    let multiplier = timing_multiplier();
    let redis_url = url.replacen("falkor://", "redis://", 1);
    let s = FalkorStorage::connect(
        FalkorConfig {
            falkor_url: url,
            redis_url: redis_url.clone(),
            graph_name: "exocortex-personal".into(),
            org_id: "personal".into(),
            node_id: "stream-cost".into(),
        },
        composed_ontology(),
    )
    .await
    .expect("connect over the copy");
    let mut conn = redis::Client::open(redis_url)
        .expect("a Redis URL")
        .get_connection_manager()
        .await
        .expect("connect to the copy's store");
    let mut restore_slowlog = SlowlogSettings::capture(conn.clone()).await;
    let _: () = redis::cmd("CONFIG")
        .arg("SET")
        .arg("slowlog-log-slower-than")
        .arg(0)
        .query_async(&mut conn)
        .await
        .expect("record every query");
    let _: () = redis::cmd("CONFIG")
        .arg("SET")
        .arg("slowlog-max-len")
        .arg(4096)
        .query_async(&mut conn)
        .await
        .expect("room for every page on the slowlog");
    let _: () = redis::cmd("SLOWLOG")
        .arg("RESET")
        .query_async(&mut conn)
        .await
        .expect("reset the slowlog");

    let started = std::time::Instant::now();
    let mut stream = s.stream_all_relationships().await;
    let mut rows = 0u64;
    while let Some(row) = stream.next().await {
        row.expect("every row decodes");
        rows += 1;
    }
    let walk = started.elapsed();

    let reply: redis::Value = redis::cmd("SLOWLOG")
        .arg("GET")
        .arg(5000)
        .query_async(&mut conn)
        .await
        .expect("read the slowlog");
    let mut slowest_ms = 0.0_f64;
    let mut pages = 0_u64;
    let mut total_ms = 0.0_f64;
    if let redis::Value::Array(entries) = reply {
        for entry in entries {
            let redis::Value::Array(fields) = entry else {
                continue;
            };
            // The CYPHER prefix lists the page's parameters in hash-map
            // order, so the page is recognized by any of them.
            let is_page = match fields.get(3) {
                Some(redis::Value::Array(args)) => matches!(
                    args.get(2),
                    Some(redis::Value::BulkString(cypher)) if cypher.windows(9).any(|window| window == b"after_lsn")
                ),
                _ => false,
            };
            if !is_page {
                continue;
            }
            if let Some(redis::Value::Int(micros)) = fields.get(2) {
                pages += 1;
                total_ms += *micros as f64 / 1000.0;
                slowest_ms = slowest_ms.max(*micros as f64 / 1000.0);
            }
        }
    }
    eprintln!(
        "REAL_GRAPH_STREAM rows={rows} pages={pages} slowest_page_ms={slowest_ms:.2} \
         mean_page_ms={:.2} store_s={:.2} walk_s={:.2}",
        if pages == 0 {
            0.0
        } else {
            total_ms / pages as f64
        },
        total_ms / 1000.0,
        walk.as_secs_f64()
    );
    assert!(rows > 0, "the copy holds relationships");
    assert_eq!(
        pages,
        s.take_stream_page_counts().1,
        "every page the walk fetched is on the slowlog"
    );
    restore_slowlog.restore(&mut conn).await;
    assert!(
        slowest_ms < 20.0 * multiplier,
        "a page of the relationship stream took {slowest_ms:.1} ms against {} ms: the page scans \
         again (D88), or the store is loaded; load averages {}",
        20.0 * multiplier,
        load_averages()
    );
}
