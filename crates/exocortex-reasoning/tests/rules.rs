//! M4 acceptance: rules R1-R9 (+D1-D6) produce expected derivations against
//! fixtures; derived-edge writeback is idempotent; `ExplainEdge` returns a
//! Steel tree naming every input fact; R6 reverses Solves; the read path
//! carries no serialization (CR-8).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use exocortex_kernel::{
    EntityId, Memory, MemoryContext, MemoryId, Provenance, Relationship, RelationshipId,
    Visibility, LSN,
};
use exocortex_pack_dev_v1::pack_def;
use exocortex_reasoning::{
    rules::{self, Edge, EntityFact, TagFact},
    ExplainEngine, ReasoningEngine, ReasoningWork,
};
use exocortex_storage::{InMemoryStorage, Storage};

/// D90: a wall-clock bound in this suite scales with
/// `EXOCORTEX_TIMING_MULTIPLIER` (the bench gate's `SLO_MULTIPLIER`
/// precedent), so a loaded machine can run the suite without hiding a
/// regression; a failure reports the load it ran under.
fn scaled(bound: std::time::Duration) -> std::time::Duration {
    bound.mul_f64(timing_multiplier())
}

fn timing_multiplier() -> f64 {
    timing_multiplier_from(std::env::var("EXOCORTEX_TIMING_MULTIPLIER").ok().as_deref())
}

/// Unset, unparsable, not positive or not finite means one.
fn timing_multiplier_from(value: Option<&str>) -> f64 {
    value
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|multiplier| *multiplier > 0.0 && f64::is_finite(*multiplier))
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

fn ontology() -> Arc<exocortex_kernel::Ontology> {
    Arc::new(exocortex_kernel::Ontology::from_packs(vec![pack_def()]).unwrap())
}

#[tokio::test]
async fn durable_submission_survives_worker_restart() {
    let storage = Arc::new(InMemoryStorage::new(ontology()));
    let engine = Arc::new(ReasoningEngine::new(storage, 1, 1));
    let worker = tokio::spawn(engine.clone().run());
    tokio::task::yield_now().await;
    worker.abort();
    let _ = worker.await;

    let replacement = tokio::spawn(engine.clone().run());
    let result = tokio::time::timeout(
        scaled(std::time::Duration::from_millis(100)),
        engine.process_durable_session_wrapup("restart-test".into(), vec![MemoryId::new_v7()]),
    )
    .await
    .expect("replacement worker must drain retained durable work");
    assert!(result.is_ok());
    replacement.abort();
}

#[tokio::test]
async fn durable_zero_output_settlement_blocks_later_state_from_changing_replay() {
    use futures::StreamExt as _;

    let storage = Arc::new(InMemoryStorage::new(ontology()));
    let engine = Arc::new(ReasoningEngine::new(storage.clone(), 8, 3));
    let first = mem(3, &["stable-zero"], &[]);
    storage.upsert_memory(&first).await.unwrap();
    let worker = tokio::spawn(engine.clone().run());
    engine
        .process_durable_session_wrapup("zero-output-effect".into(), vec![first.id])
        .await
        .unwrap();

    let later = mem(3, &["stable-zero"], &[]);
    storage.upsert_memory(&later).await.unwrap();
    engine
        .process_durable_session_wrapup("zero-output-effect".into(), vec![first.id])
        .await
        .unwrap();
    assert_eq!(
        storage
            .stream_all_relationships()
            .await
            .filter_map(|row| async move { row.ok() })
            .count()
            .await,
        0,
        "a settled no-output effect cannot derive from later graph state"
    );

    engine
        .process_durable_session_wrapup("different-effect".into(), vec![first.id])
        .await
        .unwrap();
    assert!(
        storage
            .stream_all_relationships()
            .await
            .filter_map(|row| async move { row.ok() })
            .count()
            .await
            > 0,
        "the later state is derivable under a distinct operation identity"
    );
    worker.abort();
}

fn kind(name: &str) -> u32 {
    ontology().kind_id(name).unwrap().0
}

fn mem(mt: u8, tags: &[&str], entities: &[u8]) -> Memory {
    Memory {
        rights: None,
        id: MemoryId::new_v7(),
        memory_type: mt,
        title: "t".into(),
        content: "c".into(),
        summary: None,
        tags: tags.iter().map(|t| (*t).into()).collect(),
        visibility: Visibility::Org,
        provenance: Provenance::Asserted {
            author: "t".into(),
            producer_kind: None,
        },
        context: MemoryContext {
            timestamp: chrono::Utc::now(),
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
            entities: entities.iter().map(|e| EntityId([*e; 16])).collect(),
            additional_metadata: serde_json::Value::Null,
        },
        importance: exocortex_kernel::memory::F01::new(0.5).unwrap(),
        confidence: exocortex_kernel::memory::F01::new(0.8).unwrap(),
        effectiveness: None,
        usage_count: 0,
        valid_from: chrono::Utc::now(),
        valid_until: None,
        recorded_at: chrono::Utc::now(),
        invalidated_by: None,
        embedding: None,
        lsn: LSN::new_local(0),
    }
}

fn edge(from: MemoryId, to: MemoryId, k: u32) -> Edge {
    Edge(from, to, exocortex_kernel::RelKindId(k))
}

#[tokio::test]
async fn small_reasoning_update_never_scans_the_full_store() {
    let storage = InMemoryStorage::new(ontology());
    let seed = mem(exocortex_pack_dev_v1::MemoryType::General.id(), &[], &[]);
    storage.upsert_memory(&seed).await.unwrap();
    for _ in 0..2_000 {
        storage
            .upsert_memory(&mem(
                exocortex_pack_dev_v1::MemoryType::General.id(),
                &[],
                &[],
            ))
            .await
            .unwrap();
    }
    let engine = ReasoningEngine::new(Arc::new(storage.clone_dyn()), 8, 3);
    engine.k_hop_reason(seed.id, 3).await;

    let (memory_streams, relationship_streams, frontier_reads, attribute_reads) =
        storage.reasoning_query_counts();
    assert_eq!(memory_streams, 0, "memory inputs use bounded point reads");
    assert_eq!(relationship_streams, 0, "edge inputs use frontier indexes");
    assert_eq!(
        frontier_reads, 1,
        "an isolated change stops after one frontier"
    );
    assert_eq!(
        attribute_reads, 0,
        "empty attributes need no expansion query"
    );
}

/// A conversation with `count` member memories, each in the session.
async fn session_with_members(count: usize) -> (InMemoryStorage, Vec<Memory>) {
    let storage = InMemoryStorage::new(ontology());
    let session = mem(
        exocortex_pack_dev_v1::MemoryType::Conversation.id(),
        &[],
        &[],
    );
    let members = (0..count)
        .map(|_| mem(exocortex_pack_dev_v1::MemoryType::General.id(), &[], &[]))
        .collect::<Vec<_>>();
    let edges = members
        .iter()
        .map(|memory| asserted_edge(memory.id, session.id, exocortex_kernel::kinds::IN_SESSION))
        .collect::<Vec<_>>();
    let mut memories = Vec::with_capacity(members.len() + 1);
    memories.push(session);
    memories.extend(members.iter().cloned());
    storage.upsert_batch(&memories, &edges).await.unwrap();
    (storage, members)
}

/// Every derived row the storage holds that one rule produced.
async fn derived_rows(storage: &InMemoryStorage, rule: &str) -> Vec<Relationship> {
    use futures::StreamExt as _;
    storage
        .stream_all_relationships()
        .await
        .filter_map(|row| async move { row.ok() })
        .filter(|relationship| {
            std::future::ready(matches!(
                &relationship.provenance,
                Provenance::Derived { rule_id, .. } if rule_id == rule
            ))
        })
        .collect()
        .await
}

/// D82: a session inside the budget is one bounded evaluation, one batched
/// existence read, and as many small commits as its cohort rows need. The
/// pass used to send every row in one compound query.
#[tokio::test]
async fn session_cohort_is_evaluated_once_with_batched_existence_and_chunked_commits() {
    const MEMBERS: usize = 40;
    const PAIRS: usize = MEMBERS * (MEMBERS - 1) / 2;
    let (storage, members) = session_with_members(MEMBERS).await;
    storage.take_read_counts();
    storage.reasoning_query_counts();

    let engine = Arc::new(ReasoningEngine::new(Arc::new(storage.clone_dyn()), 8, 3));
    let worker = tokio::spawn(engine.clone().run());
    engine
        .process_durable_session_wrapup(
            "bounded-session-cohort".into(),
            members.iter().map(|memory| memory.id).collect(),
        )
        .await
        .unwrap();
    worker.abort();

    let (point_reads, batch_reads) = storage.take_read_counts();
    assert_eq!(point_reads, 0, "derived ids must not use point reads");
    assert_eq!(
        batch_reads, 2,
        "one memory cohort read plus one relationship existence read"
    );
    let (_, _, frontier_reads, _) = storage.reasoning_query_counts();
    assert!(
        frontier_reads <= 3,
        "the entire session must be one bounded k-hop evaluation, got {frontier_reads}"
    );
    assert_eq!(derived_rows(&storage, "D6").await.len(), PAIRS);
    let report = engine
        .last_write_back()
        .expect("the pass reports what it did");
    assert_eq!(report.skipped_rows, 0);
    assert_eq!(report.committed_rows, PAIRS);
    // RelatedTo carries no inverse companion, so a commit is 64 rows.
    let expected_commits = PAIRS.div_ceil(exocortex_storage::CHUNKED_COMMIT_ROWS);
    assert_eq!(report.commits, expected_commits as u32);
}

/// D82: a rule class that derives just past the budget is counted where an
/// operator reads, and nothing from it is written, not an arbitrary slice.
/// The effect still settles, so a replay never derives again.
#[tokio::test]
async fn oversized_derived_class_is_counted_instead_of_written() {
    // 65 members derive 2,080 cohort pairs: past the budget, far under the
    // old 10,000-row cap, so a budget back at the old scale writes them.
    const MEMBERS: usize = 65;
    const PAIRS: usize = MEMBERS * (MEMBERS - 1) / 2;
    let (storage, members) = session_with_members(MEMBERS).await;
    let engine = Arc::new(ReasoningEngine::new(Arc::new(storage.clone_dyn()), 8, 3));
    let worker = tokio::spawn(engine.clone().run());
    let ids = || members.iter().map(|memory| memory.id).collect::<Vec<_>>();
    let key = "oversized-session-cohort";
    let recorder = CounterRecorder::default();
    let _recorder = metrics::set_default_local_recorder(&recorder);

    engine
        .process_durable_session_wrapup(key.into(), ids())
        .await
        .unwrap();
    assert!(
        derived_rows(&storage, "D6").await.is_empty(),
        "a class past the budget writes nothing"
    );
    let report = engine
        .last_write_back()
        .expect("the pass reports what it did");
    assert_eq!(report.skipped_rows, PAIRS);
    assert_eq!(report.committed_rows, 0);
    assert_eq!(report.commits, 0);
    assert_eq!(
        recorder.count("exocortex_reasoning_write_back_skipped_rows_total"),
        PAIRS as u64,
        "the skipped rows are counted on the metric the row names"
    );

    storage.take_read_counts();
    let queries_before = storage.reasoning_query_counts();
    engine
        .process_durable_session_wrapup(key.into(), ids())
        .await
        .unwrap();
    let (point_reads, batch_reads) = storage.take_read_counts();
    assert_eq!(
        (point_reads, batch_reads),
        (0, 0),
        "a settled effect is answered by its marker, not re-derived"
    );
    assert_eq!(storage.reasoning_query_counts(), queries_before);
    worker.abort();
}

/// D82: a durable pass interrupted between two commits resumes on retry and
/// duplicates nothing. The rows already committed are no longer fresh, the
/// effect key is still unapplied, and every row ends with one version.
#[tokio::test]
async fn interrupted_durable_write_back_resumes_without_duplicating_rows() {
    const MEMBERS: usize = 40;
    const PAIRS: usize = MEMBERS * (MEMBERS - 1) / 2;
    let (storage, members) = session_with_members(MEMBERS).await;
    let engine = Arc::new(ReasoningEngine::new(Arc::new(storage.clone_dyn()), 8, 3));
    let worker = tokio::spawn(engine.clone().run());
    let ids = || members.iter().map(|memory| memory.id).collect::<Vec<_>>();
    let key = "interrupted-session-cohort";

    storage.fail_idempotent_batch_at(2);
    let interrupted = engine
        .process_durable_session_wrapup(key.into(), ids())
        .await;
    assert!(
        interrupted.is_err(),
        "the pass fails when its second commit does"
    );
    let committed = derived_rows(&storage, "D6").await.len();
    assert_eq!(
        committed,
        exocortex_storage::CHUNKED_COMMIT_ROWS,
        "exactly the first commit landed"
    );
    engine
        .process_durable_session_wrapup(key.into(), ids())
        .await
        .unwrap();
    let rows = derived_rows(&storage, "D6").await;
    assert_eq!(rows.len(), PAIRS, "the retry completes the set");
    for row in &rows {
        assert_eq!(
            storage.relationship_history(&row.id).len(),
            1,
            "no row is written twice"
        );
    }
    let report = engine
        .last_write_back()
        .expect("the pass reports what it did");
    assert_eq!(report.committed_rows, PAIRS - committed);
    assert_eq!(report.skipped_rows, 0);

    // The completed pass is settled: a replay of the same effect derives
    // nothing, even though the graph still yields the same cohort.
    storage.take_read_counts();
    engine
        .process_durable_session_wrapup(key.into(), ids())
        .await
        .unwrap();
    let (point_reads, batch_reads) = storage.take_read_counts();
    assert_eq!((point_reads, batch_reads), (0, 0));
    assert_eq!(derived_rows(&storage, "D6").await.len(), PAIRS);
    worker.abort();
}

/// D82: a row's inverse companion is a second body in the same commit, so it
/// counts toward the commit budget. Seventy implied Solves rows are 140
/// bodies: three commits, where companions were free it would be two.
#[tokio::test]
async fn inverse_companions_count_toward_the_commit_budget() {
    const FIXES: usize = 70;
    let storage = InMemoryStorage::new(ontology());
    let target = mem(exocortex_pack_dev_v1::MemoryType::Problem.id(), &[], &[]);
    let fixes = (0..FIXES)
        .map(|_| mem(exocortex_pack_dev_v1::MemoryType::Fix.id(), &[], &[]))
        .collect::<Vec<_>>();
    let edges = fixes
        .iter()
        .map(|memory| asserted_edge(memory.id, target.id, exocortex_kernel::kinds::FIXES))
        .collect::<Vec<_>>();
    let mut memories = Vec::with_capacity(fixes.len() + 1);
    memories.push(target);
    memories.extend(fixes.iter().cloned());
    storage.upsert_batch(&memories, &edges).await.unwrap();

    let engine = Arc::new(ReasoningEngine::new(Arc::new(storage.clone_dyn()), 8, 3));
    let worker = tokio::spawn(engine.clone().run());
    engine
        .process_durable_session_wrapup(
            "implied-solves".into(),
            fixes.iter().map(|memory| memory.id).collect(),
        )
        .await
        .unwrap();
    worker.abort();

    assert_eq!(derived_rows(&storage, "D1").await.len(), 2 * FIXES);
    let report = engine
        .last_write_back()
        .expect("the pass reports what it did");
    assert_eq!(report.committed_rows, FIXES);
    let budget = exocortex_storage::CHUNKED_COMMIT_ROWS / 2;
    assert_eq!(report.commits, FIXES.div_ceil(budget) as u32);
}

/// An asserted relationship between two memories.
fn asserted_edge(from: MemoryId, to: MemoryId, kind: exocortex_kernel::RelKindId) -> Relationship {
    Relationship {
        id: RelationshipId::derive(from, kind, to, None),
        kind,
        from,
        to,
        visibility: Visibility::Org,
        provenance: Provenance::Asserted {
            author: "t".into(),
            producer_kind: None,
        },
        properties: exocortex_kernel::RelationshipProperties {
            strength: 1.0,
            confidence: 1.0,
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

#[test]
fn rules_r1_through_r3_derive_types() {
    rules::prime(&ontology());
    let sol = MemoryId::new_v7();
    let fixer = MemoryId::new_v7();
    let problem = MemoryId::new_v7();
    let solution_type = exocortex_pack_dev_v1::MemoryType::Solution.id();
    let fix_type = exocortex_pack_dev_v1::MemoryType::Fix.id();
    let problem_type = exocortex_pack_dev_v1::MemoryType::Problem.id();

    let d = rules::evaluate(
        vec![
            edge(sol, problem, exocortex_kernel::kinds::SOLVES.0),
            edge(fixer, problem, exocortex_kernel::kinds::FIXES.0),
        ],
        vec![],
        vec![],
        vec![],
    );
    assert!(d.type_from_solves.contains(&(sol, solution_type)), "R1");
    assert!(d.type_from_fixes.contains(&(fixer, fix_type)), "R2");
    assert!(!d.type_from_causes.contains(&(problem, problem_type)));
    // R3: the Caused target is a Problem.
    let cause = MemoryId::new_v7();
    let d3 = rules::evaluate(
        vec![edge(cause, problem, exocortex_kernel::kinds::CAUSES.0)],
        vec![],
        vec![],
        vec![],
    );
    assert!(d3.type_from_causes.contains(&(problem, problem_type)), "R3");
}

#[test]
fn rules_r4_r5_d2_d3_transitivity() {
    rules::prime(&ontology());
    let a = MemoryId::new_v7();
    let b = MemoryId::new_v7();
    let c = MemoryId::new_v7();
    let dep = kind("DependsOn");
    let req = kind("Requires");
    let builds = kind("BuildsOn");
    let blocks = kind("Blocks");

    let d = rules::evaluate(
        vec![
            edge(a, b, dep),
            edge(b, c, dep),
            edge(a, b, req),
            edge(b, c, req),
            edge(a, b, builds),
            edge(b, c, builds),
            edge(a, b, blocks),
            edge(b, c, req),
        ],
        vec![],
        vec![],
        vec![],
    );
    assert!(d.transitive_depends_on.contains(&(a, c)), "R4");
    assert!(d.transitive_requires.contains(&(a, c)), "R5");
    assert!(d.transitive_builds_on.contains(&(a, c)), "D2");
    assert!(d.indirect_blocker.contains(&(a, c)), "D3");
}

#[test]
fn rules_r7_r8_r9_affinity_and_bridge() {
    rules::prime(&ontology());
    let sol1 = MemoryId::new_v7();
    let sol2 = MemoryId::new_v7();
    let prob = MemoryId::new_v7();
    let e1 = EntityId([1; 16]);

    let d = rules::evaluate(
        vec![
            edge(sol1, prob, exocortex_kernel::kinds::SOLVES.0),
            edge(sol2, prob, exocortex_kernel::kinds::SOLVES.0),
        ],
        vec![EntityFact(sol1, e1), EntityFact(sol2, e1)],
        vec![TagFact(sol1, 7), TagFact(sol2, 7)],
        vec![],
    );
    assert!(
        d.problem_solution_bridge
            .iter()
            .any(|(x, y)| (x, y) == (&sol1, &sol2)),
        "R8"
    );
    // CR7: the fold runs where confidence is computed; two memories
    // sharing exactly one entity and one tag fold to count 1 each.
    let r7 = rules::pair_counts(d.co_occurrence_affinity.clone());
    assert!(r7.contains(&(sol1, sol2, 1)), "R7 folded: {r7:?}");
    let r9 = rules::pair_counts(d.similar_tags_affinity.clone());
    assert!(r9.contains(&(sol1, sol2, 1)), "R9 folded: {r9:?}");
}

#[test]
fn pack_rule_d1_subsumption_and_d6_session() {
    rules::prime(&ontology());
    let fix = MemoryId::new_v7();
    let err = MemoryId::new_v7();
    let session = MemoryId::new_v7();
    let m = MemoryId::new_v7();

    let onto = ontology();
    let fix_type = onto.memory_type_id("Fix").unwrap();
    let d = rules::evaluate(
        vec![
            edge(fix, err, exocortex_kernel::kinds::FIXES.0),
            edge(m, session, exocortex_kernel::kinds::IN_SESSION.0),
        ],
        vec![],
        vec![],
        vec![rules::MemoryFact(fix, fix_type)],
    );
    assert!(d.implied_solves.contains(&(fix, err)), "D1");
    assert!(d.session_cohort.contains(&(m, session)), "D6");

    // KP1: the D1 guard is real — a non-Fix source memory does not derive
    // Solves from a Fixes edge (matches the pack's rule text).
    let not_fix = MemoryId::new_v7();
    let d2 = rules::evaluate(
        vec![edge(not_fix, err, exocortex_kernel::kinds::FIXES.0)],
        vec![],
        vec![],
        vec![rules::MemoryFact(
            not_fix,
            onto.memory_type_id("Problem").unwrap(),
        )],
    );
    assert!(
        !d2.implied_solves.contains(&(not_fix, err)),
        "D1 guard: only a Fix derives Solves"
    );
}

#[tokio::test]
async fn adding_solves_rederives_type_within_same_commit() {
    let onto = ontology();
    let storage = InMemoryStorage::new(onto.clone());
    let engine = ReasoningEngine::new(Arc::new(storage.clone_dyn()), 16, 3);

    let a = mem(exocortex_pack_dev_v1::MemoryType::General.id(), &[], &[]);
    let b = mem(exocortex_pack_dev_v1::MemoryType::Problem.id(), &[], &[]);
    storage.upsert_memory(&a).await.unwrap();
    storage.upsert_memory(&b).await.unwrap();

    // Before: no inference.
    assert!(engine.inferred_type(a.id).await.is_none());

    // Add Solves(A, B) and commit.
    let r = Relationship {
        id: RelationshipId::derive(a.id, exocortex_kernel::kinds::SOLVES, b.id, None),
        kind: exocortex_kernel::kinds::SOLVES,
        from: a.id,
        to: b.id,
        visibility: Visibility::Org,
        provenance: Provenance::Asserted {
            author: "t".into(),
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
            last_validated: chrono::Utc::now(),
        },
        description: None,
        bidirectional: false,
        valid_from: chrono::Utc::now(),
        valid_until: None,
        recorded_at: chrono::Utc::now(),
        invalidated_by: None,
        lsn: LSN::new_local(0),
    };
    storage.upsert_relationship(&r).await.unwrap();

    // Same commit: the k-hop pass runs and R1 re-derives A as Solution.
    engine.k_hop_reason(a.id, 2).await;
    let inferred = engine.inferred_type(a.id).await.expect("R1 fires");
    assert_eq!(inferred, exocortex_pack_dev_v1::MemoryType::Solution.id());
}

#[tokio::test]
async fn derived_writeback_is_idempotent() {
    let onto = ontology();
    let storage = InMemoryStorage::new(onto.clone());
    let engine = ReasoningEngine::new(Arc::new(storage.clone_dyn()), 16, 3);

    let a = mem(3, &["rust"], &[9]);
    let b = mem(3, &["rust"], &[9]);
    storage.upsert_memory(&a).await.unwrap();
    storage.upsert_memory(&b).await.unwrap();

    engine.k_hop_reason(a.id, 2).await;
    use futures::StreamExt;
    let count_after_first = {
        let mut n = 0;
        let mut rs = storage.stream_all_relationships().await;
        while let Some(Ok(_)) = rs.next().await {
            n += 1;
        }
        n
    };

    // Second run over the same input set derives zero new relationships.
    engine.k_hop_reason(a.id, 2).await;
    let count_after_second = {
        let mut n = 0;
        let mut rs = storage.stream_all_relationships().await;
        while let Some(Ok(r)) = rs.next().await {
            assert!(matches!(r.provenance, Provenance::Derived { .. }));
            n += 1;
        }
        n
    };
    assert_eq!(count_after_first, count_after_second, "R-L6 idempotency");
    assert!(count_after_first > 0, "the first pass derived edges");
}

#[tokio::test]
async fn queue_overflow_is_observable_not_silent() {
    #[derive(Default)]
    struct CounterValue(AtomicU64);

    impl metrics::CounterFn for CounterValue {
        fn increment(&self, value: u64) {
            self.0.fetch_add(value, Ordering::SeqCst);
        }

        fn absolute(&self, value: u64) {
            self.0.fetch_max(value, Ordering::SeqCst);
        }
    }

    struct DropRecorder {
        dropped: Arc<CounterValue>,
    }

    impl metrics::Recorder for DropRecorder {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            if key.name() == "exocortex_reasoning_dropped_total" {
                metrics::Counter::from_arc(self.dropped.clone())
            } else {
                metrics::Counter::noop()
            }
        }

        fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            metrics::Gauge::noop()
        }

        fn register_histogram(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    let dropped = Arc::new(CounterValue::default());
    let recorder = DropRecorder {
        dropped: dropped.clone(),
    };
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let onto = ontology();
    let storage = InMemoryStorage::new(onto);
    let engine = ReasoningEngine::new(Arc::new(storage.clone_dyn()), 1, 2);
    // Depth-1 queue with no consumer: the second enqueue must register one
    // observable drop rather than silently losing work.
    engine
        .enqueue(ReasoningWork::KHopOver {
            seed: MemoryId::new_v7(),
            k: 2,
        })
        .await;
    engine
        .enqueue(ReasoningWork::KHopOver {
            seed: MemoryId::new_v7(),
            k: 2,
        })
        .await;
    assert_eq!(dropped.0.load(Ordering::SeqCst), 1);
}

#[test]
fn explain_edge_tree_names_input_facts() {
    let target = "aa".to_string() + &"11".repeat(15);
    let parent = "bb".to_string() + &"22".repeat(15);
    let mut engine = ExplainEngine::new();
    let tree = engine.explain(
        vec![
            exocortex_reasoning::EdgeFacts {
                edge_hex: parent.clone(),
                from_hex: "f".into(),
                to_hex: "t".into(),
                kind_name: "Solves".into(),
                rule_id: None,
                parents: vec![],
            },
            exocortex_reasoning::EdgeFacts {
                edge_hex: target.clone(),
                from_hex: "x".into(),
                to_hex: "y".into(),
                kind_name: "RelatedTo".into(),
                rule_id: Some("R8".into()),
                parents: vec![parent.clone()],
            },
        ],
        &target,
    );
    assert!(
        tree.contains(&parent),
        "tree names the input fact {parent}: {tree}"
    );
    assert!(tree.contains("Solves"), "tree names the fact's kind");
}

#[test]
fn r6_reverse_solves_reverses() {
    let a = MemoryId::new_v7();
    let b = MemoryId::new_v7();
    let out = exocortex_reasoning::explain::reverse_solves(&[(a, b)]);
    assert_eq!(out, vec![(b, a)]);
}

#[test]
fn reasoning_read_path_has_no_serialization() {
    // CR-8 grep gate: no serde_json usage inside the reasoning crate.
    let src_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut violations = Vec::new();
    for entry in walk(src_dir) {
        let content = std::fs::read_to_string(&entry).unwrap_or_default();
        if content.contains("serde_json::") {
            violations.push(entry.display().to_string());
        }
    }
    assert!(
        violations.is_empty(),
        "serde_json on the reasoning path: {violations:?}"
    );
}

fn walk(dir: std::path::PathBuf) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(&dir) {
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(walk(p));
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }
    out
}

/// KP1 (audit): the pack's declared rule set and the engine's implemented
/// rule set are the SAME set — the pack text is no longer a decoration the
/// engine can silently drift from.
#[test]
fn pack_rule_ids_match_engine_outputs() {
    let pack = exocortex_pack_dev_v1::pack_def();
    let declared: std::collections::BTreeSet<&str> =
        pack.rule_ids.iter().map(|s| s.as_str()).collect();
    // The engine's writeback consumes one Derived field per pack rule —
    // D5 (shared_target) included since the KP1 fix.
    let implemented: std::collections::BTreeSet<&str> = [
        "implied_solves",
        "transitive_builds_on",
        "indirect_blocker",
        "contradiction_propagates",
        "shared_target",
        "session_cohort",
    ]
    .into_iter()
    .collect();
    assert_eq!(
        declared, implemented,
        "pack declares and engine implements different rule sets (KP1)"
    );
}

/// CR7 (audit): §14.2 confidence per-pair. Two memories sharing 2 tags
/// and no relationships get a derived R9 edge at 2/5 = 0.4 — the old code
/// fed the neighborhood edge count (0 edges → 0.0).
#[tokio::test]
async fn derived_confidence_uses_per_pair_shared_count() {
    let onto = ontology();
    rules::prime(&onto);
    let storage = InMemoryStorage::new(onto.clone());
    let a = MemoryId::new_v7();
    let b = MemoryId::new_v7();

    // Two memories sharing exactly 2 tags, no edges.
    let mem = |id: MemoryId| {
        let mut m = base_memory_for_tags();
        m.id = id;
        m
    };
    let mut ma = mem(a);
    ma.tags = ["shared1".into(), "shared2".into()].into_iter().collect();
    let mut mb = mem(b);
    mb.tags = ["shared1".into(), "shared2".into()].into_iter().collect();
    storage.upsert_memory(&ma).await.unwrap();
    storage.upsert_memory(&mb).await.unwrap();

    let engine = ReasoningEngine::new(Arc::new(storage.clone_dyn()), 16, 2);
    engine.k_hop_reason(a, 2).await;

    use exocortex_storage::Storage;
    use futures::StreamExt;
    let mut rs = storage.stream_all_relationships().await;
    let mut found = None;
    while let Some(Ok(r)) = rs.next().await {
        let pair = (r.from, r.to);
        if pair == (a, b) || pair == (b, a) {
            if let exocortex_kernel::Provenance::Derived { rule_id, .. } = &r.provenance {
                if rule_id == "R9" {
                    found = Some(r.properties.confidence);
                }
            }
        }
    }
    let conf = found.expect("R9 edge derived");
    assert!(
        (conf - 0.4).abs() < 1e-4,
        "CR7: 2 shared tags / 5.0 = 0.4, got {conf}"
    );
}

fn base_memory_for_tags() -> exocortex_kernel::Memory {
    use exocortex_kernel::*;
    Memory {
        rights: None,
        id: MemoryId::new_v7(),
        memory_type: 3,
        title: "t".into(),
        content: "c".into(),
        summary: None,
        tags: Default::default(),
        visibility: Visibility::Org,
        provenance: Provenance::Asserted {
            author: "t".into(),
            producer_kind: None,
        },
        context: MemoryContext {
            timestamp: chrono::Utc::now(),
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
        importance: memory::F01::new(0.5).unwrap(),
        confidence: memory::F01::new(0.8).unwrap(),
        effectiveness: None,
        usage_count: 0,
        valid_from: chrono::Utc::now(),
        valid_until: None,
        recorded_at: chrono::Utc::now(),
        invalidated_by: None,
        embedding: None,
        lsn: LSN::new_local(0),
    }
}

/// CR11 (audit): 2,000 memories sharing one common tag inside a small
/// neighborhood must not materialize a quadratic derived-edge blowup —
/// the posting-list filter drops the high-frequency tag and the pass
/// completes bounded.
#[tokio::test]
async fn common_tag_does_not_blow_up_derived_pairs() {
    let onto = ontology();
    let storage = InMemoryStorage::new(onto.clone());
    // Seed + 300 memories all tagged "common" (above the 256 posting cap).
    let seed = MemoryId::new_v7();
    let mut ids = vec![seed];
    for i in 0..300 {
        let m = {
            let mut m = base_memory_for_tags();
            m.id = MemoryId::new_v7();
            m.title = format!("m{i}").into();
            m.tags = ["common".into()].into_iter().collect();
            m
        };
        ids.push(m.id);
        storage.upsert_memory(&m).await.unwrap();
    }

    let engine = ReasoningEngine::new(Arc::new(storage.clone_dyn()), 16, 2);
    engine.k_hop_reason(seed, 2).await;

    use exocortex_storage::Storage;
    use futures::StreamExt;
    let mut rs = storage.stream_all_relationships().await;
    let mut r9 = 0usize;
    while let Some(Ok(r)) = rs.next().await {
        if let exocortex_kernel::Provenance::Derived { rule_id, .. } = &r.provenance {
            if rule_id == "R9" {
                r9 += 1;
            }
        }
    }
    assert_eq!(
        r9, 0,
        "CR11: high-frequency tag yields no R9 edges, got {r9}"
    );
    let _ = ids;
}

/// CR12 (audit): a transitive derivation's evidence is exactly its two
/// supporting hops — not the whole k-hop neighborhood's edge list.
#[tokio::test]
async fn transitive_evidence_is_the_two_hops() {
    let onto = ontology();
    rules::prime(&onto);
    let storage = InMemoryStorage::new(onto.clone());
    let dep = onto.kind_id("DependsOn").unwrap();
    let mk = |i: u8| {
        let mut m = base_memory_for_tags();
        m.id = MemoryId([i; 16]);
        m.title = format!("n{i}").into();
        m
    };
    let (mut a, mut b, c) = (mk(1), mk(2), mk(3));
    a.visibility = exocortex_kernel::Visibility::Project;
    b.visibility = exocortex_kernel::Visibility::Team;
    for m in [&a, &b, &c] {
        storage.upsert_memory(m).await.unwrap();
    }
    let rel = |from: MemoryId, to: MemoryId, visibility| {
        use exocortex_kernel::*;
        Relationship {
            id: RelationshipId::derive(from, dep, to, None),
            kind: dep,
            from,
            to,
            visibility,
            provenance: Provenance::Asserted {
                author: "t".into(),
                producer_kind: None,
            },
            properties: RelationshipProperties {
                strength: 0.5,
                confidence: 0.5,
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
            lsn: LSN::new_backend(1),
        }
    };
    storage
        .upsert_relationship(&rel(a.id, b.id, Visibility::Private))
        .await
        .unwrap();
    storage
        .upsert_relationship(&rel(b.id, c.id, Visibility::Team))
        .await
        .unwrap();

    let engine = ReasoningEngine::new(Arc::new(storage.clone_dyn()), 16, 2);
    engine.k_hop_reason(a.id, 2).await;

    use exocortex_storage::Storage;
    use futures::StreamExt;
    let mut rs = storage.stream_all_relationships().await;
    let mut found = None;
    while let Some(Ok(r)) = rs.next().await {
        if let exocortex_kernel::Provenance::Derived { rule_id, evidence } = &r.provenance {
            if rule_id == "R4" {
                found = Some((evidence.clone(), r.visibility));
            }
        }
    }
    let (ev, visibility) = found.expect("R4 transitive edge derived");
    assert_eq!(ev.len(), 2, "CR12: exactly the two hops, got {ev:?}");
    let hop1 = RelationshipId::derive(a.id, dep, b.id, None);
    let hop2 = RelationshipId::derive(b.id, dep, c.id, None);
    assert!(
        ev.contains(&hop1) && ev.contains(&hop2),
        "the two hops: {ev:?}"
    );
    assert_eq!(
        visibility,
        Visibility::Private,
        "derived edge is no wider than either endpoint or supporting hop"
    );
}

/// D82: the live timing bound, in the D56 style. A session of 63 members
/// derives 1,953 cohort rows, and the real engine must commit every one of
/// them through the real store with no single commit near the falkordb
/// client's response ceiling. Before, the whole set went as one compound
/// query. Skipped, loudly, when no live store is configured:
/// `FALKOR_URL=falkor://127.0.0.1:6379 cargo test -p exocortex-reasoning --test rules live_`.
#[tokio::test(flavor = "multi_thread")]
async fn live_large_derived_set_commits_with_every_chunk_under_the_bound() {
    const MEMBERS: usize = 63;
    const PAIRS: usize = MEMBERS * (MEMBERS - 1) / 2;
    let Ok(url) = std::env::var("FALKOR_URL") else {
        eprintln!(
            "skipping live_large_derived_set_commits_with_every_chunk_under_the_bound: FALKOR_URL not set"
        );
        return;
    };
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_nanos();
    let storage = exocortex_storage::FalkorStorage::connect(
        exocortex_storage::FalkorConfig {
            falkor_url: url.clone(),
            redis_url: std::env::var("REDIS_URL")
                .unwrap_or_else(|_| url.replacen("falkor://", "redis://", 1)),
            graph_name: format!("exocortex_reasoning_write_back_{nanos}"),
            org_id: "test-org".into(),
            node_id: "write-back-timing".into(),
        },
        ontology(),
    )
    .await
    .expect("connect live Falkor");
    use exocortex_storage::Storage as _;

    let session = mem(
        exocortex_pack_dev_v1::MemoryType::Conversation.id(),
        &[],
        &[],
    );
    let members = (0..MEMBERS)
        .map(|_| mem(exocortex_pack_dev_v1::MemoryType::General.id(), &[], &[]))
        .collect::<Vec<_>>();
    let edges = members
        .iter()
        .map(|memory| asserted_edge(memory.id, session.id, exocortex_kernel::kinds::IN_SESSION))
        .collect::<Vec<_>>();
    for chunk in members.chunks(20) {
        storage
            .upsert_batch(chunk, &[])
            .await
            .expect("seed members");
    }
    for chunk in edges.chunks(20) {
        storage
            .upsert_batch(&[session.clone()], chunk)
            .await
            .expect("seed edges");
    }

    let engine = Arc::new(ReasoningEngine::new(Arc::new(storage), 8, 3));
    let worker = tokio::spawn(engine.clone().run());
    let key = "live-timing-session-cohort";
    engine
        .process_durable_session_wrapup(
            key.into(),
            members.iter().map(|memory| memory.id).collect(),
        )
        .await
        .expect("the durable pass commits");
    let report = engine
        .last_write_back()
        .expect("the pass reports what it did");
    assert_eq!(report.skipped_rows, 0);
    assert_eq!(report.committed_rows, PAIRS);
    assert_eq!(
        report.commits as usize,
        PAIRS.div_ceil(exocortex_storage::CHUNKED_COMMIT_ROWS)
    );
    assert!(
        report.slowest_commit < scaled(std::time::Duration::from_millis(200)),
        "the slowest commit took {:?}; a write-back commit has regressed past the bound (D82); load averages {}",
        report.slowest_commit,
        load_averages()
    );
    eprintln!(
        "live write-back: {} rows in {} commits, slowest commit {:?}",
        report.committed_rows, report.commits, report.slowest_commit
    );

    // A second effect over the same session derives the same rows, finds
    // them all present, and writes nothing.
    engine
        .process_durable_session_wrapup(
            "live-timing-second-effect".into(),
            members.iter().map(|memory| memory.id).collect(),
        )
        .await
        .expect("the second durable pass settles");
    let replay = engine
        .last_write_back()
        .expect("the pass reports what it did");
    assert_eq!((replay.committed_rows, replay.commits), (0, 0));
    worker.abort();
}

/// Counts every increment the metrics facade routes to a local recorder.
#[derive(Clone, Default)]
struct CounterRecorder {
    counts: Arc<std::sync::Mutex<std::collections::HashMap<String, u64>>>,
}

struct CapturedCounter(CounterRecorder, String);

impl metrics::CounterFn for CapturedCounter {
    fn increment(&self, value: u64) {
        *self
            .0
            .counts
            .lock()
            .unwrap()
            .entry(self.1.clone())
            .or_default() += value;
    }

    fn absolute(&self, value: u64) {
        self.0.counts.lock().unwrap().insert(self.1.clone(), value);
    }
}

impl metrics::Recorder for CounterRecorder {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        metrics::Counter::from_arc(Arc::new(CapturedCounter(
            self.clone(),
            key.name().to_string(),
        )))
    }
    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }
    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

impl CounterRecorder {
    fn count(&self, name: &str) -> u64 {
        self.counts.lock().unwrap().get(name).copied().unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The parse is pure, so this sets no environment variable: another
    /// test in this binary may be measuring a bound.
    #[test]
    fn the_timing_multiplier_is_one_unless_a_finite_positive_number_is_given() {
        assert_eq!(timing_multiplier_from(None), 1.0, "unset");
        assert_eq!(timing_multiplier_from(Some("2.5")), 2.5);
        for refused in ["0", "-3", "inf", "NaN", "abc", ""] {
            assert_eq!(
                timing_multiplier_from(Some(refused)),
                1.0,
                "{refused:?} must fall back to one"
            );
        }
        assert_eq!(
            std::time::Duration::from_millis(200).mul_f64(timing_multiplier_from(Some("3"))),
            std::time::Duration::from_millis(600),
            "a bound scales by the multiplier"
        );
    }
}
