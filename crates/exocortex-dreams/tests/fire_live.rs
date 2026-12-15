#![cfg(feature = "integration")]

use std::{sync::Arc, time::Duration};

use exocortex_dreams::fire::{
    AcknowledgeOutcome, DeliveryFence, DrainResult, FireMessage, FireOutcome, QuietHours,
    RecordWriteOutcome, RedisFireQueue, DREAMS_QUEUE_MAX,
};
use exocortex_dreams::trigger::DreamsTrigger;
use exocortex_dreams::DreamsEngine;
use exocortex_storage::{InMemoryStorage, RegionKey};

async fn isolated_queue(org: &str) -> Option<(redis::Client, RedisFireQueue, String)> {
    let Ok(redis_url) = std::env::var("REDIS_URL") else {
        eprintln!("SKIP fire_live: REDIS_URL is absent; live Redis suite unexecuted");
        return None;
    };
    let client = redis::Client::open(redis_url).expect("REDIS_URL must be valid");
    let conn = client
        .get_connection_manager()
        .await
        .expect("connect to live Redis");
    let key = format!("exocortex:test:dreams:queue:{}", uuid::Uuid::new_v4());
    let queue = RedisFireQueue::new_with_queue_key(conn, QuietHours::none(), org, key.clone());
    Some((client, queue, key))
}

/// D95: a failed cycle's fire is not back on the ready queue. It is the one
/// member of the durable deferred set, due at the returned whole-second
/// timestamp.
async fn deferred_retry(inspect: &mut redis::aio::ConnectionManager, key: &str) -> (String, i64) {
    let ready: u64 = redis::cmd("LLEN")
        .arg(key)
        .query_async(inspect)
        .await
        .unwrap();
    assert_eq!(ready, 0, "D95: a failed cycle is not requeued at once");
    let members: Vec<String> = redis::cmd("ZRANGE")
        .arg(format!("{key}:deferred"))
        .arg(0)
        .arg(-1)
        .query_async(inspect)
        .await
        .unwrap();
    assert_eq!(members.len(), 1, "exactly one deferred retry is durable");
    let score: f64 = redis::cmd("ZSCORE")
        .arg(format!("{key}:deferred"))
        .arg(&members[0])
        .query_async(inspect)
        .await
        .unwrap();
    (members[0].clone(), score as i64)
}

/// A suite that names its org fixed keeps its counters under a fixed key,
/// and cleans up only when it passes: a failed run leaves them behind for
/// the next one. Start from none.
async fn reset_region_counters(client: &redis::Client, region: &RegionKey) {
    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("reset Redis connection");
    let counters = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(region).unwrap()
    );
    let _: u64 = redis::cmd("DEL")
        .arg(&counters)
        .arg(format!("{counters}:processed-events"))
        .query_async(&mut inspect)
        .await
        .unwrap();
}

/// Sleep past a deferred retry's due time.
async fn wait_until_due(score: i64) {
    let now = chrono::Utc::now();
    let due_in =
        score as f64 - (now.timestamp() as f64 + now.timestamp_subsec_nanos() as f64 / 1e9);
    tokio::time::sleep(Duration::from_secs_f64((due_in + 0.3).max(0.0))).await;
}

#[tokio::test]
async fn queue_atomically_caps_at_one_thousand_and_drops_newest() {
    let Some((client, mut queue, key)) = isolated_queue("org").await else {
        return;
    };
    let region = RegionKey {
        org: "org".into(),
        project: "project".into(),
        memory_type: 3,
    };
    for index in 0..DREAMS_QUEUE_MAX {
        assert_eq!(
            queue.fire(&region, &format!("node-{index}")).await.unwrap(),
            FireOutcome::Queued
        );
    }
    assert_eq!(
        queue.fire(&region, "newest-dropped").await.unwrap(),
        FireOutcome::Dropped
    );

    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let len: u64 = redis::cmd("LLEN")
        .arg(&key)
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(len, DREAMS_QUEUE_MAX);
    let tail: Vec<String> = redis::cmd("LRANGE")
        .arg(&key)
        .arg(-1)
        .arg(-1)
        .query_async(&mut inspect)
        .await
        .unwrap();
    let tail: FireMessage = serde_json::from_str(&tail[0]).unwrap();
    assert_eq!(tail.fired_by, "node-999");
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn organization_queue_rejects_cross_org_regions_before_redis_write() {
    let Some((client, mut queue, key)) = isolated_queue("org-a").await else {
        return;
    };
    let foreign = RegionKey {
        org: "org-b".into(),
        project: "project".into(),
        memory_type: 3,
    };
    let error = queue.fire(&foreign, "foreign-node").await.unwrap_err();
    assert!(error.to_string().contains("rejects region organization"));
    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let len: u64 = redis::cmd("LLEN")
        .arg(&key)
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(len, 0);
}

#[tokio::test]
async fn quiet_hours_defers_durably_without_requeueing() {
    let Some((client, mut queue, key)) = isolated_queue("org").await else {
        return;
    };
    let hour: u8 = chrono::Utc::now().format("%H").to_string().parse().unwrap();
    queue.quiet_hours = QuietHours {
        start_hour: hour,
        end_hour: (hour + 1) % 24,
        enabled: true,
        utc_offset_minutes: 0,
    };
    let region = RegionKey {
        org: "org".into(),
        project: "project".into(),
        memory_type: 3,
    };
    assert_eq!(
        queue.fire(&region, "quiet-node").await.unwrap(),
        FireOutcome::Queued
    );
    let second_region = RegionKey {
        memory_type: 4,
        ..region.clone()
    };
    assert_eq!(
        queue.fire(&second_region, "quiet-node").await.unwrap(),
        FireOutcome::Queued
    );
    let result = queue.drain(Duration::from_secs(1)).await.unwrap();
    assert_eq!(result, DrainResult::Deferred);

    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let len: u64 = redis::cmd("LLEN")
        .arg(&key)
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(len, 1, "one existing item remains ready");
    let deferred: u64 = redis::cmd("ZCARD")
        .arg(format!("{key}:deferred"))
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(deferred, 1, "quiet work remains durable in Redis");
    let processing: u64 = redis::cmd("LLEN")
        .arg(format!("{key}:processing"))
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(processing, 0, "deferral atomically leaves in-flight state");

    assert_eq!(
        queue.drain(Duration::from_secs(1)).await.unwrap(),
        DrainResult::Deferred,
        "the second unmarked item is reordered once"
    );
    assert!(matches!(
        queue.drain(Duration::from_secs(1)).await.unwrap(),
        DrainResult::Ready(_)
    ));
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn quiet_hours_never_delays_a_lone_fire() {
    let Some((_client, mut queue, _key)) = isolated_queue("org").await else {
        return;
    };
    let hour: u8 = chrono::Utc::now().format("%H").to_string().parse().unwrap();
    queue.quiet_hours = QuietHours {
        start_hour: hour,
        end_hour: (hour + 1) % 24,
        enabled: true,
        utc_offset_minutes: 0,
    };
    let region = RegionKey {
        org: "org".into(),
        project: "only".into(),
        memory_type: 3,
    };
    queue.fire(&region, "quiet-node").await.unwrap();
    assert!(matches!(
        queue.drain(Duration::from_secs(1)).await.unwrap(),
        DrainResult::Ready(_)
    ));
}

#[tokio::test]
async fn shared_counters_coalesce_and_acknowledge_exact_fired_snapshot() {
    let Some((client, mut queue, key)) = isolated_queue("shared-org").await else {
        return;
    };
    let region = RegionKey {
        org: "shared-org".into(),
        project: "shared-project".into(),
        memory_type: 3,
    };
    reset_region_counters(&client, &region).await;
    let trigger = DreamsTrigger {
        memory_threshold: 2,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    assert!(matches!(
        queue
            .record_write(&region, 1, 0, trigger, "follower-a")
            .await
            .unwrap(),
        RecordWriteOutcome::Accumulated(c) if c.memories_since_last_cycle == 1
    ));
    assert!(matches!(
        queue
            .record_write(&region, 1, 0, trigger, "follower-b")
            .await
            .unwrap(),
        RecordWriteOutcome::Queued(c) if c.memories_since_last_cycle == 2
    ));
    assert!(matches!(
        queue
            .record_write(&region, 1, 0, trigger, "follower-a")
            .await
            .unwrap(),
        RecordWriteOutcome::Accumulated(c) if c.memories_since_last_cycle == 3
    ));
    let notification = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected ready notification, got {other:?}"),
    };
    assert_eq!(
        notification.fired_at.unwrap().memories_since_last_cycle,
        2,
        "the owner receives the atomic fire-time snapshot"
    );
    assert!(matches!(
        queue
            .acknowledge(&notification, true, trigger, "owner")
            .await
            .unwrap(),
        AcknowledgeOutcome::Acknowledged(c) if c.memories_since_last_cycle == 1
    ));

    assert!(matches!(
        queue
            .record_write(&region, 1, 0, trigger, "follower-b")
            .await
            .unwrap(),
        RecordWriteOutcome::Queued(c) if c.memories_since_last_cycle == 2
    ));
    let failed = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected ready notification, got {other:?}"),
    };
    let failed_fire_id = failed.fire_id.clone();
    assert!(matches!(
        queue
            .acknowledge(&failed, false, trigger, "owner")
            .await
            .unwrap(),
        AcknowledgeOutcome::Requeued(c) if c.memories_since_last_cycle == 2
    ));
    // D95: the failed cycle waits in the deferred set before it is retried.
    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let (_, due) = deferred_retry(&mut inspect, &key).await;
    wait_until_due(due).await;
    let retry = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected retry notification, got {other:?}"),
    };
    assert_eq!(
        retry.fire_id, failed_fire_id,
        "ambiguous graph success must retry under the same tombstone identity"
    );
    assert_eq!(retry.fired_at.unwrap().memories_since_last_cycle, 2);
    assert!(matches!(
        queue
            .acknowledge(&retry, true, trigger, "owner")
            .await
            .unwrap(),
        AcknowledgeOutcome::Acknowledged(c) if c.memories_since_last_cycle == 0
    ));

    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(counter_key)
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn ambiguous_success_retry_preserves_post_fire_writes() {
    let Some((client, mut queue, key)) = isolated_queue("snapshot-org").await else {
        return;
    };
    let region = RegionKey {
        org: "snapshot-org".into(),
        project: "snapshot-project".into(),
        memory_type: 3,
    };
    reset_region_counters(&client, &region).await;
    let trigger = DreamsTrigger {
        memory_threshold: 1,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    assert!(matches!(
        queue
            .record_write(&region, 2, 0, trigger, "writer")
            .await
            .unwrap(),
        RecordWriteOutcome::Queued(c) if c.memories_since_last_cycle == 2
    ));
    let original = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected original notification, got {other:?}"),
    };
    assert!(matches!(
        queue
            .record_write(&region, 1, 0, trigger, "writer")
            .await
            .unwrap(),
        RecordWriteOutcome::Accumulated(c) if c.memories_since_last_cycle == 3
    ));
    assert!(matches!(
        queue
            .acknowledge(&original, false, trigger, "owner")
            .await
            .unwrap(),
        AcknowledgeOutcome::Requeued(c) if c.memories_since_last_cycle == 3
    ));
    // D95: the ambiguous retry is deferred like every failed cycle's.
    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let (_, due) = deferred_retry(&mut inspect, &key).await;
    wait_until_due(due).await;
    let retry = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected ambiguous retry, got {other:?}"),
    };
    assert_eq!(retry.fire_id, original.fire_id);
    assert_eq!(retry.fired_at, original.fired_at);
    assert!(matches!(
        queue
            .acknowledge(&retry, true, trigger, "owner")
            .await
            .unwrap(),
        AcknowledgeOutcome::Requeued(c) if c.memories_since_last_cycle == 1
    ));
    let follow_up = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected post-fire follow-up, got {other:?}"),
    };
    assert_ne!(follow_up.fire_id, original.fire_id);
    assert_eq!(follow_up.fired_at.unwrap().memories_since_last_cycle, 1);

    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(counter_key)
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn engine_settlement_retain_flag_reaches_the_distributed_queue() {
    let Some((client, queue, key)) = isolated_queue("settle-seam-org").await else {
        return;
    };
    let queue = Arc::new(tokio::sync::Mutex::new(queue));
    let ontology = Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let engine = DreamsEngine::new(
        Arc::new(InMemoryStorage::new(ontology)),
        DreamsTrigger {
            memory_threshold: u32::MAX,
            edge_threshold: u32::MAX,
            age_floor_days: u32::MAX,
            min_interval_hours: 0,
        },
        0.01,
        0.05,
        false,
        "settle-seam".into(),
    )
    .with_distributed_fire(queue.clone());
    let region = RegionKey {
        org: "settle-seam-org".into(),
        project: "project".into(),
        memory_type: 3,
    };
    let event = format!("settle-seam-effect:{}", uuid::Uuid::new_v4());
    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let processed_key = format!("{counter_key}:processed-events");

    engine
        .on_writes_once(&event, 5, region.clone(), 1, 0)
        .await
        .unwrap();
    engine
        .settle_writes_once(&event, 5, true, vec![region.clone()])
        .await
        .unwrap();

    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("inspection connection");
    let (processed, settled): (u64, u64) = redis::pipe()
        .cmd("SCARD")
        .arg(&processed_key)
        .cmd("HGET")
        .arg(&counter_key)
        .arg("settled_generation")
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(
        (processed, settled),
        (1, 5),
        "retained settlement advances the fence but keeps the marker (R6-R275 contract through the engine seam)"
    );
    let memories: u64 = redis::cmd("HGET")
        .arg(&counter_key)
        .arg("memories")
        .query_async(&mut inspect)
        .await
        .unwrap_or(0);
    assert_eq!(memories, 1, "no duplicate write after settlement");
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(&counter_key)
        .arg(&processed_key)
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn engine_on_write_uses_shared_transport_even_as_follower() {
    let Some((client, queue, key)) = isolated_queue("engine-org").await else {
        return;
    };
    let queue = Arc::new(tokio::sync::Mutex::new(queue));
    let ontology = Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let engine = DreamsEngine::new(
        Arc::new(InMemoryStorage::new(ontology)),
        DreamsTrigger {
            memory_threshold: 1,
            edge_threshold: u32::MAX,
            age_floor_days: u32::MAX,
            min_interval_hours: 0,
        },
        0.01,
        0.05,
        false,
        "follower".into(),
    )
    .with_leader_gate(Arc::new(std::sync::atomic::AtomicBool::new(false)))
    .with_distributed_fire(queue.clone());
    let region = RegionKey {
        org: "engine-org".into(),
        project: "engine-project".into(),
        memory_type: 3,
    };
    engine.on_write(region.clone()).await.unwrap();
    let notification = match queue
        .lock()
        .await
        .drain(Duration::from_secs(1))
        .await
        .unwrap()
    {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected follower-generated notification, got {other:?}"),
    };
    assert_eq!(notification.region, region);
    assert_eq!(notification.fired_at.unwrap().memories_since_last_cycle, 1);
    let fire_id = notification.fire_id.clone();
    assert_eq!(queue.lock().await.recover_inflight().await.unwrap(), 1);
    let recovered = match queue
        .lock()
        .await
        .drain(Duration::from_secs(1))
        .await
        .unwrap()
    {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected recovered in-flight notification, got {other:?}"),
    };
    assert_eq!(recovered.fire_id, fire_id);

    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(counter_key)
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn stable_write_event_is_counted_once_after_an_ambiguous_retry() {
    let Some((client, mut queue, key)) = isolated_queue("event-org").await else {
        return;
    };
    let region = RegionKey {
        org: "event-org".into(),
        project: "project".into(),
        memory_type: 3,
    };
    let trigger = DreamsTrigger {
        memory_threshold: u32::MAX,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    let event_id = format!("batch:{}", uuid::Uuid::new_v4());
    let first = queue
        .record_write_once(
            &region,
            3,
            2,
            trigger,
            "node",
            DeliveryFence {
                event_id: &event_id,
                generation: 1,
            },
        )
        .await
        .unwrap();
    let retry = queue
        .record_write_once(
            &region,
            3,
            2,
            trigger,
            "node",
            DeliveryFence {
                event_id: &event_id,
                generation: 1,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        first,
        RecordWriteOutcome::Accumulated(c)
            if c.memories_since_last_cycle == 3 && c.edges_since_last_cycle == 2
    ));
    assert!(matches!(
        retry,
        RecordWriteOutcome::Accumulated(c)
            if c.memories_since_last_cycle == 3 && c.edges_since_last_cycle == 2
    ));

    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let values: (u32, u32) = redis::cmd("HMGET")
        .arg(&counter_key)
        .arg("memories")
        .arg("edges")
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(values, (3, 2));
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(counter_key)
        .arg(format!(
            "exocortex:dreams:counters:{}:processed-events",
            serde_json::to_string(&region).unwrap()
        ))
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn interleaved_effect_retry_is_counted_once() {
    let Some((client, mut queue, key)) = isolated_queue("interleaved-org").await else {
        return;
    };
    let region = RegionKey {
        org: "interleaved-org".into(),
        project: "project".into(),
        memory_type: 3,
    };
    let trigger = DreamsTrigger {
        memory_threshold: u32::MAX,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    let suffix = uuid::Uuid::new_v4();
    let event_a = format!("effect-a:{suffix}");
    let event_b = format!("effect-b:{suffix}");
    for (event, memories, edges) in [(&event_a, 3, 2), (&event_b, 1, 1), (&event_a, 3, 2)] {
        assert!(matches!(
            queue
                .record_write_once(
                    &region,
                    memories,
                    edges,
                    trigger,
                    "node",
                    DeliveryFence {
                        event_id: event,
                        generation: if event == &event_a { 1 } else { 2 },
                    },
                )
                .await
                .unwrap(),
            RecordWriteOutcome::Accumulated(_)
        ));
    }

    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let values: (u32, u32) = redis::cmd("HMGET")
        .arg(&counter_key)
        .arg("memories")
        .arg("edges")
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(values, (4, 3), "A/B/A must apply A exactly once");
    let processed: u64 = redis::cmd("SCARD")
        .arg(format!("{counter_key}:processed-events"))
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(processed, 2);

    queue
        .forget_write_once(&region, &event_a, 1, false)
        .await
        .expect("authoritatively settled effect is reclaimable");
    assert!(matches!(
        queue
            .record_write_once(
                &region,
                1,
                1,
                trigger,
                "node",
                DeliveryFence { event_id: &event_b, generation: 2 },
            )
            .await
            .unwrap(),
        RecordWriteOutcome::Accumulated(c)
            if c.memories_since_last_cycle == 4 && c.edges_since_last_cycle == 3
    ));
    let processed: u64 = redis::cmd("SCARD")
        .arg(format!("{counter_key}:processed-events"))
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(
        processed, 1,
        "settled A is reclaimed while still-pending B remains idempotent"
    );
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(&counter_key)
        .arg(format!("{counter_key}:processed-events"))
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn high_cardinality_settled_effects_do_not_accumulate_identities() {
    let Some((client, mut queue, key)) = isolated_queue("settled-cardinality-org").await else {
        return;
    };
    let region = RegionKey {
        org: "settled-cardinality-org".into(),
        project: "project".into(),
        memory_type: 3,
    };
    let trigger = DreamsTrigger {
        memory_threshold: u32::MAX,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    for sequence in 0..2_000 {
        let event = format!("settled-effect:{sequence}");
        queue
            .record_write_once(
                &region,
                1,
                0,
                trigger,
                "node",
                DeliveryFence {
                    event_id: &event,
                    generation: sequence + 1,
                },
            )
            .await
            .unwrap();
        queue
            .forget_write_once(&region, &event, sequence + 1, false)
            .await
            .unwrap();
    }

    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let processed: u64 = redis::cmd("SCARD")
        .arg(format!("{counter_key}:processed-events"))
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(processed, 0, "acknowledged traffic must not accumulate");
    let memories: u32 = redis::cmd("HGET")
        .arg(&counter_key)
        .arg("memories")
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(memories, 2_000);
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(&counter_key)
        .arg(format!("{counter_key}:processed-events"))
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn partial_multi_region_cleanup_resumes_after_restart_without_reapplying() {
    let Some((client, mut queue, key)) = isolated_queue("cleanup-recovery-org").await else {
        return;
    };
    let regions = [
        RegionKey {
            org: "cleanup-recovery-org".into(),
            project: "first".into(),
            memory_type: 3,
        },
        RegionKey {
            org: "cleanup-recovery-org".into(),
            project: "second".into(),
            memory_type: 3,
        },
    ];
    let trigger = DreamsTrigger {
        memory_threshold: u32::MAX,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    let event = format!("recoverable-cleanup:{}", uuid::Uuid::new_v4());
    for region in &regions {
        queue
            .record_write_once(
                region,
                1,
                0,
                trigger,
                "node",
                DeliveryFence {
                    event_id: &event,
                    generation: 1,
                },
            )
            .await
            .unwrap();
    }
    queue
        .forget_write_once(&regions[0], &event, 1, false)
        .await
        .unwrap();
    drop(queue); // crash after cleaning only the first region

    let conn = client
        .get_connection_manager()
        .await
        .expect("reconnect after partial cleanup");
    let mut restarted = RedisFireQueue::new_with_queue_key(
        conn,
        QuietHours::none(),
        regions[0].org.as_str(),
        key.clone(),
    );
    for region in &regions {
        restarted
            .forget_write_once(region, &event, 1, false)
            .await
            .unwrap();
    }

    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("inspection connection");
    for region in &regions {
        let counter_key = format!(
            "exocortex:dreams:counters:{}",
            serde_json::to_string(region).unwrap()
        );
        let processed: u64 = redis::cmd("SCARD")
            .arg(format!("{counter_key}:processed-events"))
            .query_async(&mut inspect)
            .await
            .unwrap();
        assert_eq!(processed, 0, "every resumed region identity is reclaimed");
        let memories: u32 = redis::cmd("HGET")
            .arg(&counter_key)
            .arg("memories")
            .query_async(&mut inspect)
            .await
            .unwrap();
        assert_eq!(memories, 1, "cleanup recovery never reapplies the effect");
        let _: u64 = redis::cmd("DEL")
            .arg(counter_key)
            .query_async(&mut inspect)
            .await
            .unwrap();
    }
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn delayed_stale_generation_cannot_reapply_after_cleanup() {
    let Some((client, mut queue, key)) = isolated_queue("stale-generation-org").await else {
        return;
    };
    let region = RegionKey {
        org: "stale-generation-org".into(),
        project: "project".into(),
        memory_type: 3,
    };
    let trigger = DreamsTrigger {
        memory_threshold: u32::MAX,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    let event = format!("stale-generation:{}", uuid::Uuid::new_v4());

    queue
        .record_write_once(
            &region,
            1,
            0,
            trigger,
            "current",
            DeliveryFence {
                event_id: &event,
                generation: 2,
            },
        )
        .await
        .unwrap();
    queue
        .forget_write_once(&region, &event, 2, false)
        .await
        .unwrap();
    let stale = queue
        .record_write_once(
            &region,
            1,
            0,
            trigger,
            "stale",
            DeliveryFence {
                event_id: &event,
                generation: 1,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        stale,
        RecordWriteOutcome::Accumulated(c) if c.memories_since_last_cycle == 1
    ));

    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("inspection connection");
    let (memories, settled_generation): (u32, u64) = redis::cmd("HMGET")
        .arg(&counter_key)
        .arg("memories")
        .arg("settled_generation")
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!((memories, settled_generation), (1, 2));
    let processed: u64 = redis::cmd("SCARD")
        .arg(format!("{counter_key}:processed-events"))
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(processed, 0, "stale delivery cannot resurrect its identity");
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(&counter_key)
        .arg(format!("{counter_key}:processed-events"))
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn adopted_legacy_cleanup_retains_marker_against_old_lua_replay() {
    let Some((client, mut queue, key)) = isolated_queue("legacy-marker-org").await else {
        return;
    };
    let region = RegionKey {
        org: "legacy-marker-org".into(),
        project: "project".into(),
        memory_type: 3,
    };
    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let processed_key = format!("{counter_key}:processed-events");
    let event = format!("legacy-effect:{}", uuid::Uuid::new_v4());
    let mut legacy_conn = client
        .get_connection_manager()
        .await
        .expect("legacy command connection");
    let legacy_script = redis::Script::new(
        r#"
        if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then
            return tonumber(redis.call('HGET', KEYS[1], 'memories') or '0')
        end
        redis.call('SADD', KEYS[2], ARGV[1])
        return redis.call('HINCRBY', KEYS[1], 'memories', 1)
        "#,
    );
    let first: u32 = legacy_script
        .key(&counter_key)
        .key(&processed_key)
        .arg(&event)
        .invoke_async(&mut legacy_conn)
        .await
        .unwrap();
    assert_eq!(first, 1);

    queue
        .forget_write_once(&region, &event, 2, true)
        .await
        .unwrap();
    let delayed: u32 = legacy_script
        .key(&counter_key)
        .key(&processed_key)
        .arg(&event)
        .invoke_async(&mut legacy_conn)
        .await
        .unwrap();
    assert_eq!(delayed, 1, "retained marker rejects delayed legacy Lua");

    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("inspection connection");
    let (processed, settled): (u64, u64) = redis::pipe()
        .cmd("SCARD")
        .arg(&processed_key)
        .cmd("HGET")
        .arg(&counter_key)
        .arg("settled_generation")
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!((processed, settled), (1, 2));
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(&counter_key)
        .arg(&processed_key)
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn counters_and_failed_cycle_survive_standalone_queue_restarts() {
    let org = format!("restart-org-{}", uuid::Uuid::new_v4());
    let Some((client, mut first_process, key)) = isolated_queue(&org).await else {
        return;
    };
    let region = RegionKey {
        org: org.clone().into(),
        project: "standalone".into(),
        memory_type: 3,
    };
    let trigger = DreamsTrigger {
        memory_threshold: 2,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    assert!(matches!(
        first_process
            .record_write_once(
                &region,
                1,
                0,
                trigger,
                "standalone",
                DeliveryFence { event_id: "effect:one", generation: 1 },
            )
            .await
            .unwrap(),
        RecordWriteOutcome::Accumulated(c) if c.memories_since_last_cycle == 1
    ));
    drop(first_process);

    let second_connection = client.get_connection_manager().await.unwrap();
    let mut second_process = RedisFireQueue::new_with_queue_key(
        second_connection,
        QuietHours::none(),
        &org,
        key.clone(),
    );
    assert!(matches!(
        second_process
            .record_write_once(
                &region,
                1,
                0,
                trigger,
                "standalone",
                DeliveryFence { event_id: "effect:two", generation: 2 },
            )
            .await
            .unwrap(),
        RecordWriteOutcome::Queued(c) if c.memories_since_last_cycle == 2
    ));
    let in_flight = match second_process.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected durable fire after restart, got {other:?}"),
    };
    let fire_id = in_flight.fire_id.clone();
    drop(second_process);

    let third_connection = client.get_connection_manager().await.unwrap();
    let mut third_process =
        RedisFireQueue::new_with_queue_key(third_connection, QuietHours::none(), &org, key.clone());
    assert_eq!(third_process.recover_inflight().await.unwrap(), 1);
    let recovered = match third_process.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected recovered in-flight fire, got {other:?}"),
    };
    assert_eq!(recovered.fire_id, fire_id);
    let acked_at = chrono::Utc::now().timestamp();
    assert!(matches!(
        third_process
            .acknowledge(&recovered, false, trigger, "standalone")
            .await
            .unwrap(),
        AcknowledgeOutcome::Requeued(c) if c.memories_since_last_cycle == 2
    ));
    // D95: the failed cycle is deferred, and the deferral is durable: a
    // later process finds it in the deferred set, not on the ready queue.
    let mut inspect = client.get_connection_manager().await.unwrap();
    let (_, due) = deferred_retry(&mut inspect, &key).await;
    // R18-10: the deferral is pinned from its score — a first failure's
    // retry is due one to two whole seconds after the ack — so the
    // property holds however fast or slow the restart leg runs.
    assert!(
        (2..=3).contains(&(due - acked_at)),
        "the first retry is deferred by about a second: due {}s after the ack",
        due - acked_at
    );
    drop(third_process);

    let fourth_connection = client.get_connection_manager().await.unwrap();
    let mut fourth_process = RedisFireQueue::new_with_queue_key(
        fourth_connection,
        QuietHours::none(),
        &org,
        key.clone(),
    );
    let left = due as f64 - chrono::Utc::now().timestamp() as f64;
    // R18-10: this check used to be skipped silently whenever less than
    // about half a second of the deferral was left, so a slow restart leg
    // passed without checking anything. Too little time left is a failure
    // that names the cause, not a skip.
    assert!(
        left > 0.5,
        "too little of the deferral is left ({left}s) for the drain to prove the retry waits"
    );
    assert_eq!(
        fourth_process
            .drain(Duration::from_millis(200))
            .await
            .unwrap(),
        DrainResult::TimedOut,
        "D95: the retry is not delivered before its deferral is due"
    );
    wait_until_due(due).await;
    let retry = match fourth_process.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected failed cycle retry after restart, got {other:?}"),
    };
    assert_eq!(retry.fired_at.unwrap().memories_since_last_cycle, 2);
    assert!(matches!(
        fourth_process
            .acknowledge(&retry, true, trigger, "standalone")
            .await
            .unwrap(),
        AcknowledgeOutcome::Acknowledged(c) if c.memories_since_last_cycle == 0
    ));

    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(counter_key)
        .query_async(&mut inspect)
        .await
        .unwrap();
}

#[tokio::test]
async fn drain_on_an_idle_queue_times_out_cleanly() {
    // D57: an idle BLMOVE answers nil, not an error. Decoded straight into
    // String the nil surfaced as a TypeError, so the owner node's drain
    // loop warned once per second on every quiet store (visible live on
    // the loanlight-org graph, whose queue is idle between sessions).
    let Some((_client, mut queue, _key)) = isolated_queue("org").await else {
        return;
    };
    let started = std::time::Instant::now();
    let drained = queue.drain(Duration::from_millis(500)).await;
    assert_eq!(
        drained.expect("idle drain is not an error"),
        DrainResult::TimedOut
    );
    assert!(started.elapsed() >= Duration::from_millis(400));
}

/// D95: a failed cycle is not requeued at once. Its fire waits in the
/// durable deferred set — the first retry a second away at least, each
/// later one twice as far, never more than thirty seconds — under the same
/// identity and retained counters, and a success resets the schedule.
/// Before D95 the
/// script pushed the fire straight back on the ready queue, so a region
/// that kept failing was retried as fast as the drainer ran.
#[tokio::test]
async fn a_failed_ack_defers_the_retry_with_a_growing_bounded_delay() {
    let Some((client, mut queue, key)) = isolated_queue("backoff-org").await else {
        return;
    };
    let region = RegionKey {
        org: "backoff-org".into(),
        project: "backoff-project".into(),
        memory_type: 3,
    };
    reset_region_counters(&client, &region).await;
    let trigger = DreamsTrigger {
        memory_threshold: 1,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    assert!(matches!(
        queue
            .record_write(&region, 1, 0, trigger, "writer")
            .await
            .unwrap(),
        RecordWriteOutcome::Queued(c) if c.memories_since_last_cycle == 1
    ));
    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let deferred_key = format!("{key}:deferred");
    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let mut fire_id = None;
    // The schedule is kept in whole seconds, so each deferral is due between
    // its nominal delay and one second more.
    for (failures, delay) in [1i64, 2, 4, 8, 16, 30, 30, 30].into_iter().enumerate() {
        let notification = match queue.drain(Duration::from_secs(1)).await.unwrap() {
            DrainResult::Ready(notification) => notification,
            other => panic!("expected the retry notification, got {other:?}"),
        };
        let id = notification.fire_id.clone().expect("a pending identity");
        if failures == 0 {
            fire_id = Some(id.clone());
        }
        assert_eq!(
            Some(id.clone()),
            fire_id,
            "a failed cycle keeps its identity across retries"
        );
        let before = chrono::Utc::now().timestamp();
        assert!(matches!(
            queue
                .acknowledge(&notification, false, trigger, "owner")
                .await
                .unwrap(),
            AcknowledgeOutcome::Requeued(c) if c.memories_since_last_cycle == 1
        ));
        let (member, due) = deferred_retry(&mut inspect, &key).await;
        let retry: FireMessage = serde_json::from_str(&member).unwrap();
        assert_eq!(
            retry.fire_id,
            Some(id),
            "the deferred retry is the same fire"
        );
        let (retained, fired_at) = (
            retry.fired_at.expect("the retry carries its snapshot"),
            notification
                .fired_at
                .expect("the notification carries its snapshot"),
        );
        assert_eq!(
            (
                retained.memories_since_last_cycle,
                retained.edges_since_last_cycle
            ),
            (
                fired_at.memories_since_last_cycle,
                fired_at.edges_since_last_cycle
            ),
            "the exact counters are retained"
        );
        let left = due - before;
        assert!(
            (delay + 1..=delay + 2).contains(&left),
            "failure #{} defers the retry by about {delay}s; it is due {left}s out",
            failures + 1
        );
        let attempts: Option<u64> = redis::cmd("HGET")
            .arg(&counter_key)
            .arg("failed_attempts")
            .query_async(&mut inspect)
            .await
            .unwrap();
        assert_eq!(
            attempts,
            Some(failures as u64 + 1),
            "the attempt count grows with the region's counters"
        );
        // Let the due time pass without a wall-clock wait: move the retry to now.
        let _: u64 = redis::cmd("ZADD")
            .arg(&deferred_key)
            .arg(0)
            .arg(&member)
            .query_async(&mut inspect)
            .await
            .unwrap();
    }

    // A success settles the region and resets the schedule.
    let notification = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected the next retry, got {other:?}"),
    };
    assert_eq!(notification.fire_id, fire_id);
    assert!(matches!(
        queue
            .acknowledge(&notification, true, trigger, "owner")
            .await
            .unwrap(),
        AcknowledgeOutcome::Acknowledged(c) if c.memories_since_last_cycle == 0
    ));
    let attempts: Option<u64> = redis::cmd("HGET")
        .arg(&counter_key)
        .arg("failed_attempts")
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(attempts, None, "a success resets the schedule");

    // The next failure starts over at the first step, under a fresh identity.
    assert!(matches!(
        queue
            .record_write(&region, 1, 0, trigger, "writer")
            .await
            .unwrap(),
        RecordWriteOutcome::Queued(c) if c.memories_since_last_cycle == 1
    ));
    let notification = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected a fresh fire, got {other:?}"),
    };
    assert_ne!(notification.fire_id, fire_id);
    let before = chrono::Utc::now().timestamp();
    assert!(matches!(
        queue
            .acknowledge(&notification, false, trigger, "owner")
            .await
            .unwrap(),
        AcknowledgeOutcome::Requeued(_)
    ));
    let (_, due) = deferred_retry(&mut inspect, &key).await;
    assert!(
        (2..=3).contains(&(due - before)),
        "the schedule starts over at the first step"
    );

    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(deferred_key)
        .arg(format!("{key}:processing"))
        .arg(counter_key)
        .query_async(&mut inspect)
        .await
        .unwrap();
}

/// R18-3: a failed cycle's retry increments `failed_attempts` after the
/// fire has left `processing` and `pending` names the retry. A counter
/// hash whose `failed_attempts` is not a number used to error at that
/// increment, leaving the fire in neither queue while `pending` named it,
/// so the engine's ack loop retried forever. The ack now refuses before
/// its first write with a clear error, and the fire stays deliverable.
#[tokio::test]
async fn a_failed_ack_refuses_a_non_numeric_attempt_counter_before_writing() {
    let Some((client, mut queue, key)) = isolated_queue("corrupt-attempts-org").await else {
        return;
    };
    let region = RegionKey {
        org: "corrupt-attempts-org".into(),
        project: "corrupt-attempts-project".into(),
        memory_type: 3,
    };
    reset_region_counters(&client, &region).await;
    let trigger = DreamsTrigger {
        memory_threshold: 1,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    assert!(matches!(
        queue
            .record_write(&region, 1, 0, trigger, "writer")
            .await
            .unwrap(),
        RecordWriteOutcome::Queued(_)
    ));
    let notification = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected the fire, got {other:?}"),
    };
    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let counter_key = format!(
        "exocortex:dreams:counters:{}",
        serde_json::to_string(&region).unwrap()
    );
    let _: u64 = redis::cmd("HSET")
        .arg(&counter_key)
        .arg("failed_attempts")
        .arg("not-a-number")
        .query_async(&mut inspect)
        .await
        .unwrap();

    let error = queue
        .acknowledge(&notification, false, trigger, "owner")
        .await
        .expect_err("a non-numeric attempt counter is refused");
    // The state matters more than the text: the refused ack wrote nothing,
    // so the fire is exactly where the ack found it — in processing, with
    // pending naming it — and in neither other queue.
    let processing: Vec<String> = redis::cmd("LRANGE")
        .arg(format!("{key}:processing"))
        .arg(0)
        .arg(-1)
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(processing.len(), 1, "the fire stays in processing");
    let pending: Option<String> = redis::cmd("HGET")
        .arg(&counter_key)
        .arg("pending")
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(
        pending.as_deref(),
        notification.fire_id.as_deref(),
        "pending still names the fire"
    );
    let deferred: u64 = redis::cmd("ZCARD")
        .arg(format!("{key}:deferred"))
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(deferred, 0, "nothing was deferred");
    let ready: u64 = redis::cmd("LLEN")
        .arg(&key)
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert_eq!(ready, 0, "nothing was requeued");
    assert!(
        error
            .to_string()
            .contains("failed-attempts counter is not numeric"),
        "the refusal names the counter, got {error}"
    );

    // An operator repairs the counter; the same ack then lands.
    let _: u64 = redis::cmd("HDEL")
        .arg(&counter_key)
        .arg("failed_attempts")
        .query_async(&mut inspect)
        .await
        .unwrap();
    assert!(matches!(
        queue
            .acknowledge(&notification, false, trigger, "owner")
            .await
            .unwrap(),
        AcknowledgeOutcome::Requeued(_)
    ));
    deferred_retry(&mut inspect, &key).await;

    let _: u64 = redis::cmd("DEL")
        .arg(&key)
        .arg(format!("{key}:deferred"))
        .arg(format!("{key}:processing"))
        .arg(&counter_key)
        .query_async(&mut inspect)
        .await
        .unwrap();
}

/// D103: a failed cycle's retry comes due inside the drainer's wait and is
/// delivered at its due time, not on the poll after a full wait.
#[tokio::test]
async fn a_deferred_retry_is_delivered_when_it_is_due_not_after_the_poll() {
    let Some((client, mut queue, key)) = isolated_queue("due-org").await else {
        return;
    };
    let region = RegionKey {
        org: "due-org".into(),
        project: "due-project".into(),
        memory_type: 3,
    };
    reset_region_counters(&client, &region).await;
    let trigger = DreamsTrigger {
        memory_threshold: 1,
        edge_threshold: u32::MAX,
        age_floor_days: u32::MAX,
        min_interval_hours: 0,
    };
    assert!(matches!(
        queue
            .record_write(&region, 1, 0, trigger, "writer")
            .await
            .unwrap(),
        RecordWriteOutcome::Queued(_)
    ));
    let notification = match queue.drain(Duration::from_secs(1)).await.unwrap() {
        DrainResult::Ready(notification) => notification,
        other => panic!("expected the first notification, got {other:?}"),
    };
    let id = notification.fire_id.clone().expect("a pending identity");
    assert!(matches!(
        queue
            .acknowledge(&notification, false, trigger, "owner")
            .await
            .unwrap(),
        AcknowledgeOutcome::Requeued(_)
    ));
    let mut inspect = client
        .get_connection_manager()
        .await
        .expect("second Redis connection");
    let (_, due) = deferred_retry(&mut inspect, &key).await;
    // The wait is bounded by the due time. A poll that starts before the
    // retry is due ends just past it and the next poll delivers; a poll
    // that starts after it (a slow setup under load) delivers at once.
    // Either way nothing is delivered early and nothing waits the full
    // five seconds for a retry that was due a second or two out.
    let started = std::time::Instant::now();
    let started_at = chrono::Utc::now().timestamp();
    let first = queue.drain(Duration::from_secs(5)).await.unwrap();
    let waited = started.elapsed();
    match first {
        DrainResult::Ready(retry) => {
            assert!(
                started_at >= due,
                "a poll that started before the due time delivered early"
            );
            assert_eq!(retry.fire_id, Some(id), "the retry, already due");
        }
        DrainResult::TimedOut => {
            let ended_at = chrono::Utc::now().timestamp();
            assert!(
                ended_at >= due,
                "the wait ended before the retry was due: {waited:?}"
            );
            assert!(
                waited < Duration::from_secs(4),
                "the wait ended at the due time, not after the full five seconds: {waited:?}"
            );
            let second = queue.drain(Duration::from_secs(5)).await.unwrap();
            match second {
                DrainResult::Ready(retry) => assert_eq!(
                    retry.fire_id,
                    Some(id),
                    "the retry is delivered by the next poll"
                ),
                other => panic!("expected the retry at its due time, got {other:?}"),
            }
        }
        other => panic!("expected a timeout or the retry, got {other:?}"),
    }
}
