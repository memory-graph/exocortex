use std::sync::Arc;

use exocortex_client::wal::{WalEntry, WalState};

#[test]
fn wal_entry_bincode_roundtrip() {
    let e = WalEntry {
        local_lsn: 1,
        session_id: "s".into(),
        memories: vec![],
        memory_ids: vec![exocortex_kernel::MemoryId::new_v7()],
        state: WalState::Pending,
        batch_id: "b".into(),
        draft_keys: vec![],
        tags: vec![],
        org: String::new(),
        user: String::new(),
    };
    let bytes = bincode::serialize(&e).unwrap();
    let back: WalEntry = bincode::deserialize(&bytes).unwrap();
    assert_eq!(back.state, WalState::Pending);
}

#[test]
fn wal_pending_count_diagnostics() {
    let dir = std::env::temp_dir().join(format!("exocortex-wal-diag-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let wal = exocortex_client::wal::Wal::open(&dir).unwrap();
    let lsn = wal.append_batch("s", vec![], vec![]).unwrap();
    let tree_entries: usize = { wal.db_len() };
    println!(
        "lsn={lsn} entries={tree_entries} pending={}",
        wal.pending_count().unwrap()
    );
    assert_eq!(wal.pending_count().unwrap(), 1);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// W1 (audit): the WAL drain. Offline entries reach a real IngestService,
/// settle to Synced with a backend LSN, dedupe a replayed attempt, and a
/// permanently-rejected entry lands Failed — never silently dropped.
#[tokio::test(flavor = "multi_thread")]
async fn wal_drain_settles_pending_entries() {
    use exocortex_client::drain;

    let dir = std::env::temp_dir().join(format!(
        "exocortex-wal-drain-{}-{}",
        std::process::id(),
        uuid_stub()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let wal = std::sync::Arc::new(exocortex_client::wal::Wal::open(&dir).unwrap());

    let onto = std::sync::Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let storage = std::sync::Arc::new(exocortex_storage::InMemoryStorage::new(onto.clone()));
    let srv = exocortex_ingest::IngestServer::new(storage.clone(), onto.clone(), [5u8; 32]);

    // Two offline wrapups: one valid, one with an unknown memory type.
    let mk = |mt: u8, title: &str| exocortex_kernel::MemoryDraft {
        memory_type: mt,
        title: title.into(),
        content: format!("content {title}"),
        summary: None,
        visibility: exocortex_kernel::Visibility::Org,
        context: exocortex_kernel::MemoryContext {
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
        edge_hints: Default::default(),
        external_key: None,
    };
    let fix_type = onto.memory_type_id("Fix").unwrap();
    let ids1 = vec![exocortex_kernel::MemoryId::new_v7()];
    wal.append_batch_full(
        "s-one",
        vec![mk(fix_type, "valid offline")],
        ids1.clone(),
        "batch-one".into(),
        vec!["k1".into()],
        vec![vec!["ci".into()]],
        "org",
        "user",
    )
    .unwrap();
    let ids2 = vec![exocortex_kernel::MemoryId::new_v7()];
    wal.append_batch_full(
        "s-two",
        vec![mk(200, "bad type")],
        ids2,
        "batch-two".into(),
        vec!["k1".into()],
        vec![vec![]],
        "org",
        "user",
    )
    .unwrap();
    assert_eq!(wal.pending_count().unwrap(), 2);

    // Serve the real IngestService on a loopback port and connect to it.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sock = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let incoming = async_stream::stream! {
            while let Ok((stream, _)) = listener.accept().await {
                yield Ok::<_, std::io::Error>(stream);
            }
        };
        let _ = tonic::transport::Server::builder()
            .add_service(
                exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(srv),
            )
            .serve_with_incoming(incoming)
            .await;
    });
    // Retry-connect briefly while the listener comes up.
    let mut client = None;
    for _ in 0..50 {
        if let Ok(c) =
            exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::connect(
                format!("http://{sock}"),
            )
            .await
        {
            client = Some(c);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut client = client.expect("connect to test ingest server");
    let report = drain::drain_once(
        &wal,
        &mut client,
        &[5u8; 32],
        onto.fingerprint.0,
        "org",
        None,
        &onto,
        "drain-test",
    )
    .await
    .unwrap();

    assert_eq!(report.synced, 1, "valid entry syncs: {report:?}");
    assert_eq!(
        report.failed, 1,
        "unknown-type entry is terminal: {report:?}"
    );
    assert_eq!(wal.pending_count().unwrap(), 0, "nothing left Pending");

    let all = wal.states_for_test().unwrap();
    assert!(
        matches!(all[0], (1, WalState::Synced { .. })),
        "entry 1 synced: {all:?}"
    );
    assert_eq!(all[1], (2, WalState::Failed), "entry 2 failed: {all:?}");

    // The valid row actually landed, with its tags (CL1). (The server
    // assigns fresh MemoryIds for non-snapshot batches, so look by title.)
    use exocortex_storage::Storage;
    use futures::StreamExt;
    let mut found = None;
    let mut ms = storage.stream_all_memories().await;
    while let Some(Ok(m)) = ms.next().await {
        if m.title == "valid offline" {
            found = Some(m);
        }
    }
    let got = found.expect("committed");
    assert!(
        got.tags.iter().any(|t| t == "ci"),
        "tags survived the WAL: {:?}",
        got.tags
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

fn offline_draft(memory_type: u8, title: &str) -> exocortex_kernel::MemoryDraft {
    exocortex_kernel::MemoryDraft {
        memory_type,
        title: title.into(),
        content: format!("content {title}"),
        summary: None,
        visibility: exocortex_kernel::Visibility::Org,
        context: exocortex_kernel::MemoryContext {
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
        edge_hints: Default::default(),
        external_key: None,
    }
}

/// D82: a batch the store refuses for its size is that entry's own terminal
/// answer. The drain marks it Failed and moves on to the later entries,
/// where an internal error left it Pending and stopped every later pass.
#[tokio::test(flavor = "multi_thread")]
async fn wal_drain_moves_past_a_batch_the_store_refuses() {
    use exocortex_client::drain;

    let dir = std::env::temp_dir().join(format!(
        "exocortex-wal-refused-{}-{}",
        std::process::id(),
        uuid_stub()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let wal = std::sync::Arc::new(exocortex_client::wal::Wal::open(&dir).unwrap());
    let onto = std::sync::Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let storage = std::sync::Arc::new(exocortex_storage::InMemoryStorage::new(onto.clone()));
    // A one-memory session batch reaches the store as four rows; three
    // memories as ten.
    storage.refuse_ingest_commits_over_rows(5);
    let srv = exocortex_ingest::IngestServer::new(storage.clone(), onto.clone(), [5u8; 32]);
    let fix_type = onto.memory_type_id("Fix").unwrap();
    let append = |session: &str, titles: &[&str]| {
        let memories: Vec<_> = titles
            .iter()
            .map(|title| offline_draft(fix_type, title))
            .collect();
        let count = memories.len();
        wal.append_batch_full(
            session,
            memories,
            (0..count)
                .map(|_| exocortex_kernel::MemoryId::new_v7())
                .collect(),
            format!("batch-{session}"),
            (0..count).map(|index| format!("k{index}")).collect(),
            vec![vec![]; count],
            "org",
            "user",
        )
        .unwrap();
    };
    append("wide", &["wide a", "wide b", "wide c"]);
    append("one", &["valid one"]);
    append("two", &["valid two"]);
    assert_eq!(wal.pending_count().unwrap(), 3);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sock = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let incoming = async_stream::stream! {
            while let Ok((stream, _)) = listener.accept().await {
                yield Ok::<_, std::io::Error>(stream);
            }
        };
        let _ = tonic::transport::Server::builder()
            .add_service(
                exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(srv),
            )
            .serve_with_incoming(incoming)
            .await;
    });
    let mut client = None;
    for _ in 0..50 {
        if let Ok(c) =
            exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::connect(
                format!("http://{sock}"),
            )
            .await
        {
            client = Some(c);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut client = client.expect("connect to test ingest server");
    let report = drain::drain_once(
        &wal,
        &mut client,
        &[5u8; 32],
        onto.fingerprint.0,
        "org",
        None,
        &onto,
        "drain-refused-test",
    )
    .await
    .expect("a refused batch does not stop the pass");

    assert_eq!(
        report.failed, 1,
        "the refused entry is terminal: {report:?}"
    );
    assert_eq!(
        report.synced, 2,
        "the later entries still drain: {report:?}"
    );
    assert_eq!(report.still_pending, 0, "{report:?}");
    assert_eq!(wal.pending_count().unwrap(), 0);
    let all = wal.states_for_test().unwrap();
    assert_eq!(all[0], (1, WalState::Failed), "entry 1 failed: {all:?}");
    assert!(
        matches!(all[1], (2, WalState::Synced { .. }))
            && matches!(all[2], (3, WalState::Synced { .. })),
        "entries 2 and 3 synced: {all:?}"
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

fn uuid_stub() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

/// D69: an ingest service that WEDGES the first submit (the node whose
/// commit outlives the client's deadline), commits it LATE behind the
/// client's back, and forwards everything else to the real server behind
/// it, recording every batch id it was asked for. `late` is set once the
/// late commit has been answered.
#[derive(Clone)]
struct WedgesFirstSubmit {
    inner: exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient<
        tonic::transport::Channel,
    >,
    submits: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    late: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[tonic::async_trait]
impl exocortex_wire::ingest::v1::ingest_service_server::IngestService for WedgesFirstSubmit {
    type SubmitStreamStream = std::pin::Pin<
        Box<
            dyn tonic::codegen::tokio_stream::Stream<
                    Item = Result<exocortex_wire::ingest::v1::SubmitAck, tonic::Status>,
                > + Send,
        >,
    >;

    async fn submit(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::IngestBatch>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::IngestAck>, tonic::Status> {
        self.seen
            .lock()
            .unwrap()
            .push(request.get_ref().batch_id.clone());
        if self
            .submits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            == 0
        {
            // The node comes back and commits the wedged submit after the
            // client has given up: the late commit the server's claim on
            // the batch id has to absorb.
            let mut inner = self.inner.clone();
            let late = self.late.clone();
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                let _ = inner.submit(request).await;
                late.store(true, std::sync::atomic::Ordering::SeqCst);
            });
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            unreachable!("the client deadline fires long before the wedge clears")
        }
        self.inner.clone().submit(request).await
    }

    async fn submit_stream(
        &self,
        request: tonic::Request<tonic::Streaming<exocortex_wire::ingest::v1::SubmitOne>>,
    ) -> Result<tonic::Response<Self::SubmitStreamStream>, tonic::Status> {
        let _ = request;
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn register_source(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::RegisterSourceRequest>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::RegisterSourceResponse>, tonic::Status>
    {
        self.inner.clone().register_source(request).await
    }

    async fn fingerprint(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::FingerprintRequest>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::FingerprintResponse>, tonic::Status>
    {
        self.inner.clone().fingerprint(request).await
    }

    async fn preflight(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::IngestBatch>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::IngestAck>, tonic::Status> {
        self.inner.clone().preflight(request).await
    }

    async fn get_validation_manifest(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::ManifestRequest>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::ManifestResponse>, tonic::Status> {
        self.inner.clone().get_validation_manifest(request).await
    }
}

/// D69: a wrapup whose submit deadline expires is buffered in the WAL and
/// resubmitted in the background under the SAME batch id, so the WAL row
/// settles to Synced and exactly one copy of the memory exists. The
/// server-side claim on the batch id is what keeps a late commit of the
/// wedged submit and the resubmit from writing two.
#[tokio::test(flavor = "multi_thread")]
async fn a_degraded_wrapup_resubmits_under_the_same_batch_id_and_settles() {
    use exocortex_client::tools::end_session::{
        EndSessionArgs, EndSessionTool, MemoryDraftInput, PhaseTimeouts,
    };
    use exocortex_storage::Storage;
    use futures::StreamExt;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Arc;

    let dir = std::env::temp_dir().join(format!(
        "exocortex-wal-degrade-{}-{}",
        std::process::id(),
        uuid_stub()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let wal = Arc::new(exocortex_client::wal::Wal::open(&dir).unwrap());
    let onto = Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let storage = Arc::new(exocortex_storage::InMemoryStorage::new(onto.clone()));
    let srv = exocortex_ingest::IngestServer::new(storage.clone(), onto.clone(), [5u8; 32]);
    let real = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let real_addr = real.local_addr().unwrap();
    tokio::spawn(async move {
        let incoming = async_stream::stream! {
            while let Ok((stream, _)) = real.accept().await {
                yield Ok::<_, std::io::Error>(stream);
            }
        };
        let _ = tonic::transport::Server::builder()
            .add_service(
                exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(srv),
            )
            .serve_with_incoming(incoming)
            .await;
    });
    let inner = loop {
        if let Ok(client) =
            exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::connect(
                format!("http://{real_addr}"),
            )
            .await
        {
            break client;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_by_proxy = seen.clone();
    let late = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let late_by_proxy = late.clone();
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap();
    tokio::spawn(async move {
        let incoming = async_stream::stream! {
            while let Ok((stream, _)) = proxy.accept().await {
                yield Ok::<_, std::io::Error>(stream);
            }
        };
        let _ = tonic::transport::Server::builder()
            .add_service(
                exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(
                    WedgesFirstSubmit {
                        inner,
                        submits: Arc::new(AtomicUsize::new(0)),
                        seen: seen_by_proxy,
                        late: late_by_proxy.clone(),
                    },
                ),
            )
            .serve_with_incoming(incoming)
            .await;
    });
    let channel = loop {
        if let Ok(channel) = tonic::transport::Endpoint::from_shared(format!("http://{proxy_addr}"))
            .unwrap()
            .connect()
            .await
        {
            break channel;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    let tool = EndSessionTool {
        client: exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::new(
            channel,
        ),
        org_id: "org".into(),
        fingerprint: onto.fingerprint.0,
        hmac_key: [5u8; 32],
        node_id: "degrade-test".into(),
        agent_id: "tester".into(),
        auth_token: None,
        ontology: onto.clone(),
        cache: None,
        vc: exocortex_ops::VisibilityContext {
            user_id: "tester".into(),
            org_id: "org".into(),
            project_ids: Default::default(),
            team_ids: Default::default(),
            max_visibility: exocortex_kernel::Visibility::Org,
        },
        live: None,
        timeouts: PhaseTimeouts {
            register: std::time::Duration::from_secs(5),
            submit: std::time::Duration::from_millis(300),
            resubmit_backoff: [0; 4],
        },
        wal: Some(wal.clone()),
    };
    let ack = tool
        .handle(EndSessionArgs {
            session_id: Some("degraded-session".into()),
            project_id: "p".into(),
            team_id: None,
            memories: vec![MemoryDraftInput {
                draft_key: "d1".into(),
                memory_type: "Fix".into(),
                title: "buffered wrapup".into(),
                content: "A wrapup that outlived its submit deadline.".into(),
                visibility: "org".into(),
                tags: vec![],
            }],
            edges: vec![],
        })
        .await
        .expect("the wrapup is buffered, not lost");
    assert!(ack.sync_pending, "the ack says the wrapup is only buffered");
    assert_eq!(ack.local_lsns, vec![1], "one WAL row");

    // The background resubmit: the proxy forwards it to the real server.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let state = loop {
        let state = wal.entry(1).unwrap().expect("the WAL row").state;
        if !matches!(state, WalState::Pending) || std::time::Instant::now() > deadline {
            break state;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert!(
        matches!(state, WalState::Synced { backend_lsn } if backend_lsn > 0),
        "the resubmit settles the row: {state:?}"
    );
    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        seen.len(),
        2,
        "the wedged submit and the resubmit: {seen:?}"
    );
    assert_eq!(seen[0], seen[1], "both carry one batch id");

    // The late commit of the wedged submit lands after the resubmit's and
    // is answered as its duplicate: one batch id, one copy. (The resubmit
    // carries the wire batch, so its row ids are the wedged submit's own;
    // the copy only the claim stands against, a row rebuilt under other
    // ids, is the next test's.)
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !late.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < deadline,
            "the wedged submit's late commit never reached the server"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut copies = 0;
    let mut memories = storage.stream_all_memories().await;
    while let Some(Ok(memory)) = memories.next().await {
        if memory.title == "buffered wrapup" {
            copies += 1;
        }
    }
    assert_eq!(copies, 1, "exactly one copy of the memory exists");
    drop(tool);
    drop(wal);
    let _ = std::fs::remove_dir_all(&dir);
}

/// D69: an ingest service that WEDGES every submit and never forwards one,
/// recording the batch ids it was asked for (the owner that went away).
#[derive(Clone)]
struct WedgesAlways {
    seen: Arc<std::sync::Mutex<Vec<String>>>,
}

#[tonic::async_trait]
impl exocortex_wire::ingest::v1::ingest_service_server::IngestService for WedgesAlways {
    type SubmitStreamStream = std::pin::Pin<
        Box<
            dyn tonic::codegen::tokio_stream::Stream<
                    Item = Result<exocortex_wire::ingest::v1::SubmitAck, tonic::Status>,
                > + Send,
        >,
    >;

    async fn submit(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::IngestBatch>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::IngestAck>, tonic::Status> {
        self.seen
            .lock()
            .unwrap()
            .push(request.get_ref().batch_id.clone());
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        unreachable!("the client deadline fires long before the wedge clears")
    }

    async fn submit_stream(
        &self,
        request: tonic::Request<tonic::Streaming<exocortex_wire::ingest::v1::SubmitOne>>,
    ) -> Result<tonic::Response<Self::SubmitStreamStream>, tonic::Status> {
        let _ = request;
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn register_source(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::RegisterSourceRequest>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::RegisterSourceResponse>, tonic::Status>
    {
        let _ = request;
        Ok(tonic::Response::new(
            exocortex_wire::ingest::v1::RegisterSourceResponse { ceiling: 3 },
        ))
    }

    async fn fingerprint(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::FingerprintRequest>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::FingerprintResponse>, tonic::Status>
    {
        let _ = request;
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn preflight(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::IngestBatch>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::IngestAck>, tonic::Status> {
        let _ = request;
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn get_validation_manifest(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::ManifestRequest>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::ManifestResponse>, tonic::Status> {
        let _ = request;
        Err(tonic::Status::unimplemented("not used by this test"))
    }
}

async fn serve(
    listener: tokio::net::TcpListener,
    service: impl exocortex_wire::ingest::v1::ingest_service_server::IngestService,
) -> std::net::SocketAddr {
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let incoming = async_stream::stream! {
            while let Ok((stream, _)) = listener.accept().await {
                yield Ok::<_, std::io::Error>(stream);
            }
        };
        let _ = tonic::transport::Server::builder()
            .add_service(
                exocortex_wire::ingest::v1::ingest_service_server::IngestServiceServer::new(
                    service,
                ),
            )
            .serve_with_incoming(incoming)
            .await;
    });
    addr
}

async fn connect(addr: std::net::SocketAddr) -> tonic::transport::Channel {
    loop {
        if let Ok(channel) = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
        {
            return channel;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// D69: the resubmit runs through the live backend's own path. It re-reads
/// the attach record before every attempt, so an owner replaced while the
/// deadline ran is followed, with its endpoint; the first attempt still
/// goes to the owner that went away.
#[tokio::test(flavor = "multi_thread")]
async fn the_background_resubmit_follows_a_replaced_owner() {
    use exocortex_client::sync::AttachRediscovery;
    use exocortex_client::tools::end_session::{
        EndSessionArgs, EndSessionTool, LiveBackend, MemoryDraftInput, PhaseTimeouts,
    };
    use exocortex_storage::Storage;
    use futures::StreamExt;

    let dir = std::env::temp_dir().join(format!(
        "exocortex-wal-degrade-owner-{}-{}",
        std::process::id(),
        uuid_stub()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let wal = Arc::new(exocortex_client::wal::Wal::open(&dir).unwrap());
    let onto = Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let storage = Arc::new(exocortex_storage::InMemoryStorage::new(onto.clone()));
    let srv = exocortex_ingest::IngestServer::new(storage.clone(), onto.clone(), [5u8; 32]);
    let real_addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        srv,
    )
    .await;
    let inner = exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::new(
        connect(real_addr).await,
    );
    let seen_by_gone = Arc::new(std::sync::Mutex::new(Vec::new()));
    let gone_addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        WedgesAlways {
            seen: seen_by_gone.clone(),
        },
    )
    .await;
    let seen_by_successor = Arc::new(std::sync::Mutex::new(Vec::new()));
    let successor_addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        WedgesFirstSubmit {
            inner,
            // Past its wedge: every submit is forwarded.
            submits: Arc::new(std::sync::atomic::AtomicUsize::new(1)),
            seen: seen_by_successor.clone(),
            late: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        },
    )
    .await;
    let key_hex: String = [5u8; 32].iter().map(|byte| format!("{byte:02x}")).collect();
    let record = |backend: String| {
        let info = exocortex_wire::attach::AttachInfo {
            backend,
            org: "org".into(),
            auth_token: "ab".repeat(32),
            hmac_key: key_hex.clone(),
            sse_key: "ef".repeat(32),
        };
        std::fs::write(
            dir.join("attach.json"),
            serde_json::to_string(&info).unwrap(),
        )
        .unwrap();
    };
    record(format!("http://{gone_addr}"));
    let tool = EndSessionTool {
        client: exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::new(
            connect(gone_addr).await,
        ),
        org_id: "org".into(),
        fingerprint: onto.fingerprint.0,
        hmac_key: [5u8; 32],
        node_id: "degrade-test".into(),
        agent_id: "tester".into(),
        auth_token: None,
        ontology: onto.clone(),
        cache: None,
        vc: exocortex_ops::VisibilityContext {
            user_id: "tester".into(),
            org_id: "org".into(),
            project_ids: Default::default(),
            team_ids: Default::default(),
            max_visibility: exocortex_kernel::Visibility::Org,
        },
        live: Some(Arc::new(LiveBackend::new(
            AttachRediscovery {
                data_home: dir.clone(),
                org: "org".into(),
            },
            format!("http://{gone_addr}"),
            [5u8; 32],
            "token".into(),
        ))),
        timeouts: PhaseTimeouts {
            register: std::time::Duration::from_secs(5),
            submit: std::time::Duration::from_millis(300),
            resubmit_backoff: [1, 1, 1, 1],
        },
        wal: Some(wal.clone()),
    };
    let ack = tool
        .handle(EndSessionArgs {
            session_id: Some("replaced-owner-session".into()),
            project_id: "p".into(),
            team_id: None,
            memories: vec![MemoryDraftInput {
                draft_key: "d1".into(),
                memory_type: "Fix".into(),
                title: "buffered wrapup".into(),
                content: "A wrapup that outlived its submit deadline.".into(),
                visibility: "org".into(),
                tags: vec![],
            }],
            edges: vec![],
        })
        .await
        .expect("the wrapup is buffered, not lost");
    assert!(ack.sync_pending, "the ack says the wrapup is only buffered");
    // The owner is replaced while the deadline's wrapup sits in the WAL.
    record(format!("http://{successor_addr}"));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    let state = loop {
        let state = wal.entry(1).unwrap().expect("the WAL row").state;
        if !matches!(state, WalState::Pending) || std::time::Instant::now() > deadline {
            break state;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert!(
        matches!(state, WalState::Synced { backend_lsn } if backend_lsn > 0),
        "the resubmit follows the successor and settles the row: {state:?}"
    );
    assert!(
        !seen_by_gone.lock().unwrap().is_empty(),
        "the first attempts went to the owner that went away"
    );
    assert_eq!(
        seen_by_successor.lock().unwrap().len(),
        1,
        "the successor received the resubmit"
    );
    assert_eq!(
        seen_by_gone.lock().unwrap()[0],
        seen_by_successor.lock().unwrap()[0],
        "under one batch id"
    );
    let mut copies = 0;
    let mut memories = storage.stream_all_memories().await;
    while let Some(Ok(memory)) = memories.next().await {
        if memory.title == "buffered wrapup" {
            copies += 1;
        }
    }
    assert_eq!(copies, 1, "exactly one copy of the memory exists");
    drop(tool);
    drop(wal);
    let _ = std::fs::remove_dir_all(&dir);
}

/// D69: the boot drain keeps to the rows that were pending at boot. A wrapup
/// buffered later in the same process is resubmitted by its own writer with
/// the original wire batch; the drain's rebuilt row carries less.
#[tokio::test(flavor = "multi_thread")]
async fn the_boot_drain_leaves_rows_written_after_boot_to_their_writer() {
    use exocortex_client::drain;

    let dir = std::env::temp_dir().join(format!(
        "exocortex-wal-drain-bound-{}-{}",
        std::process::id(),
        uuid_stub()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let wal = Arc::new(exocortex_client::wal::Wal::open(&dir).unwrap());
    let onto = Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let srv = exocortex_ingest::IngestServer::new(
        Arc::new(exocortex_storage::InMemoryStorage::new(onto.clone())),
        onto.clone(),
        [5u8; 32],
    );
    let addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        srv,
    )
    .await;
    let mk = |title: &str| exocortex_kernel::MemoryDraft {
        memory_type: onto.memory_type_id("Fix").unwrap(),
        title: title.into(),
        content: format!("content {title}"),
        summary: None,
        visibility: exocortex_kernel::Visibility::Org,
        context: exocortex_kernel::MemoryContext {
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
        edge_hints: Default::default(),
        external_key: None,
    };
    wal.append_batch_full(
        "stuck-before-boot",
        vec![mk("row from before boot")],
        vec![exocortex_kernel::MemoryId::new_v7()],
        "batch-before-boot".into(),
        vec!["k1".into()],
        vec![vec![]],
        "org",
        "user",
    )
    .unwrap();
    let boot_bound = wal
        .pending_entries()
        .unwrap()
        .iter()
        .map(|entry| entry.local_lsn)
        .max()
        .unwrap_or(0);
    wal.append_batch_full(
        "buffered-after-boot",
        vec![mk("row buffered after boot")],
        vec![exocortex_kernel::MemoryId::new_v7()],
        "batch-after-boot".into(),
        vec!["k1".into()],
        vec![vec![]],
        "org",
        "user",
    )
    .unwrap();
    let mut client = exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::new(
        connect(addr).await,
    );
    let report = drain::drain_once_bounded(
        &wal,
        &mut client,
        &[5u8; 32],
        onto.fingerprint.0,
        "org",
        None,
        &onto,
        "bound-test",
        boot_bound,
    )
    .await
    .unwrap();
    assert_eq!(
        report.attempted, 1,
        "one row was the boot drain's: {report:?}"
    );
    assert_eq!(report.synced, 1, "{report:?}");
    let states = wal.states_for_test().unwrap();
    assert!(
        matches!(states[0], (1, WalState::Synced { .. })),
        "{states:?}"
    );
    assert_eq!(
        states[1],
        (2, WalState::Pending),
        "the later row is left to its writer: {states:?}"
    );
    drop(client);
    drop(wal);
    let _ = std::fs::remove_dir_all(&dir);
}

/// D69: an ingest service whose first answers are scripted and the rest
/// are forwarded to the real server behind it, counting every submit and
/// registration it was asked for.
#[derive(Clone)]
struct ScriptedIngest {
    inner: exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient<
        tonic::transport::Channel,
    >,
    /// One answer per submit in order; past the script every submit is
    /// forwarded.
    submits: Arc<std::sync::Mutex<Vec<SubmitAnswer>>>,
    /// Whether each registration in order fails; past the script every
    /// one is forwarded.
    register_failures: Arc<std::sync::Mutex<Vec<bool>>>,
    submit_count: Arc<std::sync::atomic::AtomicUsize>,
    register_count: Arc<std::sync::atomic::AtomicUsize>,
    /// Set once a wedged submit's late commit has been answered.
    late: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Clone, Copy)]
enum SubmitAnswer {
    Wedge,
    Retry,
    Forward,
}

#[tonic::async_trait]
impl exocortex_wire::ingest::v1::ingest_service_server::IngestService for ScriptedIngest {
    type SubmitStreamStream = std::pin::Pin<
        Box<
            dyn tonic::codegen::tokio_stream::Stream<
                    Item = Result<exocortex_wire::ingest::v1::SubmitAck, tonic::Status>,
                > + Send,
        >,
    >;

    async fn submit(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::IngestBatch>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::IngestAck>, tonic::Status> {
        let nth = self
            .submit_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let answer = self
            .submits
            .lock()
            .unwrap()
            .get(nth)
            .copied()
            .unwrap_or(SubmitAnswer::Forward);
        match answer {
            SubmitAnswer::Wedge => {
                let mut inner = self.inner.clone();
                let late = self.late.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
                    let _ = inner.submit(request).await;
                    late.store(true, std::sync::atomic::Ordering::SeqCst);
                });
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                unreachable!("the client deadline fires long before the wedge clears")
            }
            SubmitAnswer::Retry => Ok(tonic::Response::new(
                exocortex_wire::ingest::v1::IngestAck {
                    batch_id: request.get_ref().batch_id.clone(),
                    accepted: 0,
                    rejected: 1,
                    rejections: vec![exocortex_wire::ingest::v1::RejectRow {
                        draft_key: "d1".into(),
                        code: exocortex_wire::ingest::v1::RejectCode::RateLimited as i32,
                        detail: "concurrent ingestion limit reached".into(),
                    }],
                    assigned_lsn: 0,
                    similar_to: vec![],
                },
            )),
            SubmitAnswer::Forward => self.inner.clone().submit(request).await,
        }
    }

    async fn submit_stream(
        &self,
        request: tonic::Request<tonic::Streaming<exocortex_wire::ingest::v1::SubmitOne>>,
    ) -> Result<tonic::Response<Self::SubmitStreamStream>, tonic::Status> {
        let _ = request;
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn register_source(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::RegisterSourceRequest>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::RegisterSourceResponse>, tonic::Status>
    {
        let nth = self
            .register_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.register_failures.lock().unwrap().get(nth) == Some(&true) {
            return Err(tonic::Status::unavailable("source registry away"));
        }
        self.inner.clone().register_source(request).await
    }

    async fn fingerprint(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::FingerprintRequest>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::FingerprintResponse>, tonic::Status>
    {
        self.inner.clone().fingerprint(request).await
    }

    async fn preflight(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::IngestBatch>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::IngestAck>, tonic::Status> {
        self.inner.clone().preflight(request).await
    }

    async fn get_validation_manifest(
        &self,
        request: tonic::Request<exocortex_wire::ingest::v1::ManifestRequest>,
    ) -> Result<tonic::Response<exocortex_wire::ingest::v1::ManifestResponse>, tonic::Status> {
        self.inner.clone().get_validation_manifest(request).await
    }
}

async fn tool_against_script(
    wal: Arc<exocortex_client::wal::Wal>,
    addr: std::net::SocketAddr,
    resubmit_backoff: [u64; 4],
) -> (
    exocortex_client::tools::end_session::EndSessionTool,
    exocortex_client::tools::end_session::EndSessionArgs,
) {
    use exocortex_client::tools::end_session::{
        EndSessionArgs, EndSessionTool, MemoryDraftInput, PhaseTimeouts,
    };
    let onto = Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let tool = EndSessionTool {
        client: exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::new(
            connect(addr).await,
        ),
        org_id: "org".into(),
        fingerprint: onto.fingerprint.0,
        hmac_key: [5u8; 32],
        node_id: "scripted-test".into(),
        agent_id: "tester".into(),
        auth_token: None,
        ontology: onto,
        cache: None,
        vc: exocortex_ops::VisibilityContext {
            user_id: "tester".into(),
            org_id: "org".into(),
            project_ids: Default::default(),
            team_ids: Default::default(),
            max_visibility: exocortex_kernel::Visibility::Org,
        },
        live: None,
        timeouts: PhaseTimeouts {
            register: std::time::Duration::from_secs(5),
            submit: std::time::Duration::from_millis(300),
            resubmit_backoff,
        },
        wal: Some(wal),
    };
    (
        tool,
        EndSessionArgs {
            session_id: Some("scripted-session".into()),
            project_id: "p".into(),
            team_id: None,
            memories: vec![MemoryDraftInput {
                draft_key: "d1".into(),
                memory_type: "Fix".into(),
                title: "buffered wrapup".into(),
                content: "A wrapup that outlived its submit deadline.".into(),
                visibility: "org".into(),
                tags: vec![],
            }],
            edges: vec![],
        },
    )
}

async fn settle_state(wal: &exocortex_client::wal::Wal) -> WalState {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let state = wal.entry(1).unwrap().expect("the WAL row").state;
        if !matches!(state, WalState::Pending) || std::time::Instant::now() > deadline {
            return state;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// D69: a retry-class answer is not a settlement. An ack that refused the
/// whole batch as `RateLimited` (what a node under the load that caused
/// the deadline answers) costs the attempt and the resubmit goes on,
/// instead of leaving the row Pending with a line that says it was
/// resubmitted.
#[tokio::test(flavor = "multi_thread")]
async fn a_retry_class_answer_costs_an_attempt_and_the_resubmit_goes_on() {
    let dir = std::env::temp_dir().join(format!(
        "exocortex-wal-degrade-retry-{}-{}",
        std::process::id(),
        uuid_stub()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let wal = Arc::new(exocortex_client::wal::Wal::open(&dir).unwrap());
    let onto = Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let srv = exocortex_ingest::IngestServer::new(
        Arc::new(exocortex_storage::InMemoryStorage::new(onto)),
        Arc::new(
            exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()])
                .unwrap(),
        ),
        [5u8; 32],
    );
    let real_addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        srv,
    )
    .await;
    let submit_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        ScriptedIngest {
            inner: exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::new(
                connect(real_addr).await,
            ),
            submits: Arc::new(std::sync::Mutex::new(vec![
                SubmitAnswer::Wedge,
                SubmitAnswer::Retry,
            ])),
            register_failures: Arc::new(std::sync::Mutex::new(Vec::new())),
            submit_count: submit_count.clone(),
            register_count: Default::default(),
            late: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        },
    )
    .await;
    let (tool, args) = tool_against_script(wal.clone(), addr, [0; 4]).await;
    let ack = tool
        .handle(args)
        .await
        .expect("the wrapup is buffered, not lost");
    assert!(ack.sync_pending, "the ack says the wrapup is only buffered");
    let state = settle_state(&wal).await;
    assert!(
        matches!(state, WalState::Synced { backend_lsn } if backend_lsn > 0),
        "the attempt after the retry-class answer commits: {state:?}"
    );
    assert_eq!(
        submit_count.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "the wedged submit, the refused resubmit, the one that landed"
    );
    drop(tool);
    drop(wal);
    let _ = std::fs::remove_dir_all(&dir);
}

/// D69: a registration that fails costs the attempt and nothing is
/// submitted: an unregistered submit is refused for good, and that would
/// settle the row as Failed for a condition that passes.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_registration_costs_an_attempt_without_submitting() {
    let dir = std::env::temp_dir().join(format!(
        "exocortex-wal-degrade-register-{}-{}",
        std::process::id(),
        uuid_stub()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let wal = Arc::new(exocortex_client::wal::Wal::open(&dir).unwrap());
    let onto = Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let srv = exocortex_ingest::IngestServer::new(
        Arc::new(exocortex_storage::InMemoryStorage::new(onto.clone())),
        onto.clone(),
        [5u8; 32],
    );
    let real_addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        srv,
    )
    .await;
    let submit_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let register_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        ScriptedIngest {
            inner: exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::new(
                connect(real_addr).await,
            ),
            submits: Arc::new(std::sync::Mutex::new(vec![SubmitAnswer::Wedge])),
            // The tool's own registration succeeds; the resubmit's first
            // two do not.
            register_failures: Arc::new(std::sync::Mutex::new(vec![false, true, true])),
            submit_count: submit_count.clone(),
            register_count: register_count.clone(),
            late: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        },
    )
    .await;
    let (tool, args) = tool_against_script(wal.clone(), addr, [0; 4]).await;
    let ack = tool
        .handle(args)
        .await
        .expect("the wrapup is buffered, not lost");
    assert!(ack.sync_pending, "the ack says the wrapup is only buffered");
    let state = settle_state(&wal).await;
    assert!(
        matches!(state, WalState::Synced { backend_lsn } if backend_lsn > 0),
        "the attempt whose registration succeeded commits: {state:?}"
    );
    assert_eq!(
        register_count.load(std::sync::atomic::Ordering::SeqCst),
        4,
        "the tool's registration and three of the resubmit's"
    );
    assert_eq!(
        submit_count.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "nothing is submitted while unregistered: the wedged submit and the one that landed"
    );
    drop(tool);
    drop(wal);
    let _ = std::fs::remove_dir_all(&dir);
}

/// D69: the copy only the server's claim stands against. The wedged submit
/// commits late under the wire batch's row ids; the session goes away
/// before its resubmit lands; the next boot's drain rebuilds the WAL row
/// under its own row ids and submits it. One batch id, so the second is
/// answered as a duplicate and one copy exists.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_commit_and_the_boot_drain_leave_one_copy() {
    use exocortex_client::drain;
    use exocortex_storage::Storage;
    use futures::StreamExt;

    let dir = std::env::temp_dir().join(format!(
        "exocortex-wal-degrade-boot-drain-{}-{}",
        std::process::id(),
        uuid_stub()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let wal = Arc::new(exocortex_client::wal::Wal::open(&dir).unwrap());
    let onto = Arc::new(
        exocortex_kernel::Ontology::from_packs(vec![exocortex_pack_dev_v1::pack_def()]).unwrap(),
    );
    let storage = Arc::new(exocortex_storage::InMemoryStorage::new(onto.clone()));
    let srv = exocortex_ingest::IngestServer::new(storage.clone(), onto.clone(), [5u8; 32]);
    let real_addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        srv,
    )
    .await;
    let late = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let addr = serve(
        tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
        ScriptedIngest {
            inner: exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::new(
                connect(real_addr).await,
            ),
            // The first submit commits late; the resubmit's first attempt
            // is wedged for good, and the long backoff stands in for the
            // session going away.
            submits: Arc::new(std::sync::Mutex::new(vec![
                SubmitAnswer::Wedge,
                SubmitAnswer::Wedge,
            ])),
            register_failures: Arc::new(std::sync::Mutex::new(Vec::new())),
            submit_count: Default::default(),
            register_count: Default::default(),
            late: late.clone(),
        },
    )
    .await;
    let (tool, args) = tool_against_script(wal.clone(), addr, [30; 4]).await;
    let ack = tool
        .handle(args)
        .await
        .expect("the wrapup is buffered, not lost");
    assert!(ack.sync_pending, "the ack says the wrapup is only buffered");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !late.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(
            std::time::Instant::now() < deadline,
            "the wedged submit's late commit never reached the server"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        matches!(wal.entry(1).unwrap().unwrap().state, WalState::Pending),
        "the row is still the session's"
    );

    // The next boot: the drain rebuilds the row under its own ids.
    let mut boot_client =
        exocortex_wire::ingest::v1::ingest_service_client::IngestServiceClient::new(
            connect(real_addr).await,
        );
    let report = drain::drain_once(
        &wal,
        &mut boot_client,
        &[5u8; 32],
        onto.fingerprint.0,
        "org",
        None,
        &onto,
        "boot-test",
    )
    .await
    .unwrap();
    assert_eq!(report.synced, 1, "{report:?}");
    let mut copies = 0;
    let mut memories = storage.stream_all_memories().await;
    while let Some(Ok(memory)) = memories.next().await {
        if memory.title == "buffered wrapup" {
            copies += 1;
        }
    }
    assert_eq!(
        copies, 1,
        "the rebuilt row was answered as the late commit's duplicate"
    );
    drop(tool);
    drop(wal);
    let _ = std::fs::remove_dir_all(&dir);
}
