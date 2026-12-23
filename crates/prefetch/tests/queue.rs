#![allow(clippy::unwrap_used)] // Fixture setup failures are assertions.
use infinidysk_core::{BlobId, FileMeta, ItemId, ItemKind, NzbFile, Segment, Segments, blob};
use infinidysk_db::{Db, Item};
use infinidysk_native_cache::{BLOCK, BLOCK_BYTES, Cache, FolderSettings, Settings};
use infinidysk_nntp::{Client, Downloads, Endpoint, Pool, PoolConfig, Provider, TlsMode};
use infinidysk_prefetch::{
    Automatic, Operation, PolicyOrigin, Queue, Range, Settings as WarmSettings, State,
};
use infinidysk_stream::Budget;
use infinidysk_testkit::{Corpus, LoopbackServer};
use infinidysk_vfs::{Delivery, Node, Origin, Vfs};
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use uuid::Uuid;

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!("id-native-vfs-{}", ItemId::new()));
        std::fs::create_dir_all(p.join("cache")).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
async fn fixture(
    t: &Temp,
    missing: bool,
) -> (
    Arc<Vfs>,
    Item,
    Arc<Cache>,
    Corpus,
    LoopbackServer,
    Arc<Client>,
) {
    fixture_with(t, missing, 0).await
}
async fn fixture_with(
    t: &Temp,
    missing: bool,
    stall: u8,
) -> (
    Arc<Vfs>,
    Item,
    Arc<Cache>,
    Corpus,
    LoopbackServer,
    Arc<Client>,
) {
    fixture_sized(t, missing, stall, 32).await
}
async fn fixture_sized(
    t: &Temp,
    missing: bool,
    stall: u8,
    articles: usize,
) -> (
    Arc<Vfs>,
    Item,
    Arc<Cache>,
    Corpus,
    LoopbackServer,
    Arc<Client>,
) {
    fixture_geometry(t, missing, stall, articles, 256 * 1024, 4).await
}

async fn fixture_geometry(
    t: &Temp,
    missing: bool,
    stall: u8,
    articles: usize,
    article_bytes: usize,
    connections: usize,
) -> (
    Arc<Vfs>,
    Item,
    Arc<Cache>,
    Corpus,
    LoopbackServer,
    Arc<Client>,
) {
    let corpus = Corpus::generate(1025, articles, article_bytes);
    let articles = corpus
        .articles
        .iter()
        .enumerate()
        .filter(|(i, _)| !missing || *i != 4)
        .map(|(_, a)| a.clone())
        .collect::<Vec<_>>();
    let server = if stall == 1 {
        LoopbackServer::start_stalling(articles, 0, Duration::from_secs(2))
            .await
            .unwrap()
    } else if stall == 2 {
        LoopbackServer::start_impaired(
            articles,
            infinidysk_testkit::Impairment {
                response_delay: Duration::from_millis(500),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    } else {
        LoopbackServer::start(articles).await.unwrap()
    };
    fixture_with_server(t, missing, corpus, server, article_bytes, connections).await
}

async fn fixture_with_server(
    t: &Temp,
    missing: bool,
    corpus: Corpus,
    server: LoopbackServer,
    article_bytes: usize,
    connections: usize,
) -> (
    Arc<Vfs>,
    Item,
    Arc<Cache>,
    Corpus,
    LoopbackServer,
    Arc<Client>,
) {
    let db = Db::connect(&format!("sqlite:{}", t.0.join("data.sqlite").display()))
        .await
        .unwrap();
    let root = db.item(ItemId::CONTENT).await.unwrap().unwrap();
    let category = Item::child(&root, "video", ItemKind::Directory).unwrap();
    let mut item = Item::child(&category, "file.mkv", ItemKind::NzbFile).unwrap();
    let mut segs = Segments {
        items: corpus
            .articles
            .iter()
            .map(|a| Segment {
                id: a.message_id.clone(),
                size: u32::try_from(article_bytes).unwrap(),
                fallbacks: vec![],
            })
            .collect(),
        sizes_trusted: true,
        ..Segments::default()
    };
    if missing {
        segs.missing = vec![4];
    }
    let meta = FileMeta::Nzb(NzbFile {
        segments: segs,
        proof: None,
    });
    let id = BlobId::new();
    item.meta_blob = Some(id);
    item.size = Some(corpus.data.len() as u64);
    db.insert(
        &[category, item.clone()],
        &[(id, &blob::encode_meta(&meta).unwrap())],
    )
    .await
    .unwrap();
    let pool = Pool::new(
        Endpoint::new(
            "127.0.0.1",
            server.addr().port(),
            TlsMode::Plain,
            None,
            Duration::from_secs(2),
        )
        .unwrap(),
        PoolConfig {
            max_connections: connections,
            pipeline_depth: 4,
            idle_timeout: Duration::from_secs(5),
            min_connections: 0,
        },
        Downloads::new(connections.max(16)),
    )
    .unwrap();
    let client = Arc::new(Client::new([Provider {
        pool,
        key: String::new(),
        name: "loopback".to_owned(),
        priority: 0,
        backbone: None,
    }]));
    let cache = Cache::open(Settings {
        enabled: true,
        min_file_mb: 0,
        metadata_path: t.0.join("metadata").to_str().unwrap().to_owned(),
        folders: vec![FolderSettings {
            id: uuid::Uuid::from_u128(1),
            path: t.0.join("cache").to_str().unwrap().to_owned(),
            min_free_bytes: 0,
            ..FolderSettings::default()
        }],
        ..Settings::default()
    })
    .await
    .unwrap();
    let vfs = Vfs::new(
        db,
        Arc::clone(&client),
        Budget::new(if connections > 4 {
            64 * 1024 * 1024
        } else {
            8 * 1024 * 1024
        }),
        1024 * 1024,
        "/unused-test-mount",
    )
    .with_native_cache(Some(Arc::clone(&cache)));
    (Arc::new(vfs), item, cache, corpus, server, client)
}
fn settings() -> WarmSettings {
    WarmSettings {
        enabled: true,
        daily_fill_bytes: 100 * BLOCK,
        ..Default::default()
    }
}
async fn enqueue(queue: &Queue, item: &Item) -> infinidysk_prefetch::Job {
    queue
        .enqueue(
            item.id,
            &[Range {
                start: 0,
                end: item.size.unwrap(),
            }],
            50,
            Uuid::new_v4(),
        )
        .await
        .unwrap()
}
#[tokio::test]
async fn durable_queue_warms_shared_cache_and_seeks_use_no_provider() {
    let t = Temp::new();
    let (vfs, item, cache, corpus, server, client) = fixture(&t, false).await;
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    let job = enqueue(&q, &item).await;
    assert!(q.tick(&settings()).await.unwrap());
    assert_eq!(q.status().await.jobs[0].verified_bytes, BLOCK);
    assert!(
        vfs.sessions().open().is_empty(),
        "warming cannot masquerade as a viewer"
    );
    drop(q);
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    assert_eq!(
        q.status().await.jobs[0].verified_bytes,
        0,
        "restart revalidates coverage"
    );
    let before = server.body_commands();
    assert!(q.tick(&settings()).await.unwrap());
    assert_eq!(
        server.body_commands(),
        before,
        "retained block survives restart"
    );
    assert!(q.tick(&settings()).await.unwrap());
    let status = q.status().await;
    assert_eq!(status.jobs[0].state, State::Complete);
    assert_eq!(status.jobs[0].id, job.id);
    assert_eq!(status.jobs[0].source_bytes, 2 * BLOCK);
    assert!(
        cache
            .verify_complete(&vfs.cache_key(&item).await.unwrap())
            .await
            .unwrap()
            .unwrap()
    );
    let before = server.body_commands();
    for delivery in [Delivery::WebDav, Delivery::Fuse] {
        let mut read = vfs
            .open(
                &Node::Item(item.clone()),
                Origin {
                    delivery,
                    client: "test".into(),
                    player: None,
                },
            )
            .await
            .unwrap()
            .unwrap();
        read.seek(SeekFrom::Start(BLOCK - 19)).await.unwrap();
        let mut b = [0; 67];
        read.read_exact(&mut b).await.unwrap();
        assert_eq!(b, corpus.data[BLOCK_BYTES - 19..BLOCK_BYTES + 48]);
    }
    assert_eq!(server.body_commands(), before);
    let stats = client.stats();
    assert!(stats[0].workloads[infinidysk_nntp::Workload::Warm as usize].bytes >= 2 * BLOCK);
    assert_eq!(
        stats[0].workloads[infinidysk_nntp::Workload::Health as usize].bytes,
        0
    );
}
#[tokio::test]
async fn pause_cancel_daily_allowance_and_idempotence_are_durable() {
    let t = Temp::new();
    let (vfs, item, _, _, server, _) = fixture(&t, false).await;
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    let job = enqueue(&q, &item).await;
    let duplicate = q
        .enqueue(item.id, &job.ranges, 50, job.intent)
        .await
        .unwrap();
    assert_eq!(duplicate.id, job.id);
    q.pause(true).await.unwrap();
    assert!(!q.tick(&settings()).await.unwrap());
    assert_eq!(server.body_commands(), 0);
    drop(q);
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    assert!(q.status().await.paused);
    q.pause(false).await.unwrap();
    q.control(job.id, Operation::Pause).await.unwrap();
    assert!(!q.tick(&settings()).await.unwrap());
    q.control(job.id, Operation::Resume).await.unwrap();
    let limited = WarmSettings {
        enabled: true,
        daily_fill_bytes: BLOCK,
        ..Default::default()
    };
    assert!(q.tick(&limited).await.unwrap());
    let before = server.body_commands();
    assert!(!q.tick(&limited).await.unwrap());
    assert_eq!(server.body_commands(), before);
    q.control(job.id, Operation::Cancel).await.unwrap();
    assert!(!q.tick(&settings()).await.unwrap());
    drop(q);
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    assert_eq!(q.status().await.jobs[0].state, State::Cancelled);
}
#[tokio::test]
async fn failed_source_read_requests_urgent_health_without_publishing_filler() {
    let t = Temp::new();
    let (vfs, item, cache, _, _server, _) = fixture(&t, true).await;
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    enqueue(&q, &item).await;
    assert!(q.tick(&settings()).await.unwrap());
    let job = &q.status().await.jobs[0];
    assert_eq!(job.attempts, 1);
    assert_eq!(job.verified_bytes, 0);
    assert!(job.next_attempt > infinidysk_db::now_ms());
    assert!(vfs.db().health_is_urgent(item.id).await.unwrap());
    assert_eq!(cache.stats().await.unwrap().bytes, 0);
    assert!(
        !q.tick(&settings()).await.unwrap(),
        "retry backoff must survive normal polling"
    );
}
#[tokio::test]
async fn changed_source_supersedes_job_without_downloading_old_revision() {
    let t = Temp::new();
    let (vfs, item, _, _, server, _) = fixture(&t, false).await;
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    enqueue(&q, &item).await;
    let raw = vfs
        .db()
        .blob(item.meta_blob.unwrap())
        .await
        .unwrap()
        .unwrap();
    let mut meta = blob::decode_meta(&raw).unwrap();
    if let FileMeta::Nzb(n) = &mut meta {
        n.segments.items[0].id = "replacement@test.invalid".into();
    }
    vfs.db()
        .update_blob(item.meta_blob.unwrap(), &blob::encode_meta(&meta).unwrap())
        .await
        .unwrap();
    assert!(q.tick(&settings()).await.unwrap());
    assert_eq!(q.status().await.jobs[0].state, State::Superseded);
    assert_eq!(server.body_commands(), 0);
}
#[tokio::test]
async fn cancellation_interrupts_stalled_source_without_publishing_a_partial_block() {
    let t = Temp::new();
    let (vfs, item, cache, _, server, _) = fixture_with(&t, false, 1).await;
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    let job = enqueue(&q, &item).await;
    let running = {
        let q = Arc::clone(&q);
        tokio::spawn(async move { q.tick(&settings()).await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.body_commands() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    q.control(job.id, Operation::Cancel).await.unwrap();
    assert!(
        !tokio::time::timeout(Duration::from_secs(1), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    assert_eq!(cache.stats().await.unwrap().bytes, 0);
    assert_eq!(q.status().await.jobs[0].state, State::Cancelled);
    assert_eq!(
        q.status().await.charged_fill_bytes,
        BLOCK,
        "interrupted attempts retain their allowance charge"
    );
}
#[tokio::test]
async fn database_failure_never_acknowledges_a_control_change() {
    let t = Temp::new();
    let (vfs, item, _cache, _corpus, _server, _client) = fixture(&t, false).await;
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    let job = enqueue(&q, &item).await;
    vfs.db().close().await;
    assert!(q.control(job.id, Operation::Cancel).await.is_err());
    assert_eq!(q.status().await.jobs[0].state, State::Queued);
}
#[tokio::test]
async fn foreground_wait_interrupts_warming_but_idle_open_does_not_block_it() {
    let t = Temp::new();
    let (vfs, item, cache, _, server, _) = fixture_with(&t, false, 2).await;
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    enqueue(&q, &item).await;
    let running = {
        let q = Arc::clone(&q);
        tokio::spawn(async move { q.tick_window(&settings()).await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.body_commands() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let mut foreground = vfs
        .open(
            &Node::Item(item.clone()),
            Origin {
                delivery: Delivery::WebDav,
                client: "test".into(),
                player: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    foreground.seek(SeekFrom::Start(BLOCK)).await.unwrap();
    let playback = tokio::spawn(async move {
        let mut b = [0; 64];
        foreground.read_exact(&mut b).await.unwrap();
    });
    assert!(
        !tokio::time::timeout(Duration::from_secs(1), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    assert_eq!(cache.stats().await.unwrap().bytes, 0);
    tokio::time::timeout(Duration::from_secs(3), playback)
        .await
        .unwrap()
        .unwrap();
    let _idle = vfs
        .open(
            &Node::Item(item.clone()),
            Origin {
                delivery: Delivery::Fuse,
                client: "idle".into(),
                player: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while !q.tick_window(&settings()).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("warming resumes as soon as cancelled replies drain, even with an idle open handle");
}

#[tokio::test]
async fn warming_with_an_open_reader_respects_the_shared_article_window() {
    let t = Temp::new();
    let article_bytes = 716_800;
    let corpus = Corpus::generate(1025, 24, article_bytes);
    let (server, mut gates) = LoopbackServer::start_gated_many(corpus.articles.clone(), 17)
        .await
        .unwrap();
    let (vfs, item, cache, _corpus, server, _) =
        fixture_with_server(&t, false, corpus, server, article_bytes, 64).await;
    let _foreground = vfs
        .open(
            &Node::Item(item.clone()),
            Origin {
                delivery: Delivery::WebDav,
                client: "fixture-reader".into(),
                player: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    enqueue(&queue, &item).await;
    assert!(!queue.status().await.waiting_for_playback);
    let running = {
        let queue = Arc::clone(&queue);
        tokio::spawn(async move { queue.tick_window(&settings()).await })
    };
    assert!(
        tokio::time::timeout(Duration::from_secs(2), gates[0].blocked())
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), gates[16].blocked())
            .await
            .is_err()
    );
    assert!((1..=16).contains(&server.body_commands()));
    for gate in gates {
        gate.release();
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    assert_eq!(cache.stats().await.unwrap().bytes, 4 * BLOCK);
    assert_eq!(queue.status().await.charged_fill_bytes, 4 * BLOCK);
}

async fn member_warming_case(encrypted: bool) {
    let t = Temp::new();
    let (vfs, plain, cache, corpus, server, _) = fixture(&t, false).await;
    let parent = vfs.db().item(plain.parent.unwrap()).await.unwrap().unwrap();
    let FileMeta::Nzb(source) = blob::decode_meta(
        &vfs.db()
            .blob(plain.meta_blob.unwrap())
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap() else {
        unreachable!()
    };
    let (range, crypt, expected) = if encrypted {
        let crypt = infinidysk_core::crypt::Crypt {
            key: infinidysk_core::crypt::Key::Aes256([9; 32]),
            iv: [3; 16],
            size: corpus.data.len() as u64 - 7,
        };
        let mut expected = corpus.data.clone();
        infinidysk_core::crypt::Cipher::new(&crypt.key)
            .decrypt(&mut crypt.iv.clone(), &mut expected);
        expected.truncate(expected.len() - 7);
        (
            infinidysk_core::ByteRange {
                start: 0,
                end: corpus.data.len() as u64,
            },
            Some(crypt),
            expected,
        )
    } else {
        (
            infinidysk_core::ByteRange {
                start: 37,
                end: corpus.data.len() as u64 - 5,
            },
            None,
            corpus.data[37..corpus.data.len() - 5].to_vec(),
        )
    };
    let meta = FileMeta::Multipart(infinidysk_core::MultipartFile {
        parts: vec![infinidysk_core::FilePart {
            segments: source.segments,
            offset: 0,
            data: range,
            split_after: false,
            proof: None,
        }],
        crypt,
    });
    let mut item = Item::child(&parent, "member.bin", ItemKind::Multipart).unwrap();
    let id = BlobId::new();
    item.meta_blob = Some(id);
    item.size = Some(meta.size());
    vfs.db()
        .insert(
            std::slice::from_ref(&item),
            &[(id, &blob::encode_meta(&meta).unwrap())],
        )
        .await
        .unwrap();
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    enqueue(&q, &item).await;
    assert!(q.tick_window(&settings()).await.unwrap());
    assert_eq!(q.status().await.jobs[0].state, State::Complete);
    assert_eq!(cache.stats().await.unwrap().bytes, expected.len() as u64);
    let node = Node::Item(item);
    let before = server.body_commands();
    let mut cached = vfs
        .open(
            &node,
            Origin {
                delivery: Delivery::Fuse,
                client: "fixture".into(),
                player: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    for offset in [17, expected.len() - 512, 0] {
        cached.seek(SeekFrom::Start(offset as u64)).await.unwrap();
        let mut bytes = [0; 512];
        cached.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, expected[offset..offset + 512]);
    }
    assert_eq!(server.body_commands(), before);
}

#[tokio::test]
async fn stored_member_warming_uses_final_media_offsets() {
    member_warming_case(false).await;
}
#[tokio::test]
async fn encrypted_member_warming_publishes_plaintext_and_unpadded_tail() {
    member_warming_case(true).await;
}

#[tokio::test]
async fn warming_reports_the_exact_confirmed_missing_slice_for_health_repair() {
    let t = Temp::new();
    let (original, item, cache, _, _server, client) = fixture(&t, true).await;
    let faults = Arc::new(std::sync::Mutex::new(Vec::new()));
    let reported = Arc::clone(&faults);
    let vfs = Arc::new(
        Vfs::new(
            original.db().clone(),
            client,
            Budget::new(8 * 1024 * 1024),
            0,
            "/unused",
        )
        .with_native_cache(Some(cache))
        .with_report(Arc::new(move |id, _, index, fault| {
            reported.lock().unwrap().push((id, index, fault));
        })),
    );
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    enqueue(&q, &item).await;
    assert!(q.tick(&settings()).await.unwrap());
    assert_eq!(
        *faults.lock().unwrap(),
        vec![(item.id, 4, infinidysk_stream::Fault::Missing)]
    );
    assert!(vfs.db().health_is_urgent(item.id).await.unwrap());
}

#[tokio::test]
async fn wire_quota_is_durable_never_marks_source_damaged_and_does_not_charge_cache_hits() {
    let t = Temp::new();
    let (vfs, item, cache, _, server, _) = fixture(&t, false).await;
    let queue = Queue::load(vfs.db().clone(), vfs.clone()).await.unwrap();
    let job = enqueue(&queue, &item).await;
    let mut policy = settings();
    policy.daily_wire_bytes = BLOCK;
    assert!(!queue.tick(&policy).await.unwrap());
    let status = queue.status().await;
    assert_eq!(status.reserved_wire_bytes, Some(BLOCK));
    assert_eq!(status.received_wire_bytes, BLOCK);
    assert!(
        status.jobs[0]
            .reason
            .as_deref()
            .unwrap()
            .contains("Wire allowance")
    );
    assert_eq!(status.jobs[0].state, State::Queued);
    assert!(
        cache
            .coverage(&vfs.cache_key(&item).await.unwrap())
            .await
            .unwrap()
            .is_empty()
    );
    let (_, health) = vfs.db().health(item.id).await.unwrap().unwrap();
    assert_eq!(health.recheck, infinidysk_db::Recheck::None);
    drop(queue);
    let restarted = Queue::load(vfs.db().clone(), vfs.clone()).await.unwrap();
    assert_eq!(restarted.status().await.reserved_wire_bytes, Some(BLOCK));
    let before = server.body_commands();
    restarted.control(job.id, Operation::Pause).await.unwrap();
    restarted.control(job.id, Operation::Resume).await.unwrap();
    assert!(!restarted.tick(&policy).await.unwrap());
    assert_eq!(
        server.body_commands(),
        before,
        "spent daily quota cannot admit another BODY after restart"
    );
    policy.daily_wire_bytes = 100 * BLOCK;
    for _ in 0..4 {
        let _ = restarted.tick(&policy).await.unwrap();
    }
    // The operator resume made the retry due; a larger cap admits it without source replacement.
    restarted.control(job.id, Operation::Pause).await.unwrap();
    restarted.control(job.id, Operation::Resume).await.unwrap();
    for _ in 0..4 {
        let _ = restarted.tick(&policy).await.unwrap();
    }
    assert_eq!(restarted.status().await.jobs[0].state, State::Complete);
    let wire = restarted.status().await.received_wire_bytes;
    restarted.control(job.id, Operation::Retry).await.unwrap();
    for _ in 0..4 {
        let _ = restarted.tick(&policy).await.unwrap();
    }
    assert_eq!(restarted.status().await.jobs[0].state, State::Complete);
    assert_eq!(restarted.status().await.received_wire_bytes, wire);
}

#[tokio::test]
async fn warming_history_keeps_prior_attempt_bytes_and_does_not_change_the_block_checkpoint_ledger()
{
    let t = Temp::new();
    let (vfs, item, _cache, _corpus, _server, _client) = fixture(&t, false).await;
    let db = vfs.db().clone();
    let queue = Queue::load(db.clone(), vfs.clone()).await.unwrap();
    let job = enqueue(&queue, &item).await;
    for _ in 0..4 {
        let _ = queue.tick(&settings()).await.unwrap();
    }
    let status = queue.status().await;
    assert!(status.history_available);
    assert_eq!(status.history.len(), 1);
    assert_eq!(status.history[0].job.source_bytes, 2 * BLOCK);
    assert_eq!(status.history[0].job.revision, job.revision);
    queue.control(job.id, Operation::Retry).await.unwrap();
    for _ in 0..4 {
        let _ = queue.tick(&settings()).await.unwrap();
    }
    let status = queue.status().await;
    assert_eq!(status.history.len(), 2);
    let fresh = status.history.iter().find(|h| h.job.run == 1).unwrap();
    assert_eq!(fresh.job.source_bytes, 0);
    assert_eq!(fresh.job.cached_bytes, 2 * BLOCK);
    let ledger = db
        .config()
        .await
        .unwrap()
        .into_iter()
        .find(|(k, _)| k == "fork_prefetch_v1")
        .unwrap()
        .1;
    assert!(
        !ledger.contains("recorded_at"),
        "each block checkpoint must not rewrite outcome history"
    );
    drop(queue);
    let resumed = Queue::load(db, vfs).await.unwrap();
    assert_eq!(resumed.status().await.history.len(), 2);
}

#[tokio::test]
async fn retained_verified_articles_warm_final_media_without_provider_or_wire_reservations() {
    let t = Temp::new();
    let (vfs, item, cache, corpus, server, client) = fixture(&t, false).await;
    let decoded = Arc::new(infinidysk_stream::Cache::new(true, 16_000_000));
    for (index, (article, data)) in corpus
        .articles
        .iter()
        .zip(corpus.data.chunks(256 * 1024))
        .enumerate()
    {
        decoded.insert_revision(
            &article.message_id,
            infinidysk_nntp::RepairRevision::Base,
            &infinidysk_nntp::Body {
                data: bytes::Bytes::copy_from_slice(data),
                offset: index as u64 * (256 * 1024),
                file_size: corpus.data.len() as u64,
                part: Some(u32::try_from(index + 1).unwrap()),
                total: Some(u32::try_from(corpus.articles.len()).unwrap()),
                announced: data.len() as u64,
            },
        );
    }
    client.replace([]);
    let vfs = Arc::new(Arc::try_unwrap(vfs).ok().unwrap().with_cache(decoded));
    let queue = Queue::load(vfs.db().clone(), vfs.clone()).await.unwrap();
    let _ = enqueue(&queue, &item).await;
    for _ in 0..4 {
        let _ = queue.tick(&settings()).await.unwrap();
    }
    let status = queue.status().await;
    assert_eq!(status.jobs[0].state, State::Complete);
    assert_eq!(server.body_commands(), 0);
    assert_eq!(status.received_wire_bytes, 0);
    assert_eq!(status.reserved_wire_bytes, Some(0));
    assert_eq!(
        cache
            .coverage(&vfs.cache_key(&item).await.unwrap())
            .await
            .unwrap()[0]
            .end,
        2 * BLOCK
    );
}

#[tokio::test]
async fn watched_full_file_keeps_its_lane_until_all_remaining_bytes_are_cached() {
    let t = Temp::new();
    let (vfs, item, _cache, _corpus, _server, _client) = fixture(&t, false).await;
    let mut other = item.clone();
    other.id = ItemId::new();
    other.name = "other-file.mkv".into();
    other.path = format!("{}/other-file.mkv", item.path.rsplit_once('/').unwrap().0);
    let bytes = vfs
        .db()
        .blob(item.meta_blob.unwrap())
        .await
        .unwrap()
        .unwrap();
    let blob_id = BlobId::new();
    other.meta_blob = Some(blob_id);
    vfs.db()
        .insert(&[other.clone()], &[(blob_id, &bytes)])
        .await
        .unwrap();
    let q = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    let watched = enqueue(&q, &item).await;
    let urgent = q
        .enqueue(
            other.id,
            &[Range {
                start: 0,
                end: other.size.unwrap(),
            }],
            100,
            Uuid::new_v4(),
        )
        .await
        .unwrap();
    let mut read = vfs
        .open(
            &Node::Item(item.clone()),
            Origin {
                delivery: Delivery::WebDav,
                client: "fixture-player".into(),
                player: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    read.read_exact(&mut [0u8; 1]).await.unwrap();
    drop(read);
    // Short handle gaps retain the observed position. Foreground work still wins.
    for _ in 0..100 {
        if q.tick(&settings()).await.unwrap() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let status = q.status().await;
    assert_eq!(
        status
            .jobs
            .iter()
            .find(|j| j.id == watched.id)
            .unwrap()
            .verified_bytes,
        BLOCK
    );
    assert_eq!(
        status
            .jobs
            .iter()
            .find(|j| j.id == urgent.id)
            .unwrap()
            .verified_bytes,
        0
    );
    assert!(q.tick(&settings()).await.unwrap());
    assert_eq!(
        q.status()
            .await
            .jobs
            .iter()
            .find(|j| j.id == watched.id)
            .unwrap()
            .state,
        State::Complete
    );
    assert!(q.tick(&settings()).await.unwrap());
    assert_eq!(
        q.status()
            .await
            .jobs
            .iter()
            .find(|j| j.id == urgent.id)
            .unwrap()
            .verified_bytes,
        BLOCK
    );
}

#[tokio::test]
async fn playback_full_file_warm_extends_the_contiguous_lead_before_verifying_the_prefix() {
    let t = Temp::new();
    let (vfs, item, cache, corpus, server, _) =
        fixture_geometry(&t, false, 0, 148, 1024 * 1024, 256).await;
    let key = vfs.cache_key(&item).await.unwrap();
    let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    let job = queue
        .enqueue_automatic_origin(
            Automatic {
                item: item.id,
                ranges: &[Range {
                    start: 0,
                    end: key.size(),
                }],
                priority: 90,
                intent: Uuid::new_v4(),
                revision: key.revision(),
                scope: &"a".repeat(64),
            },
            PolicyOrigin {
                viewer_name: None,
                source_title: None,
                source_path: None,
                source: "playback".into(),
                server: "fixture-server".into(),
                viewer: "fixture-viewer".into(),
                observed_at: 0,
            },
        )
        .await
        .unwrap();

    let lease = cache.lease(key.clone()).unwrap();
    for index in 1..4 {
        let start = index * BLOCK_BYTES;
        assert!(
            cache
                .put(
                    &lease,
                    u64::try_from(index).unwrap(),
                    bytes::Bytes::copy_from_slice(&corpus.data[start..start + BLOCK_BYTES],)
                )
                .await
                .unwrap()
        );
    }

    let mut reader = vfs
        .open(
            &Node::Item(item.clone()),
            Origin {
                delivery: Delivery::WebDav,
                client: "fixture-player".into(),
                player: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    reader.seek(SeekFrom::Start(BLOCK)).await.unwrap();
    reader.read_exact(&mut [0]).await.unwrap();
    // The daily allowance ends each turn after one window instead of letting it roll.
    let allow = |blocks| WarmSettings {
        daily_fill_bytes: blocks * BLOCK,
        ..settings()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while !queue.tick_window(&allow(16)).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    for index in 4..20 {
        let start = usize::try_from(index).unwrap() * BLOCK_BYTES;
        assert_eq!(
            cache.get(&lease, index).await.unwrap().as_ref(),
            &corpus.data[start..start + BLOCK_BYTES]
        );
    }
    assert!(cache.get(&lease, 0).await.is_none());
    let status = queue.status().await;
    assert_eq!(status.jobs[0].id, job.id);
    assert_eq!(status.jobs[0].state, State::Queued);
    assert_eq!(status.jobs[0].verified_bytes, 0);
    assert_eq!(status.charged_fill_bytes, 16 * BLOCK);

    // The reader advances through two cached blocks while the next warming
    // turn adds sixteen adjacent blocks, extending the lead again.
    let mut consumed = vec![0; 2 * BLOCK_BYTES - 1];
    reader.read_exact(&mut consumed).await.unwrap();
    assert_eq!(consumed, corpus.data[BLOCK_BYTES + 1..3 * BLOCK_BYTES]);
    assert!(queue.tick_window(&allow(32)).await.unwrap());
    assert_eq!(
        cache
            .coverage(&vfs.cache_key(&item).await.unwrap())
            .await
            .unwrap()
            .iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>(),
        [(BLOCK, 36 * BLOCK)]
    );
    assert_eq!(queue.status().await.jobs[0].verified_bytes, 0);

    drop(reader);
    // Start during the gap, then reopen while the last block's source reply
    // is still outstanding. The new reader must not cancel the shared turn.
    let (arrived, release) = server.hold_article(&corpus.articles[144].message_id);
    let warming = tokio::spawn({
        let queue = queue.clone();
        async move { queue.tick(&settings()).await.unwrap() }
    });
    tokio::time::timeout(Duration::from_secs(1), arrived)
        .await
        .unwrap()
        .unwrap();
    let reopened = vfs
        .open(
            &Node::Item(item.clone()),
            Origin {
                delivery: Delivery::WebDav,
                client: "fixture-player".into(),
                player: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(125)).await;
    assert!(
        !warming.is_finished(),
        "range reopen cancelled the warm block"
    );
    release.send(()).unwrap();
    assert!(warming.await.unwrap());
    assert!(cache.get(&lease, 36).await.is_some());
    drop(reopened);
    assert!(cache.get(&lease, 0).await.is_none());
    assert!(queue.tick(&settings()).await.unwrap());
    assert!(cache.get(&lease, 0).await.is_some());
    assert_eq!(queue.status().await.jobs[0].verified_bytes, BLOCK);
}

#[tokio::test]
async fn full_file_warm_bridges_a_nearby_hole_to_extend_contiguous_playback() {
    let t = Temp::new();
    let (vfs, item, cache, corpus, _server, _) =
        fixture_geometry(&t, false, 0, 32, 1024 * 1024, 32).await;
    let key = vfs.cache_key(&item).await.unwrap();
    let lease = cache.lease(key.clone()).unwrap();
    for block in [1, 3, 4] {
        let start = usize::try_from(block).unwrap() * BLOCK_BYTES;
        assert!(
            cache
                .put(
                    &lease,
                    block,
                    bytes::Bytes::copy_from_slice(&corpus.data[start..start + BLOCK_BYTES]),
                )
                .await
                .unwrap()
        );
    }
    let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    enqueue(&queue, &item).await;
    let mut reader = vfs
        .open(
            &Node::Item(item),
            Origin {
                delivery: Delivery::WebDav,
                client: "fixture-player".into(),
                player: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    reader.seek(SeekFrom::Start(BLOCK)).await.unwrap();
    reader.read_exact(&mut [0]).await.unwrap();

    assert!(queue.tick_window(&settings()).await.unwrap());
    let ranges = cache.coverage(&key).await.unwrap();
    assert_eq!(
        ranges.iter().map(|r| (r.start, r.end)).collect::<Vec<_>>(),
        [(BLOCK, 5 * BLOCK)]
    );
    assert_eq!(queue.status().await.charged_fill_bytes, BLOCK);
}

#[tokio::test]
async fn plex_reconciliation_keeps_playback_full_file_warms_in_the_same_scope() {
    let t = Temp::new();
    let (vfs, item, _, _, _, _) = fixture(&t, false).await;
    let key = vfs.cache_key(&item).await.unwrap();
    let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    let scope = "b".repeat(64);
    let enqueue = |ranges| Automatic {
        item: item.id,
        ranges,
        priority: 90,
        intent: Uuid::new_v4(),
        revision: key.revision(),
        scope: &scope,
    };
    let full = [Range {
        start: 0,
        end: key.size(),
    }];
    let partial = [Range {
        start: 0,
        end: BLOCK,
    }];
    let origin = PolicyOrigin {
        viewer_name: None,
        source_title: None,
        source_path: None,
        source: "playback".into(),
        server: "fixture-server".into(),
        viewer: "fixture-viewer".into(),
        observed_at: 0,
    };
    let playback = queue
        .enqueue_automatic_origin(enqueue(&full), origin.clone())
        .await
        .unwrap();
    let preview = queue
        .enqueue_automatic_origin(enqueue(&partial), origin)
        .await
        .unwrap();
    let speculative = queue.enqueue_automatic(enqueue(&full)).await.unwrap();

    queue
        .reconcile_automatic(Some(&scope), Some(&std::collections::HashSet::new()))
        .await
        .unwrap();
    let status = queue.status().await;
    let state = |id| status.jobs.iter().find(|job| job.id == id).unwrap().state;
    assert_eq!(state(playback.id), State::Queued);
    assert_eq!(state(preview.id), State::Cancelled);
    assert_eq!(state(speculative.id), State::Cancelled);

    queue
        .reconcile_automatic(Some(&"c".repeat(64)), None)
        .await
        .unwrap();
    let status = queue.status().await;
    assert_eq!(
        status
            .jobs
            .iter()
            .find(|job| job.id == playback.id)
            .unwrap()
            .state,
        State::Cancelled
    );
}

#[tokio::test]
async fn cache_recovery_holds_warming_without_provider_or_daily_allowance_consumption() {
    let t = Temp::new();
    let (vfs, item, cache, _corpus, server, client) = fixture(&t, false).await;
    let db = vfs.db().clone();
    drop(vfs);
    drop(cache);
    let cache = Cache::open(Settings {
        enabled: true,
        recovery_mode: true,
        min_file_mb: 0,
        metadata_path: t.0.join("metadata").to_string_lossy().into_owned(),
        folders: vec![FolderSettings {
            id: Uuid::from_u128(1),
            path: t.0.join("cache").to_string_lossy().into_owned(),
            min_free_bytes: 0,
            ..Default::default()
        }],
        ..Default::default()
    })
    .await
    .unwrap();
    let vfs = Arc::new(
        Vfs::new(
            db,
            client,
            Budget::new(8 * 1024 * 1024),
            0,
            "/unused-test-mount",
        )
        .with_native_cache(Some(cache)),
    );
    let q = Queue::load(vfs.db().clone(), vfs).await.unwrap();
    enqueue(&q, &item).await;
    assert!(!q.tick(&settings()).await.unwrap());
    let status = q.status().await;
    assert!(status.recovery_mode);
    assert_eq!(server.body_commands(), 0);
    assert_eq!(status.charged_fill_bytes, 0);
    assert_eq!(status.received_wire_bytes, 0);
    assert_eq!(status.reserved_wire_bytes, Some(0));
    assert_eq!(status.jobs[0].state, State::Queued);
}

#[tokio::test]
async fn actual_uncached_playback_ranges_become_durable_urgent_backfills_without_replaying_probes()
{
    use infinidysk_prefetch::Family;
    let t = Temp::new();
    let (vfs, item, cache, corpus, _server, _client) = fixture_sized(&t, false, 0, 96).await;
    let queue = Queue::load(vfs.db().clone(), vfs.clone()).await.unwrap();
    let mut held = Vec::new();
    while let Some(permit) = cache.playback_buffer().await {
        held.push(permit);
    }
    let origin = Origin {
        delivery: Delivery::WebDav,
        client: "fixture-player".into(),
        player: None,
    };
    let mut probe = vfs
        .open(&Node::Item(item.clone()), origin.clone())
        .await
        .unwrap()
        .unwrap();
    probe.seek(SeekFrom::Start(20 * 1024 * 1024)).await.unwrap();
    probe.read_exact(&mut [0; 64]).await.unwrap();
    drop(probe);
    assert_eq!(
        vfs.backfills().stats().0,
        0,
        "seek offsets do not qualify a probe"
    );
    let mut playback = vfs
        .open(&Node::Item(item.clone()), origin)
        .await
        .unwrap()
        .unwrap();
    let mut data = vec![0; 4 * infinidysk_native_cache::BLOCK_BYTES];
    playback.read_exact(&mut data).await.unwrap();
    drop(playback);
    assert_eq!(data, corpus.data[..data.len()]);
    assert_eq!(vfs.backfills().stats().0, 1);
    assert_eq!(
        cache.stats().await.unwrap().bytes,
        0,
        "buffer pressure left actual served bytes uncached"
    );
    drop(held);
    tokio::time::sleep(Duration::from_millis(2100)).await;
    queue
        .observe_backfills(&WarmSettings::default())
        .await
        .unwrap();
    assert!(queue.status().await.jobs.is_empty());
    let full = enqueue(&queue, &item).await;
    let context = infinidysk_prefetch::Attribution {
        playback: vec![infinidysk_prefetch::ReportedViewer {
            server: "fixture-server".into(),
            viewer: "fixture-viewer".into(),
            viewer_name: Some("Fixture viewer".into()),
            player: Some("Fixture player".into()),
            duration_ms: 60000,
            observed_at: infinidysk_db::now_ms(),
        }],
        ..Default::default()
    };
    queue
        .observe_backfills_attributed(
            &settings(),
            &[infinidysk_prefetch::BackfillAttribution {
                item: item.id.0,
                revision: vfs.cache_key(&item).await.unwrap().revision().into(),
                attribution: context.clone(),
            }],
        )
        .await
        .unwrap();
    let status = queue.status().await;
    let backfill = status
        .jobs
        .iter()
        .find(|j| j.family == Family::Backfill)
        .unwrap();
    let id = backfill.id;
    assert_eq!(backfill.attribution, context);
    assert_eq!(
        backfill.ranges,
        vec![Range {
            start: 0,
            end: 4 * BLOCK
        }]
    );
    assert_eq!(backfill.priority, 100);
    assert_eq!(status.pending_backfills, 0);
    drop(queue);
    let queue = Queue::load(vfs.db().clone(), vfs.clone()).await.unwrap();
    assert_eq!(
        queue
            .status()
            .await
            .jobs
            .iter()
            .find(|j| j.id == id)
            .unwrap()
            .attribution,
        context
    );
    queue.reconcile_automatic(None, None).await.unwrap();
    queue.observe_reads(&settings()).await.unwrap();
    assert!(queue.tick(&settings()).await.unwrap());
    queue.reconcile_cached_gaps().await.unwrap();
    let status = queue.status().await;
    assert_eq!(
        status
            .jobs
            .iter()
            .find(|j| j.id == id)
            .unwrap()
            .verified_bytes,
        0
    );
    assert_eq!(
        status
            .jobs
            .iter()
            .find(|j| j.id == full.id)
            .unwrap()
            .verified_bytes,
        BLOCK,
        "manual full-file warming owns the next turn"
    );
    let status = queue.status().await;
    assert_eq!(
        status.jobs.iter().find(|j| j.id == id).unwrap().ranges,
        vec![Range {
            start: BLOCK,
            end: 4 * BLOCK
        }],
        "reconciliation trims the gap before the scheduler can choose it"
    );
    queue.control(full.id, Operation::Pause).await.unwrap();
    assert!(queue.tick(&settings()).await.unwrap());
    let status = queue.status().await;
    assert_eq!(
        status
            .jobs
            .iter()
            .find(|j| j.id == id)
            .unwrap()
            .source_bytes,
        BLOCK,
        "a paused full-file job leaves the gap runnable"
    );
    queue.control(full.id, Operation::Resume).await.unwrap();
    queue
        .observe_backfills(&WarmSettings::default())
        .await
        .unwrap();
    let status = queue.status().await;
    assert_eq!(
        status.jobs.iter().find(|j| j.id == id).unwrap().state,
        State::Cancelled
    );
    assert_eq!(
        status.jobs.iter().find(|j| j.id == full.id).unwrap().state,
        State::Queued,
        "policy cleanup preserves manual work"
    );
}

#[tokio::test]
async fn admission_queues_only_ranges_missing_from_cache_and_pending_gap_fills() {
    let t = Temp::new();
    let (vfs, item, cache, corpus, _server, _) = fixture_sized(&t, false, 0, 192).await;
    let queue = Queue::load(vfs.db().clone(), vfs.clone()).await.unwrap();
    let key = vfs.cache_key(&item).await.unwrap();
    let lease = cache.lease(key).unwrap();

    let first_gap = Range {
        start: 4 * BLOCK,
        end: 8 * BLOCK,
    };
    let second_gap = Range {
        start: 9 * BLOCK,
        end: 10 * BLOCK,
    };
    let mut original = None;
    for (start, publish, expected) in [
        (0, 0..4, vec![]),
        (4, 0..0, vec![first_gap.clone()]),
        (6, 8..9, vec![first_gap.clone(), second_gap.clone()]),
        (6, 0..0, vec![first_gap, second_gap]),
    ] {
        let mut held = Vec::new();
        while let Some(permit) = cache.playback_buffer().await {
            held.push(permit);
        }
        let mut reader = vfs
            .open(
                &Node::Item(item.clone()),
                Origin {
                    delivery: Delivery::Fuse,
                    client: "fixture-player".into(),
                    player: None,
                },
            )
            .await
            .unwrap()
            .unwrap();
        reader.seek(SeekFrom::Start(start * BLOCK)).await.unwrap();
        reader
            .read_exact(&mut vec![0; 4 * BLOCK_BYTES])
            .await
            .unwrap();
        drop(reader);
        drop(held);
        assert!(vfs.backfills().stats().0 > 0);

        for block in publish {
            let start = block * BLOCK_BYTES;
            let bytes = bytes::Bytes::copy_from_slice(&corpus.data[start..start + BLOCK_BYTES]);
            assert!(cache.put(&lease, block as u64, bytes).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(2100)).await;
        queue.observe_backfills(&settings()).await.unwrap();
        let status = queue.status().await;
        assert_eq!(status.pending_backfills, 0);
        assert!(status.history.is_empty());
        assert_eq!(status.jobs.len(), usize::from(!expected.is_empty()));
        if let Some(job) = status.jobs.first() {
            assert_eq!(job.id, *original.get_or_insert(job.id));
            assert_eq!(job.ranges, expected);
        }
    }
}

#[tokio::test]
async fn covered_gap_retires_even_with_a_full_file_warm_queued() {
    let t = Temp::new();
    let (vfs, item, cache, corpus, server, _) = fixture_sized(&t, false, 0, 96).await;
    let queue = Queue::load(vfs.db().clone(), vfs.clone()).await.unwrap();
    let full = enqueue(&queue, &item).await;
    let mut held = Vec::new();
    while let Some(permit) = cache.playback_buffer().await {
        held.push(permit);
    }
    let mut playback = vfs
        .open(
            &Node::Item(item.clone()),
            Origin {
                delivery: Delivery::WebDav,
                client: "fixture-player".into(),
                player: None,
            },
        )
        .await
        .unwrap()
        .unwrap();
    let mut data = vec![0; 4 * infinidysk_native_cache::BLOCK_BYTES];
    playback.read_exact(&mut data).await.unwrap();
    drop(playback);
    drop(held);
    tokio::time::sleep(Duration::from_millis(2100)).await;
    queue.observe_backfills(&settings()).await.unwrap();

    let key = vfs.cache_key(&item).await.unwrap();
    let lease = cache.lease(key).unwrap();
    let (blocks, _) = corpus.data[..data.len()].as_chunks::<BLOCK_BYTES>();
    for (index, chunk) in blocks.iter().enumerate() {
        assert!(
            cache
                .put(&lease, index as u64, bytes::Bytes::copy_from_slice(chunk))
                .await
                .unwrap()
        );
    }
    drop(lease);
    let before = server.body_commands();
    queue.pause(true).await.unwrap();
    queue.reconcile_cached_gaps().await.unwrap();
    let paused = queue.status().await;
    let gap = paused
        .jobs
        .iter()
        .find(|job| job.family == infinidysk_prefetch::Family::Backfill)
        .unwrap();
    assert_eq!(gap.state, State::Queued);
    queue.pause(false).await.unwrap();
    queue.reconcile_cached_gaps().await.unwrap();

    let queue = Queue::load(vfs.db().clone(), vfs.clone()).await.unwrap();
    let status = queue.status().await;
    assert!(status.jobs.iter().all(|job| job.id != gap.id));
    assert!(status.history_available);
    assert!(status.history.iter().all(|event| event.job.id != gap.id));
    assert_eq!(
        status
            .jobs
            .iter()
            .find(|job| job.id == full.id)
            .unwrap()
            .state,
        State::Queued
    );
    assert_eq!(server.body_commands(), before);
}

#[tokio::test]
async fn backfill_admission_fences_changed_sources_and_keeps_hints_after_database_failure() {
    for changed_source in [true, false] {
        let t = Temp::new();
        let (vfs, item, cache, _corpus, _server, _client) = fixture_sized(&t, false, 0, 64).await;
        let queue = Queue::load(vfs.db().clone(), vfs.clone()).await.unwrap();
        let mut held = Vec::new();
        while let Some(permit) = cache.playback_buffer().await {
            held.push(permit);
        }
        let mut reader = vfs
            .open(
                &Node::Item(item.clone()),
                Origin {
                    delivery: Delivery::Fuse,
                    client: "fixture-player".into(),
                    player: None,
                },
            )
            .await
            .unwrap()
            .unwrap();
        reader
            .read_exact(&mut vec![0; 4 * infinidysk_native_cache::BLOCK_BYTES])
            .await
            .unwrap();
        drop(reader);
        drop(held);
        tokio::time::sleep(Duration::from_millis(2100)).await;
        assert_eq!(vfs.backfills().stats().0, 1);
        if changed_source {
            let raw = vfs
                .db()
                .blob(item.meta_blob.unwrap())
                .await
                .unwrap()
                .unwrap();
            let mut meta = blob::decode_meta(&raw).unwrap();
            if let FileMeta::Nzb(file) = &mut meta {
                file.segments.items[0].id = "replacement@test.invalid".into();
            }
            vfs.db()
                .update_blob(item.meta_blob.unwrap(), &blob::encode_meta(&meta).unwrap())
                .await
                .unwrap();
            queue.observe_backfills(&settings()).await.unwrap();
            assert!(queue.status().await.jobs.is_empty());
            assert_eq!(vfs.backfills().stats().0, 0);
        } else {
            vfs.db().close().await;
            assert!(queue.observe_backfills(&settings()).await.is_err());
            assert_eq!(
                vfs.backfills().stats().0,
                1,
                "failed durable admission cannot acknowledge a playback hint"
            );
        }
    }
}

/// POC: deterministic cold source, production-sized articles, 500 ms reply latency.
/// Both arms use identical providers, data, durable cache and policy.
#[tokio::test]
#[ignore = "bounded latency POC; run explicitly with --ignored --nocapture"]
async fn warming_window_throughput_poc() {
    for window in [false, true] {
        let t = Temp::new();
        let (vfs, item, cache, corpus, server, _) =
            fixture_geometry(&t, false, 2, 160, 716_800, 96).await;
        let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
            .await
            .unwrap();
        enqueue(&queue, &item).await;
        let start = std::time::Instant::now();
        loop {
            let progress = if window {
                queue.tick_window(&settings()).await
            } else {
                queue.tick(&settings()).await
            }
            .unwrap();
            assert!(progress);
            if queue.status().await.jobs[0].state == State::Complete {
                break;
            }
        }
        let seconds = start.elapsed().as_secs_f64();
        let mb_per_s = f64::from(u32::try_from(corpus.data.len()).unwrap()) / seconds / 1_000_000.0;
        assert!(
            cache
                .verify_complete(&vfs.cache_key(&item).await.unwrap())
                .await
                .unwrap()
                .unwrap()
        );
        println!(
            "warming_poc window={window} bytes={} seconds={seconds:.3} committed_mb_per_s={mb_per_s:.3} body_commands={}",
            corpus.data.len(),
            server.body_commands()
        );
        if window {
            assert!(
                mb_per_s >= 10.0,
                "POC must sustain at least 10 decimal MB/s"
            );
        }
    }
}

#[tokio::test]
async fn warming_window_stops_at_cached_blocks_and_reserves_only_cold_ranges() {
    let t = Temp::new();
    let (vfs, item, cache, corpus, server, _) = fixture_sized(&t, false, 0, 64).await;
    let key = vfs.cache_key(&item).await.unwrap();
    let lease = cache.lease(key.clone()).unwrap();
    assert!(
        cache
            .put(
                &lease,
                1,
                bytes::Bytes::copy_from_slice(&corpus.data[BLOCK_BYTES..2 * BLOCK_BYTES])
            )
            .await
            .unwrap()
    );
    let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    enqueue(&queue, &item).await;
    assert!(queue.tick_window(&settings()).await.unwrap());
    assert_eq!(queue.status().await.jobs[0].verified_bytes, BLOCK);
    assert_eq!(queue.status().await.charged_fill_bytes, BLOCK);
    let before = server.body_commands();
    assert!(queue.tick_window(&settings()).await.unwrap());
    assert_eq!(server.body_commands(), before);
    assert!(queue.tick_window(&settings()).await.unwrap());
    let status = queue.status().await;
    assert_eq!(status.jobs[0].state, State::Complete);
    assert_eq!(status.jobs[0].cached_bytes, BLOCK);
    assert_eq!(status.charged_fill_bytes, 3 * BLOCK);
}

#[tokio::test]
async fn warming_window_keeps_daily_source_allowance_and_disjoint_ranges_bounded() {
    let t = Temp::new();
    let (vfs, item, _, _, server, _) = fixture_sized(&t, false, 0, 96).await;
    let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    queue
        .enqueue(
            item.id,
            &[
                Range {
                    start: 0,
                    end: BLOCK,
                },
                Range {
                    start: 3 * BLOCK,
                    end: 4 * BLOCK,
                },
            ],
            50,
            Uuid::new_v4(),
        )
        .await
        .unwrap();
    let limited = WarmSettings {
        daily_fill_bytes: BLOCK,
        ..settings()
    };
    assert!(queue.tick_window(&limited).await.unwrap());
    assert_eq!(queue.status().await.jobs[0].verified_bytes, BLOCK);
    let before = server.body_commands();
    assert!(!queue.tick_window(&limited).await.unwrap());
    assert_eq!(server.body_commands(), before);
    assert!(queue.tick_window(&settings()).await.unwrap());
    assert_eq!(queue.status().await.jobs[0].state, State::Complete);
    assert_eq!(
        server.body_commands(),
        32,
        "unrequested gaps cannot be prefetched"
    );
}

#[tokio::test]
async fn warming_window_controls_interrupt_after_a_committed_block() {
    for operation in [Operation::Pause, Operation::Cancel] {
        let t = Temp::new();
        let (vfs, item, cache, _, _server, _) = fixture_sized(&t, false, 2, 64).await;
        let key = vfs.cache_key(&item).await.unwrap();
        let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
            .await
            .unwrap();
        let job = enqueue(&queue, &item).await;
        let running = {
            let queue = Arc::clone(&queue);
            tokio::spawn(async move { queue.tick_window(&settings()).await })
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while queue.status().await.jobs[0].verified_bytes < BLOCK {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        queue.control(job.id, operation).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let covered: u64 = cache
            .coverage(&key)
            .await
            .unwrap()
            .iter()
            .map(|r| r.end - r.start)
            .sum();
        assert_eq!(
            covered, BLOCK,
            "controls must not publish buffered future blocks"
        );
        assert_eq!(queue.status().await.jobs[0].verified_bytes, BLOCK);
    }
}

#[tokio::test]
async fn warming_window_revalidates_source_between_committed_blocks() {
    let t = Temp::new();
    let (vfs, item, cache, _, _server, _) = fixture_sized(&t, false, 2, 64).await;
    let key = vfs.cache_key(&item).await.unwrap();
    let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    enqueue(&queue, &item).await;
    let running = {
        let queue = Arc::clone(&queue);
        tokio::spawn(async move { queue.tick_window(&settings()).await })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while queue.status().await.jobs[0].verified_bytes < BLOCK {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let id = item.meta_blob.unwrap();
    let mut meta = blob::decode_meta(&vfs.db().blob(id).await.unwrap().unwrap()).unwrap();
    if let FileMeta::Nzb(n) = &mut meta {
        n.segments.items[0].id = "replacement@test.invalid".into();
    }
    vfs.db()
        .update_blob(id, &blob::encode_meta(&meta).unwrap())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(queue.status().await.jobs[0].state, State::Superseded);
    let covered: u64 = cache
        .coverage(&key)
        .await
        .unwrap()
        .iter()
        .map(|r| r.end - r.start)
        .sum();
    assert_eq!(
        covered, BLOCK,
        "a source change cannot publish the next buffered block"
    );
}

#[tokio::test]
async fn deep_warming_window_cancels_without_committing_inflight_articles() {
    let t = Temp::new();
    let (vfs, item, cache, corpus, server, _) =
        fixture_geometry(&t, false, 0, 96, 716_800, 96).await;
    for article in &corpus.articles {
        server.stall_article(&article.message_id, 1, Duration::from_secs(30));
    }
    let queue = Queue::load(vfs.db().clone(), Arc::clone(&vfs))
        .await
        .unwrap();
    let job = enqueue(&queue, &item).await;
    let running = {
        let queue = Arc::clone(&queue);
        tokio::spawn(async move { queue.tick_window(&settings()).await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while server.body_commands() < 32 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    queue.control(job.id, Operation::Cancel).await.unwrap();
    assert!(
        !tokio::time::timeout(Duration::from_secs(2), running)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    );
    assert_eq!(cache.stats().await.unwrap().bytes, 0);
    assert_eq!(queue.status().await.jobs[0].verified_bytes, 0);
}

#[path = "queue/publication.rs"]
mod publication;
