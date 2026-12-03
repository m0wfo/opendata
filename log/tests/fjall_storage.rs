//! End-to-end tests running the log on the Fjall storage backend.

use std::time::Duration;

use bytes::Bytes;
use common::{FjallStorageConfig, StorageConfig};
use log::{Config, LogDb, LogDbReader, LogRead, ReaderConfig, Record};
use tempfile::TempDir;

fn fjall_storage_config(dir: &TempDir) -> StorageConfig {
    StorageConfig::Fjall(FjallStorageConfig {
        path: dir.path().join("log-data").to_string_lossy().into_owned(),
        fsync_interval_ms: 10,
        ..FjallStorageConfig::default()
    })
}

fn records(key: &Bytes, values: &[&str]) -> Vec<Record> {
    values
        .iter()
        .map(|value| Record {
            key: key.clone(),
            value: Bytes::from(value.to_string()),
        })
        .collect()
}

async fn scan_values(log: &(impl LogRead + Sync), key: &Bytes) -> Vec<(u64, Bytes)> {
    let mut iter = log.scan(key.clone(), ..).await.expect("scan");
    let mut entries = Vec::new();
    while let Some(entry) = iter.next().await.expect("next") {
        entries.push((entry.sequence, entry.value));
    }
    entries
}

#[tokio::test]
async fn should_append_and_scan_on_fjall() {
    // given
    let dir = TempDir::new().unwrap();
    let log = LogDb::open(Config {
        storage: fjall_storage_config(&dir),
        ..Default::default()
    })
    .await
    .expect("open log");
    let key = Bytes::from("orders");

    // when
    log.try_append(records(&key, &["a", "b"]))
        .await
        .expect("append");
    log.try_append(records(&key, &["c"])).await.expect("append");
    log.flush().await.expect("flush");

    // then
    assert_eq!(
        scan_values(&log, &key).await,
        vec![
            (0, Bytes::from("a")),
            (1, Bytes::from("b")),
            (2, Bytes::from("c")),
        ]
    );
    log.close().await.expect("close");
}

#[tokio::test]
async fn should_recover_log_after_reopen_on_fjall() {
    // given
    let dir = TempDir::new().unwrap();
    let config = Config {
        storage: fjall_storage_config(&dir),
        ..Default::default()
    };
    let key = Bytes::from("events");
    let log = LogDb::open(config.clone()).await.expect("open log");
    log.try_append(records(&key, &["a", "b"]))
        .await
        .expect("append");
    log.flush().await.expect("flush");
    log.close().await.expect("close");

    // when
    let reopened = LogDb::open(config).await.expect("reopen log");
    reopened
        .try_append(records(&key, &["c"]))
        .await
        .expect("append");
    reopened.flush().await.expect("flush");

    // then - data survives, and sequences stay monotonic (the allocator skips
    // to a fresh block on reopen, so a gap is expected)
    let entries = scan_values(&reopened, &key).await;
    let values: Vec<Bytes> = entries.iter().map(|(_, v)| v.clone()).collect();
    assert_eq!(
        values,
        vec![Bytes::from("a"), Bytes::from("b"), Bytes::from("c")]
    );
    assert_eq!(entries[0].0, 0);
    assert_eq!(entries[1].0, 1);
    assert!(entries[2].0 > entries[1].0);
    reopened.close().await.expect("close");
}

#[tokio::test]
async fn should_serve_in_process_reader_on_fjall() {
    // given
    let dir = TempDir::new().unwrap();
    let storage = fjall_storage_config(&dir);
    let writer = LogDb::open(Config {
        storage: storage.clone(),
        ..Default::default()
    })
    .await
    .expect("open log");
    let key = Bytes::from("clicks");
    writer
        .try_append(records(&key, &["x", "y"]))
        .await
        .expect("append");
    writer.flush().await.expect("flush");

    // when
    let reader = LogDbReader::open(ReaderConfig {
        storage,
        refresh_interval: Duration::from_millis(20),
    })
    .await
    .expect("open reader");
    tokio::time::sleep(Duration::from_millis(100)).await;

    // then
    assert_eq!(
        scan_values(&reader, &key).await,
        vec![(0, Bytes::from("x")), (1, Bytes::from("y"))]
    );
    reader.close().await;
    writer.close().await.expect("close");
}

#[tokio::test]
async fn should_advance_durable_sequence_on_fjall() {
    // given
    let dir = TempDir::new().unwrap();
    let log = LogDb::open(Config {
        storage: fjall_storage_config(&dir),
        ..Default::default()
    })
    .await
    .expect("open log");
    let mut durable = log.subscribe_durable();
    let key = Bytes::from("k");

    // when - no explicit flush; the background fsync advances durability
    log.try_append(records(&key, &["a", "b", "c"]))
        .await
        .expect("append");

    // then
    tokio::time::timeout(Duration::from_secs(5), durable.wait_for(|seq| *seq >= 3))
        .await
        .expect("durable sequence should advance")
        .expect("durable channel open");
    log.close().await.expect("close");
}
