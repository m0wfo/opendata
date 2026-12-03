//! [Fjall](https://github.com/fjall-rs/fjall) implementation of the Storage trait.
//!
//! Fjall is an embedded LSM-tree key-value store that keeps its data in a local
//! directory. It maps onto the [`Storage`] abstraction as follows:
//!
//! - **Writes** become a single Fjall `WriteBatch`, so every `apply`/`put`/`merge`
//!   call is atomic. Writes are serialized by a per-database writer lock.
//! - **Merges**: Fjall has no merge operator, so merges are resolved at write
//!   time (read-modify-write under the writer lock), the same semantics as
//!   [`InMemoryStorage`](super::in_memory::InMemoryStorage). A batch sees its
//!   own earlier operations, so `[put a, merge a]` in one batch merges onto the
//!   put.
//! - **TTL**: every stored value is wrapped in a small envelope carrying an
//!   optional absolute expiry timestamp (ms since the Unix epoch). Reads hide
//!   expired records and a compaction filter physically removes them.
//! - **Sequence numbers** are derived from Fjall's batch sequence numbers
//!   (batch seqno + 1), which survive restarts, so [`WriteResult::seqnum`] is
//!   monotonic across reopen.
//! - **Durability**: a commit lands in Fjall's journal (OS buffers) and is
//!   visible immediately. The durable watermark advances when the journal is
//!   fsynced: on a background interval, on [`Storage::flush`], or on writes
//!   with [`WriteOptions::await_durable`].
//! - **Snapshots** map to Fjall's cross-keyspace MVCC snapshots.
//! - **Checkpoints** are not supported.
//!
//! Fjall's API is synchronous, so all calls that may touch disk run on
//! tokio's blocking pool. Scans fetch records in chunks to amortize the hop.
//!
//! Fjall holds an exclusive lock on its directory, so only one process can
//! open a database. Within a process, every [`FjallStorage`] and
//! [`FjallStorageReader`] opened on the same path shares one Fjall instance
//! (see [`FjallStorage::open`]).

use std::collections::{HashMap, VecDeque};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use fjall::compaction::filter::{
    CompactionFilter, CompactionFilterResult, Context, Factory, ItemAccessor, Verdict,
};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable, Snapshot};
use tokio::sync::watch;
use tracing::info;

use super::config::FjallStorageConfig;
use super::in_memory::compute_expire_ts;
use super::{
    MergeOperator, MergeRecordOp, PutRecordOp, RecordOp, Storage, StorageSnapshot, WriteOptions,
    WriteResult,
};
use crate::clock::{Clock, SystemClock};
use crate::{
    BytesRange, CheckpointInfo, Record, StorageError, StorageIterator, StorageRead, StorageResult,
};

/// Name of the single Fjall keyspace that holds all OpenData records.
const KEYSPACE_NAME: &str = "opendata";

/// Maximum number of records a scan pulls per trip to the blocking pool.
const SCAN_CHUNK_SIZE: usize = 256;

// ---------------------------------------------------------------------------
// Value envelope
// ---------------------------------------------------------------------------

/// Envelope tag: no expiry; the user value follows the tag byte.
const TAG_NO_EXPIRY: u8 = 0;
/// Envelope tag: an 8-byte big-endian `i64` expiry timestamp (ms since the
/// Unix epoch) follows the tag byte, then the user value.
const TAG_EXPIRES: u8 = 1;
const EXPIRES_HEADER_LEN: usize = 1 + 8;

fn encode_value(value: &[u8], expire_ts: Option<i64>) -> Bytes {
    match expire_ts {
        None => {
            let mut buf = BytesMut::with_capacity(1 + value.len());
            buf.put_u8(TAG_NO_EXPIRY);
            buf.put_slice(value);
            buf.freeze()
        }
        Some(ts) => {
            let mut buf = BytesMut::with_capacity(EXPIRES_HEADER_LEN + value.len());
            buf.put_u8(TAG_EXPIRES);
            buf.put_i64(ts);
            buf.put_slice(value);
            buf.freeze()
        }
    }
}

/// Reads the expiry timestamp from an encoded value without copying it.
fn decode_expire_ts(raw: &[u8]) -> StorageResult<Option<i64>> {
    match raw.first() {
        Some(&TAG_NO_EXPIRY) => Ok(None),
        Some(&TAG_EXPIRES) if raw.len() >= EXPIRES_HEADER_LEN => {
            let mut ts = [0u8; 8];
            ts.copy_from_slice(&raw[1..EXPIRES_HEADER_LEN]);
            Ok(Some(i64::from_be_bytes(ts)))
        }
        _ => Err(StorageError::Internal(format!(
            "corrupt Fjall value envelope ({} bytes)",
            raw.len()
        ))),
    }
}

/// Decodes an encoded value, returning `None` if it has expired at `now`.
fn decode_live_value(raw: Bytes, now: i64) -> StorageResult<Option<Bytes>> {
    match decode_expire_ts(&raw)? {
        None => Ok(Some(raw.slice(1..))),
        Some(ts) if is_expired(ts, now) => Ok(None),
        Some(_) => Ok(Some(raw.slice(EXPIRES_HEADER_LEN..))),
    }
}

fn is_expired(expire_ts: i64, now: i64) -> bool {
    now >= expire_ts
}

fn now_millis(clock: &dyn Clock) -> i64 {
    clock
        .now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn fjall_error(e: impl std::fmt::Display) -> StorageError {
    StorageError::Storage(format!("Fjall error: {e}"))
}

/// Runs a synchronous Fjall call on tokio's blocking pool.
async fn run_blocking<T, F>(f: F) -> StorageResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> StorageResult<T> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| StorageError::Internal(format!("Fjall blocking task failed: {e}")))?
}

// ---------------------------------------------------------------------------
// TTL compaction filter
// ---------------------------------------------------------------------------

/// Builds a [`TtlCompactionFilter`] per compaction run.
struct TtlCompactionFilterFactory {
    // `Factory` requires `RefUnwindSafe`; the clock is only read.
    clock: AssertUnwindSafe<Arc<dyn Clock>>,
}

impl Factory for TtlCompactionFilterFactory {
    fn name(&self) -> &str {
        "opendata-ttl"
    }

    fn make_filter(&self, _ctx: &Context) -> Box<dyn CompactionFilter> {
        Box::new(TtlCompactionFilter {
            now: now_millis(self.clock.as_ref()),
        })
    }
}

/// Drops records whose envelope expiry is at or before the compaction's start.
struct TtlCompactionFilter {
    now: i64,
}

impl CompactionFilter for TtlCompactionFilter {
    fn filter_item(&mut self, item: ItemAccessor<'_>, _ctx: &Context) -> CompactionFilterResult {
        let value = item.value()?;
        // A malformed envelope is kept rather than aborting compaction; reads
        // surface the corruption as an error.
        match decode_expire_ts(&value) {
            Ok(Some(ts)) if is_expired(ts, self.now) => Ok(Verdict::Remove),
            _ => Ok(Verdict::Keep),
        }
    }
}

// ---------------------------------------------------------------------------
// Shared database handle
// ---------------------------------------------------------------------------

/// Fjall instances open in this process, keyed by canonical path, so writers
/// and readers on the same directory share one instance (Fjall locks its
/// directory, so a second independent open would fail).
static OPEN_DATABASES: LazyLock<Mutex<HashMap<PathBuf, Weak<FjallShared>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// State shared by every handle on one Fjall database.
struct FjallShared {
    db: Database,
    keyspace: Keyspace,
    clock: Arc<dyn Clock>,
    /// Serializes writers so merges can read-modify-write atomically and so
    /// `Database::seqno` after a commit names that commit's batch.
    write_lock: Mutex<()>,
    /// Sequence number of the most recent committed batch.
    last_committed: AtomicU64,
    /// Highest sequence number known to be fsynced.
    durable_tx: watch::Sender<u64>,
    fsync_task: Mutex<Option<tokio::task::AbortHandle>>,
}

impl Drop for FjallShared {
    fn drop(&mut self) {
        if let Some(task) = self.fsync_task.lock().ok().and_then(|mut t| t.take()) {
            task.abort();
        }
    }
}

impl FjallShared {
    /// Opens (or reuses) the Fjall database described by `config`.
    ///
    /// Must be called from within a tokio runtime (the background fsync task
    /// is spawned on it).
    async fn open(
        config: &FjallStorageConfig,
        clock: Arc<dyn Clock>,
    ) -> StorageResult<Arc<FjallShared>> {
        let runtime = tokio::runtime::Handle::current();
        let config = config.clone();
        run_blocking(move || {
            std::fs::create_dir_all(&config.path).map_err(|e| {
                StorageError::Storage(format!(
                    "Failed to create Fjall directory {}: {e}",
                    config.path
                ))
            })?;
            let path = Path::new(&config.path).canonicalize().map_err(|e| {
                StorageError::Storage(format!(
                    "Failed to resolve Fjall directory {}: {e}",
                    config.path
                ))
            })?;

            let mut registry = OPEN_DATABASES
                .lock()
                .map_err(|e| StorageError::Internal(format!("Fjall registry poisoned: {e}")))?;
            registry.retain(|_, shared| shared.strong_count() > 0);
            if let Some(shared) = registry.get(&path).and_then(Weak::upgrade) {
                return Ok(shared);
            }

            info!("open fjall storage with config: {:?}", config);
            let shared = Arc::new(Self::open_uncached(&path, &config, clock)?);
            if config.fsync_interval_ms > 0 {
                let interval = Duration::from_millis(config.fsync_interval_ms);
                let task = runtime.spawn(fsync_loop(Arc::downgrade(&shared), interval));
                *shared.fsync_task.lock().expect("fresh mutex") = Some(task.abort_handle());
            }
            registry.insert(path, Arc::downgrade(&shared));
            Ok(shared)
        })
        .await
    }

    fn open_uncached(
        path: &Path,
        config: &FjallStorageConfig,
        clock: Arc<dyn Clock>,
    ) -> StorageResult<FjallShared> {
        let ttl_filter: Arc<dyn Factory> = Arc::new(TtlCompactionFilterFactory {
            clock: AssertUnwindSafe(clock.clone()),
        });
        let mut builder = Database::builder(path).with_compaction_filter_factories(Arc::new(
            move |keyspace: &str| (keyspace == KEYSPACE_NAME).then(|| ttl_filter.clone()),
        ));
        if let Some(bytes) = config.cache_size_bytes {
            builder = builder.cache_size(bytes);
        }
        let db = builder.open().map_err(|e| {
            StorageError::Storage(format!(
                "Failed to open Fjall database at {}: {e}",
                path.display()
            ))
        })?;
        let max_memtable_size = config.max_memtable_size_bytes;
        let keyspace = db
            .keyspace(KEYSPACE_NAME, || {
                let options = KeyspaceCreateOptions::default();
                match max_memtable_size {
                    Some(bytes) => options.max_memtable_size(bytes),
                    None => options,
                }
            })
            .map_err(fjall_error)?;

        // Everything recovered on open came from the on-disk journal or
        // tables, so it is all treated as durable.
        let recovered = Self::committed_seqno(&db);
        let (durable_tx, _) = watch::channel(recovered);
        Ok(FjallShared {
            db,
            keyspace,
            clock,
            write_lock: Mutex::new(()),
            last_committed: AtomicU64::new(recovered),
            durable_tx,
            fsync_task: Mutex::new(None),
        })
    }

    /// Storage sequence number of the latest committed batch.
    ///
    /// `Database::seqno` is the next Fjall sequence number to be handed out,
    /// i.e. the latest batch's Fjall seqno + 1. Reporting that (rather than the
    /// batch's own seqno) keeps every write strictly above the watermark the
    /// database opened with, even for a fresh database whose first batch gets
    /// Fjall seqno 0.
    fn committed_seqno(db: &Database) -> u64 {
        db.seqno()
    }

    fn now(&self) -> i64 {
        now_millis(self.clock.as_ref())
    }

    /// Reads the live (unexpired) value for `key`.
    fn get_live(&self, key: &[u8], now: i64) -> StorageResult<Option<Bytes>> {
        match self.keyspace.get(key).map_err(fjall_error)? {
            Some(raw) => decode_live_value(raw.into(), now),
            None => Ok(None),
        }
    }

    /// Raises the durable watermark to `seq` if it is higher.
    fn mark_durable(&self, seq: u64) {
        self.durable_tx.send_if_modified(|durable| {
            if seq > *durable {
                *durable = seq;
                true
            } else {
                false
            }
        });
    }

    /// Fsyncs the journal and advances the durable watermark to cover every
    /// batch committed before the call.
    fn sync(&self) -> StorageResult<()> {
        let seq = self.last_committed.load(Ordering::Acquire);
        self.db.persist(PersistMode::SyncAll).map_err(fjall_error)?;
        self.mark_durable(seq);
        Ok(())
    }

    /// Applies `ops` as one atomic Fjall batch.
    fn write(
        &self,
        ops: Vec<RecordOp>,
        merge_operator: Option<&dyn MergeOperator>,
        default_ttl_ms: Option<u64>,
        await_durable: bool,
    ) -> StorageResult<WriteResult> {
        if merge_operator.is_none() && ops.iter().any(|op| matches!(op, RecordOp::Merge(_))) {
            return Err(StorageError::Storage(
                "Merge operator not configured for this database".to_string(),
            ));
        }

        let _guard = self
            .write_lock
            .lock()
            .map_err(|e| StorageError::Internal(format!("Fjall write lock poisoned: {e}")))?;
        let now = self.now();
        let mut batch = self.db.batch();
        if await_durable {
            batch = batch.durability(Some(PersistMode::SyncAll));
        }

        // Live value of every key this batch has written so far (`None` means
        // deleted or already expired), so later merges see earlier operations.
        let mut written: HashMap<Bytes, Option<Bytes>> = HashMap::new();
        for op in ops {
            match op {
                RecordOp::Put(op) => {
                    let expire_ts = compute_expire_ts(now, op.options.ttl, default_ttl_ms);
                    let live = expire_ts.is_none_or(|ts| !is_expired(ts, now));
                    let Record { key, value } = op.record;
                    batch.insert(&self.keyspace, key.clone(), encode_value(&value, expire_ts));
                    written.insert(key, live.then_some(value));
                }
                RecordOp::Merge(op) => {
                    let merge_operator = merge_operator.expect("checked above");
                    let Record { key, value } = op.record;
                    let existing = match written.get(&key) {
                        Some(value) => value.clone(),
                        None => self.get_live(&key, now)?,
                    };
                    let merged = merge_operator.merge_batch(&key, existing, &[value]);
                    let expire_ts = compute_expire_ts(now, op.options.ttl, default_ttl_ms);
                    let live = expire_ts.is_none_or(|ts| !is_expired(ts, now));
                    batch.insert(
                        &self.keyspace,
                        key.clone(),
                        encode_value(&merged, expire_ts),
                    );
                    written.insert(key, live.then_some(merged));
                }
                RecordOp::Delete(key) => {
                    batch.remove(&self.keyspace, key.clone());
                    written.insert(key, None);
                }
            }
        }

        batch.commit().map_err(fjall_error)?;
        let seqnum = Self::committed_seqno(&self.db);
        self.last_committed.store(seqnum, Ordering::Release);
        if await_durable {
            // The journal was fsynced before the batch was applied, and it is
            // written sequentially, so every earlier batch is durable too.
            self.mark_durable(seqnum);
        }
        Ok(WriteResult { seqnum })
    }
}

/// Periodically fsyncs the journal while the database is open.
async fn fsync_loop(shared: Weak<FjallShared>, interval: Duration) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        let Some(shared) = shared.upgrade() else {
            break;
        };
        if shared.last_committed.load(Ordering::Acquire) <= *shared.durable_tx.borrow() {
            continue;
        }
        if let Err(e) = run_blocking(move || shared.sync()).await {
            tracing::warn!("background fjall fsync failed: {e}");
        }
    }
}

// ---------------------------------------------------------------------------
// Reads shared by storage, reader and snapshot
// ---------------------------------------------------------------------------

/// What a read is served from: the live database or a pinned snapshot.
#[derive(Clone)]
enum ReadSource {
    Live(Keyspace),
    Snapshot(Snapshot, Keyspace),
}

impl ReadSource {
    fn get(&self, key: &[u8]) -> StorageResult<Option<Bytes>> {
        let raw = match self {
            ReadSource::Live(keyspace) => keyspace.get(key),
            ReadSource::Snapshot(snapshot, keyspace) => snapshot.get(keyspace, key),
        }
        .map_err(fjall_error)?;
        Ok(raw.map(Bytes::from))
    }

    fn range(&self, range: BytesRange) -> fjall::Iter {
        match self {
            ReadSource::Live(keyspace) => keyspace.range(range),
            ReadSource::Snapshot(snapshot, keyspace) => snapshot.range(keyspace, range),
        }
    }
}

async fn read_get(
    source: ReadSource,
    clock: Arc<dyn Clock>,
    key: Bytes,
) -> StorageResult<Option<Record>> {
    run_blocking(move || {
        let now = now_millis(clock.as_ref());
        Ok(match source.get(&key)? {
            Some(raw) => decode_live_value(raw, now)?.map(|value| Record::new(key, value)),
            None => None,
        })
    })
    .await
}

fn read_scan(
    source: &ReadSource,
    clock: &dyn Clock,
    range: BytesRange,
) -> Box<dyn StorageIterator + Send + 'static> {
    Box::new(FjallIterator {
        // The Fjall iterator pins a snapshot, so the scan is consistent.
        inner: Some(source.range(range)),
        buffer: VecDeque::new(),
        now: now_millis(clock),
    })
}

/// Iterator over a Fjall range that fetches records in chunks on the
/// blocking pool, skipping expired records.
struct FjallIterator {
    /// `None` once the underlying iterator is exhausted.
    inner: Option<fjall::Iter>,
    buffer: VecDeque<Record>,
    /// Expiry is evaluated against the time the scan started.
    now: i64,
}

impl FjallIterator {
    fn fill(
        mut inner: fjall::Iter,
        now: i64,
    ) -> StorageResult<(Option<fjall::Iter>, VecDeque<Record>)> {
        let mut records = VecDeque::with_capacity(SCAN_CHUNK_SIZE);
        while records.len() < SCAN_CHUNK_SIZE {
            let Some(guard) = inner.next() else {
                return Ok((None, records));
            };
            let (key, raw) = guard.into_inner().map_err(fjall_error)?;
            if let Some(value) = decode_live_value(raw.into(), now)? {
                records.push_back(Record::new(key.into(), value));
            }
        }
        Ok((Some(inner), records))
    }
}

#[async_trait]
impl StorageIterator for FjallIterator {
    #[tracing::instrument(level = "trace", skip_all)]
    async fn next(&mut self) -> StorageResult<Option<Record>> {
        loop {
            if let Some(record) = self.buffer.pop_front() {
                return Ok(Some(record));
            }
            let Some(inner) = self.inner.take() else {
                return Ok(None);
            };
            let now = self.now;
            let (inner, records) = run_blocking(move || Self::fill(inner, now)).await?;
            self.inner = inner;
            self.buffer = records;
        }
    }
}

// ---------------------------------------------------------------------------
// Public storage types
// ---------------------------------------------------------------------------

/// Fjall-backed implementation of the [`Storage`] trait.
///
/// See the [module documentation](self) for how storage semantics map onto
/// Fjall.
pub struct FjallStorage {
    shared: Arc<FjallShared>,
    merge_operator: Option<Arc<dyn MergeOperator>>,
    default_ttl_ms: Option<u64>,
}

impl FjallStorage {
    /// Opens the Fjall database at `config.path`, creating it if needed.
    ///
    /// If this process already has the database open (through another
    /// `FjallStorage` or a [`FjallStorageReader`]), the existing instance is
    /// shared and its database-level settings (cache size, write buffer size,
    /// fsync interval) stay as they were first opened. `default_ttl_ms` and
    /// the merge operator are per-handle.
    pub async fn open(config: &FjallStorageConfig) -> StorageResult<Self> {
        Self::open_with_clock(config, Arc::new(SystemClock)).await
    }

    /// Like [`open`](Self::open), with a custom clock for TTL expiry. The clock
    /// only takes effect if this call is the one that opens the database.
    pub async fn open_with_clock(
        config: &FjallStorageConfig,
        clock: Arc<dyn Clock>,
    ) -> StorageResult<Self> {
        Ok(Self {
            shared: FjallShared::open(config, clock).await?,
            merge_operator: None,
            default_ttl_ms: config.default_ttl_ms,
        })
    }

    /// Sets the merge operator used by `merge` and `RecordOp::Merge`.
    pub fn with_merge_operator(mut self, operator: Arc<dyn MergeOperator>) -> Self {
        self.merge_operator = Some(operator);
        self
    }

    async fn write(&self, ops: Vec<RecordOp>, options: WriteOptions) -> StorageResult<WriteResult> {
        let shared = self.shared.clone();
        let merge_operator = self.merge_operator.clone();
        let default_ttl_ms = self.default_ttl_ms;
        run_blocking(move || {
            shared.write(
                ops,
                merge_operator.as_deref(),
                default_ttl_ms,
                options.await_durable,
            )
        })
        .await
    }
}

#[async_trait]
impl StorageRead for FjallStorage {
    #[tracing::instrument(level = "trace", skip_all)]
    async fn get(&self, key: Bytes) -> StorageResult<Option<Record>> {
        let source = ReadSource::Live(self.shared.keyspace.clone());
        read_get(source, self.shared.clock.clone(), key).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn scan_iter(
        &self,
        range: BytesRange,
    ) -> StorageResult<Box<dyn StorageIterator + Send + 'static>> {
        let source = ReadSource::Live(self.shared.keyspace.clone());
        Ok(read_scan(&source, self.shared.clock.as_ref(), range))
    }

    /// Fsyncs the journal. The database itself is released once every handle
    /// sharing it has been dropped.
    async fn close(&self) -> StorageResult<()> {
        let shared = self.shared.clone();
        run_blocking(move || shared.sync()).await
    }
}

#[async_trait]
impl Storage for FjallStorage {
    async fn apply_with_options(
        &self,
        ops: Vec<RecordOp>,
        options: WriteOptions,
    ) -> StorageResult<WriteResult> {
        self.write(ops, options).await
    }

    async fn put_with_options(
        &self,
        records: Vec<PutRecordOp>,
        options: WriteOptions,
    ) -> StorageResult<WriteResult> {
        self.write(records.into_iter().map(RecordOp::Put).collect(), options)
            .await
    }

    async fn merge_with_options(
        &self,
        records: Vec<MergeRecordOp>,
        options: WriteOptions,
    ) -> StorageResult<WriteResult> {
        self.write(records.into_iter().map(RecordOp::Merge).collect(), options)
            .await
    }

    async fn snapshot(&self) -> StorageResult<Arc<dyn StorageSnapshot>> {
        Ok(Arc::new(FjallStorageSnapshot {
            source: ReadSource::Snapshot(self.shared.db.snapshot(), self.shared.keyspace.clone()),
            clock: self.shared.clock.clone(),
        }))
    }

    async fn flush(&self) -> StorageResult<()> {
        let shared = self.shared.clone();
        run_blocking(move || shared.sync()).await
    }

    fn subscribe_durable(&self) -> watch::Receiver<u64> {
        self.shared.durable_tx.subscribe()
    }

    async fn create_checkpoint(&self) -> StorageResult<CheckpointInfo> {
        Err(StorageError::Storage(
            "Checkpoints are not supported by the Fjall storage backend".to_string(),
        ))
    }
}

/// Point-in-time snapshot of a Fjall database.
pub struct FjallStorageSnapshot {
    source: ReadSource,
    clock: Arc<dyn Clock>,
}

#[async_trait]
impl StorageRead for FjallStorageSnapshot {
    #[tracing::instrument(level = "trace", skip_all)]
    async fn get(&self, key: Bytes) -> StorageResult<Option<Record>> {
        read_get(self.source.clone(), self.clock.clone(), key).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn scan_iter(
        &self,
        range: BytesRange,
    ) -> StorageResult<Box<dyn StorageIterator + Send + 'static>> {
        Ok(read_scan(&self.source, self.clock.as_ref(), range))
    }
}

#[async_trait]
impl StorageSnapshot for FjallStorageSnapshot {}

/// Read-only handle on a Fjall database.
///
/// Fjall locks its directory, so a reader can only be opened in the process
/// that owns the database. It shares the writer's instance (if one is open)
/// and sees every committed write, not only durable ones.
pub struct FjallStorageReader {
    shared: Arc<FjallShared>,
}

impl FjallStorageReader {
    /// Opens a reader on the Fjall database at `config.path`. See
    /// [`FjallStorage::open`] for how instances are shared.
    pub async fn open(config: &FjallStorageConfig) -> StorageResult<Self> {
        Ok(Self {
            shared: FjallShared::open(config, Arc::new(SystemClock)).await?,
        })
    }
}

#[async_trait]
impl StorageRead for FjallStorageReader {
    #[tracing::instrument(level = "trace", skip_all)]
    async fn get(&self, key: Bytes) -> StorageResult<Option<Record>> {
        let source = ReadSource::Live(self.shared.keyspace.clone());
        read_get(source, self.shared.clock.clone(), key).await
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn scan_iter(
        &self,
        range: BytesRange,
    ) -> StorageResult<Box<dyn StorageIterator + Send + 'static>> {
        let source = ReadSource::Live(self.shared.keyspace.clone());
        Ok(read_scan(&source, self.shared.clock.as_ref(), range))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Ttl;
    use crate::clock::MockClock;
    use crate::storage::{MergeOptions, PutOptions};
    use tempfile::TempDir;

    /// Concatenates operands onto the existing value.
    struct ConcatMergeOperator;

    impl MergeOperator for ConcatMergeOperator {
        fn merge_batch(
            &self,
            _key: &Bytes,
            existing_value: Option<Bytes>,
            operands: &[Bytes],
        ) -> Bytes {
            let mut result = existing_value.unwrap_or_default().to_vec();
            for operand in operands {
                result.extend_from_slice(operand);
            }
            Bytes::from(result)
        }
    }

    fn config(dir: &TempDir) -> FjallStorageConfig {
        FjallStorageConfig {
            path: dir.path().join("db").to_string_lossy().into_owned(),
            // Tests drive durability explicitly unless they opt in.
            fsync_interval_ms: 0,
            ..FjallStorageConfig::default()
        }
    }

    fn record(key: &str, value: &str) -> Record {
        Record::new(Bytes::from(key.to_owned()), Bytes::from(value.to_owned()))
    }

    async fn get_value(storage: &dyn StorageRead, key: &str) -> Option<Bytes> {
        storage
            .get(Bytes::from(key.to_owned()))
            .await
            .unwrap()
            .map(|r| r.value)
    }

    async fn scan_all(storage: &dyn StorageRead) -> Vec<(Bytes, Bytes)> {
        storage
            .scan(BytesRange::unbounded())
            .await
            .unwrap()
            .into_iter()
            .map(|r| (r.key, r.value))
            .collect()
    }

    #[test]
    fn should_round_trip_value_envelope() {
        // given
        let value = b"hello";

        // when
        let no_expiry = encode_value(value, None);
        let expiring = encode_value(value, Some(1_000));

        // then
        assert_eq!(decode_expire_ts(&no_expiry).unwrap(), None);
        assert_eq!(decode_expire_ts(&expiring).unwrap(), Some(1_000));
        assert_eq!(
            decode_live_value(no_expiry, i64::MAX).unwrap(),
            Some(Bytes::from_static(value))
        );
        assert_eq!(
            decode_live_value(expiring.clone(), 999).unwrap(),
            Some(Bytes::from_static(value))
        );
        assert_eq!(decode_live_value(expiring, 1_000).unwrap(), None);
    }

    #[test]
    fn should_reject_corrupt_value_envelope() {
        // given
        let truncated = Bytes::from_static(&[TAG_EXPIRES, 0, 0]);
        let unknown_tag = Bytes::from_static(&[42, 1, 2]);

        // when/then
        assert!(decode_live_value(truncated, 0).is_err());
        assert!(decode_live_value(unknown_tag, 0).is_err());
        assert!(decode_live_value(Bytes::new(), 0).is_err());
    }

    #[tokio::test]
    async fn should_put_get_and_delete_records() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();

        // when
        storage
            .put(vec![record("a", "1").into(), record("b", "2").into()])
            .await
            .unwrap();
        storage
            .apply(vec![RecordOp::Delete(Bytes::from("a"))])
            .await
            .unwrap();

        // then
        assert_eq!(get_value(&storage, "a").await, None);
        assert_eq!(get_value(&storage, "b").await, Some(Bytes::from("2")));
        assert_eq!(get_value(&storage, "c").await, None);
    }

    #[tokio::test]
    async fn should_scan_range_in_key_order_across_chunks() {
        // given - more records than one scan chunk
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();
        let count = SCAN_CHUNK_SIZE * 2 + 7;
        let records: Vec<PutRecordOp> = (0..count)
            .rev()
            .map(|i| record(&format!("key{i:05}"), &i.to_string()).into())
            .collect();
        storage.put(records).await.unwrap();

        // when
        let all = scan_all(&storage).await;
        let bounded = storage
            .scan(BytesRange::new(
                std::ops::Bound::Included(Bytes::from("key00010")),
                std::ops::Bound::Excluded(Bytes::from("key00020")),
            ))
            .await
            .unwrap();

        // then
        assert_eq!(all.len(), count);
        assert!(all.windows(2).all(|w| w[0].0 < w[1].0));
        assert_eq!(bounded.len(), 10);
        assert_eq!(bounded[0].key, Bytes::from("key00010"));
        assert_eq!(bounded[9].key, Bytes::from("key00019"));
    }

    #[tokio::test]
    async fn should_scan_prefix_with_subrange() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();
        storage
            .put(vec![
                record("p/1", "a").into(),
                record("p/2", "b").into(),
                record("p/3", "c").into(),
                record("q/1", "d").into(),
            ])
            .await
            .unwrap();

        // when
        let mut iter = storage
            .scan_prefix_iter(
                Bytes::from("p/"),
                BytesRange::new(
                    std::ops::Bound::Included(Bytes::from("2")),
                    std::ops::Bound::Unbounded,
                ),
                None,
            )
            .await
            .unwrap();
        let mut keys = Vec::new();
        while let Some(r) = iter.next().await.unwrap() {
            keys.push(r.key);
        }

        // then
        assert_eq!(keys, vec![Bytes::from("p/2"), Bytes::from("p/3")]);
    }

    #[tokio::test]
    async fn should_merge_onto_existing_value() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir))
            .await
            .unwrap()
            .with_merge_operator(Arc::new(ConcatMergeOperator));
        storage.put(vec![record("k", "a").into()]).await.unwrap();

        // when
        storage.merge(vec![record("k", "b").into()]).await.unwrap();
        storage
            .merge(vec![record("k", "c").into(), record("new", "x").into()])
            .await
            .unwrap();

        // then
        assert_eq!(get_value(&storage, "k").await, Some(Bytes::from("abc")));
        assert_eq!(get_value(&storage, "new").await, Some(Bytes::from("x")));
    }

    #[tokio::test]
    async fn should_apply_mixed_batch_in_order() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir))
            .await
            .unwrap()
            .with_merge_operator(Arc::new(ConcatMergeOperator));
        storage.put(vec![record("d", "old").into()]).await.unwrap();

        // when - later ops in the batch see earlier ones
        storage
            .apply(vec![
                RecordOp::Put(record("k", "a").into()),
                RecordOp::Merge(record("k", "b").into()),
                RecordOp::Merge(record("k", "c").into()),
                RecordOp::Delete(Bytes::from("d")),
                RecordOp::Merge(record("d", "fresh").into()),
            ])
            .await
            .unwrap();

        // then
        assert_eq!(get_value(&storage, "k").await, Some(Bytes::from("abc")));
        assert_eq!(get_value(&storage, "d").await, Some(Bytes::from("fresh")));
    }

    #[tokio::test]
    async fn should_reject_merge_without_operator_and_write_nothing() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();

        // when
        let result = storage
            .apply(vec![
                RecordOp::Put(record("a", "1").into()),
                RecordOp::Merge(record("b", "2").into()),
            ])
            .await;

        // then
        assert!(matches!(result, Err(StorageError::Storage(_))));
        assert_eq!(get_value(&storage, "a").await, None);
    }

    #[tokio::test]
    async fn should_assign_increasing_seqnums_that_survive_reopen() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();

        // when
        let first = storage.put(vec![record("a", "1").into()]).await.unwrap();
        let second = storage.put(vec![record("b", "2").into()]).await.unwrap();
        storage.close().await.unwrap();
        drop(storage);
        let reopened = FjallStorage::open(&config(&dir)).await.unwrap();
        let third = reopened.put(vec![record("c", "3").into()]).await.unwrap();

        // then
        assert!(first.seqnum < second.seqnum);
        assert!(second.seqnum < third.seqnum);
        assert_eq!(*reopened.subscribe_durable().borrow(), second.seqnum);
    }

    #[tokio::test]
    async fn should_persist_data_across_reopen() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();
        storage
            .put(vec![record("a", "1").into(), record("b", "2").into()])
            .await
            .unwrap();
        storage.close().await.unwrap();
        drop(storage);

        // when
        let reopened = FjallStorage::open(&config(&dir)).await.unwrap();

        // then
        assert_eq!(
            scan_all(&reopened).await,
            vec![
                (Bytes::from("a"), Bytes::from("1")),
                (Bytes::from("b"), Bytes::from("2")),
            ]
        );
    }

    #[tokio::test]
    async fn should_isolate_snapshot_from_later_writes() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();
        storage.put(vec![record("a", "1").into()]).await.unwrap();
        let snapshot = storage.snapshot().await.unwrap();

        // when
        storage
            .put(vec![record("a", "2").into(), record("b", "3").into()])
            .await
            .unwrap();

        // then
        assert_eq!(get_value(&*snapshot, "a").await, Some(Bytes::from("1")));
        assert_eq!(get_value(&*snapshot, "b").await, None);
        assert_eq!(scan_all(&*snapshot).await.len(), 1);
        assert_eq!(get_value(&storage, "a").await, Some(Bytes::from("2")));
    }

    #[tokio::test]
    async fn should_hide_records_after_ttl_expires() {
        // given - a 30s default TTL and a controllable clock
        let dir = TempDir::new().unwrap();
        let clock = Arc::new(MockClock::with_time(UNIX_EPOCH));
        let config = FjallStorageConfig {
            default_ttl_ms: Some(30_000),
            ..config(&dir)
        };
        let storage = FjallStorage::open_with_clock(&config, clock.clone())
            .await
            .unwrap();
        storage
            .put(vec![
                PutRecordOp::new_with_options(
                    record("k1", "v1"),
                    PutOptions {
                        ttl: Ttl::ExpireAfter(20_000),
                    },
                ),
                PutRecordOp::new_with_options(record("k2", "v2"), PutOptions { ttl: Ttl::Default }),
                PutRecordOp::new_with_options(
                    record("k3", "v3"),
                    PutOptions { ttl: Ttl::NoExpiry },
                ),
                PutRecordOp::new_with_options(
                    record("k4", "v4"),
                    PutOptions {
                        ttl: Ttl::ExpireAt(10_000),
                    },
                ),
            ])
            .await
            .unwrap();
        assert_eq!(scan_all(&storage).await.len(), 4);

        // when/then - k4 expires at 10s
        clock.advance(Duration::from_secs(10));
        assert_eq!(get_value(&storage, "k4").await, None);
        assert_eq!(scan_all(&storage).await.len(), 3);

        // when/then - k1 expires at 20s
        clock.advance(Duration::from_secs(10));
        assert_eq!(get_value(&storage, "k1").await, None);

        // when/then - k2 expires at 30s via the default TTL; k3 never expires
        clock.advance(Duration::from_secs(10));
        assert_eq!(get_value(&storage, "k2").await, None);
        assert_eq!(
            scan_all(&storage).await,
            vec![(Bytes::from("k3"), Bytes::from("v3"))]
        );
    }

    #[tokio::test]
    async fn should_merge_onto_nothing_when_existing_value_expired() {
        // given
        let dir = TempDir::new().unwrap();
        let clock = Arc::new(MockClock::with_time(UNIX_EPOCH));
        let storage = FjallStorage::open_with_clock(&config(&dir), clock.clone())
            .await
            .unwrap()
            .with_merge_operator(Arc::new(ConcatMergeOperator));
        storage
            .merge(vec![MergeRecordOp::new_with_ttl(
                record("k", "old"),
                MergeOptions {
                    ttl: Ttl::ExpireAfter(1_000),
                },
            )])
            .await
            .unwrap();

        // when
        clock.advance(Duration::from_secs(2));
        storage
            .merge(vec![record("k", "new").into()])
            .await
            .unwrap();

        // then
        assert_eq!(get_value(&storage, "k").await, Some(Bytes::from("new")));
    }

    #[tokio::test]
    async fn should_remove_expired_records_during_compaction() {
        // given
        let dir = TempDir::new().unwrap();
        let clock = Arc::new(MockClock::with_time(UNIX_EPOCH));
        let storage = FjallStorage::open_with_clock(&config(&dir), clock.clone())
            .await
            .unwrap();
        storage
            .put(vec![
                PutRecordOp::new_with_options(
                    record("expiring", "v"),
                    PutOptions {
                        ttl: Ttl::ExpireAfter(1_000),
                    },
                ),
                record("kept", "v").into(),
            ])
            .await
            .unwrap();

        // when
        clock.advance(Duration::from_secs(2));
        let keyspace = storage.shared.keyspace.clone();
        tokio::task::spawn_blocking(move || {
            keyspace.rotate_memtable_and_wait().unwrap();
            keyspace.major_compact().unwrap();
        })
        .await
        .unwrap();

        // then - the raw entry is gone, not just hidden
        let keyspace = &storage.shared.keyspace;
        assert!(keyspace.get("expiring").unwrap().is_none());
        assert!(keyspace.get("kept").unwrap().is_some());
    }

    #[tokio::test]
    async fn should_report_first_write_above_initial_durable_watermark() {
        // given - a fresh database with background fsync disabled
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();
        let initial = *storage.subscribe_durable().borrow();

        // when
        let write = storage.put(vec![record("a", "1").into()]).await.unwrap();

        // then - the unsynced write is not covered by the watermark
        assert!(write.seqnum > initial);
    }

    #[tokio::test]
    async fn should_advance_durable_watermark_on_flush() {
        // given - background fsync disabled
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();
        let rx = storage.subscribe_durable();
        let initial = *rx.borrow();

        // when
        let write = storage.put(vec![record("a", "1").into()]).await.unwrap();

        // then - committed but not yet durable
        assert_eq!(*rx.borrow(), initial);

        // when
        storage.flush().await.unwrap();

        // then
        assert_eq!(*rx.borrow(), write.seqnum);
    }

    #[tokio::test]
    async fn should_advance_durable_watermark_on_await_durable_write() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();
        let rx = storage.subscribe_durable();

        // when
        let write = storage
            .put_with_options(
                vec![record("a", "1").into()],
                WriteOptions {
                    await_durable: true,
                },
            )
            .await
            .unwrap();

        // then
        assert_eq!(*rx.borrow(), write.seqnum);
    }

    #[tokio::test]
    async fn should_advance_durable_watermark_in_background() {
        // given
        let dir = TempDir::new().unwrap();
        let config = FjallStorageConfig {
            fsync_interval_ms: 10,
            ..config(&dir)
        };
        let storage = FjallStorage::open(&config).await.unwrap();
        let mut rx = storage.subscribe_durable();

        // when
        let write = storage.put(vec![record("a", "1").into()]).await.unwrap();

        // then
        tokio::time::timeout(
            Duration::from_secs(5),
            rx.wait_for(|durable| *durable >= write.seqnum),
        )
        .await
        .expect("durable watermark should advance")
        .unwrap();
    }

    #[tokio::test]
    async fn should_share_database_with_in_process_reader() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();
        let reader = FjallStorageReader::open(&config(&dir)).await.unwrap();

        // when
        storage.put(vec![record("a", "1").into()]).await.unwrap();

        // then
        assert_eq!(get_value(&reader, "a").await, Some(Bytes::from("1")));
        assert_eq!(scan_all(&reader).await.len(), 1);
    }

    #[tokio::test]
    async fn should_reject_checkpoints() {
        // given
        let dir = TempDir::new().unwrap();
        let storage = FjallStorage::open(&config(&dir)).await.unwrap();

        // when
        let result = storage.create_checkpoint().await;

        // then
        assert!(matches!(result, Err(StorageError::Storage(_))));
    }

    #[test]
    fn should_measure_time_from_unix_epoch() {
        // given
        let clock = MockClock::with_time(UNIX_EPOCH + Duration::from_millis(1_234));

        // when/then
        assert_eq!(now_millis(&clock), 1_234);
        assert!(now_millis(&SystemClock) > 0);
    }
}
