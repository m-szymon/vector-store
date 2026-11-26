/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

mod memory_directory;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::btree_map;
use std::mem;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::anyhow;
use tantivy::Directory;
use tantivy::IndexWriter;
use tantivy::Opstamp;
use tantivy::ReloadPolicy;
use tantivy::Searcher;
use tantivy::TantivyDocument;
use tantivy::directory::WatchCallback;
use tantivy::directory::WatchHandle;
use tantivy::index::SegmentId;
use tantivy::index::SegmentMeta;
use tantivy::indexer::IndexWriterOptions;
use tantivy::indexer::MergePolicy;
use tantivy::indexer::UserOperation;
use tantivy::schema::FAST;
use tantivy::schema::INDEXED;
use tantivy::schema::Schema;
use tantivy::schema::TextOptions;
use tantivy::tokenizer::TextAnalyzer;
use tokio::sync::Notify;
use tokio::sync::Semaphore;
use tokio::sync::SemaphorePermit;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tracing::error;

use crate::AsyncInProgress;
use crate::IndexKey;
use crate::memory::Allocate;
use crate::memory::Memory;
use crate::memory::MemoryExt;
use crate::perf;
use crate::table::IndexId;
use crate::table::PrimaryId;
use crate::table::TableSearch;
use crate::worker::Worker;
use crate::worker::WorkerExt;

pub(crate) const COMMIT_INTERVAL: Duration = Duration::from_secs(1);
pub(crate) const MAX_UNCOMMITTED_THRESHOLD: usize = 10_000;

#[cfg(test)]
const TEST_INDEXING_THREADS: usize = 256;

/// Indexing threads shared by the writers of all the indexes, one per worker.
/// A writer holds at least one while it lives, so they cap the writers alive at once.
struct IndexingThreads {
    pool: Semaphore,
    size: usize,
    // The write sessions waiting for the first thread of a writer.
    waiting: AtomicUsize,
    // The write sessions alive, each waiting for a writer or holding one.
    sessions: AtomicUsize,
    // Tells the sessions that keep a writer with nothing to write that another now waits.
    wanted: Notify,
    // Every writer takes one thread, whatever its share: in a test, what a commit's segments
    // look like depends on how many wrote them.
    single: bool,
}

fn indexing_threads() -> &'static IndexingThreads {
    static THREADS: OnceLock<IndexingThreads> = OnceLock::new();
    THREADS.get_or_init(|| {
        // The tests of the process share the budget, and the first of them to write would
        // size it: a runtime of one thread would leave one indexing thread to all of them.
        #[cfg(test)]
        let size = TEST_INDEXING_THREADS;
        #[cfg(not(test))]
        let size = perf::num_workers().into();
        IndexingThreads {
            pool: Semaphore::new(size),
            size,
            waiting: AtomicUsize::new(0),
            sessions: AtomicUsize::new(0),
            wanted: Notify::new(),
            single: cfg!(test),
        }
    })
}

/// Counts a write session until dropped.
struct Counted<'a>(&'a AtomicUsize);

impl<'a> Counted<'a> {
    fn new(sessions: &'a AtomicUsize) -> Self {
        sessions.fetch_add(1, Ordering::Relaxed);
        Self(sessions)
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl IndexingThreads {
    /// Counts a write session among those sharing the threads.
    fn register(&self) -> Counted<'_> {
        Counted::new(&self.sessions)
    }

    /// An even share of the threads per write session, rounded down.
    fn share(&self) -> usize {
        self.size / self.sessions.load(Ordering::Relaxed)
    }

    /// Waits for the first thread of a writer and adds the free ones, up to its share.
    async fn acquire(&self) -> SemaphorePermit<'_> {
        let mut thread = match self.pool.try_acquire() {
            Ok(thread) => thread,
            Err(_) => {
                let _waiting = Counted::new(&self.waiting);
                self.wanted.notify_waiters();
                self.pool.acquire().await.unwrap()
            }
        };
        while !self.single && thread.num_permits() < self.share() {
            let Ok(extra) = self.pool.try_acquire() else {
                break;
            };
            thread.merge(extra);
        }
        thread
    }

    /// Whether any of the shared threads is held by no writer.
    fn has_free(&self) -> bool {
        self.pool.available_permits() > 0
    }

    /// Whether a write session waits for a thread, all of which the writers alive hold.
    fn awaited(&self) -> bool {
        self.waiting.load(Ordering::Relaxed) > 0
    }
}

/// What the documents of one commit are ordered by, for an index that asks for it.
pub(crate) type CommitKey = Box<[u64]>;

/// The fewest documents of one commit written as a group: see `Writer::write_held`.
const HELD_GROUP_DOCS: usize = 1024;

pub(crate) struct Writer {
    writer: IndexWriter,
    /// How many threads `writer` indexes with.
    threads: usize,
    /// The indexing threads of the shared budget the writer holds while it lives.
    permit: SemaphorePermit<'static>,
    // Handed to the reader on commit, which holds them until the documents are searchable.
    uncommitted_docs_in_progress_guards: Vec<AsyncInProgress>,
    /// The documents added with a key since the last commit, which the commit writes in the
    /// order of their keys. Tantivy gives a segment's documents their ids in the order they were
    /// added, each of its threads taking some of them as they come: written in the order of
    /// the keys, a thread's share is in that order, a sorted stretch of the segment, and a
    /// search that wants the highest keys reads the end of each stretch. Written as they came,
    /// rows that arrive in no order make a segment in no order, and nothing in it is settled
    /// until all of it is read. A slot is emptied when its row is removed before the commit.
    held: Vec<Option<(CommitKey, TantivyDocument)>>,
    /// Where in `held` each row's documents are.
    held_at: HashMap<PrimaryId, Vec<usize>>,
}

impl Writer {
    /// The writer of a write session. It holds `threads` of the shared budget, and with four or
    /// more runs two merges at a time.
    fn new(
        index: &tantivy::Index,
        threads: SemaphorePermit<'static>,
        merge_policy: Option<fn() -> Box<dyn MergePolicy>>,
    ) -> anyhow::Result<Self> {
        let merge_threads = if threads.num_permits() >= 4 { 2 } else { 1 };
        let indexing = threads.num_permits();
        // A benchmark test's switch: another number of threads.
        #[cfg(test)]
        let indexing = match WRITER_THREADS.load(Ordering::Relaxed) {
            0 => indexing,
            threads => threads as usize,
        };
        let options = IndexWriterOptions::builder()
            .num_worker_threads(indexing)
            .num_merge_threads(merge_threads)
            .build();
        let writer = index
            .writer_with_options(options)
            .map_err(|e| anyhow!("tantivy: failed to create writer: {e}"))?;
        if let Some(merge_policy) = merge_policy {
            writer.set_merge_policy(merge_policy());
        }
        Ok(Self {
            writer,
            threads: indexing,
            permit: threads,
            uncommitted_docs_in_progress_guards: Vec::new(),
            held: Vec::new(),
            held_at: HashMap::new(),
        })
    }

    /// Ends the writer: Tantivy's writer, whose merges are still to be waited for, and the
    /// threads to give back after that.
    fn into_parts(self) -> (IndexWriter, SemaphorePermit<'static>) {
        (self.writer, self.permit)
    }

    /// Whether the merge policy still has segments of the index to merge. Tantivy merges
    /// them while the writer lives and saves the index metadata after each merge.
    fn has_merges_left(&self, index: &tantivy::Index) -> bool {
        index.searchable_segment_metas().is_ok_and(|segments| {
            !self
                .writer
                .get_merge_policy()
                .compute_merge_candidates(&segments)
                .is_empty()
        })
    }

    /// Adds `doc`. With a key, at the next commit, in the order of the keys among that
    /// commit's documents: see `held`.
    fn add_document(
        &mut self,
        primary_id: PrimaryId,
        key: Option<CommitKey>,
        doc: TantivyDocument,
        mut in_progress: AsyncInProgress,
    ) -> tantivy::Result<usize> {
        match key {
            Some(key) => {
                self.held_at
                    .entry(primary_id)
                    .or_default()
                    .push(self.held.len());
                self.held.push(Some((key, doc)));
            }
            None => {
                self.writer.add_document(doc)?;
            }
        }
        // A held document is as good as added: a removal that comes before the commit takes it
        // out of `held`.
        in_progress.applied();
        self.uncommitted_docs_in_progress_guards.push(in_progress);
        Ok(self.uncommitted_docs())
    }

    fn rm_document(
        &mut self,
        primary_id: PrimaryId,
        term: tantivy::Term,
        in_progress: AsyncInProgress,
    ) -> usize {
        // A delete reaches the documents written before it, and the held ones are written
        // after: the row's are dropped here instead.
        for at in self.held_at.remove(&primary_id).unwrap_or_default() {
            self.held[at] = None;
        }
        self.writer.delete_term(term);
        self.uncommitted_docs_in_progress_guards.push(in_progress);
        self.uncommitted_docs()
    }

    /// Writes the held documents, in the order of their keys.
    ///
    /// As groups (`IndexWriter::run`), each of which Tantivy writes into one segment in the
    /// order given: added one by one, the documents would go to whichever thread was free, and
    /// with many threads and few documents a thread's share would be too short a stretch to
    /// read as a run. The documents are dealt to the groups in turn, so every group is in the
    /// order of the keys and spans all of them; as many groups as threads, so that the threads
    /// all write, but none shorter than `HELD_GROUP_DOCS`.
    fn write_held(&mut self) {
        self.held_at.clear();
        let mut held: Vec<_> = self.held.drain(..).flatten().collect();
        if held.is_empty() {
            return;
        }
        // Stable: rows with one key stay in the order they came.
        held.sort_by(|(a, _), (b, _)| a.cmp(b));
        let groups = (held.len() / HELD_GROUP_DOCS).clamp(1, self.threads);
        let mut dealt: Vec<Vec<UserOperation>> = (0..groups)
            .map(|_| Vec::with_capacity(held.len() / groups + 1))
            .collect();
        for (at, (_, doc)) in held.into_iter().enumerate() {
            dealt[at % groups].push(UserOperation::Add(doc));
        }
        for group in dealt {
            if let Err(err) = self.writer.run(group) {
                error!("tantivy: failed to add documents: {err}");
            }
        }
    }

    /// Commits the documents to the index and returns the commit opstamp with their in-progress
    /// guards.
    fn commit(&mut self) -> tantivy::Result<(Opstamp, Vec<AsyncInProgress>)> {
        self.write_held();
        let opstamp = self.writer.commit()?;
        Ok((
            opstamp,
            mem::take(&mut self.uncommitted_docs_in_progress_guards),
        ))
    }

    fn uncommitted_docs(&self) -> usize {
        self.uncommitted_docs_in_progress_guards.len()
    }

    /// Re-adds `docs` under fresh opstamps after deleting whatever carried their terms: the delete
    /// applies to documents added before it, so the new copy survives. For moving rows between
    /// segments; nothing in progress is attached, since the rows were already indexed.
    pub(crate) fn rewrite_documents(
        &mut self,
        docs: impl IntoIterator<Item = (tantivy::Term, TantivyDocument)>,
    ) -> tantivy::Result<usize> {
        // A held document of one of these rows would be written after its copy here.
        self.write_held();
        let mut count = 0;
        for (term, doc) in docs {
            self.writer.delete_term(term);
            self.writer.add_document(doc)?;
            count += 1;
        }
        Ok(count)
    }

    /// Asks the writer to merge `segments`. The merge runs on Tantivy's own thread; the returned
    /// future only reports its outcome and can be dropped.
    pub(crate) fn merge(
        &mut self,
        segments: &[SegmentId],
    ) -> tantivy::FutureResult<Option<SegmentMeta>> {
        self.writer.merge(segments)
    }

    fn has_uncommitted_docs(&self) -> bool {
        !self.uncommitted_docs_in_progress_guards.is_empty()
    }
}

#[derive(Default)]
struct ReloadState {
    // Committed documents by commit opstamp, held until a reload makes them searchable.
    unsearchable_docs: BTreeMap<Opstamp, Vec<AsyncInProgress>>,
    reloaded_opstamp: Opstamp,
    reload_failed: bool,
}

/// A thin wrapper over the Tantivy reader that reloads it whenever the index metadata changes and
/// drops the in-progress guards of committed documents once they are searchable.
pub(crate) struct Reader {
    // Shared with the reload task.
    inner: Arc<ReaderInner>,
    _meta_watch: WatchHandle,
    // Lets the tick request a reload through the same channel as the watch callback.
    reload_tx: watch::Sender<()>,
}

struct ReaderInner {
    index: tantivy::Index,
    reader: tantivy::IndexReader,
    key: IndexKey,
    reload_state: Mutex<ReloadState>,
    // Held across a reload, so that the reload task and a caller reloading on its own
    // (`Index::commit_and_reload`) never store an older searcher or opstamp after a newer one.
    reloading: Mutex<()>,
    /// Whether the last write of the index was a row of a full scan: the tick's commit is
    /// then the build's too, and waits as its rows do.
    building: std::sync::atomic::AtomicBool,
    worker: async_channel::Sender<Worker>,
}

impl ReaderInner {
    /// Reloads the reader and drops the guards of the committed documents it made searchable.
    fn reload(&self) -> tantivy::Result<()> {
        let _reloading = self.reloading.lock().unwrap();
        // The index meta holds the opstamp of its last commit, so a reload after reading it
        // serves at least that commit.
        let reloaded = self.index.load_metas().and_then(|meta| {
            self.reader.reload()?;
            Ok(meta.opstamp)
        });
        let mut reload_state = self.reload_state.lock().unwrap();
        match reloaded {
            Ok(opstamp) => {
                reload_state.reload_failed = false;
                reload_state.reloaded_opstamp = opstamp;
                reload_state
                    .unsearchable_docs
                    .retain(|committed, _| *committed > opstamp);
                Ok(())
            }
            Err(err) => {
                reload_state.reload_failed = true;
                error!("tantivy: failed to reload reader for {}: {err}", self.key);
                Err(err)
            }
        }
    }

    /// Runs the reload on the worker and returns once it has finished.
    async fn reload_on_worker(self: &Arc<Self>) {
        let (done_tx, done_rx) = oneshot::channel();
        let inner = Arc::clone(self);
        self.worker
            .spawn_indexing_blocking(move || {
                _ = inner.reload();
                _ = done_tx.send(());
            })
            .await;
        _ = done_rx.await;
    }
}

impl Reader {
    fn new(
        index: &tantivy::Index,
        key: &IndexKey,
        worker: async_channel::Sender<Worker>,
    ) -> anyhow::Result<Self> {
        let reader: tantivy::IndexReader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .map_err(|e| anyhow!("tantivy: failed to create reader: {e}"))?;
        let inner = Arc::new(ReaderInner {
            index: index.clone(),
            reader,
            key: key.clone(),
            reload_state: Mutex::new(ReloadState::default()),
            reloading: Mutex::new(()),
            building: std::sync::atomic::AtomicBool::new(false),
            worker,
        });
        let (reload_tx, mut reload_rx) = watch::channel(());
        let callback = {
            let reload_tx = reload_tx.clone();
            move || _ = reload_tx.send(())
        };
        let meta_watch = index
            .directory()
            .watch(WatchCallback::new(callback))
            .map_err(|e| anyhow!("tantivy: failed to watch index metas: {e}"))?;
        tokio::spawn({
            let inner = Arc::clone(&inner);
            async move {
                // The reloads run one at a time, so a reload never stores an older searcher or
                // opstamp after a newer one. Ends when the reader and its watch callback are
                // dropped.
                while reload_rx.changed().await.is_ok() {
                    inner.reload_on_worker().await;
                }
            }
        });
        Ok(Self {
            inner,
            _meta_watch: meta_watch,
            reload_tx,
        })
    }

    pub(crate) fn searcher(&self) -> Searcher {
        self.inner.reader.searcher()
    }

    /// Says whether the index's last write was a row of a full scan: see `ReaderInner::building`.
    fn set_building(&self, building: bool) {
        self.inner.building.store(building, Ordering::Relaxed);
    }

    fn request_reload(&self) {
        _ = self.reload_tx.send(());
    }

    /// Whether committed documents wait for a reload or the last reload failed.
    fn needs_reload(&self) -> bool {
        let reload_state = self.inner.reload_state.lock().unwrap();
        reload_state.reload_failed || !reload_state.unsearchable_docs.is_empty()
    }

    /// Holds the guards until a reload makes its documents searchable.
    fn drop_guards_when_searchable(&self, commit_opstamp: Opstamp, guards: Vec<AsyncInProgress>) {
        let mut reload_state = self.inner.reload_state.lock().unwrap();
        // The watch callback of this commit may have reloaded before the guards got here.
        if commit_opstamp > reload_state.reloaded_opstamp {
            reload_state
                .unsearchable_docs
                .insert(commit_opstamp, guards);
        }
    }
}

/// The most changes that wait in an index's buffer for its write session. With more, the
/// task that takes the changes waits for the session, which slows the reader that sends
/// them. Without it the changes of a load were all taken long before they were written, and
/// what an index tells from the changes it takes -- that a load still goes on, so nothing is
/// to be repaired yet -- ran ahead of what was in the index.
const CHANGES_WAITING_MAX: usize = 65_536;

/// The writer of an index, lent by its write session: see `Index::lock_writer`. It goes back
/// to the session as this is dropped.
pub(crate) struct WriterGuard {
    writer: Option<Writer>,
    back: Option<oneshot::Sender<Writer>>,
}

impl Deref for WriterGuard {
    type Target = Writer;

    fn deref(&self) -> &Writer {
        self.writer.as_ref().unwrap()
    }
}

impl DerefMut for WriterGuard {
    fn deref_mut(&mut self) -> &mut Writer {
        self.writer.as_mut().unwrap()
    }
}

impl Drop for WriterGuard {
    fn drop(&mut self) {
        if let (Some(writer), Some(back)) = (self.writer.take(), self.back.take()) {
            _ = back.send(writer);
        }
    }
}

#[derive(PartialEq)]
enum WriteSessionState {
    // No session is running.
    Idle,
    // A session is running.
    Running,
    // A session is running and is asked to flush whatever is pending.
    Requested,
}

struct WriteSession<E> {
    // Changes waiting for the next flush.
    mutations: Vec<Mutation<E>>,
    // The callers waiting for the writer to be lent to them: see `Index::lock_writer`.
    loans: VecDeque<std::sync::mpsc::SyncSender<WriterGuard>>,
    // Whether a tick asked for the flush: it then commits what an earlier commit failed to.
    ticked: bool,
    // Whether the writer is applying changes or is lent right now.
    busy: bool,
    // Whether the session that runs has not ended by itself yet: one dropped as it waits
    // finds this set.
    cut_off: bool,
    state: WriteSessionState,
}

/// A tantivy index with its reader, the changes waiting for its writer, and `state`: whatever
/// a kind of index keeps alongside, such as caches of per-segment data. The full-text index
/// keeps nothing.
///
/// The index has a writer only while a write session runs (`write_session`).
pub(crate) struct Index<E = ()> {
    pub(crate) index: tantivy::Index,
    session: Mutex<WriteSession<E>>,
    // Wakes the write session when a flush is requested or the index metadata changes.
    wake: Arc<Notify>,
    // Tells the task that takes the changes that the session has emptied the buffer.
    drained: Notify,
    _meta_watch: WatchHandle,
    // Closed once the handle of the index is dropped.
    handle: watch::Sender<()>,
    // Whether the index was ever given a handle: one that never was is not closed.
    opened: AtomicBool,
    /// The uncommitted documents at which a change commits.
    commit_threshold: AtomicUsize,
    /// Makes the merge policy of each writer of the index, in place of Tantivy's default.
    merge_policy: OnceLock<fn() -> Box<dyn MergePolicy>>,
    /// Whether the writer was left with uncommitted documents when it was last looked at.
    uncommitted: AtomicBool,
    /// Set by a kind of index that still needs the writer -- merges it asked for are
    /// running, or it is about to borrow the writer again: the write session keeps the writer
    /// although nothing waits to be written.
    pub(crate) keep_writer: AtomicBool,
    /// A test's indexing threads, for the indexes it makes to share instead of the process's.
    #[cfg(test)]
    threads: OnceLock<&'static IndexingThreads>,
    pub(crate) reader: Reader,
    pub(crate) schema: Schema,
    pub(crate) state: E,
}

impl Index {
    pub(crate) fn new(
        schema: Schema,
        tokenizer_name: &str,
        tokenizer: TextAnalyzer,
        key: &IndexKey,
        worker: async_channel::Sender<Worker>,
    ) -> anyhow::Result<Self> {
        Self::with_state(schema, tokenizer_name, tokenizer, key, worker, ())
    }
}

impl<E> Index<E> {
    pub(crate) fn with_state(
        schema: Schema,
        tokenizer_name: &str,
        tokenizer: TextAnalyzer,
        key: &IndexKey,
        worker: async_channel::Sender<Worker>,
        state: E,
    ) -> anyhow::Result<Self> {
        Self::with_directory(
            memory_directory::MemoryDirectory::default(),
            schema,
            tokenizer_name,
            tokenizer,
            key,
            worker,
            state,
        )
    }

    fn with_directory(
        directory: memory_directory::MemoryDirectory,
        schema: Schema,
        tokenizer_name: &str,
        tokenizer: TextAnalyzer,
        key: &IndexKey,
        worker: async_channel::Sender<Worker>,
        state: E,
    ) -> anyhow::Result<Self> {
        let index =
            tantivy::Index::create(directory, schema.clone(), tantivy::IndexSettings::default())
                .map_err(|e| anyhow!("tantivy: failed to create index: {e}"))?;
        index.tokenizers().register(tokenizer_name, tokenizer);
        let reader = Reader::new(&index, key, worker)?;
        let wake = Arc::new(Notify::new());
        let meta_watch = index
            .directory()
            .watch(WatchCallback::new({
                let wake = Arc::clone(&wake);
                move || wake.notify_one()
            }))
            .map_err(|e| anyhow!("tantivy: failed to watch index metas: {e}"))?;
        Ok(Self {
            index,
            session: Mutex::new(WriteSession {
                mutations: Vec::new(),
                loans: VecDeque::new(),
                ticked: false,
                busy: false,
                cut_off: false,
                state: WriteSessionState::Idle,
            }),
            wake,
            drained: Notify::new(),
            _meta_watch: meta_watch,
            handle: watch::Sender::new(()),
            opened: AtomicBool::new(false),
            commit_threshold: AtomicUsize::new(MAX_UNCOMMITTED_THRESHOLD),
            merge_policy: OnceLock::new(),
            uncommitted: AtomicBool::new(false),
            keep_writer: AtomicBool::new(false),
            #[cfg(test)]
            threads: OnceLock::new(),
            reader,
            schema,
            state,
        })
    }

    /// Replaces Tantivy's default merge policy, for the writers made from now on: to be
    /// called before the index is written.
    pub(crate) fn set_merge_policy(&self, policy: fn() -> Box<dyn MergePolicy>) {
        _ = self.merge_policy.set(policy);
    }

    /// Whether changes wait to be written or the writer holds uncommitted documents, or None
    /// while the writer is at work. Never waits for the writer: the actors ask on their ticks,
    /// and a writer lent for seconds -- a pattern index moving rows between segments -- would
    /// stop an actor answering anything.
    pub(crate) fn has_uncommitted_docs(&self) -> Option<bool> {
        let session = self.session.lock().unwrap();
        if !session.mutations.is_empty() {
            return Some(true);
        }
        if session.busy {
            return None;
        }
        Some(self.uncommitted.load(Ordering::Relaxed))
    }

    /// Whether the handle of the index was dropped.
    fn is_closed(&self) -> bool {
        self.opened.load(Ordering::Relaxed) && self.handle.is_closed()
    }

    /// Returns once the handle of the index is dropped.
    async fn closed(&self) {
        if !self.opened.load(Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
        self.handle.closed().await;
    }

    /// Says what the writer holds, for those that do not have it.
    fn note(&self, writer: &Writer) {
        self.uncommitted
            .store(writer.has_uncommitted_docs(), Ordering::Relaxed);
    }

    /// Commits `writer` and hands the guards of what it wrote to the reader.
    fn commit(&self, writer: &mut Writer) {
        match writer.commit() {
            Ok((commit_opstamp, guards)) => self
                .reader
                .drop_guards_when_searchable(commit_opstamp, guards),
            Err(err) => error!(
                "tantivy: failed to commit for {}: {err}",
                self.reader.inner.key
            ),
        }
    }

    /// Applies `mutations` in order, committing whenever the uncommitted documents reach
    /// `commit_threshold` and at the end. Their documents are built here, on the worker.
    fn apply(&self, writer: &mut Writer, mutations: Vec<Mutation<E>>, commit_threshold: usize) {
        for mutation in mutations {
            let commit = match mutation {
                Mutation::Add {
                    primary_id,
                    commit_key,
                    make_doc,
                    in_progress,
                } => {
                    let doc = make_doc(self);
                    let pending = writer
                        .add_document(primary_id, commit_key, doc, in_progress)
                        .unwrap_or_else(|err| {
                            error!("tantivy: failed to add document {primary_id:?}: {err}");
                            writer.uncommitted_docs()
                        });
                    pending >= commit_threshold
                }
                Mutation::Remove {
                    primary_id,
                    in_progress,
                } => {
                    let term = create_term(&self.schema, primary_id);
                    writer.rm_document(primary_id, term, in_progress) >= commit_threshold
                }
            };
            if commit {
                self.commit(writer);
            }
        }
        // A flush ends committed, so that a writer waiting for the next one holds nothing
        // and can give its thread way.
        if writer.has_uncommitted_docs() {
            self.commit(writer);
        }
        self.note(writer);
    }

    /// Commits `writer` and reloads the reader before returning, for a caller that has to read
    /// what it has just committed rather than wait for the reload task.
    pub(crate) fn commit_and_reload(&self, writer: &mut Writer) -> tantivy::Result<()> {
        let (commit_opstamp, guards) = writer.commit()?;
        self.reader
            .drop_guards_when_searchable(commit_opstamp, guards);
        self.reader.inner.reload()
    }
}

impl<E: Send + Sync + 'static> Index<E> {
    /// Asks the write session of the index to flush what is pending, starting one when none
    /// runs and there is something for it: buffered changes or a caller waiting for the
    /// writer. With `tick` the flush is the tick's.
    fn flush(self: &Arc<Self>, tick: bool) {
        let mut session = self.session.lock().unwrap();
        match session.state {
            WriteSessionState::Idle => {
                if session.mutations.is_empty() && session.loans.is_empty() {
                    return;
                }
                tokio::spawn(write_session(Arc::clone(self)));
            }
            _ => self.wake.notify_one(),
        }
        session.ticked |= tick;
        session.state = WriteSessionState::Requested;
    }

    /// The writer, lent by the write session, for a caller that has to read the index and
    /// write what it read back with nothing written in between, as moving rows between
    /// segments does, or to ask for a merge. The session applies the changes buffered so far
    /// first; the ones that come meanwhile wait in the buffer and are applied as the caller
    /// lets the writer go, so they land after whatever the caller wrote. Blocks until the
    /// session has a writer to lend; None when the index is closed or no writer could be
    /// made.
    pub(crate) fn lock_writer(self: &Arc<Self>) -> Option<WriterGuard> {
        let (loan_tx, loan_rx) = std::sync::mpsc::sync_channel(1);
        self.session.lock().unwrap().loans.push_back(loan_tx);
        self.flush(false);
        loan_rx.recv().ok()
    }
}

/// Flushes the buffered changes of the index, in turns. A turn waits
/// for an indexing thread and creates a writer. Tantivy merges the segments of the index
/// while the writer lives, so the writer stays until nothing is left to merge, nothing is
/// uncommitted or held, and the index does not ask to keep it (`Index::keep_writer`). When
/// other sessions wait for a thread, the turn ends after a commit instead, once the merges
/// of the writer are done, so that the sessions take turns. Only the flushes run
/// on the worker; the session itself waits without blocking a worker thread.
///
/// Between two flushes the session lends the writer to a caller of `Index::lock_writer`,
/// one at a time, with the buffer applied before each.
async fn write_session<E: Send + Sync + 'static>(index: Arc<Index<E>>) {
    let commit_threshold = index.commit_threshold.load(Ordering::Relaxed);
    let key = index.reader.inner.key.clone();
    let worker = index.reader.inner.worker.clone();
    let ready = |index: &Index<E>| {
        let session = index.session.lock().unwrap();
        session.state == WriteSessionState::Requested
            || session.mutations.len() >= commit_threshold
            || !session.loans.is_empty()
    };
    // Ends the session for good: the callers waiting for the writer get none.
    let end = |index: &Index<E>| {
        let mut session = index.session.lock().unwrap();
        session.state = WriteSessionState::Idle;
        session.busy = false;
        session.cut_off = false;
        session.loans.clear();
    };
    // A session dropped as it waits -- its runtime is shut down -- ends as well: a caller
    // blocked for the writer would wait for ever, and the runtime for that caller.
    struct CutOff<E>(Arc<Index<E>>);
    impl<E> Drop for CutOff<E> {
        fn drop(&mut self) {
            let mut session = self.0.session.lock().unwrap();
            if session.cut_off {
                session.state = WriteSessionState::Idle;
                session.busy = false;
                session.cut_off = false;
                session.loans.clear();
            }
        }
    }
    index.session.lock().unwrap().cut_off = true;
    let _cut_off = CutOff(Arc::clone(&index));
    let threads = indexing_threads();
    #[cfg(test)]
    let threads = index.threads.get().copied().unwrap_or(threads);
    let _session = threads.register();

    loop {
        // The first indexing thread of the writer, which holds it until it is dropped.
        let thread = tokio::select! {
            biased;
            _ = index.closed() => {
                end(&index);
                return;
            }
            thread = threads.acquire() => thread,
        };
        let created = tokio::task::spawn_blocking({
            let index = Arc::clone(&index);
            move || {
                let merge_policy = index.merge_policy.get().copied();
                Writer::new(&index.index, thread, merge_policy)
            }
        });
        let mut writer = match created.await.unwrap_or_else(|err| Err(err.into())) {
            Ok(writer) => writer,
            Err(err) => {
                error!("{err} for {key}");
                // The changes stay pending for the next flush, which starts a new session.
                end(&index);
                return;
            }
        };

        loop {
            let (mutations, tick) = {
                let mut session = index.session.lock().unwrap();
                session.state = WriteSessionState::Running;
                let mutations = mem::take(&mut session.mutations);
                let tick = mem::take(&mut session.ticked);
                session.busy = !mutations.is_empty() || tick;
                (mutations, tick)
            };
            index.drained.notify_one();
            if !mutations.is_empty() || (tick && writer.has_uncommitted_docs()) {
                // The rows of a full scan build an index nobody searches yet, and their
                // flush waits for the searches and the live writes of the other indexes.
                let background = match mutations.is_empty() {
                    true => {
                        let building = index.reader.inner.building.load(Ordering::Relaxed);
                        // BUILD_TICK=indexing, a benchmark test's switch: as before.
                        #[cfg(test)]
                        let building = building && !TICK_COMMIT_INDEXING.load(Ordering::Relaxed);
                        building
                    }
                    false => mutations.iter().all(Mutation::is_fullscan),
                };
                let (done_tx, done_rx) = oneshot::channel();
                worker
                    .spawn_write_blocking(background, {
                        let index = Arc::clone(&index);
                        move || {
                            index.apply(&mut writer, mutations, commit_threshold);
                            _ = done_tx.send(writer);
                        }
                    })
                    .await;
                let Ok(written) = done_rx.await else {
                    end(&index);
                    return;
                };
                writer = written;
            }

            let loan = {
                let mut session = index.session.lock().unwrap();
                let loan = session.loans.pop_front();
                session.busy = loan.is_some();
                loan
            };
            if let Some(loan) = loan {
                let (back_tx, back_rx) = oneshot::channel();
                let lent = WriterGuard {
                    writer: Some(writer),
                    back: Some(back_tx),
                };
                writer = match loan.send(lent) {
                    Ok(()) => {
                        let Ok(back) = back_rx.await else {
                            end(&index);
                            return;
                        };
                        back
                    }
                    // The caller is gone.
                    Err(std::sync::mpsc::SendError(mut lent)) => lent.writer.take().unwrap(),
                };
                index.note(&writer);
                index.session.lock().unwrap().busy = false;
                // What came meanwhile is applied before the writer is lent again.
                continue;
            }

            // After a failed commit the writer keeps its documents to commit them again. The
            // share changes as other sessions start and end. A writer above its share gives its
            // threads up for a session that waits for one; a writer below its share ends its
            // turn when threads are free and no session waits.
            let gives_way = |writer: &Writer| {
                let held = writer.permit.num_permits();
                let awaited = threads.awaited();
                writer.uncommitted_docs() == 0
                    && ((awaited && held > threads.share())
                        || (!awaited && held < threads.share() && threads.has_free()))
            };
            while !ready(&index) && !index.is_closed() {
                // Taken before the look at who waits, so that one who starts to wait after
                // it is not missed.
                let wanted = threads.wanted.notified();
                if gives_way(&writer) {
                    break;
                }
                if !writer.has_merges_left(&index.index)
                    && !writer.has_uncommitted_docs()
                    && !index.keep_writer.load(Ordering::Relaxed)
                {
                    break;
                }
                tokio::select! {
                    _ = index.wake.notified() => {}
                    _ = index.closed() => {}
                    _ = wanted => {}
                }
            }
            let gives_way = gives_way(&writer);
            if !ready(&index) || index.is_closed() || gives_way {
                break;
            }
        }

        let closed = index.is_closed();
        // A session that gives way may leave merges running, and finishing the writer
        // waits for them. The merges of a closed index are abandoned.
        let finished = tokio::task::spawn_blocking({
            let index = Arc::clone(&index);
            move || {
                index.note(&writer);
                let (writer, threads) = writer.into_parts();
                if closed {
                    return Ok(());
                }
                let finished = writer.wait_merging_threads();
                drop(threads);
                finished
            }
        });
        if let Ok(Err(err)) = finished.await {
            error!("tantivy: failed to stop writer for {key}: {err}");
        }
        if closed {
            end(&index);
            return;
        }
        let mut session = index.session.lock().unwrap();
        // The session ends when there is nothing to flush now and nobody waits for the writer.
        if session.loans.is_empty()
            && (session.mutations.is_empty()
                || (session.state == WriteSessionState::Running
                    && session.mutations.len() < commit_threshold))
        {
            session.state = WriteSessionState::Idle;
            session.cut_off = false;
            return;
        }
    }
}

/// A benchmark test's switch: the tick's commit of an index being built as indexing.
#[cfg(test)]
pub(crate) static TICK_COMMIT_INDEXING: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// A benchmark test's switch: the threads a writer indexes with, when not zero.
#[cfg(test)]
pub(crate) static WRITER_THREADS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

pub(crate) fn build_schema(text_options: TextOptions) -> Schema {
    let mut schema_builder = Schema::builder();
    schema_builder.add_u64_field("primary_id", INDEXED | FAST);
    schema_builder.add_text_field("text", text_options);
    schema_builder.build()
}

fn create_doc(schema: &Schema, primary_id: PrimaryId, document: &str) -> TantivyDocument {
    let primary_id_field = schema.get_field("primary_id").unwrap();
    let text_field = schema.get_field("text").unwrap();

    let mut doc = TantivyDocument::new();
    doc.add_u64(primary_id_field, u64::from(primary_id));
    doc.add_text(text_field, document);
    doc
}

fn create_term(schema: &Schema, primary_id: PrimaryId) -> tantivy::Term {
    let primary_id_field = schema.get_field("primary_id").unwrap();
    tantivy::Term::from_field_u64(primary_id_field, u64::from(primary_id))
}

/// Builds the document of a row, on the worker, with the index the document goes to.
type MakeDoc<E> = Box<dyn FnOnce(&Index<E>) -> TantivyDocument + Send>;

enum Mutation<E> {
    Add {
        primary_id: PrimaryId,
        commit_key: Option<CommitKey>,
        make_doc: MakeDoc<E>,
        in_progress: AsyncInProgress,
    },
    Remove {
        primary_id: PrimaryId,
        in_progress: AsyncInProgress,
    },
}

impl<E> Mutation<E> {
    /// Whether this is a row of a full scan, building an index nobody searches yet.
    fn is_fullscan(&self) -> bool {
        match self {
            Mutation::Add { in_progress, .. } | Mutation::Remove { in_progress, .. } => {
                in_progress.is_fullscan()
            }
        }
    }
}

/// Spawns the task that takes the changes of the index. The changes waiting in the queue
/// are buffered together; once the buffer reaches the threshold, the write session of the index
/// is asked to flush it.
fn spawn_mutations<E: Send + Sync + 'static>(index: Arc<Index<E>>) -> mpsc::Sender<Mutation<E>> {
    let capacity = perf::channel_size().into();
    let (tx, mut rx) = mpsc::channel::<Mutation<E>>(capacity);
    tokio::spawn(async move {
        let commit_threshold = index.commit_threshold.load(Ordering::Relaxed);
        let mut mutations = Vec::with_capacity(capacity);
        while rx.recv_many(&mut mutations, capacity).await > 0 {
            let pending = {
                let mut session = index.session.lock().unwrap();
                session.mutations.append(&mut mutations);
                session.mutations.len()
            };
            if pending >= commit_threshold {
                index.flush(false);
            }
            while index.session.lock().unwrap().mutations.len() > CHANGES_WAITING_MAX {
                tokio::select! {
                    _ = index.drained.notified() => {}
                    _ = index.closed() => break,
                }
            }
        }
    });
    tx
}

struct IndexHandle<E> {
    index: Arc<Index<E>>,
    mutations: mpsc::Sender<Mutation<E>>,
    _open: watch::Receiver<()>,
}

impl<E> Clone for IndexHandle<E> {
    fn clone(&self) -> Self {
        Self {
            index: Arc::clone(&self.index),
            mutations: self.mutations.clone(),
            _open: self._open.clone(),
        }
    }
}

/// The tantivy indexes of one index key, one per index id.
pub(crate) struct Indexes<T, F, E = ()> {
    key: IndexKey,
    table: Arc<RwLock<T>>,
    worker: async_channel::Sender<Worker>,
    commit_interval: tokio::time::Interval,
    commit_threshold: usize,
    indexes: BTreeMap<IndexId, IndexHandle<E>>,
    allocate_rx: watch::Receiver<Allocate>,
    allocate_prev: Allocate,
    new_index: F,
}

impl<T, F, E> Indexes<T, F, E>
where
    T: TableSearch,
    F: Fn(&IndexKey, async_channel::Sender<Worker>) -> anyhow::Result<Index<E>>,
    E: Send + Sync + 'static,
{
    pub(crate) async fn new(
        key: IndexKey,
        table: Arc<RwLock<T>>,
        worker: async_channel::Sender<Worker>,
        memory: mpsc::Sender<Memory>,
        commit_interval: Duration,
        commit_threshold: usize,
        new_index: F,
    ) -> Self {
        let allocate_rx = memory.subscribe_allocate().await;
        let mut commit_interval = tokio::time::interval(commit_interval);
        commit_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
            key,
            table,
            worker,
            commit_interval,
            commit_threshold,
            indexes: BTreeMap::new(),
            allocate_rx,
            allocate_prev: Allocate::Can,
            new_index,
        }
    }

    pub(crate) async fn add_document(
        &mut self,
        primary_id: PrimaryId,
        document: String,
        in_progress: AsyncInProgress,
    ) {
        self.add_document_with(primary_id, in_progress, None, move |index| {
            create_doc(&index.schema, primary_id, &document)
        })
        .await;
    }

    /// Adds the document `make_doc` builds, for an index whose documents carry more than the
    /// text. It runs on the worker, with the index the document goes to. With a `commit_key`
    /// the documents of a commit are written in the order of their keys.
    pub(crate) async fn add_document_with(
        &mut self,
        primary_id: PrimaryId,
        mut in_progress: AsyncInProgress,
        commit_key: Option<CommitKey>,
        make_doc: impl FnOnce(&Index<E>) -> TantivyDocument + Send + 'static,
    ) {
        if !self.can_allocate_memory() {
            return;
        }
        let Some(IndexHandle {
            index, mutations, ..
        }) = self.get_or_create()
        else {
            return;
        };
        let background = in_progress.is_fullscan();
        index.reader.set_building(background);
        // A change in the buffer is as good as applied: the ones that come after it are
        // applied after it, and a remove of the row need not wait for the flush.
        in_progress.applied();
        _ = mutations
            .send(Mutation::Add {
                primary_id,
                commit_key,
                make_doc: Box::new(make_doc),
                in_progress,
            })
            .await;
    }

    pub(crate) async fn remove_document(
        &mut self,
        primary_id: PrimaryId,
        in_progress: AsyncInProgress,
    ) {
        let Some(IndexHandle {
            index, mutations, ..
        }) = self.get_or_create()
        else {
            return;
        };
        let background = in_progress.is_fullscan();
        index.reader.set_building(background);
        _ = mutations
            .send(Mutation::Remove {
                primary_id,
                in_progress,
            })
            .await;
    }

    pub(crate) fn get(&self, index_key: &IndexKey) -> Option<Arc<Index<E>>> {
        let index_id = self.table.read().unwrap().index_id(index_key)?;
        self.indexes
            .get(&index_id)
            .map(|handle| Arc::clone(&handle.index))
    }

    pub(crate) fn count(&self, index_key: &IndexKey) -> usize {
        self.get(index_key)
            .map(|index| index.reader.searcher().num_docs() as usize)
            .unwrap_or(0)
    }

    /// Every index of the key, one per index id.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Arc<Index<E>>> {
        self.indexes.values().map(|handle| &handle.index)
    }

    pub(crate) async fn commit_interval_tick(&mut self) {
        self.commit_interval.tick().await;
    }

    /// Asks every index to flush its buffered changes, as the tick does, and requests a reload
    /// of every index whose committed documents are not searchable yet.
    pub(crate) fn commit_or_reload(&self) {
        for IndexHandle { index, .. } in self.indexes.values() {
            index.flush(true);
            if index.reader.needs_reload() {
                index.reader.request_reload();
            }
        }
    }

    fn get_or_create(&mut self) -> Option<IndexHandle<E>> {
        let index_id = self.table.read().unwrap().index_id(&self.key)?;
        let handle = match self.indexes.entry(index_id) {
            btree_map::Entry::Occupied(entry) => entry.into_mut(),
            btree_map::Entry::Vacant(entry) => {
                match (self.new_index)(&self.key, self.worker.clone()) {
                    Ok(index) => {
                        let index = Arc::new(index);
                        index
                            .commit_threshold
                            .store(self.commit_threshold, Ordering::Relaxed);
                        let open = index.handle.subscribe();
                        index.opened.store(true, Ordering::Relaxed);
                        let mutations = spawn_mutations(Arc::clone(&index));
                        entry.insert(IndexHandle {
                            index,
                            mutations,
                            _open: open,
                        })
                    }
                    Err(err) => {
                        error!("tantivy: failed to create index for {}: {err}", self.key);
                        return None;
                    }
                }
            }
        };
        Some(handle.clone())
    }

    fn can_allocate_memory(&mut self) -> bool {
        let allocate = *self.allocate_rx.borrow();
        if allocate == Allocate::Cannot {
            if self.allocate_prev == Allocate::Can {
                error!(
                    "Unable to add document for index {}: not enough memory",
                    self.key
                );
            }
            self.allocate_prev = allocate;
            return false;
        }
        self.allocate_prev = allocate;
        true
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;
    use std::sync::RwLock;

    use scylla::value::CqlValue;
    use tokio::sync::mpsc;
    use tokio::sync::watch;

    use crate::IndexKey;
    use crate::PrimaryKey;
    use crate::memory::Allocate;
    use crate::memory::Memory;
    use crate::table::IndexIdGenerator;
    use crate::table::MockTableSearch;
    use crate::table::PartitionId;

    pub(crate) fn make_table_with_keys() -> Arc<RwLock<MockTableSearch>> {
        let index_id = IndexIdGenerator::new().next(true).unwrap();
        let partition_id = PartitionId::global(index_id);
        let mut mock = MockTableSearch::new();
        mock.expect_index_id()
            .returning(move |_index_key| Some(index_id));
        mock.expect_partition_id()
            .returning(move |_index_key, _restrictions| Some((partition_id, None)));
        mock.expect_primary_key()
            .returning(|_partition_id, primary_id| {
                let id_val = u64::from(primary_id);
                Some(PrimaryKey::from(vec![CqlValue::BigInt(id_val as i64)]))
            });
        Arc::new(RwLock::new(mock))
    }

    pub(crate) fn make_index_key() -> IndexKey {
        IndexKey::new(&"ks".into(), &"idx".into())
    }

    pub(crate) fn make_memory_actor(allocate: Allocate) -> mpsc::Sender<Memory> {
        let (tx, mut rx) = mpsc::channel::<Memory>(1);
        tokio::spawn(async move {
            let (watch_tx, _) = watch::channel(allocate);
            while let Some(msg) = rx.recv().await {
                match msg {
                    Memory::SubscribeAllocate { tx } => {
                        let _ = tx.send(watch_tx.subscribe());
                    }
                }
            }
        });
        tx
    }
}

#[cfg(test)]
mod tests {

    use tantivy::schema::STORED;
    use tantivy::schema::TEXT;
    use tantivy::schema::Value;
    use tantivy::tokenizer::SimpleTokenizer;
    use tantivy::tokenizer::TextAnalyzer;

    use super::test_support::make_index_key;
    use super::test_support::make_memory_actor;
    use super::test_support::make_table_with_keys;
    use super::*;
    use crate::table::MockTableSearch;
    use crate::worker;
    use rstest::rstest;
    use tantivy::directory::INDEX_WRITER_LOCK;

    const TEST_COMMIT_THRESHOLD: usize = 3;
    const TEST_COMMIT_INTERVAL: Duration = Duration::from_millis(50);

    /// Indexing threads for the indexes of one test to share: the process's are too many for a
    /// test of writers that wait for one another.
    fn make_threads(threads: usize) -> &'static IndexingThreads {
        Box::leak(Box::new(IndexingThreads {
            pool: Semaphore::new(threads),
            size: threads,
            waiting: AtomicUsize::new(0),
            sessions: AtomicUsize::new(0),
            wanted: Notify::new(),
            single: true,
        }))
    }

    async fn make_indexes(
        threads: &'static IndexingThreads,
    ) -> Indexes<
        MockTableSearch,
        impl Fn(&IndexKey, async_channel::Sender<Worker>) -> anyhow::Result<Index>,
    > {
        Indexes::new(
            make_index_key(),
            make_table_with_keys(),
            worker::new(),
            make_memory_actor(Allocate::Can),
            Duration::from_secs(3600),
            TEST_COMMIT_THRESHOLD,
            move |key, worker| {
                let index = Index::new(
                    build_schema(TEXT),
                    "default",
                    TextAnalyzer::from(SimpleTokenizer::default()),
                    key,
                    worker,
                )?;
                _ = index.threads.set(threads);
                Ok(index)
            },
        )
        .await
    }

    async fn commit_until_searchable(
        indexes: &Indexes<
            MockTableSearch,
            impl Fn(&IndexKey, async_channel::Sender<Worker>) -> anyhow::Result<Index>,
        >,
        mut searchable: mpsc::Receiver<()>,
    ) {
        loop {
            indexes.commit_or_reload();
            let recv = tokio::time::timeout(TEST_COMMIT_INTERVAL, searchable.recv());
            if recv.await.is_ok() {
                return;
            }
        }
    }

    fn has_writer(index: &Index) -> bool {
        // A writer holds the writer lock of its index, which is a file in the directory.
        index
            .index
            .directory()
            .exists(&INDEX_WRITER_LOCK.filepath)
            .unwrap()
    }

    #[rstest]
    #[timeout(Duration::from_secs(10))]
    #[tokio::test]
    async fn idle_index_holds_no_writer() {
        let mut indexes = make_indexes(make_threads(1)).await;
        let key = make_index_key();

        let (tx, rx) = mpsc::channel(1);
        indexes
            .add_document(1.into(), "first".into(), AsyncInProgress::fullscan(tx))
            .await;
        commit_until_searchable(&indexes, rx).await;
        let index = indexes.get(&key).unwrap();
        while has_writer(&index) {
            tokio::time::sleep(TEST_COMMIT_INTERVAL).await;
        }

        // The next write gets a writer again.
        let (tx, rx) = mpsc::channel(1);
        indexes
            .add_document(2.into(), "second".into(), AsyncInProgress::fullscan(tx))
            .await;
        commit_until_searchable(&indexes, rx).await;

        assert_eq!(indexes.count(&key), 2);
    }

    #[rstest]
    #[timeout(Duration::from_secs(20))]
    #[tokio::test]
    async fn index_written_without_a_break_gives_way_to_another() {
        // The indexes share one indexing thread.
        let threads = make_threads(1);
        let mut busy = make_indexes(threads).await;
        let mut other = make_indexes(threads).await;
        let key = make_index_key();

        let (busy_tx, _busy_rx) = mpsc::channel(1);
        let write_busy = async {
            for primary in 0..=u64::MAX {
                busy.add_document(
                    primary.into(),
                    "text".into(),
                    AsyncInProgress::fullscan(busy_tx.clone()),
                )
                .await;
            }
        };
        let (tx, rx) = mpsc::channel(1);
        let write_other = async {
            other
                .add_document(0.into(), "text".into(), AsyncInProgress::fullscan(tx))
                .await;
            commit_until_searchable(&other, rx).await;
        };
        tokio::select! {
            _ = write_busy => {}
            _ = write_other => {}
        }

        assert_eq!(other.count(&key), 1);
    }

    #[rstest]
    #[timeout(Duration::from_secs(10))]
    #[tokio::test]
    async fn writers_alive_never_exceed_the_cap() {
        // More indexes are written at once than the cap allows, so their writers have to
        // take turns.
        let cap = 1;
        let threads = make_threads(cap);
        let key = make_index_key();
        let (tx, mut rx) = mpsc::channel(1);
        let mut all_indexes = Vec::new();
        for _ in 0..cap + 2 {
            let mut indexes = make_indexes(threads).await;
            // Reaching the threshold starts the write of the index.
            for primary in 0..TEST_COMMIT_THRESHOLD as u64 {
                indexes
                    .add_document(
                        primary.into(),
                        "text".into(),
                        AsyncInProgress::fullscan(tx.clone()),
                    )
                    .await;
            }
            all_indexes.push(indexes);
        }
        drop(tx);
        let indexes = all_indexes
            .iter()
            .map(|indexes| indexes.get(&key).unwrap())
            .collect::<Vec<_>>();

        let mut peak = 0;
        while rx.try_recv() != Err(mpsc::error::TryRecvError::Disconnected) {
            let alive = indexes.iter().filter(|index| has_writer(index)).count();
            peak = peak.max(alive);
            tokio::task::yield_now().await;
        }

        assert!((1..=cap).contains(&peak), "{peak} writers alive at once");
    }

    /// The writer of `index`, lent to a test on a thread of the runtime: the thread is given
    /// up for the wait, so that the write session can run.
    fn borrow<E: Send + Sync + 'static>(index: &Arc<Index<E>>) -> WriterGuard {
        tokio::task::block_in_place(|| index.lock_writer().unwrap())
    }

    /// The documents added with a key are written at the commit in the order of the keys; a row
    /// removed before the commit is not written, and one added again after that is there once,
    /// as it was added last.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn held_documents_are_written_in_the_order_of_their_keys_less_the_removed() {
        let mut schema = Schema::builder();
        schema.add_u64_field("primary_id", INDEXED | STORED | FAST);
        schema.add_text_field("text", TEXT | STORED);
        let index = Arc::new(
            Index::new(
                schema.build(),
                "default",
                TextAnalyzer::from(SimpleTokenizer::default()),
                &make_index_key(),
                crate::worker::new(),
            )
            .unwrap(),
        );
        let guard = || AsyncInProgress::fullscan(tokio::sync::mpsc::channel(1).0);
        let doc = |id: u64, text: &str| create_doc(&index.schema, id.into(), text);
        let key = |key: u64| Some(CommitKey::from([key]));
        let term = |id: u64| create_term(&index.schema, id.into());
        {
            let mut writer = borrow(&index);
            writer
                .add_document(1.into(), key(30), doc(1, "one"), guard())
                .unwrap();
            writer
                .add_document(2.into(), key(10), doc(2, "gone"), guard())
                .unwrap();
            writer
                .add_document(3.into(), key(20), doc(3, "old"), guard())
                .unwrap();
            writer
                .add_document(4.into(), key(5), doc(4, "four"), guard())
                .unwrap();
            writer.rm_document(2.into(), term(2), guard());
            writer.rm_document(3.into(), term(3), guard());
            writer
                .add_document(3.into(), key(20), doc(3, "new"), guard())
                .unwrap();
            index.commit_and_reload(&mut writer).unwrap();
        }
        let searcher = index.reader.searcher();
        assert_eq!(searcher.num_docs(), 3);
        // One group, so one segment, its documents in the order of the keys: 5, 20, 30.
        let segments = searcher.segment_readers();
        assert_eq!(segments.len(), 1);
        let ids = segments[0].fast_fields().u64("primary_id").unwrap();
        let written: Vec<u64> = (0..3).filter_map(|doc_id| ids.first(doc_id)).collect();
        assert_eq!(written, vec![4, 3, 1]);
        let text = index.schema.get_field("text").unwrap();
        let stored: TantivyDocument = searcher.doc(tantivy::DocAddress::new(0, 1)).unwrap();
        assert_eq!(
            stored.get_first(text).and_then(|value| value.as_str()),
            Some("new")
        );
    }

    /// A change that comes while the writer is lent does not wait for it: it stays in the
    /// buffer, and the write session applies it, after the changes that came before, as the
    /// writer is given back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_change_that_comes_while_the_writer_is_lent_is_applied_as_it_is_given_back() {
        let mut schema = Schema::builder();
        schema.add_u64_field("primary_id", INDEXED | STORED | FAST);
        schema.add_text_field("text", TEXT | STORED);
        let index = Arc::new(
            Index::new(
                schema.build(),
                "default",
                TextAnalyzer::from(SimpleTokenizer::default()),
                &make_index_key(),
                crate::worker::new(),
            )
            .unwrap(),
        );
        index.commit_threshold.store(4, Ordering::Relaxed);
        let add = |id: u64, text: &'static str| Mutation::Add {
            primary_id: id.into(),
            commit_key: None,
            make_doc: Box::new(move |index: &Index| create_doc(&index.schema, id.into(), text)),
            in_progress: AsyncInProgress::none(),
        };
        let push = |mutation| index.session.lock().unwrap().mutations.push(mutation);
        let held = borrow(&index);
        push(add(1, "old"));
        push(Mutation::Remove {
            primary_id: 1.into(),
            in_progress: AsyncInProgress::none(),
        });
        push(add(1, "new"));
        assert_eq!(held.uncommitted_docs(), 0);
        assert_eq!(index.has_uncommitted_docs(), Some(true));
        drop(held);
        // The buffer is applied and committed before the writer is lent again.
        assert_eq!(borrow(&index).uncommitted_docs(), 0);
        index.reader.inner.reload().unwrap();
        assert_eq!(index.reader.searcher().num_docs(), 1);
        push(add(2, "two"));
        index.flush(false);
        drop(borrow(&index));
        index.reader.inner.reload().unwrap();
        assert_eq!(index.reader.searcher().num_docs(), 2);
    }
}
