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
use std::sync::atomic::AtomicU64;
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
use tantivy::schema::Field;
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
        // A benchmark test that sizes the budget shares it as Vector Store does.
        #[cfg(test)]
        let (size, single) = match BENCH_INDEXING_THREADS.load(Ordering::Relaxed) {
            0 => (TEST_INDEXING_THREADS, true),
            threads => (threads as usize, false),
        };
        #[cfg(not(test))]
        let (size, single) = (perf::num_workers().into(), false);
        IndexingThreads {
            pool: Semaphore::new(size),
            size,
            waiting: AtomicUsize::new(0),
            sessions: AtomicUsize::new(0),
            wanted: Notify::new(),
            single,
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

/// What the last `commit_and_reload` took, its commit and its reload, in microseconds: for the
/// trace of a repair's holds.
pub(crate) static LAST_COMMIT_MICROS: AtomicU64 = AtomicU64::new(0);
pub(crate) static LAST_RELOAD_MICROS: AtomicU64 = AtomicU64::new(0);

/// What the documents of one commit are ordered by, for an index that asks for it.
pub(crate) type CommitKey = Box<[u64]>;

/// The fewest documents of one commit written as a group: see `Writer::write_held`.
const HELD_GROUP_DOCS: usize = 1024;

/// How many rows a stretch of a build holds, on average, when the fullest one is written: see
/// `Stretches`. The fullest holds about twice as many, which is what a commit of one writes.
const STRETCH_HELD_ROWS: usize = 4096;

/// The fewest rows of a build held before its size is estimated and the stretches cut, and the
/// fewest for each stretch cut.
const STRETCH_SAMPLE_ROWS: usize = 16_384;
const STRETCH_SAMPLE_ROWS_EACH: usize = 16;

/// The most stretches a build is cut into.
const STRETCH_MAX: usize = 65_536;

/// How many times the rows there are when the stretches of lagging changes are cut the rows
/// grow to before they are cut again, each stretch into as many: see `Stretches::cut_open`.
const OPEN_GROWTH: usize = 2;

/// How many cuts of lagging changes before the last leave their documents placed: a stretch of
/// a cut holds the stretches of the later ones whole, so its documents lie in it beside
/// theirs until the rows have outgrown it.
const OPEN_KEPT_CUTS: u64 = 2;

/// How many times the rows there are when the stretches of lagging changes are cut a stretch
/// has room for, with the cuts that leave it one: the stretches are cut that much narrower.
const OPEN_ROOM: usize = OPEN_GROWTH.pow(OPEN_KEPT_CUTS as u32 + 1);

/// Ticks without a lagging change before the ones held are all written: as many as end a lag
/// for the repair (`LAG_QUIET_TICKS` of the pattern index).
const OPEN_QUIET_TICKS: u32 = 5;

/// The most lagging changes held before their stretches are cut, while the index has twice as
/// many rows in order: see `Stretches::cut_open`.
const OPEN_UNCUT_ROWS: usize = 262_144;

/// The most keys of lagging changes kept to cut their stretches from: see `Stretches::sample`.
const OPEN_SAMPLE_KEYS: usize = 65_536;

/// The rows after which a cut of lagging changes that found too few held is tried again.
const OPEN_RETRY_ROWS: usize = 1024;

/// Where the rows a repair step moves are, as it read them under the writer's lock.
pub(crate) struct Places {
    /// The documents of the rows, by segment, ascending.
    pub(crate) docs: HashMap<SegmentId, Vec<tantivy::DocId>>,
    /// Every segment there was: one of these that holds none of the rows has nothing to delete.
    pub(crate) live: std::collections::HashSet<SegmentId>,
}

/// The delete of the rows a repair step moves: in a segment the step read them from, the
/// documents it read; in another it knew, nothing; in one it did not know -- a merge's output,
/// the writer's own -- whatever carries the rows' terms, as a delete by term finds.
#[derive(Clone)]
struct MovedRows(Arc<(Places, Vec<tantivy::Term>)>);

impl std::fmt::Debug for MovedRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MovedRows({} rows)", self.0.1.len())
    }
}

impl tantivy::query::Query for MovedRows {
    fn weight(
        &self,
        _: tantivy::query::EnableScoring<'_>,
    ) -> tantivy::Result<Box<dyn tantivy::query::Weight>> {
        Ok(Box::new(self.clone()))
    }
}

impl tantivy::query::Weight for MovedRows {
    fn scorer(
        &self,
        reader: &tantivy::SegmentReader,
        _: tantivy::Score,
    ) -> tantivy::Result<Box<dyn tantivy::query::Scorer>> {
        let (places, terms) = &*self.0;
        let id = reader.segment_id();
        let docs = if let Some(docs) = places.docs.get(&id) {
            docs.clone()
        } else if places.live.contains(&id) {
            Vec::new()
        } else {
            let mut docs = Vec::new();
            for term in terms {
                let postings = reader
                    .inverted_index(term.field())?
                    .read_postings(term, tantivy::schema::IndexRecordOption::Basic)?;
                if let Some(mut postings) = postings {
                    use tantivy::DocSet;
                    while postings.doc() != tantivy::TERMINATED {
                        docs.push(postings.doc());
                        postings.advance();
                    }
                }
            }
            docs.sort_unstable();
            docs.dedup();
            docs
        };
        Ok(Box::new(tantivy::query::ConstScorer::new(
            Docs(docs, 0),
            1.0,
        )))
    }

    fn explain(
        &self,
        _: &tantivy::SegmentReader,
        _: tantivy::DocId,
    ) -> tantivy::Result<tantivy::query::Explanation> {
        Ok(tantivy::query::Explanation::new(
            "a row a repair moves",
            1.0,
        ))
    }
}

/// Document ids in ascending order, as a `DocSet`.
struct Docs(Vec<tantivy::DocId>, usize);

impl tantivy::DocSet for Docs {
    fn advance(&mut self) -> tantivy::DocId {
        self.1 += 1;
        self.doc()
    }

    fn doc(&self) -> tantivy::DocId {
        self.0.get(self.1).copied().unwrap_or(tantivy::TERMINATED)
    }

    fn size_hint(&self) -> u32 {
        self.0.len() as u32
    }
}

/// What a row of a build brings for `Stretches`, besides its key.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BuildRow {
    /// The row's token, as an unsigned key: how densely the first rows' tokens lie on the ring
    /// says how many rows the table has.
    pub(crate) token: u64,
    /// The rows a stretch is to end with.
    pub(crate) stretch_rows: u32,
    /// The fast field that says a document was written where it belongs in the order: the
    /// index's epoch (`Index::placed_epoch`) on the documents written by stretch, 0 on the
    /// ones written as they came.
    pub(crate) placed: &'static str,
    /// For a change read from CDC while the index lags behind the table, not a row of a scan:
    /// how many of the index's rows are where they belong already, as last counted. Such
    /// rows are held by stretch as a build's are, in stretches cut for a size nobody knows:
    /// see `Stretches::cut_open`.
    pub(crate) lagging: Option<u64>,
}

/// What the stretches of lagging changes keep, their size being open.
struct Open {
    /// The rows of the index's ordered tier when the first of the changes came.
    ordered: u64,
    /// The rows taken since the last cut, and how many of them end its room.
    grown: usize,
    /// The epoch the first cut started, 0 before it: nothing placed before that cut lies in
    /// its stretches.
    first: u64,
    cut_due: usize,
}

type HeldRow = (CommitKey, PrimaryId, u64, TantivyDocument, AsyncInProgress);

/// The rows of a build, held by stretch of the order.
///
/// A build's rows come in no order, a commit of them makes segments that span the whole order,
/// and a repair then writes every row again: of a build of 10M rows, 240 s of 300. Held here
/// instead, by which stretch of the order their key is in, and written a stretch at a time --
/// the fullest, once `STRETCH_HELD_ROWS` a stretch are held -- they make segments of one
/// stretch each, which merge into the segment the stretch ends as, and nothing is written
/// twice: 90 s. A row keeps its guard until the commit that writes it, so the scan that sent
/// it counts it as indexed only then.
///
/// How many stretches depends on how many rows the build brings, which nothing says. It is
/// estimated from the tokens of the first rows (`estimate_rows`), and the stretches' bounds are
/// then cut from those rows' keys, as many of them to each. That takes keys that come in no
/// order; where the estimate is not to be had -- rows that mostly share partitions, which come
/// together -- the rows are written as they came, as before (`plain`).
struct Stretches {
    stretch_rows: usize,
    placed: Field,
    /// The lowest key of each stretch but the first; empty until cut, and while it is, the
    /// rows wait in one bucket.
    bounds: Vec<CommitKey>,
    /// For lagging changes: the epoch of the cut that made each of `bounds`.
    bound_epochs: Vec<u64>,
    /// Whether the stretches are cut, and the rows held at which to try.
    cut: bool,
    cut_at: usize,
    /// Whether the build's rows are written as they came: no estimate.
    plain: bool,
    buckets: Vec<Vec<Option<HeldRow>>>,
    /// Where each held row's documents are: bucket and place in it.
    at: HashMap<PrimaryId, Vec<(u32, u32)>>,
    rows: usize,
    /// The rows that came since the last commit, and whether any came since the last commit
    /// of a tick.
    since_commit: usize,
    arrived: bool,
    /// The ticks' commits in a row that found no row come since the one before.
    quiet_ticks: u32,
    /// What a document written by stretch is marked with: see `Index::placed_epoch`.
    epoch: u64,
    /// The lowest epoch whose documents are still where they belong: see
    /// `Index::placed_floor`.
    floor: u64,
    /// Set for lagging changes, whose size is open.
    open: Option<Open>,
    /// For lagging changes: keys of the rows that came, each as likely to be here as any
    /// other, at most `OPEN_SAMPLE_KEYS` of the `sampled` there were. The stretches are cut
    /// from these and not from the rows held at the time: the fullest stretch is written at
    /// each commit, so a stretch just written holds next to nothing, the cut found no bound in
    /// it, and it stayed as wide as it was, for eight times the rows.
    sample: Vec<CommitKey>,
    sampled: u64,
    dice: u64,
}

/// How many rows a table has, from the tokens of `tokens.len()` of them read by a scan in
/// flight, or None when they do not say.
///
/// A scan reads some ranges of the ring at once, each from its lowest token up, so the tokens
/// it has read lie in as many clumps, as dense as the table's partitions: the median gap
/// between neighbours is ln 2 of the mean gap between partitions, whatever lies between the
/// clumps. The rows are as many times the partitions as the sample's. With fewer than a
/// quarter as many partitions as rows there is nothing to cut: the rows of a partition come
/// together and lie together.
fn estimate_rows(tokens: &mut Vec<u64>) -> Option<u64> {
    let rows = tokens.len();
    tokens.sort_unstable();
    tokens.dedup();
    if tokens.len() < 2 || tokens.len() * 4 < rows {
        return None;
    }
    let mut gaps: Vec<u64> = tokens.windows(2).map(|pair| pair[1] - pair[0]).collect();
    let middle = gaps.len() / 2;
    let median = *gaps.select_nth_unstable(middle).1;
    let partitions = std::f64::consts::LN_2 * 2f64.powi(64) / median as f64;
    Some((partitions * rows as f64 / tokens.len() as f64) as u64)
}

impl Stretches {
    fn new(stretch_rows: usize, placed: Field, epoch: u64, lagging: Option<u64>) -> Self {
        Self {
            epoch,
            open: lagging.map(|ordered| Open {
                ordered,
                grown: 0,
                first: 0,
                cut_due: usize::MAX,
            }),
            floor: epoch,
            stretch_rows: stretch_rows.max(1),
            placed,
            bounds: Vec::new(),
            bound_epochs: Vec::new(),
            cut: false,
            cut_at: STRETCH_SAMPLE_ROWS,
            plain: false,
            buckets: vec![Vec::new()],
            at: HashMap::new(),
            rows: 0,
            since_commit: 0,
            arrived: false,
            quiet_ticks: 0,
            sample: Vec::new(),
            sampled: 0,
            dice: 0x9E37_79B9_7F4A_7C15,
        }
    }

    /// Keeps `key` in the sample of the lagging changes' keys, or not: a reservoir.
    fn note(&mut self, key: &CommitKey) {
        self.sampled += 1;
        if self.sample.len() < OPEN_SAMPLE_KEYS {
            self.sample.push(key.clone());
            return;
        }
        self.dice ^= self.dice << 13;
        self.dice ^= self.dice >> 7;
        self.dice ^= self.dice << 17;
        let at = self.dice % self.sampled;
        if let Some(kept) = self.sample.get_mut(at as usize) {
            *kept = key.clone();
        }
    }

    fn add(&mut self, row: HeldRow) {
        self.since_commit += 1;
        self.arrived = true;
        if self.open.is_some() && !self.plain {
            self.note(&row.0);
        }
        self.hold(row);
        match &mut self.open {
            // The caller cuts: it knows the index's rows (`cut_open`).
            Some(open) => open.grown += 1,
            None if !self.cut && self.rows >= self.cut_at => self.cut(),
            None => {}
        }
    }

    /// Whether the stretches of lagging changes are to be cut now: for the first time, or
    /// again, the rows having outgrown the last cut's room.
    fn open_cut_due(&self) -> bool {
        match &self.open {
            Some(_) if self.plain => false,
            Some(_) if !self.cut => self.rows >= self.cut_at,
            Some(open) => open.grown >= open.cut_due,
            None => false,
        }
    }

    /// Cuts the stretches of lagging changes, the index holding `index_rows` rows.
    ///
    /// Nothing says how many rows a load through CDC will bring. A stretch narrower than its
    /// rows need costs nothing: its segments merge with their neighbours' later. One too wide
    /// ends past the segment cap and is written again by the repair, with all its rows. So
    /// the stretches are cut for `OPEN_ROOM` times the rows there are -- the index's and the
    /// held ones -- and cut again each time the rows have grown `OPEN_GROWTH` times, every
    /// stretch into as many more, its bounds kept.
    ///
    /// Each cut starts an epoch, which the documents it writes are marked with. A stretch of
    /// a cut holds the stretches of the later ones whole, so the documents written by the last
    /// `OPEN_KEPT_CUTS` cuts before this one are where they belong still: such a stretch has
    /// room for the rows until the cut after this. The ones written before those -- stretches
    /// that the rows have outgrown -- stop counting as placed (`floor`), and the repair moves
    /// them, and only them, once the index has caught up. The last cut of a load falls
    /// anywhere between half of it and all of it, so between an eighth and a quarter of the
    /// load is written twice. With one cut for eight times the rows, and every document
    /// written before a cut unplaced by it, that was between an eighth and all of it.
    ///
    /// The first cut unplaces the rows the index had in order before: stretches cut anew lie
    /// across its segments. So it waits until half as many changes are held as there were
    /// such rows, which then are a third of what there is at most; and an index with more in
    /// order than twice `OPEN_UNCUT_ROWS` is left alone (`plain`), its lagging changes written
    /// as they come.
    fn cut_open(&mut self, index_rows: u64) {
        let Some(open) = &mut self.open else {
            return;
        };
        if !self.cut {
            let wanted = (open.ordered as usize).div_ceil(2);
            if wanted > OPEN_UNCUT_ROWS {
                self.plain = true;
                return;
            }
            if self.rows < wanted {
                self.cut_at = wanted;
                return;
            }
        }
        let total = index_rows as usize + self.rows;
        // No more stretches than the sample has keys to cut them from.
        let count = total
            .saturating_mul(OPEN_ROOM)
            .div_ceil(self.stretch_rows)
            .clamp(2, OPEN_SAMPLE_KEYS / STRETCH_SAMPLE_ROWS_EACH);
        if self.sample.len() < count * STRETCH_SAMPLE_ROWS_EACH {
            if self.cut {
                open.cut_due = open.grown + OPEN_RETRY_ROWS;
            } else {
                self.cut_at = count * STRETCH_SAMPLE_ROWS_EACH;
            }
            return;
        }
        open.grown = 0;
        open.cut_due = total.saturating_mul(OPEN_GROWTH - 1).max(1);
        self.sample.sort_unstable();
        let sample = &self.sample;
        // Each bound with the epoch of the cut that made it: this one's, or as it was.
        let epoch = self.epoch + 1;
        let cut_into = |keys: &[CommitKey], parts: usize, bounds: &mut Vec<(CommitKey, u64)>| {
            bounds.extend((1..parts).map(|part| (keys[part * keys.len() / parts].clone(), epoch)));
        };
        let mut bounds = Vec::with_capacity(count);
        if self.cut {
            // Each stretch into as many as its share of the keys asks for, its own bounds
            // kept: a stretch of this cut then lies in one of every cut before.
            let mut from = 0;
            for stretch in 0..=self.bounds.len() {
                let to = match self.bounds.get(stretch) {
                    Some(bound) => from + sample[from..].partition_point(|key| key < bound),
                    None => sample.len(),
                };
                let keys = &sample[from..to];
                let parts = (keys.len() * count + sample.len() / 2) / sample.len();
                cut_into(keys, parts.min(keys.len()), &mut bounds);
                if let Some(bound) = self.bounds.get(stretch) {
                    bounds.push((bound.clone(), self.bound_epochs[stretch]));
                }
                from = to;
            }
        } else {
            cut_into(sample, count, &mut bounds);
        }
        // Of two bounds at one key, the earlier cut's is the one kept.
        bounds.dedup_by(|later, kept| {
            let same = later.0 == kept.0;
            if same {
                kept.1 = kept.1.min(later.1);
            }
            same
        });
        if self.cut && bounds.len() == self.bounds.len() {
            // As many stretches as the sample can bound already: the cut would only unplace
            // documents. The stretches the rows outgrow from here on are the repair's.
            return;
        }
        let held: Vec<HeldRow> = self
            .buckets
            .iter_mut()
            .flat_map(|bucket| bucket.drain(..))
            .flatten()
            .collect();
        (self.bounds, self.bound_epochs) = bounds.into_iter().unzip();
        self.cut = true;
        self.epoch = epoch;
        if open.first == 0 {
            open.first = self.epoch;
        }
        self.floor = self.epoch.saturating_sub(OPEN_KEPT_CUTS).max(open.first);
        self.buckets = (0..=self.bounds.len()).map(|_| Vec::new()).collect();
        self.at.clear();
        self.rows = 0;
        for row in held {
            self.hold(row);
        }
    }

    fn hold(&mut self, row: HeldRow) {
        let bucket = self.bounds.partition_point(|bound| *bound <= row.0);
        self.at
            .entry(row.1)
            .or_default()
            .push((bucket as u32, self.buckets[bucket].len() as u32));
        self.buckets[bucket].push(Some(row));
        self.rows += 1;
    }

    /// Cuts the order into stretches of as many of the held rows each, if there are enough
    /// rows for the stretches the build's estimated size asks for; `plain` if it has none, or
    /// one stretch would do.
    fn cut(&mut self) {
        let mut tokens: Vec<u64> = self.buckets[0].iter().flatten().map(|row| row.2).collect();
        let Some(rows) = estimate_rows(&mut tokens) else {
            self.plain = true;
            return;
        };
        let count = (rows as usize).div_ceil(self.stretch_rows).min(STRETCH_MAX);
        if count < 2 {
            // One stretch is the whole order: nothing to hold the rows for.
            self.plain = true;
            return;
        }
        if self.rows < count * STRETCH_SAMPLE_ROWS_EACH {
            self.cut_at = count * STRETCH_SAMPLE_ROWS_EACH;
            return;
        }
        let mut held: Vec<HeldRow> = self.buckets[0].drain(..).flatten().collect();
        held.sort_by(|a, b| a.0.cmp(&b.0));
        self.bounds = (1..count)
            .map(|stretch| held[stretch * held.len() / count].0.clone())
            .collect();
        self.bounds.dedup();
        self.cut = true;
        self.buckets = (0..=self.bounds.len()).map(|_| Vec::new()).collect();
        self.at.clear();
        self.rows = 0;
        for row in held {
            self.hold(row);
        }
    }

    /// Takes out the held documents of `primary_id`, and returns their guards.
    fn remove(&mut self, primary_id: PrimaryId) -> Vec<AsyncInProgress> {
        let mut guards = Vec::new();
        for (bucket, place) in self.at.remove(&primary_id).unwrap_or_default() {
            if let Some(row) = self.buckets[bucket as usize][place as usize].take() {
                self.rows -= 1;
                guards.push(row.4);
            }
        }
        guards
    }

    /// Whether more rows are held than a build keeps: the fullest stretch is to be written.
    fn is_full(&self) -> bool {
        self.cut && self.rows > self.buckets.len() * STRETCH_HELD_ROWS
    }

    /// The rows of one stretch, in the order of their keys: the fullest, or with `first` the
    /// first that holds any.
    fn take(&mut self, first: bool) -> Vec<HeldRow> {
        let bucket = if first {
            self.buckets.iter().position(|bucket| !bucket.is_empty())
        } else {
            (0..self.buckets.len()).max_by_key(|&bucket| self.buckets[bucket].len())
        };
        let Some(bucket) = bucket else {
            return Vec::new();
        };
        self.take_buckets(bucket, bucket)
    }

    /// The rows of the stretches `from..=to`, in the order of their keys.
    fn take_buckets(&mut self, from: usize, to: usize) -> Vec<HeldRow> {
        let mut held: Vec<HeldRow> = self.buckets[from..=to]
            .iter_mut()
            .flat_map(std::mem::take)
            .flatten()
            .collect();
        for row in &held {
            if let Some(places) = self.at.get_mut(&row.1) {
                places.retain(|place| !(from..=to).contains(&(place.0 as usize)));
                if places.is_empty() {
                    self.at.remove(&row.1);
                }
            }
        }
        self.rows -= held.len();
        held.sort_by(|a, b| a.0.cmp(&b.0));
        held
    }

    /// The rows left when the changes have ended, a commit's worth, in the order of their
    /// keys, and the epoch to mark them with: those of the first stretch that holds any, and
    /// for lagging changes those of every stretch that lies with it in one stretch of the
    /// earliest cut still placed (`floor`).
    ///
    /// A stretch a commit took 29 s to write what a load of 10M rows still held when it
    /// ended, 500 stretches of some thousand rows. The stretches of one stretch of that cut
    /// are one cluster, and merge into one segment once the load has ended: written
    /// together they are that segment's rows from the start, a quarter of the commits.
    /// They are marked with that cut's epoch, as wide as they lie; should the load go on
    /// after all and be cut again, they are unplaced with that cut's documents.
    fn take_last(&mut self) -> (Vec<HeldRow>, u64) {
        let Some(bucket) = self.buckets.iter().position(|bucket| !bucket.is_empty()) else {
            return (Vec::new(), self.epoch);
        };
        if self.open.is_none() || self.bound_epochs.len() != self.bounds.len() {
            return (self.take_buckets(bucket, bucket), self.epoch);
        }
        // Bucket `i` lies between bounds `i - 1` and `i`.
        let floor = self.floor;
        let kept = |bound: &u64| *bound <= floor;
        let from = self.bound_epochs[..bucket]
            .iter()
            .rposition(kept)
            .map_or(0, |bound| bound + 1);
        let to = self.bound_epochs[bucket..]
            .iter()
            .position(kept)
            .map_or(self.bounds.len(), |bound| bucket + bound);
        (self.take_buckets(from, to), self.floor)
    }
}

/// What an index holds between its writers: a writer lives for a write session, and the rows
/// held for a later commit, with what marks the documents written where they belong, outlive
/// it. A writer takes it as it is made and gives it back as it ends (`Writer::into_parts`).
struct Hold {
    held: Vec<Option<(CommitKey, TantivyDocument)>>,
    held_at: HashMap<PrimaryId, Vec<usize>>,
    stretches: Option<Stretches>,
    building: bool,
    placed_epoch: u64,
    placed_floor: u64,
}

impl Default for Hold {
    fn default() -> Self {
        Self {
            held: Vec::new(),
            held_at: HashMap::new(),
            stretches: None,
            building: false,
            placed_epoch: 1,
            placed_floor: 1,
        }
    }
}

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
    /// The rows of a build held by stretch of the order, once one has come.
    stretches: Option<Stretches>,
    /// Whether the last change taken was of a row of a full scan: the index is being built,
    /// and its commits start their indexing threads at a lower priority (`commit_writer`).
    building: bool,
    /// What a document written where it belongs is marked with: see `Index::placed_epoch`.
    placed_epoch: u64,
    /// The lowest epoch whose documents are where they belong: see `Index::placed_floor`.
    placed_floor: u64,
}

impl Writer {
    /// The writer of a write session. It holds `threads` of the shared budget, and with four or
    /// more runs two merges at a time.
    fn new(
        index: &tantivy::Index,
        threads: SemaphorePermit<'static>,
        merge_policy: Option<fn() -> Box<dyn MergePolicy>>,
        merge_threads: Option<usize>,
    ) -> anyhow::Result<Self> {
        let merge_threads = merge_threads.unwrap_or(if threads.num_permits() >= 4 { 2 } else { 1 });
        // A benchmark test's switch: another number of merge threads.
        #[cfg(test)]
        let merge_threads = match MERGE_THREADS.load(Ordering::Relaxed) {
            0 => merge_threads,
            threads => threads as usize,
        };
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
        let hold = Hold::default();
        Ok(Self {
            writer,
            threads: indexing,
            permit: threads,
            uncommitted_docs_in_progress_guards: Vec::new(),
            held: hold.held,
            held_at: hold.held_at,
            stretches: hold.stretches,
            building: hold.building,
            placed_epoch: hold.placed_epoch,
            placed_floor: hold.placed_floor,
        })
    }

    /// Takes what the index held since its last writer.
    fn set_hold(&mut self, hold: Hold) {
        self.held = hold.held;
        self.held_at = hold.held_at;
        self.stretches = hold.stretches;
        self.building = hold.building;
        self.placed_epoch = hold.placed_epoch;
        self.placed_floor = hold.placed_floor;
    }

    /// Ends the writer: what the index holds on for the next one, Tantivy's writer, whose
    /// merges are still to be waited for, and the threads to give back after that.
    fn into_parts(self) -> (IndexWriter, Hold, SemaphorePermit<'static>) {
        (
            self.writer,
            Hold {
                held: self.held,
                held_at: self.held_at,
                stretches: self.stretches,
                building: self.building,
                placed_epoch: self.placed_epoch,
                placed_floor: self.placed_floor,
            },
            self.permit,
        )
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
        build: Option<BuildRow>,
    ) -> tantivy::Result<usize> {
        // A row of a build is held by stretch of the order, or, where the build's size is not
        // to be had, written as the other rows are: see `Stretches`.
        let mut doc = doc;
        self.building = in_progress.is_fullscan();
        // A lagging change does not go into the stretches a build left: they were cut for the
        // build's rows, and the index's segments have been merged and split since. It starts
        // stretches of its own; while the build's last rows are still held, it is written as
        // it came.
        let mut build = build;
        if let (Some(stretches), Some(lagging)) = (&self.stretches, build)
            && lagging.lagging.is_some()
            && stretches.open.is_none()
        {
            if stretches.rows == 0 {
                self.stretches = None;
            } else {
                doc.add_u64(stretches.placed, 0);
                build = None;
            }
        }
        // A change that does not lag ends a load through CDC: the index has caught up, or
        // nothing came for long enough. Lagging changes that come later are another load, and
        // their stretches are cut anew. A pause shorter than that leaves the stretches as they
        // are, emptied by the tick that found it (`commit_on_tick`).
        if build.is_none()
            && self
                .stretches
                .as_ref()
                .is_some_and(|stretches| stretches.open.is_some() && stretches.rows == 0)
        {
            self.stretches = None;
        }
        if let (Some(_), Some(build)) = (&key, build) {
            if self.stretches.is_none() {
                let placed = self.writer.index().schema().get_field(build.placed)?;
                self.stretches = Some(Stretches::new(
                    build.stretch_rows as usize,
                    placed,
                    self.placed_epoch,
                    build.lagging,
                ));
            }
            let stretches = self.stretches.as_mut().unwrap();
            if !stretches.plain {
                in_progress.applied();
                let key = key.unwrap();
                stretches.add((key, primary_id, build.token, doc, in_progress));
                if stretches.open_cut_due() {
                    let index_rows = self
                        .writer
                        .index()
                        .searchable_segment_metas()?
                        .iter()
                        .map(|segment| u64::from(segment.num_docs()))
                        .sum();
                    stretches.cut_open(index_rows);
                    if stretches.epoch != self.placed_epoch {
                        self.placed_epoch = stretches.epoch;
                        self.placed_floor = stretches.floor;
                    }
                }
                if stretches.plain {
                    self.write_plain();
                }
                return Ok(self.uncommitted_docs());
            }
            doc.add_u64(stretches.placed, 0);
        }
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
        self.building = in_progress.is_fullscan();
        // A delete reaches the documents written before it, and the held ones are written
        // after: the row's are dropped here instead.
        for at in self.held_at.remove(&primary_id).unwrap_or_default() {
            self.held[at] = None;
        }
        if let Some(stretches) = &mut self.stretches {
            let guards = stretches.remove(primary_id);
            self.uncommitted_docs_in_progress_guards.extend(guards);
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

    /// Writes one stretch of a build's held rows, as contiguous groups in the order of the
    /// keys, one for each thread, marked as placed: the fullest stretch, or with `first` the
    /// first that holds any. Their guards go with the next commit's.
    fn write_stretch(&mut self, first: bool) {
        let Some(stretches) = &mut self.stretches else {
            return;
        };
        let placed = stretches.placed;
        let (held, epoch) = if first {
            stretches.take_last()
        } else {
            (stretches.take(false), stretches.epoch)
        };
        let groups = (held.len() / HELD_GROUP_DOCS).clamp(1, self.threads);
        let size = held.len().div_ceil(groups).max(1);
        let mut group = Vec::with_capacity(size);
        for (_, _, _, mut doc, guard) in held {
            doc.add_u64(placed, epoch);
            group.push(UserOperation::Add(doc));
            self.uncommitted_docs_in_progress_guards.push(guard);
            if group.len() == size {
                self.run(std::mem::replace(&mut group, Vec::with_capacity(size)));
            }
        }
        self.run(group);
    }

    fn run(&mut self, group: Vec<UserOperation>) {
        if group.is_empty() {
            return;
        }
        if let Err(err) = self.writer.run(group) {
            error!("tantivy: failed to add documents: {err}");
        }
    }

    /// Hands the rows of a build held so far to `held`, as rows written as they came: the
    /// build's size is not to be had, or the build ended before it was.
    fn write_plain(&mut self) {
        let Some(stretches) = &mut self.stretches else {
            return;
        };
        let placed = stretches.placed;
        while stretches.rows > 0 {
            for (key, primary_id, _, mut doc, guard) in stretches.take(true) {
                doc.add_u64(placed, 0);
                self.held_at
                    .entry(primary_id)
                    .or_default()
                    .push(self.held.len());
                self.held.push(Some((key, doc)));
                self.uncommitted_docs_in_progress_guards.push(guard);
            }
        }
    }

    /// The commit of a tick. When no row of a build came since the last one, the build has
    /// ended or stalled, and the rows held by stretch are all written: a stretch a commit, so
    /// that no segment holds two.
    fn commit_on_tick(&mut self) -> tantivy::Result<(Opstamp, Vec<AsyncInProgress>)> {
        // A load through CDC that lags comes in bursts: its rows stay held through a pause
        // of fewer ticks than end a lag. Written at the first tick without a change, they
        // would be in the stretches of the cut there is, and the next cut, which they would
        // have gone into for nothing, would have them all written again.
        let quiet = self.stretches.as_mut().is_some_and(|stretches| {
            if std::mem::take(&mut stretches.arrived) {
                stretches.quiet_ticks = 0;
                return false;
            }
            stretches.quiet_ticks += 1;
            stretches.open.is_none() || stretches.quiet_ticks >= OPEN_QUIET_TICKS
        });
        if quiet {
            if self
                .stretches
                .as_ref()
                .is_some_and(|stretches| !stretches.cut)
            {
                self.write_plain();
            }
            self.write_held();
            while self.stretches.as_ref().is_some_and(|held| held.rows > 0) {
                self.write_stretch(true);
                self.commit_writer()?;
            }
            // The stretches stay: a load that lags comes in bursts, and the changes of the
            // next one go on in them (`add_document` ends them).
        }
        self.commit()
    }

    /// Commits the documents to the index and returns the commit opstamp with their in-progress
    /// guards.
    fn commit(&mut self) -> tantivy::Result<(Opstamp, Vec<AsyncInProgress>)> {
        self.write_held();
        // A stretch a commit: two written in one would share the threads' segments.
        let mut opstamp = self.commit_writer()?;
        while self.stretches.as_ref().is_some_and(Stretches::is_full) {
            self.write_stretch(false);
            opstamp = self.commit_writer()?;
        }
        if let Some(stretches) = &mut self.stretches {
            stretches.since_commit = 0;
        }
        Ok((
            opstamp,
            mem::take(&mut self.uncommitted_docs_in_progress_guards),
        ))
    }

    /// Tantivy's commit. For an index being built, from a thread of a lower priority.
    ///
    /// A commit ends the writer's indexing threads and starts new ones, which take the priority
    /// of the thread that starts them, as do the threads they start to compress the stored
    /// values. They are outside the pool and its classes: with four indexes built at once on
    /// four cores they stood beside the search workers as equals, and a search waited for a
    /// CPU behind them (p99 6.9-8.7 ms; 5.0-5.6 ms with them lowered from outside the
    /// process). The threads last until the next commit, so an index whose build has ended
    /// has its own again one commit later. An unprivileged thread cannot raise its priority
    /// back, hence the thread of its own; it is the commit's caller that waits for it.
    fn commit_writer(&mut self) -> tantivy::Result<Opstamp> {
        #[cfg(test)]
        let lower = self.building && !BUILD_PRIORITY_SAME.load(Ordering::Relaxed);
        #[cfg(not(test))]
        let lower = self.building;
        if !lower {
            return self.writer.commit();
        }
        let writer = &mut self.writer;
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .name("build-commit".to_string())
                .spawn_scoped(scope, || {
                    lower_thread_priority();
                    writer.commit()
                })
                .map_err(tantivy::TantivyError::from)?
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        })
    }

    fn uncommitted_docs(&self) -> usize {
        self.uncommitted_docs_in_progress_guards.len()
            + self
                .stretches
                .as_ref()
                .map_or(0, |stretches| stretches.since_commit)
    }

    /// Whether a build's rows are held by stretch of the order.
    fn holds_by_stretch(&self) -> bool {
        self.stretches
            .as_ref()
            .is_some_and(|stretches| stretches.cut)
    }

    /// Whether rows held by stretch are yet to be written.
    fn holds_rows(&self) -> bool {
        self.stretches
            .as_ref()
            .is_some_and(|stretches| stretches.cut && stretches.rows > 0)
    }

    /// Re-adds `docs` under fresh opstamps after deleting whatever carried their terms: the delete
    /// applies to documents added before it, so the new copy survives. For moving rows between
    /// segments; nothing in progress is attached, since the rows were already indexed.
    pub(crate) fn rewrite_documents(
        &mut self,
        docs: impl IntoIterator<Item = (tantivy::Term, TantivyDocument)>,
        places: Option<Places>,
    ) -> tantivy::Result<usize> {
        // A held document of one of these rows would be written after its copy here.
        self.write_plain();
        self.write_held();
        let mut count = 0;
        let Some(places) = places else {
            for (term, doc) in docs {
                self.writer.delete_term(term);
                self.writer.add_document(doc)?;
                count += 1;
            }
            return Ok(count);
        };
        // One delete for all the rows, before any of their new copies: Tantivy applies a delete
        // to every segment, and a term for each row was 14,000 lookups in each of them.
        let (terms, docs): (Vec<_>, Vec<_>) = docs.into_iter().unzip();
        if terms.is_empty() {
            return Ok(0);
        }
        self.writer
            .delete_query(Box::new(MovedRows(Arc::new((places, terms)))))?;
        for doc in docs {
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
            || self
                .stretches
                .as_ref()
                .is_some_and(|stretches| stretches.rows > 0)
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
    /// Whether the last write of the index was a row of a full scan: its reloads are then the
    /// build's too, and wait as its rows and commits do.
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
    ///
    /// The reload of an index being built is background work, as the build's rows and commits
    /// are: nobody searches that index, and as indexing it went before the searches of every
    /// other one, ten times a second for each index being built.
    async fn reload_on_worker(self: &Arc<Self>) {
        let (done_tx, done_rx) = oneshot::channel();
        let inner = Arc::clone(self);
        let building = self.building.load(Ordering::Relaxed);
        // BUILD_RELOAD=indexing, a benchmark test's switch: as before.
        #[cfg(test)]
        let building = building && !RELOAD_INDEXING.load(Ordering::Relaxed);
        self.worker
            .spawn_write_blocking(building, move || {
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
    // Whether a tick asked for the flush: its commit is then the tick's
    // (`Writer::commit_on_tick`).
    ticked: bool,
    // Whether the writer is applying changes or is lent right now.
    busy: bool,
    // Whether the session that runs has not ended by itself yet: one dropped before it ends
    // finds this set.
    cut_off: bool,
    // The sessions started so far, the last of them the one that runs: the `CutOff` of a
    // session that has ended leaves the next one be.
    started: u64,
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
    /// What the last writer left for the next one.
    hold: Mutex<Hold>,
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
    /// How many merges each writer of the index runs at a time, in place of what its
    /// indexing threads give it.
    merge_threads: OnceLock<usize>,
    /// Whether the writer was left with uncommitted documents when it was last looked at.
    uncommitted: AtomicBool,
    /// Set by a kind of index that still needs the writer -- merges it asked for are
    /// running, or it is about to borrow the writer again: the write session keeps the writer
    /// although nothing waits to be written.
    pub(crate) keep_writer: AtomicBool,
    /// Whether a build's rows are held by stretch of the order: see `Stretches`.
    pub(crate) held_by_stretch: AtomicBool,
    /// Whether some of them are yet to be written. The segments there are say nothing of
    /// where those will lie, so until they are written nothing is adopted and nothing repaired:
    /// the tick that ends a lag for the repair may come before the one that writes them.
    pub(crate) rows_held: AtomicBool,
    /// The rows to be held by stretch that wait in the buffer, not yet with the writer.
    held_waiting: AtomicUsize,
    /// A test's switch: the write session gives its thread way as if another waited for it.
    #[cfg(test)]
    gives_way: AtomicBool,
    /// A test's indexing threads, for the indexes it makes to share instead of the process's.
    #[cfg(test)]
    threads: OnceLock<&'static IndexingThreads>,
    /// What a document written where it belongs in the order is marked with
    /// (`BuildRow::placed`). It starts at 1 and goes up when the stretches of lagging changes
    /// are cut (`Stretches::cut_open`).
    pub(crate) placed_epoch: AtomicU64,
    /// What marks a document as where it belongs still: this number or a later one. A cut
    /// leaves the documents of the few cuts before it placed, and the ones written before
    /// those to be placed again.
    pub(crate) placed_floor: AtomicU64,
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
        Self::with_state(
            schema,
            tokenizer_name,
            tokenizer,
            key,
            worker,
            (),
            tantivy::IndexSettings::default(),
        )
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
        settings: tantivy::IndexSettings,
    ) -> anyhow::Result<Self> {
        Self::with_directory(
            memory_directory::MemoryDirectory::default(),
            schema,
            tokenizer_name,
            tokenizer,
            key,
            worker,
            state,
            settings,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn with_directory(
        directory: memory_directory::MemoryDirectory,
        schema: Schema,
        tokenizer_name: &str,
        tokenizer: TextAnalyzer,
        key: &IndexKey,
        worker: async_channel::Sender<Worker>,
        state: E,
        settings: tantivy::IndexSettings,
    ) -> anyhow::Result<Self> {
        let index = tantivy::Index::create(directory, schema.clone(), settings)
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
                started: 0,
                state: WriteSessionState::Idle,
            }),
            hold: Mutex::new(Hold::default()),
            wake,
            drained: Notify::new(),
            _meta_watch: meta_watch,
            handle: watch::Sender::new(()),
            opened: AtomicBool::new(false),
            commit_threshold: AtomicUsize::new(MAX_UNCOMMITTED_THRESHOLD),
            merge_policy: OnceLock::new(),
            merge_threads: OnceLock::new(),
            uncommitted: AtomicBool::new(false),
            keep_writer: AtomicBool::new(false),
            held_by_stretch: AtomicBool::new(false),
            rows_held: AtomicBool::new(false),
            held_waiting: AtomicUsize::new(0),
            #[cfg(test)]
            gives_way: AtomicBool::new(false),
            #[cfg(test)]
            threads: OnceLock::new(),
            placed_epoch: AtomicU64::new(1),
            placed_floor: AtomicU64::new(1),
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

    /// Sets how many merges each writer of the index runs at a time: for an index that asks
    /// for its merges itself, many small ones at once. To be called before the index is
    /// written.
    pub(crate) fn set_merge_threads(&self, threads: usize) {
        _ = self.merge_threads.set(threads);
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

    /// Whether rows held by stretch are yet to be written, or rows that will be held wait in
    /// the buffer: until they are written the segments there are say nothing of where they
    /// will lie.
    pub(crate) fn holds_rows(&self) -> bool {
        self.rows_held.load(Ordering::Relaxed) || self.held_waiting.load(Ordering::Relaxed) > 0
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
        self.held_by_stretch
            .store(writer.holds_by_stretch(), Ordering::Relaxed);
        self.rows_held.store(writer.holds_rows(), Ordering::Relaxed);
        self.placed_epoch
            .store(writer.placed_epoch, Ordering::Relaxed);
        self.placed_floor
            .store(writer.placed_floor, Ordering::Relaxed);
        self.uncommitted
            .store(writer.has_uncommitted_docs(), Ordering::Relaxed);
    }

    /// Commits `writer`, as a tick's commit with `tick`, and hands the guards of what it
    /// wrote to the reader.
    fn commit(&self, writer: &mut Writer, tick: bool) {
        let committed = if tick {
            writer.commit_on_tick()
        } else {
            writer.commit()
        };
        match committed {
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
    /// `commit_threshold` and at the end, there as a tick's commit with `tick`. Their
    /// documents are built here, on the thread of the flush.
    fn apply(
        &self,
        writer: &mut Writer,
        mutations: Vec<Mutation<E>>,
        tick: bool,
        last: bool,
        commit_threshold: usize,
    ) {
        for mutation in mutations {
            let commit = match mutation {
                Mutation::Add {
                    primary_id,
                    commit_key,
                    build,
                    make_doc,
                    in_progress,
                } => {
                    let doc = make_doc(self);
                    let pending = writer
                        .add_document(primary_id, commit_key, doc, in_progress, build)
                        .unwrap_or_else(|err| {
                            error!("tantivy: failed to add document {primary_id:?}: {err}");
                            writer.uncommitted_docs()
                        });
                    if build.is_some() {
                        self.note(writer);
                        self.held_waiting.fetch_sub(1, Ordering::Relaxed);
                    }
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
                self.commit(writer, false);
            }
        }
        // A flush ends committed, so that a writer waiting for the next one holds nothing
        // and can give its thread way.
        if tick && writer.has_uncommitted_docs() {
            self.commit(writer, true);
        } else if last && !tick && writer.uncommitted_docs() > 0 {
            self.commit(writer, false);
        }
        self.note(writer);
    }

    /// Commits `writer` and reloads the reader before returning, for a caller that has to read
    /// what it has just committed rather than wait for the reload task.
    pub(crate) fn commit_and_reload(&self, writer: &mut Writer) -> tantivy::Result<()> {
        let started = std::time::Instant::now();
        let (commit_opstamp, guards) = writer.commit()?;
        LAST_COMMIT_MICROS.store(started.elapsed().as_micros() as u64, Ordering::Relaxed);
        self.reader
            .drop_guards_when_searchable(commit_opstamp, guards);
        let started = std::time::Instant::now();
        let reloaded = self.reader.inner.reload();
        LAST_RELOAD_MICROS.store(started.elapsed().as_micros() as u64, Ordering::Relaxed);
        reloaded
    }
}

impl<E: Send + Sync + 'static> Index<E> {
    /// Asks the write session of the index to flush what is pending, starting one when none
    /// runs and there is something for it: buffered changes, a caller waiting for the
    /// writer, or rows the last writer left held. With `tick` the flush is the tick's.
    fn flush(self: &Arc<Self>, tick: bool) {
        let start = {
            let mut session = self.session.lock().unwrap();
            let start = match session.state {
                WriteSessionState::Idle => {
                    // Rows the last writer left held count as uncommitted, cut into
                    // stretches or not: a session that gave its thread way has them written
                    // by the next.
                    if session.mutations.is_empty()
                        && session.loans.is_empty()
                        && !self.uncommitted.load(Ordering::Relaxed)
                    {
                        return;
                    }
                    session.cut_off = true;
                    session.started += 1;
                    Some(session.started)
                }
                _ => {
                    self.wake.notify_one();
                    None
                }
            };
            session.ticked |= tick;
            session.state = WriteSessionState::Requested;
            start
        };
        // Spawned with the session unlocked: a runtime that shuts down drops the task here,
        // before it runs, and `CutOff` takes the lock as it is dropped.
        if let Some(started) = start {
            tokio::spawn(write_session(
                Arc::clone(self),
                CutOff(Arc::clone(self), started),
            ));
        }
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

/// Ends a write session dropped before it ended by itself -- its runtime is shut down, as it
/// waits or before it ever ran -- so that its callers get no writer: a caller blocked for the
/// writer would wait for ever, and the runtime for that caller.
struct CutOff<E>(Arc<Index<E>>, u64);

impl<E> Drop for CutOff<E> {
    fn drop(&mut self) {
        let mut session = self.0.session.lock().unwrap();
        if session.cut_off && session.started == self.1 {
            session.state = WriteSessionState::Idle;
            session.busy = false;
            session.cut_off = false;
            session.loans.clear();
        }
    }
}

/// Flushes the buffered changes of the index, in turns. A turn waits
/// for an indexing thread and creates a writer. Tantivy merges the segments of the index
/// while the writer lives, so the writer stays until nothing is left to merge, nothing is
/// uncommitted or held, and the index does not ask to keep it (`Index::keep_writer`). When
/// other sessions wait for a thread, the turn ends after a commit instead, once the merges
/// of the writer are done, so that the sessions take turns. Only the flushes take a
/// worker's turn, each on a thread of its own in the worker's place; the session itself
/// waits without blocking a worker thread.
///
/// Between two flushes the session lends the writer to a caller of `Index::lock_writer`,
/// one at a time, with the buffer applied before each.
async fn write_session<E: Send + Sync + 'static>(index: Arc<Index<E>>, _cut_off: CutOff<E>) {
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
                let merge_threads = index.merge_threads.get().copied();
                Writer::new(&index.index, thread, merge_policy, merge_threads)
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
        writer.set_hold(mem::take(&mut *index.hold.lock().unwrap()));

        loop {
            let (mutations, tick, more) = {
                let mut session = index.session.lock().unwrap();
                session.state = WriteSessionState::Running;
                #[cfg(test)]
                let chunk = APPLY_CHUNK.load(Ordering::Relaxed);
                #[cfg(not(test))]
                let chunk = usize::MAX;
                let rest = match session.mutations.len() > chunk {
                    true => session.mutations.split_off(chunk),
                    false => Vec::new(),
                };
                let mutations = mem::replace(&mut session.mutations, rest);
                let more = !session.mutations.is_empty();
                // The tick's commit comes with the last of the buffer.
                let tick = !more && mem::take(&mut session.ticked);
                session.busy = !mutations.is_empty() || tick;
                (mutations, tick, more)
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
                let task = {
                    let index = Arc::clone(&index);
                    move || {
                        index.apply(&mut writer, mutations, tick, !more, commit_threshold);
                        _ = done_tx.send(writer);
                    }
                };
                // BUILD_APPLY=worker, a benchmark test's switch: on the worker's thread.
                #[cfg(test)]
                let on_worker = APPLY_ON_WORKER.load(Ordering::Relaxed);
                #[cfg(not(test))]
                let on_worker = false;
                if on_worker {
                    worker.spawn_write_blocking(background, task).await;
                } else {
                    // On a thread of its own, in a worker's place: see `worker::Place`. With
                    // the pool gone there is no turn to wait for.
                    let place = worker.take_write_place(background).await;
                    tokio::task::spawn_blocking(move || {
                        task();
                        drop(place);
                    });
                }
                let Ok(written) = done_rx.await else {
                    end(&index);
                    return;
                };
                writer = written;
            }
            if more {
                continue;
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
                #[cfg(test)]
                let forced = index.gives_way.load(Ordering::Relaxed);
                #[cfg(not(test))]
                let forced = false;
                writer.uncommitted_docs() == 0
                    && (forced
                        || (awaited && held > threads.share())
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
                let (writer, hold, threads) = writer.into_parts();
                *index.hold.lock().unwrap() = hold;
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

/// How much lower than the process the indexing threads of an index being built run, in
/// levels of `nice`: a level is a factor of 1.25 in the share of a contended CPU, ten of them
/// about a tenth of a search worker's.
const BUILD_NICE_LEVELS: libc::c_int = 10;

/// Lowers the priority of the calling thread, and so of the threads it starts, by
/// `BUILD_NICE_LEVELS`. On Linux a thread has its own `nice`, set through the call that
/// elsewhere sets a process's; where it is not Linux, nothing is done.
fn lower_thread_priority() {
    #[cfg(target_os = "linux")]
    // SAFETY: both calls take plain integers; 0 names the calling thread.
    unsafe {
        // -1 is also a valid priority, so the error is told by errno, cleared first.
        *libc::__errno_location() = 0;
        let own = libc::getpriority(libc::PRIO_PROCESS, 0);
        if own == -1 && *libc::__errno_location() != 0 {
            return;
        }
        libc::setpriority(libc::PRIO_PROCESS, 0, (own + BUILD_NICE_LEVELS).min(19));
    }
}

/// A benchmark test's switch: the tick's commit of an index being built as indexing.
#[cfg(test)]
pub(crate) static TICK_COMMIT_INDEXING: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// A benchmark test's switch: the indexing threads of an index being built at the priority of
/// the others.
#[cfg(test)]
pub(crate) static BUILD_PRIORITY_SAME: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// A benchmark test's switch: the reloads of an index being built as indexing.
#[cfg(test)]
pub(crate) static RELOAD_INDEXING: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// A benchmark test's switch: the threads a writer indexes with, when not zero.
#[cfg(test)]
pub(crate) static WRITER_THREADS: AtomicU64 = AtomicU64::new(0);

/// BUILD_CHUNK, a benchmark test's switch: the most changes of the buffer a write session
/// applies as one task of the pool.
#[cfg(test)]
pub(crate) static APPLY_CHUNK: AtomicUsize = AtomicUsize::new(usize::MAX);

/// BUILD_APPLY=worker, a benchmark test's switch: a flush runs on its worker's thread.
#[cfg(test)]
pub(crate) static APPLY_ON_WORKER: AtomicBool = AtomicBool::new(false);

/// BUILD_MERGE_THREADS, a benchmark test's switch: the merge threads of each writer.
#[cfg(test)]
pub(crate) static MERGE_THREADS: AtomicU64 = AtomicU64::new(0);

/// BUILD_BUDGET, a benchmark test's switch: the indexing threads the writers share, as a
/// node with that many workers has, each writer taking its share of them. To be set before the first index of the process is written.
#[cfg(test)]
pub(crate) static BENCH_INDEXING_THREADS: AtomicU64 = AtomicU64::new(0);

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

/// Builds the document of a row, on the thread of the flush, with the index the document goes to.
type MakeDoc<E> = Box<dyn FnOnce(&Index<E>) -> TantivyDocument + Send>;

enum Mutation<E> {
    Add {
        primary_id: PrimaryId,
        commit_key: Option<CommitKey>,
        build: Option<BuildRow>,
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
            let held = mutations
                .iter()
                .filter(|mutation| matches!(mutation, Mutation::Add { build: Some(_), .. }))
                .count();
            index.held_waiting.fetch_add(held, Ordering::Relaxed);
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
        self.add_document_with(primary_id, in_progress, None, None, move |index| {
            create_doc(&index.schema, primary_id, &document)
        })
        .await;
    }

    /// Adds the document `make_doc` builds, for an index whose documents carry more than the
    /// text. It runs on the thread of the flush, with the index the document goes to. With a `commit_key`
    /// the documents of a commit are written in the order of their keys.
    pub(crate) async fn add_document_with(
        &mut self,
        primary_id: PrimaryId,
        mut in_progress: AsyncInProgress,
        commit_key: Option<CommitKey>,
        build: Option<BuildRow>,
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
                build,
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
                .add_document(1.into(), key(30), doc(1, "one"), guard(), None)
                .unwrap();
            writer
                .add_document(2.into(), key(10), doc(2, "gone"), guard(), None)
                .unwrap();
            writer
                .add_document(3.into(), key(20), doc(3, "old"), guard(), None)
                .unwrap();
            writer
                .add_document(4.into(), key(5), doc(4, "four"), guard(), None)
                .unwrap();
            writer.rm_document(2.into(), term(2), guard());
            writer.rm_document(3.into(), term(3), guard());
            writer
                .add_document(3.into(), key(20), doc(3, "new"), guard(), None)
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
            build: None,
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

    /// A write session that gives its thread way while rows are held leaves them to the
    /// index, and the session a later tick starts writes them: rows too few to be cut into
    /// stretches as well.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rows_held_when_a_session_gives_way_are_written_by_the_next() {
        let mut schema = Schema::builder();
        schema.add_u64_field("primary_id", INDEXED | STORED | FAST);
        schema.add_text_field("text", TEXT | STORED);
        schema.add_u64_field("placed", FAST);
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
        index.gives_way.store(true, Ordering::Relaxed);
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let idle = async || {
            while index.session.lock().unwrap().state != WriteSessionState::Idle {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        for id in 1..=3u64 {
            index.held_waiting.fetch_add(1, Ordering::Relaxed);
            index.session.lock().unwrap().mutations.push(Mutation::Add {
                primary_id: id.into(),
                commit_key: Some(CommitKey::from([id])),
                build: Some(BuildRow {
                    token: id << 40,
                    stretch_rows: 6000,
                    placed: "placed",
                    lagging: None,
                }),
                make_doc: Box::new(move |index: &Index| {
                    create_doc(&index.schema, id.into(), "row")
                }),
                in_progress: AsyncInProgress::fullscan(tx.clone()),
            });
        }
        index.flush(false);
        idle().await;
        // Held, with no writer: nothing is written, and the rows keep their guards.
        index.reader.inner.reload().unwrap();
        assert_eq!(index.reader.searcher().num_docs(), 0);
        assert_eq!(index.has_uncommitted_docs(), Some(true));
        assert!(!index.holds_rows());
        assert_eq!(tx.strong_count(), 4);
        // The first tick finds the rows just come, the next writes them.
        for _ in 0..2 {
            index.flush(true);
            idle().await;
        }
        index.reader.inner.reload().unwrap();
        assert_eq!(index.reader.searcher().num_docs(), 3);
        assert_eq!(index.has_uncommitted_docs(), Some(false));
        assert_eq!(tx.strong_count(), 1);
    }

    /// The reload of an index whose last write was a row of a full scan is a background task
    /// of the pool, and of any other index an indexing one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_reload_of_an_index_being_built_is_background_work() {
        use crate::worker::STATS;
        use crate::worker::TaskClass;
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
        // The pool's counters are the process's, and other tests' tasks count too: each
        // class is looked at for what it gained at least.
        let tasks = |class: TaskClass| {
            STATS
                .snapshot()
                .iter()
                .find(|stats| stats.0 == class)
                .map_or(0, |stats| stats.1)
        };
        for (building, class) in [(true, TaskClass::Background), (false, TaskClass::Indexing)] {
            index.reader.set_building(building);
            let before = tasks(class);
            for _ in 0..3 {
                index.reader.inner.reload_on_worker().await;
            }
            // A task is counted as its worker ends it, just after the reload has answered.
            for _ in 0..200 {
                if tasks(class) >= before + 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(tasks(class) >= before + 3, "{class:?}");
        }
    }

    fn random(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        *seed
    }

    /// The tokens a scan has read so far -- the lowest of some ranges of the ring -- say how
    /// many rows the table has; the rows of a few wide partitions do not.
    #[test]
    fn the_rows_of_a_table_are_estimated_from_the_tokens_a_scan_has_read() {
        let mut seed = 0x9e37_79b9_7f4a_7c15;
        let mut table: Vec<u64> = (0..1_000_000).map(|_| random(&mut seed)).collect();
        table.sort_unstable();
        // 128 ranges of as many rows, 36 of them being read, 500 rows into each.
        let mut read: Vec<u64> = table
            .chunks(table.len() / 128)
            .take(36)
            .flat_map(|range| range[..500].to_vec())
            .collect();
        let rows = estimate_rows(&mut read).unwrap();
        assert!((850_000..1_150_000).contains(&rows), "{rows}");

        // Two rows a partition, in a table of 200,000 partitions.
        let mut table: Vec<u64> = (0..200_000).map(|_| random(&mut seed)).collect();
        table.sort_unstable();
        let mut read: Vec<u64> = table
            .chunks(table.len() / 128)
            .take(36)
            .flat_map(|range| range[..250].iter().flat_map(|&token| [token; 2]))
            .collect();
        let rows = estimate_rows(&mut read).unwrap();
        assert!((340_000..460_000).contains(&rows), "{rows}");

        // A hundred rows a partition come together, and lie together: nothing to cut.
        let mut read: Vec<u64> = table[..200]
            .iter()
            .flat_map(|&token| [token; 100])
            .collect();
        assert_eq!(estimate_rows(&mut read), None);
    }

    /// A caller that asks for the writer as the runtime shuts down -- a repair step still at
    /// work on a blocking thread -- gets none, and the runtime ends, though the write session
    /// that would lend the writer is dropped before it runs.
    #[test]
    fn a_writer_asked_for_as_the_runtime_shuts_down_is_refused() {
        // Dropped with the tasks of the runtime, before its blocking threads are waited for.
        struct Dropped(std::sync::mpsc::Sender<()>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                _ = self.0.send(());
            }
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
        let (asked_tx, asked_rx) = std::sync::mpsc::channel();
        runtime.block_on(async {
            let mut schema = Schema::builder();
            schema.add_u64_field("primary_id", INDEXED | STORED | FAST);
            schema.add_text_field("text", TEXT | STORED);
            let index = Arc::new(
                Index::<()>::new(
                    schema.build(),
                    "default",
                    TextAnalyzer::from(SimpleTokenizer::default()),
                    &make_index_key(),
                    crate::worker::new(),
                )
                .unwrap(),
            );
            let dropped = Dropped(dropped_tx);
            tokio::spawn(async move {
                let _dropped = dropped;
                std::future::pending::<()>().await
            });
            tokio::task::spawn_blocking(move || {
                _ = dropped_rx.recv();
                _ = asked_tx.send(index.lock_writer().is_some());
            });
        });
        runtime.shutdown_timeout(std::time::Duration::from_secs(10));
        assert_eq!(
            asked_rx.recv_timeout(std::time::Duration::from_secs(1)),
            Ok(false)
        );
    }

    /// The nice value of each thread of the process whose name starts with `name`, by its id.
    #[cfg(target_os = "linux")]
    fn nice_of_threads(name: &str) -> HashMap<String, i64> {
        let mut found = HashMap::new();
        for task in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
            let comm = std::fs::read_to_string(task.path().join("comm")).unwrap_or_default();
            if !comm.starts_with(name) {
                continue;
            }
            // The fields after the name, which may hold spaces: nice is the 19th of the line.
            let stat = std::fs::read_to_string(task.path().join("stat")).unwrap_or_default();
            let Some(nice) = stat
                .rsplit_once(") ")
                .and_then(|(_, rest)| rest.split(' ').nth(16)?.parse().ok())
            else {
                continue;
            };
            found.insert(task.file_name().to_string_lossy().into_owned(), nice);
        }
        found
    }

    /// The commit of an index being built starts the writer's indexing threads at a lower
    /// priority, and the first commit after a change that is not a build's gives the index
    /// threads of the usual one again.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_indexing_threads_of_an_index_being_built_have_a_lower_priority() {
        // SAFETY: plain integers; 0 names the calling thread.
        let own = i64::from(unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) });
        let lowered = (own + i64::from(BUILD_NICE_LEVELS)).min(19);
        if lowered == own {
            return;
        }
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
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let mut writer = borrow(&index);
        let threads = writer.threads;
        // Other tests of the process have such threads too: only the ones a commit here
        // started are looked at.
        let fresh = |before: &HashMap<String, i64>, nice: i64| {
            nice_of_threads("thrd-tantivy-in")
                .into_iter()
                .filter(|(id, of)| !before.contains_key(id) && *of == nice)
                .count()
        };

        let before = nice_of_threads("thrd-tantivy-in");
        let doc = create_doc(&index.schema, 1.into(), "row");
        let guard = AsyncInProgress::fullscan(tx.clone());
        writer
            .add_document(1.into(), None, doc, guard, None)
            .unwrap();
        writer.commit().unwrap();
        assert!(fresh(&before, lowered) >= threads);

        let before = nice_of_threads("thrd-tantivy-in");
        let doc = create_doc(&index.schema, 2.into(), "row");
        let guard = AsyncInProgress::none();
        writer
            .add_document(2.into(), None, doc, guard, None)
            .unwrap();
        writer.commit().unwrap();
        assert!(fresh(&before, own) >= threads);
    }

    /// The delete of the rows a repair step moves takes the documents the step read where it
    /// read them, looks nowhere in the other segments there were, and still finds the rows in
    /// a segment made since: here the merge of the two there were.
    #[test]
    fn moved_rows_are_deleted_where_they_were_read_and_in_a_segment_merged_since() {
        use tantivy::schema::STORED;
        for merged in [false, true] {
            let mut schema = Schema::builder();
            let id = schema.add_u64_field("id", INDEXED | STORED | FAST);
            let index = tantivy::Index::create_in_ram(schema.build());
            let mut writer: IndexWriter = index.writer_with_num_threads(1, 20_000_000).unwrap();
            writer.set_merge_policy(Box::new(tantivy::indexer::NoMergePolicy));
            let add = |writer: &IndexWriter, row: u64| {
                let mut doc = TantivyDocument::default();
                doc.add_u64(id, row);
                writer.add_document(doc).unwrap();
            };
            for row in 0..10 {
                add(&writer, row);
            }
            writer.commit().unwrap();
            for row in 10..20 {
                add(&writer, row);
            }
            writer.commit().unwrap();
            let searcher = index.reader().unwrap().searcher();
            let readers = searcher.segment_readers();
            assert_eq!(readers.len(), 2);
            // The rows 0, 3 and 12 are moved; where they are is read as a repair step reads it.
            let moved = [0u64, 3, 12];
            let mut docs: HashMap<SegmentId, Vec<tantivy::DocId>> = HashMap::new();
            for reader in readers {
                let column = reader.fast_fields().u64("id").unwrap();
                let read: Vec<_> = (0..reader.max_doc())
                    .filter(|&doc| moved.contains(&column.first(doc).unwrap()))
                    .collect();
                if !read.is_empty() {
                    docs.insert(reader.segment_id(), read);
                }
            }
            let live = readers.iter().map(|reader| reader.segment_id()).collect();
            if merged {
                let ids: Vec<_> = readers.iter().map(|reader| reader.segment_id()).collect();
                writer.merge(&ids).wait().unwrap();
            }
            let terms = moved
                .iter()
                .map(|&row| tantivy::Term::from_field_u64(id, row))
                .collect();
            writer
                .delete_query(Box::new(MovedRows(Arc::new((
                    Places { docs, live },
                    terms,
                )))))
                .unwrap();
            for row in moved {
                add(&writer, row);
            }
            writer.commit().unwrap();
            let searcher = index.reader().unwrap().searcher();
            let mut rows = Vec::new();
            for reader in searcher.segment_readers() {
                let column = reader.fast_fields().u64("id").unwrap();
                rows.extend(
                    (0..reader.max_doc())
                        .filter(|&doc| {
                            reader
                                .alive_bitset()
                                .is_none_or(|alive| alive.is_alive(doc))
                        })
                        .map(|doc| column.first(doc).unwrap()),
                );
            }
            rows.sort_unstable();
            assert_eq!(rows, (0..20).collect::<Vec<u64>>(), "merged: {merged}");
        }
    }

    /// The stretches of lagging changes are cut from the keys that came, not from the rows held
    /// when they are cut: with half of the order just written, and nothing of it held, the cut
    /// still puts half of its bounds there.
    #[test]
    fn lagging_changes_are_cut_by_the_keys_that_came_whatever_is_held() {
        const KEYS: u64 = 1_000_000;
        let mut stretches = Stretches::new(4096, Field::from_field_id(0), 1, Some(0));
        let mut dice = 0x9E37_79B9_7F4A_7C15u64;
        let mut written = 0;
        let mut cuts = 0;
        for id in 0u64.. {
            dice ^= dice << 13;
            dice ^= dice >> 7;
            dice ^= dice << 17;
            let key: CommitKey = Box::new([dice % KEYS]);
            stretches.add((
                key,
                PrimaryId::from(id),
                0,
                TantivyDocument::default(),
                AsyncInProgress::none(),
            ));
            if id % 512 == 0 && stretches.cut {
                written += stretches.take(false).len() as u64;
            }
            if let Some(open) = &stretches.open
                && stretches.cut
                && open.grown + 1 == open.cut_due
            {
                // The lower half of the order written, just before the cut.
                for _ in 0..stretches.buckets.len() / 2 {
                    written += stretches.take(true).len() as u64;
                }
            }
            if stretches.open_cut_due() {
                stretches.cut_open(written);
                cuts += 1;
                if cuts == 4 {
                    break;
                }
            }
        }
        let below = stretches
            .bounds
            .iter()
            .filter(|bound| bound[0] < KEYS / 2)
            .count();
        assert!(stretches.bounds.len() > 200, "{}", stretches.bounds.len());
        assert!(
            below * 5 > stretches.bounds.len() * 2 && below * 5 < stretches.bounds.len() * 3,
            "{below} of {} bounds in the lower half",
            stretches.bounds.len()
        );
    }

    /// Each cut of lagging changes after the first splits the stretches there are and keeps
    /// their bounds, so a stretch of a cut lies in one stretch of every cut before; and it
    /// leaves the documents of the two cuts before it placed, never those from before the
    /// first.
    #[test]
    fn a_cut_of_lagging_changes_keeps_the_bounds_and_the_documents_of_the_cuts_before() {
        let mut stretches = Stretches::new(4096, Field::from_field_id(0), 7, Some(0));
        let mut dice = 0x9E37_79B9_7F4A_7C15u64;
        let mut written = 0;
        let mut cuts: Vec<(Vec<CommitKey>, u64, u64, u64)> = Vec::new();
        for id in 0u64.. {
            dice ^= dice << 13;
            dice ^= dice >> 7;
            dice ^= dice << 17;
            stretches.add((
                Box::new([dice % 1_000_000]),
                PrimaryId::from(id),
                0,
                TantivyDocument::default(),
                AsyncInProgress::none(),
            ));
            if id % 512 == 0 && stretches.cut {
                written += stretches.take(false).len() as u64;
            }
            if stretches.open_cut_due() {
                let epoch = stretches.epoch;
                stretches.cut_open(written);
                if stretches.epoch != epoch {
                    cuts.push((
                        stretches.bounds.clone(),
                        stretches.epoch,
                        stretches.floor,
                        written + stretches.rows as u64,
                    ));
                    if cuts.len() == 5 {
                        break;
                    }
                }
            }
        }
        // The epoch it was made with was 7: the first cut starts the eighth.
        let epochs: Vec<u64> = cuts.iter().map(|cut| cut.1).collect();
        assert_eq!(epochs, [8, 9, 10, 11, 12]);
        let floors: Vec<u64> = cuts.iter().map(|cut| cut.2).collect();
        assert_eq!(floors, [8, 8, 8, 9, 10]);
        for pair in cuts.windows(2) {
            let (before, after) = (&pair[0], &pair[1]);
            assert!(
                before.0.iter().all(|bound| after.0.contains(bound)),
                "the bounds of the cut at {} rows are kept at {}",
                before.3,
                after.3
            );
            // Twice the rows, and twice the stretches, give or take the rounding.
            assert!(after.3 >= before.3 * 2, "{} then {}", before.3, after.3);
            let (fewer, more) = (before.0.len() + 1, after.0.len() + 1);
            assert!(
                more * 10 >= fewer * 18 && more * 10 <= fewer * 22,
                "{fewer} stretches cut into {more}"
            );
            assert!(after.0.is_sorted(), "the bounds in order");
        }

        // What is held when the changes end is written a stretch of the earliest cut still
        // placed at a time, the stretches of the last cut that lie in it together, and
        // marked with that cut's epoch.
        let kept: Vec<CommitKey> = stretches
            .bounds
            .iter()
            .zip(&stretches.bound_epochs)
            .filter(|&(_, &epoch)| epoch <= stretches.floor)
            .map(|(bound, _)| bound.clone())
            .collect();
        assert_eq!(kept, cuts[2].0, "the bounds of the cut of epoch 10");
        let bounds = stretches.bounds.clone();
        let held = stretches.rows;
        let mut taken = 0;
        for stretch in 0..=kept.len() {
            let (rows, epoch) = stretches.take_last();
            assert_eq!(epoch, 10);
            assert!(
                rows.is_sorted_by(|a, b| a.0 <= b.0),
                "in the order of the keys"
            );
            let within = |key: &CommitKey| kept.partition_point(|bound| bound <= key);
            assert!(rows.iter().all(|row| within(&row.0) == stretch));
            let mut last_cut: Vec<usize> = rows
                .iter()
                .map(|row| bounds.partition_point(|bound| *bound <= row.0))
                .collect();
            last_cut.dedup();
            assert!(
                (3..=5).contains(&last_cut.len()),
                "{} stretches of the last cut written together",
                last_cut.len()
            );
            taken += rows.len();
        }
        assert_eq!(taken, held);
        assert_eq!(stretches.rows, 0);
    }

    /// The rows of a build, which come in no order, are held and written a stretch of the
    /// order at a time: every segment holds the rows of one stretch, marked as placed. A row
    /// keeps its guard until it is written, and one removed while held is not written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_rows_of_a_build_are_written_a_stretch_of_the_order_at_a_time() {
        const ROWS: u64 = 60_000;
        let mut schema = Schema::builder();
        schema.add_u64_field("primary_id", INDEXED | STORED | FAST);
        schema.add_text_field("text", TEXT | STORED);
        schema.add_u64_field("key", FAST);
        schema.add_u64_field("placed", FAST);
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
        // No merges: the segments are looked at as they were written.
        index.set_merge_policy(|| Box::new(tantivy::indexer::NoMergePolicy));
        let key_field = index.schema.get_field("key").unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let mut seed = 0x2545_f491_4f6c_dd1d;
        // A scan of one range over the whole ring: the tokens going up.
        let mut tokens: Vec<u64> = (0..ROWS).map(|_| random(&mut seed)).collect();
        tokens.sort_unstable();
        let mut writer = borrow(&index);
        for id in 1..=ROWS {
            let key = random(&mut seed);
            let mut doc = create_doc(&index.schema, id.into(), "row");
            doc.add_u64(key_field, key);
            let build = BuildRow {
                token: tokens[id as usize - 1],
                stretch_rows: 6000,
                placed: "placed",
                lagging: None,
            };
            let guard = AsyncInProgress::fullscan(tx.clone());
            let uncommitted = writer
                .add_document(
                    id.into(),
                    Some(CommitKey::from([key])),
                    doc,
                    guard,
                    Some(build),
                )
                .unwrap();
            if id == 5 || id == 30_000 {
                let guard = AsyncInProgress::fullscan(tx.clone());
                writer.rm_document(id.into(), create_term(&index.schema, id.into()), guard);
            }
            if uncommitted >= 10_000 {
                index.commit_and_reload(&mut writer).unwrap();
                // The guards left are of the rows not written yet.
                let searchable = index.reader.searcher().num_docs();
                let removed = u64::from(id >= 5) + u64::from(id >= 30_000);
                assert_eq!(tx.strong_count() as u64 - 1, id - removed - searchable);
            }
        }
        assert!(writer.holds_by_stretch());
        let searchable = index.reader.searcher().num_docs();
        assert!((1..ROWS - 2).contains(&searchable), "{searchable}");
        // A tick after the last row writes them all.
        let (opstamp, guards) = writer.commit_on_tick().unwrap();
        index.reader.drop_guards_when_searchable(opstamp, guards);
        let (opstamp, guards) = writer.commit_on_tick().unwrap();
        index.reader.drop_guards_when_searchable(opstamp, guards);
        index.reader.inner.reload().unwrap();
        drop(writer);
        assert_eq!(tx.strong_count(), 1);

        let searcher = index.reader.searcher();
        assert_eq!(searcher.num_docs(), ROWS - 2);
        // The segments' spans, lowest first, fall into ten stretches that do not overlap.
        let mut spans: Vec<(u64, u64, u64)> = searcher
            .segment_readers()
            .iter()
            .map(|segment| {
                let placed = segment.fast_fields().u64("placed").unwrap();
                assert_eq!(placed.min_value(), 1);
                let keys = segment.fast_fields().u64("key").unwrap();
                (
                    keys.min_value(),
                    keys.max_value(),
                    u64::from(segment.num_docs()),
                )
            })
            .collect();
        spans.sort_unstable();
        let mut stretches: Vec<(u64, u64)> = Vec::new();
        for (min, max, rows) in spans {
            match stretches.last_mut() {
                Some((reach, held)) if min <= *reach => {
                    *reach = (*reach).max(max);
                    *held += rows;
                }
                _ => stretches.push((max, rows)),
            }
        }
        assert_eq!(stretches.len(), 10, "{stretches:?}");
        for (_, rows) in stretches {
            assert!((4500..7500).contains(&rows), "{rows}");
        }
    }
}
