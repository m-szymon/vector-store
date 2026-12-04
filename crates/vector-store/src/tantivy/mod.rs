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
use std::sync::RwLock;
use std::sync::RwLockWriteGuard;
use std::sync::TryLockError;
use std::sync::atomic::AtomicU64;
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

pub(crate) struct Writer {
    writer: IndexWriter,
    /// How many threads `writer` indexes with.
    threads: usize,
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
    fn new(index: &tantivy::Index) -> anyhow::Result<Self> {
        // Half as many threads as the pool has workers. They are the writer's own, outside the
        // pool and its policy, and every index has a writer: with as many as workers, four
        // indexes built at once on four cores had sixteen, and the searches of a fifth a p99 of
        // 10.6 ms; with half, 8.2 ms, the builds as fast. What it costs is the repair of a
        // pattern index, which writes through them: 14% longer at 3M rows on an idle node, a
        // third longer at 10M.
        let workers: usize = perf::num_workers().into();
        let threads = (workers / 2).max(1);
        // A benchmark test's switch: another number of threads.
        #[cfg(test)]
        let threads = match WRITER_THREADS.load(Ordering::Relaxed) {
            0 => threads,
            threads => threads as usize,
        };
        let options = IndexWriterOptions::builder()
            .num_worker_threads(threads)
            .build();
        let writer = index
            .writer_with_options(options)
            .map_err(|e| anyhow!("tantivy: failed to create writer: {e}"))?;
        Ok(Self {
            writer,
            threads,
            uncommitted_docs_in_progress_guards: Vec::new(),
            held: Vec::new(),
            held_at: HashMap::new(),
            stretches: None,
            building: false,
            placed_epoch: 1,
            placed_floor: 1,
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

/// A tantivy index with its writer and reader, and `state`: whatever a kind of index keeps
/// alongside, such as caches of per-segment data. The full-text index keeps nothing.
/// A change to an index, as it waits for the writer: see `Index::change`.
enum Change {
    Add {
        primary_id: PrimaryId,
        commit_key: Option<CommitKey>,
        doc: TantivyDocument,
        in_progress: AsyncInProgress,
        /// The uncommitted documents at which the change commits.
        commit_threshold: usize,
        /// What a row of a build brings, to be held by stretch of the order.
        build: Option<BuildRow>,
    },
    Remove {
        primary_id: PrimaryId,
        in_progress: AsyncInProgress,
        commit_threshold: usize,
    },
    Commit,
}

/// The most changes that wait for a held writer in an index's queue. One more waits for the
/// writer on its worker instead, which slows the reader that sends them: a holder of seconds
/// would otherwise let the queue grow with everything written meanwhile.
const CHANGES_WAITING_MAX: usize = 65_536;

/// The writer of an index, held. As it is let go, it applies the changes that came while it
/// was held: see `Index::change`.
pub(crate) struct WriterGuard<'a, E> {
    index: &'a Index<E>,
    held: Option<RwLockWriteGuard<'a, Writer>>,
}

impl<E> Deref for WriterGuard<'_, E> {
    type Target = Writer;

    fn deref(&self) -> &Writer {
        self.held.as_ref().unwrap()
    }
}

impl<E> DerefMut for WriterGuard<'_, E> {
    fn deref_mut(&mut self) -> &mut Writer {
        self.held.as_mut().unwrap()
    }
}

impl<E> Drop for WriterGuard<'_, E> {
    fn drop(&mut self) {
        if let Some(mut writer) = self.held.take() {
            self.index.apply_changes(&mut writer);
        }
        // One queued between the last look at the queue and the writer let go.
        self.index.apply_changes_waiting();
    }
}

pub(crate) struct Index<E = ()> {
    pub(crate) index: tantivy::Index,
    writer: RwLock<Writer>,
    /// The changes that found the writer held, in the order they came: see `change`.
    changes: Mutex<VecDeque<Change>>,
    /// The changes waiting for the writer on their workers now, the queue being full: see
    /// `let_writes_in`.
    writes_waiting: AtomicU64,
    /// Whether a build's rows are held by stretch of the order: see `Stretches`.
    pub(crate) held_by_stretch: std::sync::atomic::AtomicBool,
    /// Whether some of them are yet to be written. The segments there are say nothing of
    /// where those will lie, so until they are written nothing is adopted and nothing repaired:
    /// the tick that ends a lag for the repair may come before the one that writes them.
    pub(crate) rows_held: std::sync::atomic::AtomicBool,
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
        let writer = RwLock::new(Writer::new(&index)?);
        Ok(Self {
            index,
            writer,
            changes: Mutex::new(VecDeque::new()),
            writes_waiting: AtomicU64::new(0),
            held_by_stretch: std::sync::atomic::AtomicBool::new(false),
            rows_held: std::sync::atomic::AtomicBool::new(false),
            placed_epoch: AtomicU64::new(1),
            placed_floor: AtomicU64::new(1),
            reader,
            schema,
            state,
        })
    }

    /// Replaces Tantivy's default merge policy.
    pub(crate) fn set_merge_policy(&self, policy: Box<dyn MergePolicy>) {
        self.lock_writer().writer.set_merge_policy(policy);
    }

    /// Whether the writer holds uncommitted documents, or None while someone holds the writer.
    /// Never waits for the writer: the actors ask on their ticks, and a writer held for seconds --
    /// a pattern index moving rows between segments -- would stop an actor answering anything.
    pub(crate) fn has_uncommitted_docs(&self) -> Option<bool> {
        // A change left in the queue is uncommitted, and the commit asked for it applies it.
        if !self.changes.lock().unwrap().is_empty() {
            return Some(true);
        }
        let writer = self.writer.try_read().ok()?;
        Some(writer.has_uncommitted_docs())
    }

    /// The writer, locked, for a caller that has to read the index and write what it read back
    /// with nothing written in between, as moving rows between segments does. The changes that
    /// come meanwhile are applied as the caller lets it go.
    pub(crate) fn lock_writer(&self) -> WriterGuard<'_, E> {
        WriterGuard {
            index: self,
            held: Some(self.writer.write().unwrap()),
        }
    }

    /// Applies `change` after those that came before it, without waiting for the writer.
    ///
    /// A change runs on a worker, and a writer may be held for most of a second: by a repair
    /// of a pattern index moving rows, by a commit for tens of milliseconds. Waiting for it
    /// there, the changes of one index took every worker in turn, and the searches of every
    /// index waited for the hold to end (p99 275 ms beside a repair). So a change goes into the
    /// index's queue, and whoever has the writer applies the queue in order: this change's
    /// worker if the writer is free, else the holder as it lets go (`WriterGuard`). Only with
    /// `CHANGES_WAITING_MAX` changes waiting does a change wait for the writer on its worker.
    fn change(&self, change: Change) {
        self.change_all(vec![change]);
    }

    /// As `change`, for the changes of one batch, in their order.
    fn change_all(&self, batch: Vec<Change>) {
        if !self.queue_all(batch) {
            self.apply_changes_waiting();
        }
    }

    /// Puts the changes of one batch in the queue, in their order, for `apply_changes_waiting`
    /// to apply. With `CHANGES_WAITING_MAX` waiting it waits for the writer, whose holder has
    /// applied them by then, and returns true.
    fn queue_all(&self, batch: Vec<Change>) -> bool {
        let full = {
            let mut changes = self.changes.lock().unwrap();
            changes.extend(batch);
            changes.len() > CHANGES_WAITING_MAX
        };
        if full {
            self.writes_waiting.fetch_add(1, Ordering::Relaxed);
            let writer = self.lock_writer();
            self.writes_waiting.fetch_sub(1, Ordering::Relaxed);
            drop(writer);
        }
        full
    }

    /// Applies the changes in the queue if the writer is free; if it is held, its holder does.
    fn apply_changes_waiting(&self) {
        while !self.changes.lock().unwrap().is_empty() {
            let mut writer = match self.writer.try_write() {
                Ok(writer) => writer,
                Err(TryLockError::WouldBlock) => return,
                Err(TryLockError::Poisoned(err)) => panic!("tantivy: writer lock poisoned: {err}"),
            };
            self.apply_changes(&mut writer);
        }
    }

    /// Applies the changes in the queue to `writer`, in the order they came.
    fn apply_changes(&self, writer: &mut Writer) {
        loop {
            // The queue is not held while a change is applied: a commit takes long.
            let Some(change) = self.changes.lock().unwrap().pop_front() else {
                return;
            };
            let tick = matches!(change, Change::Commit);
            let commit = match change {
                Change::Add {
                    primary_id,
                    commit_key,
                    doc,
                    in_progress,
                    commit_threshold,
                    build,
                } => {
                    let pending = writer
                        .add_document(primary_id, commit_key, doc, in_progress, build)
                        .unwrap_or_else(|err| {
                            error!("tantivy: failed to add document {primary_id:?}: {err}");
                            writer.uncommitted_docs()
                        });
                    if build.is_some() {
                        self.held_by_stretch
                            .store(writer.holds_by_stretch(), Ordering::Relaxed);
                        self.rows_held.store(writer.holds_rows(), Ordering::Relaxed);
                        self.placed_epoch
                            .store(writer.placed_epoch, Ordering::Relaxed);
                        self.placed_floor
                            .store(writer.placed_floor, Ordering::Relaxed);
                    }
                    pending >= commit_threshold
                }
                Change::Remove {
                    primary_id,
                    in_progress,
                    commit_threshold,
                } => {
                    let term = create_term(&self.schema, primary_id);
                    writer.rm_document(primary_id, term, in_progress) >= commit_threshold
                }
                Change::Commit => writer.has_uncommitted_docs(),
            };
            if commit {
                let committed = if tick {
                    writer.commit_on_tick()
                } else {
                    writer.commit()
                };
                match committed {
                    Ok((commit_opstamp, guards)) => {
                        // The commit of a tick ends the hold of lagging changes.
                        if tick {
                            self.held_by_stretch
                                .store(writer.holds_by_stretch(), Ordering::Relaxed);
                            self.rows_held.store(writer.holds_rows(), Ordering::Relaxed);
                        }
                        self.reader
                            .drop_guards_when_searchable(commit_opstamp, guards)
                    }
                    Err(err) => error!(
                        "tantivy: failed to commit for {}: {err}",
                        self.reader.inner.key
                    ),
                }
            }
        }
    }

    /// Waits, for `limit` at most, until no change waits for the writer on its worker.
    /// For a caller of `lock_writer` that takes the writer again and again: the lock is not
    /// handed over in the order it was asked for, and a thread that releases it and asks at once
    /// gets it back before the ones waiting have woken, so they would wait for the last of its
    /// holds. A repair moving 10M rows in holds of 0.7 s waited for none of its 206 holds, while
    /// a sixth of the rows written meanwhile waited over 10 s; with the writes let in between,
    /// none waited 5 s. The limit keeps a steady stream of writes from stopping the caller.
    pub(crate) fn let_writes_in(&self, limit: Duration) {
        let deadline = std::time::Instant::now() + limit;
        while self.writes_waiting.load(Ordering::Relaxed) > 0
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(1));
        }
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

/// Queues `mutations` for the index's writer, in order: their documents are built here, on
/// the worker, and the changes left for whoever has the writer (`Index::queue_all`).
fn queue<E>(index: &Index<E>, mutations: Vec<Mutation<E>>, commit_threshold: usize) {
    let changes = mutations
        .into_iter()
        .map(|mutation| match mutation {
            Mutation::Add {
                primary_id,
                commit_key,
                build,
                make_doc,
                in_progress,
            } => Change::Add {
                primary_id,
                commit_key,
                doc: make_doc(index),
                in_progress,
                commit_threshold,
                build,
            },
            Mutation::Remove {
                primary_id,
                in_progress,
            } => Change::Remove {
                primary_id,
                in_progress,
                commit_threshold,
            },
        })
        .collect();
    index.queue_all(changes);
}

/// Spawns the task that applies the changes of the index. The changes waiting in the queue
/// are taken together and applied in order as one job on the worker, so the handoff to the
/// worker is paid once per batch instead of once per change.
///
/// A batch is cut into runs of one kind, a job each: the rows of a full scan build an index
/// nobody searches yet, and their job waits for the searches and the live writes of the other
/// indexes (`WorkerExt::spawn_write_blocking`); the changes read from CDC are live writes.
/// One such job of an index runs at a time, so its changes are queued in the order they
/// came, and a live write waits behind the full scan's rows queued before it.
///
/// The job only builds the documents and queues the changes for the writer; a second one,
/// which this task does not wait for, applies the queue (`Index::apply_changes_waiting`).
/// Applying may commit, for tens of milliseconds, and the actor of the index waits on this
/// queue with its searches behind it: with the commit in the job this task waits for, the
/// searches of an index under a steady stream of writes had a p99 of 35 ms for 17-20.
fn spawn_mutations<E: Send + Sync + 'static>(
    index: Arc<Index<E>>,
    worker: async_channel::Sender<Worker>,
    commit_threshold: usize,
) -> mpsc::Sender<Mutation<E>> {
    let capacity = perf::channel_size().into();
    let (tx, mut rx) = mpsc::channel::<Mutation<E>>(capacity);
    tokio::spawn(async move {
        let mut mutations = Vec::with_capacity(capacity);
        while rx.recv_many(&mut mutations, capacity).await > 0 {
            let mut batch = std::mem::replace(&mut mutations, Vec::with_capacity(capacity))
                .into_iter()
                .peekable();
            while let Some(first) = batch.next() {
                let background = first.is_fullscan();
                let mut run = vec![first];
                while let Some(next) = batch.next_if(|next| next.is_fullscan() == background) {
                    run.push(next);
                }
                let (done_tx, done_rx) = oneshot::channel();
                let queued = Arc::clone(&index);
                worker
                    .spawn_write_blocking(background, move || {
                        queue(&queued, run, commit_threshold);
                        _ = done_tx.send(());
                    })
                    .await;
                _ = done_rx.await;
                let queued = Arc::clone(&index);
                worker
                    .spawn_write_blocking(background, move || queued.apply_changes_waiting())
                    .await;
            }
        }
    });
    tx
}

struct IndexHandle<E> {
    index: Arc<Index<E>>,
    mutations: mpsc::Sender<Mutation<E>>,
}

impl<E> Clone for IndexHandle<E> {
    fn clone(&self) -> Self {
        Self {
            index: Arc::clone(&self.index),
            mutations: self.mutations.clone(),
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
    /// Whether the last write was a row of a full scan: the commits of the tick are then the
    /// build's too, and wait as its rows do. See `commit_or_reload`.
    building: bool,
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
            building: false,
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
    /// text. It runs on the worker, with the index the document goes to. With a `commit_key`
    /// the documents of a commit are written in the order of their keys.
    pub(crate) async fn add_document_with(
        &mut self,
        primary_id: PrimaryId,
        in_progress: AsyncInProgress,
        commit_key: Option<CommitKey>,
        build: Option<BuildRow>,
        make_doc: impl FnOnce(&Index<E>) -> TantivyDocument + Send + 'static,
    ) {
        if !self.can_allocate_memory() {
            return;
        }
        let Some(IndexHandle { index, mutations }) = self.get_or_create() else {
            return;
        };
        let background = in_progress.is_fullscan();
        self.building = background;
        index.reader.set_building(background);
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
        let Some(IndexHandle { index, mutations }) = self.get_or_create() else {
            return;
        };
        let background = in_progress.is_fullscan();
        self.building = background;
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

    /// Commits every index with uncommitted documents and requests a reload of every other index
    /// whose committed documents are not searchable yet. An index whose writer is held right now
    /// is left for the next tick rather than waited for.
    pub(crate) async fn commit_or_reload(&self) {
        for IndexHandle { index, .. } in self.indexes.values() {
            let Some(uncommitted) = index.has_uncommitted_docs() else {
                continue;
            };
            if uncommitted {
                let index = Arc::clone(index);
                // BUILD_TICK=indexing, a benchmark test's switch: as before.
                #[cfg(test)]
                let building = self.building && !TICK_COMMIT_INDEXING.load(Ordering::Relaxed);
                #[cfg(not(test))]
                let building = self.building;
                self.worker
                    .spawn_write_blocking(building, move || index.change(Change::Commit))
                    .await;
            } else if index.reader.needs_reload() {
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
                        let mutations = spawn_mutations(
                            Arc::clone(&index),
                            self.worker.clone(),
                            self.commit_threshold,
                        );
                        entry.insert(IndexHandle { index, mutations })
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
    use super::*;

    /// The documents added with a key are written at the commit in the order of the keys; a row
    /// removed before the commit is not written, and one added again after that is there once,
    /// as it was added last.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn held_documents_are_written_in_the_order_of_their_keys_less_the_removed() {
        let mut schema = Schema::builder();
        schema.add_u64_field("primary_id", INDEXED | STORED | FAST);
        schema.add_text_field("text", TEXT | STORED);
        let index = Index::new(
            schema.build(),
            "default",
            TextAnalyzer::from(SimpleTokenizer::default()),
            &make_index_key(),
            crate::worker::new(),
        )
        .unwrap();
        let guard = || AsyncInProgress::fullscan(tokio::sync::mpsc::channel(1).0);
        let doc = |id: u64, text: &str| create_doc(&index.schema, id.into(), text);
        let key = |key: u64| Some(CommitKey::from([key]));
        let term = |id: u64| create_term(&index.schema, id.into());
        {
            let mut writer = index.lock_writer();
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

    /// A change that finds the writer held does not wait for it: the holder applies it as it
    /// lets the writer go, after the changes that came before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_change_that_finds_the_writer_held_is_applied_by_its_holder() {
        let mut schema = Schema::builder();
        schema.add_u64_field("primary_id", INDEXED | STORED | FAST);
        schema.add_text_field("text", TEXT | STORED);
        let index = Index::new(
            schema.build(),
            "default",
            TextAnalyzer::from(SimpleTokenizer::default()),
            &make_index_key(),
            crate::worker::new(),
        )
        .unwrap();
        let add = |id: u64, text: &str| Change::Add {
            primary_id: id.into(),
            commit_key: None,
            doc: create_doc(&index.schema, id.into(), text),
            in_progress: AsyncInProgress::none(),
            commit_threshold: 4,
            build: None,
        };
        let held = index.lock_writer();
        index.change(add(1, "old"));
        index.change(Change::Remove {
            primary_id: 1.into(),
            in_progress: AsyncInProgress::none(),
            commit_threshold: 4,
        });
        index.change(add(1, "new"));
        assert_eq!(held.uncommitted_docs(), 0);
        assert_eq!(index.has_uncommitted_docs(), Some(true));
        drop(held);
        assert_eq!(index.lock_writer().uncommitted_docs(), 3);
        // With the writer free a change is applied at once, and the fourth commits.
        index.change(add(2, "two"));
        assert_eq!(index.lock_writer().uncommitted_docs(), 0);
        index.reader.inner.reload().unwrap();
        let searcher = index.reader.searcher();
        assert_eq!(searcher.num_docs(), 2);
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
        let index = Index::new(
            schema.build(),
            "default",
            TextAnalyzer::from(SimpleTokenizer::default()),
            &make_index_key(),
            crate::worker::new(),
        )
        .unwrap();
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
        let index = Index::new(
            schema.build(),
            "default",
            TextAnalyzer::from(SimpleTokenizer::default()),
            &make_index_key(),
            crate::worker::new(),
        )
        .unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let mut writer = index.lock_writer();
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
        let index = Index::new(
            schema.build(),
            "default",
            TextAnalyzer::from(SimpleTokenizer::default()),
            &make_index_key(),
            crate::worker::new(),
        )
        .unwrap();
        // No merges: the segments are looked at as they were written.
        index.set_merge_policy(Box::new(tantivy::indexer::NoMergePolicy));
        let key_field = index.schema.get_field("key").unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let mut seed = 0x2545_f491_4f6c_dd1d;
        // A scan of one range over the whole ring: the tokens going up.
        let mut tokens: Vec<u64> = (0..ROWS).map(|_| random(&mut seed)).collect();
        tokens.sort_unstable();
        let mut writer = index.lock_writer();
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
