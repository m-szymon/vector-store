/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use crate::PrimaryKey;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use tokio::sync::Semaphore;
use tokio::sync::watch;
use tracing::info;
use uuid::Uuid;

/// How many changes read by one reader and not yet by the other are remembered. Past it the
/// oldest are forgotten, and the other reader fetches those rows again.
const REMEMBERED: usize = 1 << 20;

/// How often, in changes read, the counts are logged.
const LOG_EVERY: u64 = 1 << 20;

/// A change in the CDC log: the row's primary key and the time of the log row.
pub(super) type Change = (PrimaryKey, Uuid);

/// The outcome of a row fetch: `None` while it runs, then whether it succeeded.
pub(super) type Outcome = Option<bool>;

/// The row fetches of the two CDC readers of an index: the permits they share, and the changes one
/// reader has read and the other not yet.
///
/// Both readers read every change in the log, the wide one only later, to catch the log rows that
/// arrive after the fine one has passed their time. A change both read needs its row fetched once:
/// the reader that reads it first fetches it, and the other one fetches it only if that fetch
/// failed. While the readers catch up after a load, they read the same changes at the same time,
/// and this halves the rows fetched from the base table.
pub(crate) struct CdcFetches {
    permits: Arc<Semaphore>,
    read: Mutex<Read>,
    index: String,
}

#[derive(Default)]
struct Read {
    changes: HashMap<Change, watch::Receiver<Outcome>>,
    order: VecDeque<Change>,
    first: u64,
    second: u64,
    forgotten: u64,
}

/// What a reader does with a change.
pub(super) enum Claim {
    /// The other reader has not read it: fetch the row and send the outcome.
    First(watch::Sender<Outcome>),
    /// The other reader has: fetch the row only if its fetch fails.
    Second(watch::Receiver<Outcome>),
}

impl CdcFetches {
    pub(crate) fn new(permits: usize, index: String) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(permits)),
            read: Mutex::new(Read::default()),
            index,
        }
    }

    pub(crate) fn permits(&self) -> Arc<Semaphore> {
        Arc::clone(&self.permits)
    }

    /// Records that a reader has read this change, and tells it whether it is the first to.
    pub(super) fn claim(&self, change: Change) -> Claim {
        let mut read = self.read.lock().unwrap();
        let claim = if let Some(outcome) = read.changes.remove(&change) {
            read.second += 1;
            Claim::Second(outcome)
        } else {
            read.first += 1;
            if read.order.len() >= REMEMBERED
                && let Some(oldest) = read.order.pop_front()
                && read.changes.remove(&oldest).is_some()
            {
                read.forgotten += 1;
            }
            let (sender, receiver) = watch::channel(None);
            read.changes.insert(change.clone(), receiver);
            read.order.push_back(change);
            Claim::First(sender)
        };
        if (read.first + read.second).is_multiple_of(LOG_EVERY) {
            info!(
                "{}: CDC changes read first {}, read second {}, forgotten {}, remembered {}",
                self.index,
                read.first,
                read.second,
                read.forgotten,
                read.changes.len()
            );
        }
        claim
    }
}

/// Waits for the other reader's fetch and tells whether it succeeded; a fetch that ended without
/// an outcome, as its task was dropped, did not.
pub(super) async fn fetched(mut outcome: watch::Receiver<Outcome>) -> bool {
    matches!(
        outcome
            .wait_for(Option::is_some)
            .await
            .map(|outcome| *outcome),
        Ok(Some(true))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use scylla::value::CqlValue;

    fn change(key: i32, time: u128) -> Change {
        (
            PrimaryKey::from([CqlValue::Int(key)].into_iter()),
            Uuid::from_u128(time),
        )
    }

    fn first(claim: Claim) -> watch::Sender<Outcome> {
        let Claim::First(sender) = claim else {
            panic!("expected the first read");
        };
        sender
    }

    fn second(claim: Claim) -> watch::Receiver<Outcome> {
        let Claim::Second(receiver) = claim else {
            panic!("expected the second read");
        };
        receiver
    }

    #[tokio::test]
    async fn second_reader_waits_for_the_first_fetch() {
        let fetches = CdcFetches::new(1, "idx".into());
        let sender = first(fetches.claim(change(1, 1)));
        let receiver = second(fetches.claim(change(1, 1)));
        sender.send_replace(Some(true));
        assert!(fetched(receiver).await);
    }

    #[tokio::test]
    async fn second_reader_fetches_after_a_failed_fetch() {
        let fetches = CdcFetches::new(1, "idx".into());
        let sender = first(fetches.claim(change(1, 1)));
        let receiver = second(fetches.claim(change(1, 1)));
        sender.send_replace(Some(false));
        assert!(!fetched(receiver).await);
    }

    #[tokio::test]
    async fn second_reader_fetches_after_a_dropped_fetch() {
        let fetches = CdcFetches::new(1, "idx".into());
        let sender = first(fetches.claim(change(1, 1)));
        let receiver = second(fetches.claim(change(1, 1)));
        drop(sender);
        assert!(!fetched(receiver).await);
    }

    #[test]
    fn a_change_is_read_second_once() {
        let fetches = CdcFetches::new(1, "idx".into());
        first(fetches.claim(change(1, 1)));
        second(fetches.claim(change(1, 1)));
        first(fetches.claim(change(1, 1)));
    }

    #[test]
    fn a_later_change_of_the_same_row_is_read_first() {
        let fetches = CdcFetches::new(1, "idx".into());
        first(fetches.claim(change(1, 1)));
        first(fetches.claim(change(1, 2)));
        first(fetches.claim(change(2, 1)));
    }

    #[test]
    fn the_oldest_change_is_forgotten_past_the_limit() {
        let fetches = CdcFetches::new(1, "idx".into());
        for time in 0..=REMEMBERED as u128 {
            first(fetches.claim(change(1, time)));
        }
        second(fetches.claim(change(1, 1)));
        second(fetches.claim(change(1, REMEMBERED as u128)));
        first(fetches.claim(change(1, 0)));
    }
}
