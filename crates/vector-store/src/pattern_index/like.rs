/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

//! A LIKE pattern with the rules of ScyllaDB's LIKE operator: the pattern matches the whole
//! value, `%` matches any sequence of characters, `_` matches one character, `\` makes the
//! character after it literal, and a `\` ending the pattern matches `\`.

use super::gram;
use super::gram::Token;
use crate::QueryError;
use anyhow::anyhow;
use regex::Regex;
use tantivy::DocId;
use tantivy::DocSet;
use tantivy::Score;
use tantivy::SegmentReader;
use tantivy::TERMINATED;
use tantivy::TantivyDocument;
use tantivy::Term;
use tantivy::index::SegmentId;
use tantivy::postings::Postings;
use tantivy::postings::SegmentPostings;
use tantivy::postings::TermInfo;
use tantivy::query::AllQuery;
use tantivy::query::ConstScorer;
use tantivy::query::EnableScoring;
use tantivy::query::Query;
use tantivy::query::Scorer;
use tantivy::query::Weight;
use tantivy::query::intersect_scorers;
use tantivy::schema::Field;
use tantivy::schema::IndexRecordOption;
use tantivy::schema::Schema;
use tantivy::schema::Value;
use tantivy::store::StoreReader;

/// The candidates of a pattern: the documents that hold every gram a matching value must hold.
enum Candidates {
    /// The pattern has no gram, so every document is a candidate.
    All(Box<dyn Weight>),
    Grams(GramProbe),
    Phrase(PhraseProbe),
}

/// Opens the documents that hold every one of several grams, one segment at a time.
///
/// A segment whose term dictionary lacks any one of the grams holds no candidate, so it is
/// skipped before a single posting list is opened -- which, for a pattern that occurs in a
/// handful of values, is nearly every segment, and what made a rare long pattern cost a full walk
/// of every segment. The gram last found missing is asked first (move to front): a rare pattern
/// usually has one rare gram, which is absent from nearly every segment, so after the first miss
/// a segment costs one dictionary lookup.
///
/// A segment that holds every gram has its postings built from the entries the check just
/// found, rather than through a `TermQuery` weight per gram, which would look each gram up again
/// and open a field-norm reader an unscored walk never reads. Measured on the 10M-name corpus
/// (`benches/pattern_probe.rs`), that second pass was a third of the walk for 8 to 32
/// characters.
///
/// With `rarest`, only that many of the grams found, those with the fewest documents in the
/// segment, are intersected: the verification drops what the others would have. A long pattern's
/// grams are mostly common ones, and each costs a posting list opened and walked; a few rare ones
/// narrow the candidates nearly as far (`benches/pattern_probe.rs`: at 16 characters, 4 of the
/// pattern's 14 grams took the walk to a quarter, with the same matches).
///
/// With `rarest`, the first segment of [`RANK_MIN_ROWS`] or more that holds every gram also
/// ranks them, rarest first, for the rest of the search: the next segments look up only the
/// rarest and [`SPARE_GRAMS`] more.
/// A segment lacking one of the others is then opened for nothing, and its candidates are
/// dropped by the verification; the grams of a pattern are each looked up in every segment
/// otherwise, which for a long pattern was most of the walk.
struct GramProbe {
    terms: Vec<Term>,
    field: Field,
    found: Vec<TermInfo>,
    /// The segment `found` is of.
    opened: Option<SegmentId>,
    rarest: Option<usize>,
    /// How many of `terms`, from the first, a segment is asked for.
    asked: usize,
    /// Whether the grams are ranked once a search; off, every one is asked in every segment.
    rank: bool,
}

/// The grams looked up past the rarest once they are ranked: a segment where one of the rarest
/// is common still finds rare ones among these.
const SPARE_GRAMS: usize = 2;

/// The rows a segment needs for its counts of the grams to rank them: in a fresh segment of a
/// few rows every gram is about as rare as the next.
const RANK_MIN_ROWS: u32 = 1000;

impl GramProbe {
    fn new(terms: Vec<Term>, field: Field, rarest: Option<usize>, rank: bool) -> Self {
        let found = Vec::with_capacity(terms.len());
        let asked = terms.len();
        Self {
            terms,
            field,
            found,
            opened: None,
            rarest,
            asked,
            rank,
        }
    }

    /// The segment's candidates, or `None` when it certainly holds none.
    fn open(&mut self, segment: &SegmentReader) -> anyhow::Result<Option<Box<dyn Scorer>>> {
        let inverted = segment
            .inverted_index(self.field)
            .map_err(|e| anyhow!("pattern: failed to open the term dictionary: {e}"))?;
        if self.opened != Some(segment.segment_id()) {
            self.opened = None;
            self.found.clear();
            for i in 0..self.asked {
                let info = inverted
                    .get_term_info(&self.terms[i])
                    .map_err(|e| anyhow!("pattern: failed to look a gram up: {e}"))?;
                let Some(info) = info else {
                    self.terms[..=i].rotate_right(1);
                    return Ok(None);
                };
                self.found.push(info);
            }
            // Fewer grams than the pattern has cannot prove a match, and need not: a pattern
            // with more than one gram is always verified.
            if let Some(rarest) = self.rarest
                && rarest < self.found.len()
            {
                if self.rank
                    && self.asked == self.terms.len()
                    && rarest + SPARE_GRAMS < self.terms.len()
                    && segment.num_docs() >= RANK_MIN_ROWS
                {
                    let mut order: Vec<usize> = (0..self.terms.len()).collect();
                    order.sort_by_key(|&i| self.found[i].doc_freq);
                    self.terms = order.iter().map(|&i| self.terms[i].clone()).collect();
                    self.asked = rarest + SPARE_GRAMS;
                }
                self.found.sort_unstable_by_key(|info| info.doc_freq);
                self.found.truncate(rarest);
            }
            self.opened = Some(segment.segment_id());
        }
        let postings = self
            .found
            .iter()
            .map(|info| {
                let postings = inverted
                    .read_postings_from_terminfo(info, IndexRecordOption::Basic)
                    .map_err(|e| anyhow!("pattern: failed to open a gram's postings: {e}"))?;
                Ok(Box::new(ConstScorer::new(postings, 1.0)) as Box<dyn Scorer>)
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(Some(intersect_scorers(postings, segment.max_doc())))
    }
}

/// Opens the documents that hold a run of characters, by the places of its grams: what an index
/// that keeps positions answers a pattern of one run with. Where the grams of [`GramProbe`]
/// nominate, these decide: grams that cover the run, each found at its place in it, are the run.
///
/// The grams that cover the run are few and may be common ones: `\u{2}ab` and `cde` for `abcde%`,
/// the first in every value that starts with `ab`. So the run's other grams narrow the documents
/// as in [`GramProbe`], the rarest of them, up to `rarest` grams in all; their places are not
/// asked. A missing one skips the segment too.
///
/// One thing they cannot tell is where a value ends, if a value may hold the end mark itself. A
/// segment with such a value (it holds [`gram::MARKED`]) has the candidates of a pattern tied to
/// the end checked against the stored value, as without positions.
struct PhraseProbe {
    /// A gram of the run and the places it starts at in the run: none for a gram that only
    /// narrows the documents. The grams with places come first, unless a miss moved a gram to
    /// the front.
    grams: Vec<(Term, Vec<u32>)>,
    /// How many of `grams` have places.
    covering: usize,
    rarest: Option<usize>,
    at_start: bool,
    /// The gram of a value with a mark of its own, for a run tied to the end.
    marked: Option<Term>,
    field: Field,
    /// The grams to open in the segment last opened, each with its places.
    found: Vec<(TermInfo, Vec<u32>)>,
    /// The segment `found` and `proven` are of.
    opened: Option<SegmentId>,
    /// Whether every document the segment last opened gives matches.
    proven: bool,
}

impl PhraseProbe {
    /// `others` are grams of the run; those the phrase holds already are left out.
    fn new(
        phrase: gram::Phrase,
        others: impl Iterator<Item = String>,
        field: Field,
        rarest: Option<usize>,
    ) -> Self {
        let others: Vec<String> = others
            .filter(|other| phrase.grams.iter().all(|(gram, _)| gram != other))
            .collect();
        let covering = phrase.grams.len();
        Self {
            grams: phrase
                .grams
                .into_iter()
                .chain(others.into_iter().map(|gram| (gram, Vec::new())))
                .map(|(gram, places)| (Term::from_field_text(field, &gram), places))
                .collect(),
            covering,
            rarest,
            at_start: phrase.at_start,
            marked: phrase
                .at_end
                .then(|| Term::from_field_text(field, gram::MARKED)),
            field,
            found: Vec::new(),
            opened: None,
            proven: false,
        }
    }

    /// The segment's matches, or `None` when it certainly holds none.
    fn open(&mut self, segment: &SegmentReader) -> anyhow::Result<Option<Box<dyn Scorer>>> {
        let inverted = segment
            .inverted_index(self.field)
            .map_err(|e| anyhow!("pattern: failed to open the term dictionary: {e}"))?;
        if self.opened != Some(segment.segment_id()) {
            self.opened = None;
            self.proven = false;
            self.found.clear();
            for i in 0..self.grams.len() {
                let info = inverted
                    .get_term_info(&self.grams[i].0)
                    .map_err(|e| anyhow!("pattern: failed to look a gram up: {e}"))?;
                let Some(info) = info else {
                    self.grams[..=i].rotate_right(1);
                    return Ok(None);
                };
                self.found.push((info, self.grams[i].1.clone()));
            }
            // Those with places first, then the others by how few documents hold them.
            self.found
                .sort_by_key(|(info, places)| (places.is_empty(), info.doc_freq));
            self.found
                .truncate(self.covering.max(self.rarest.unwrap_or(usize::MAX)));
            self.proven = match &self.marked {
                Some(marked) => inverted
                    .get_term_info(marked)
                    .map_err(|e| anyhow!("pattern: failed to look a gram up: {e}"))?
                    .is_none(),
                None => true,
            };
            self.opened = Some(segment.segment_id());
        }
        // One gram that may stand anywhere is the run wherever it is found.
        let placed = self.at_start
            || self
                .found
                .iter()
                .map(|(_, places)| places.len())
                .sum::<usize>()
                > 1;
        let mut lists = self
            .found
            .iter()
            .map(|(info, places)| {
                let (record, places) = if placed && !places.is_empty() {
                    (IndexRecordOption::WithFreqsAndPositions, places.clone())
                } else {
                    (IndexRecordOption::Basic, Vec::new())
                };
                let postings = inverted
                    .read_postings_from_terminfo(info, record)
                    .map_err(|e| anyhow!("pattern: failed to open a gram's postings: {e}"))?;
                Ok((postings, places))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        // The rarest leads: the others are only asked about its documents.
        lists.sort_by_key(|(postings, _)| postings.doc_freq());
        let mut docs = PhraseDocs {
            lists,
            at_start: self.at_start,
            doc: 0,
            starts: Vec::new(),
            places: Vec::new(),
        };
        let first = docs.lists[0].0.doc();
        docs.settle(first);
        Ok(Some(Box::new(docs)))
    }
}

/// The documents that hold a run of characters, in doc id order: those that hold all of its
/// grams, with a place the run can start at such that every gram is at its own place from there.
struct PhraseDocs {
    /// Never empty. A gram's postings and the places it starts at in the run, none for a gram
    /// whose places are not asked.
    lists: Vec<(SegmentPostings, Vec<u32>)>,
    at_start: bool,
    doc: DocId,
    /// The places in the value the run can start at, by the grams looked at so far.
    starts: Vec<u32>,
    places: Vec<u32>,
}

impl PhraseDocs {
    /// The first document at or after `doc`, where the leading postings stand, that holds the
    /// run.
    fn settle(&mut self, mut doc: DocId) -> DocId {
        'lead: loop {
            if doc == TERMINATED {
                break;
            }
            let (lead, others) = self.lists.split_first_mut().unwrap();
            for (postings, _) in others {
                let mut other = postings.doc();
                if other < doc {
                    other = postings.seek(doc);
                }
                if other > doc {
                    doc = lead.0.seek(other);
                    continue 'lead;
                }
            }
            if self.holds_the_run() {
                break;
            }
            doc = self.lists[0].0.advance();
        }
        self.doc = doc;
        doc
    }

    /// Whether the document all the postings stand at holds the run.
    fn holds_the_run(&mut self) -> bool {
        let mut first = true;
        for (postings, places) in &mut self.lists {
            if places.is_empty() {
                continue;
            }
            self.places.clear();
            postings.positions(&mut self.places);
            for &place in places.iter() {
                // Where the run starts for the gram to be at `place` of it.
                let starts = self
                    .places
                    .iter()
                    .filter_map(|position| position.checked_sub(place));
                if std::mem::take(&mut first) {
                    self.starts.clear();
                    self.starts.extend(starts);
                } else {
                    // Both ascend.
                    let mut starts = starts.peekable();
                    self.starts.retain(|&known| {
                        while starts.next_if(|&start| start < known).is_some() {}
                        starts.peek() == Some(&known)
                    });
                }
                if self.starts.is_empty() {
                    return false;
                }
            }
        }
        // `first` still: no gram's places are asked.
        first || !self.at_start || self.starts.first() == Some(&0)
    }
}

impl DocSet for PhraseDocs {
    fn advance(&mut self) -> DocId {
        let doc = self.lists[0].0.advance();
        self.settle(doc)
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if self.doc >= target {
            return self.doc;
        }
        let doc = self.lists[0].0.seek(target);
        self.settle(doc)
    }

    fn doc(&self) -> DocId {
        self.doc
    }

    fn size_hint(&self) -> u32 {
        self.lists[0].0.doc_freq()
    }
}

impl Scorer for PhraseDocs {
    fn score(&mut self) -> Score {
        1.0
    }
}

/// The grams every stored value matching a LIKE pattern holds, and the matcher a stored value
/// must still pass when the grams do not prove the match.
pub(super) struct LikeQuery {
    field: Field,
    candidates: Candidates,
    matcher: Option<Matcher>,
}

impl LikeQuery {
    /// `min_gram` and `max_gram` are the lengths of the grams the index keeps. A pattern whose
    /// literal characters all stand in runs shorter than `min_gram` has no gram to look up, and
    /// is a [`QueryError`]. With `rarest_grams`, only that many of the pattern's grams are
    /// intersected in a segment, the rarest there. `positions` says the index keeps the places of
    /// its grams: a pattern of one run of characters is then decided by them. The grams are
    /// ranked once a search (see [`GramProbe`]) unless [`Self::rank_grams_off`] says otherwise.
    pub(super) fn new(
        schema: &Schema,
        field: Field,
        pattern: &str,
        min_gram: usize,
        max_gram: usize,
        rarest_grams: Option<usize>,
        positions: bool,
    ) -> anyhow::Result<Self> {
        let framed = gram::framed_pattern(&parse(pattern));
        let grams = gram::grams(&framed, min_gram, max_gram);
        let matcher = matcher_unless_grams_prove_match(&framed, min_gram, max_gram)?;
        let phrase = (positions && matcher.is_some())
            .then(|| gram::phrase(&framed, min_gram, max_gram))
            .flatten();
        let candidates = if let Some(phrase) = phrase {
            Candidates::Phrase(PhraseProbe::new(
                phrase,
                grams.into_iter(),
                field,
                rarest_grams,
            ))
        } else if !grams.is_empty() {
            let terms = grams
                .iter()
                .map(|gram| Term::from_field_text(field, gram))
                .collect();
            Candidates::Grams(GramProbe::new(terms, field, rarest_grams, true))
        } else if framed
            .iter()
            .any(|token| matches!(token, Token::Literal(_)))
        {
            return Err(QueryError(format!(
                "pattern: {pattern:?} has no run of at least min_gram={min_gram} literal \
                characters, which is the shortest the index can look up"
            ))
            .into());
        } else {
            // Scoring is off, as LIKE results are not ordered by a score, so the weight needs
            // only the schema.
            let weight = AllQuery
                .weight(EnableScoring::disabled_from_schema(schema))
                .map_err(|e| anyhow!("pattern: failed to build the query: {e}"))?;
            Candidates::All(weight)
        };
        Ok(Self {
            field,
            candidates,
            matcher,
        })
    }

    /// Whether a candidate of the segment last opened may still not match, so that its stored
    /// value has to be checked (`value_matches`).
    pub(super) fn needs_verification(&self) -> bool {
        self.matcher.is_some() && !self.proven()
    }

    /// Whether the candidates of the segment last opened are matches by the places of their
    /// grams.
    fn proven(&self) -> bool {
        matches!(&self.candidates, Candidates::Phrase(probe) if probe.proven)
    }

    /// Every gram looked up in every segment, as before the grams were ranked once a search.
    pub(super) fn rank_grams_off(&mut self) {
        if let Candidates::Grams(probe) = &mut self.candidates {
            probe.rank = false;
        }
    }

    /// The documents of `segment` that hold every gram of the pattern, in doc id order, the
    /// deleted ones among them, or `None` when the segment certainly holds none.
    pub(super) fn candidates(
        &mut self,
        segment: &SegmentReader,
    ) -> anyhow::Result<Option<Box<dyn Scorer>>> {
        match &mut self.candidates {
            Candidates::All(weight) => weight
                .scorer(segment, 1.0)
                .map(Some)
                .map_err(|e| anyhow!("pattern: failed to run the query: {e}")),
            Candidates::Grams(probe) => probe.open(segment),
            Candidates::Phrase(probe) => probe.open(segment),
        }
    }

    /// At most this many rows of the segment last opened match, `scorer` being its candidates.
    ///
    /// For grams, the rows of the rarest one, not the intersection's own estimate: that takes the
    /// grams for independent, and the grams of a pattern the values do hold come together, so it
    /// falls short by the frequency of each gram past the first.
    pub(super) fn matches_bound(&self, scorer: &dyn Scorer) -> u32 {
        match &self.candidates {
            Candidates::All(_) => scorer.size_hint(),
            Candidates::Grams(probe) => probe
                .found
                .iter()
                .map(|info| info.doc_freq)
                .min()
                .unwrap_or(0),
            Candidates::Phrase(probe) => probe
                .found
                .iter()
                .map(|(info, _)| info.doc_freq)
                .min()
                .unwrap_or(0),
        }
    }

    /// Whether the stored value of a candidate matches the pattern. No value is read when the
    /// grams already prove the match.
    pub(super) fn value_matches(&self, store: &StoreReader, doc_id: DocId) -> anyhow::Result<bool> {
        let Some(matcher) = self.matcher.as_ref().filter(|_| !self.proven()) else {
            return Ok(true);
        };
        let doc: TantivyDocument = store
            .get(doc_id)
            .map_err(|e| anyhow!("pattern: failed to read the document: {e}"))?;
        Ok(doc
            .get_first(self.field)
            .and_then(|value| value.as_str())
            .and_then(gram::unframed)
            .is_some_and(|value| matcher.is_match(value)))
    }
}

/// Consecutive `%` are collapsed into one [`Token::AnySeq`], as they match the same values.
fn parse(pattern: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut chars = pattern.chars();
    while let Some(pattern_char) = chars.next() {
        tokens.push(match pattern_char {
            '\\' => Token::Literal(chars.next().unwrap_or('\\')),
            '%' => Token::AnySeq,
            '_' => Token::AnyChar,
            literal => Token::Literal(literal),
        });
    }
    tokens.dedup_by(|token, previous| *token == Token::AnySeq && *previous == Token::AnySeq);
    tokens
}

/// How a stored value is checked against the pattern.
enum Matcher {
    /// One run of literal characters, tied to the start of the value, to its end, to both or to
    /// neither: compared as text. This is what most patterns are, and a regex costs them tens of
    /// microseconds a query to compile and to warm up, where a page's worth of comparisons costs
    /// a few (2M rows, a page of 20: 97 us a query against 42).
    Literal {
        literal: String,
        at_start: bool,
        at_end: bool,
    },
    Regex(Regex),
}

impl Matcher {
    fn new(framed: &[Token]) -> anyhow::Result<Self> {
        // A framed pattern starts with the start mark or `%`, and ends with the end mark or `%`.
        if let [first, run @ .., last] = framed
            && let Some(literal) = run
                .iter()
                .map(|token| match token {
                    Token::Literal(literal) => Some(*literal),
                    _ => None,
                })
                .collect::<Option<String>>()
        {
            return Ok(Self::Literal {
                literal,
                at_start: *first == Token::ValueStart,
                at_end: *last == Token::ValueEnd,
            });
        }
        regex(framed).map(Self::Regex)
    }

    fn is_match(&self, value: &str) -> bool {
        match self {
            Self::Literal {
                literal,
                at_start,
                at_end,
            } => match (at_start, at_end) {
                (true, true) => value == literal,
                (true, false) => value.starts_with(literal.as_str()),
                (false, true) => value.ends_with(literal.as_str()),
                (false, false) => value.contains(literal.as_str()),
            },
            Self::Regex(regex) => regex.is_match(value),
        }
    }
}

/// What checks the stored value, or `None` when holding every gram already proves a match, so
/// no value has to be read.
fn matcher_unless_grams_prove_match(
    framed: &[Token],
    min_gram: usize,
    max_gram: usize,
) -> anyhow::Result<Option<Matcher>> {
    if gram::grams_prove_match(framed, min_gram, max_gram) {
        return Ok(None);
    }
    Matcher::new(framed).map(Some)
}

/// A regex matching a value that matches the pattern.
fn regex(framed: &[Token]) -> anyhow::Result<Regex> {
    let body: String = framed
        .iter()
        .map(|token| match token {
            Token::AnyChar => ".".to_string(),
            Token::AnySeq => ".*".to_string(),
            Token::Literal(literal) => regex::escape(&literal.to_string()),
            Token::ValueStart => "^".to_string(),
            Token::ValueEnd => "$".to_string(),
        })
        .collect();
    Regex::new(&format!("(?s){body}"))
        .map_err(|e| anyhow!("pattern: failed to build the matcher: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    /// What the matcher of `pattern` says of `value`, which the regex of the pattern has to say
    /// too, whichever of the two the matcher is.
    fn like(pattern: &str, value: &str) -> bool {
        let framed = gram::framed_pattern(&parse(pattern));
        let matches = Matcher::new(&framed).unwrap().is_match(value);
        assert_eq!(regex(&framed).unwrap().is_match(value), matches);
        matches
    }

    #[rstest]
    #[case::whole("abc", true)]
    #[case::prefix("abc%", true)]
    #[case::suffix("%abc", true)]
    #[case::infix("%abc%", true)]
    #[case::escaped(r"%a\%b%", true)]
    #[case::empty("", true)]
    #[case::any_char("a_c", false)]
    #[case::inner_any_seq("a%c", false)]
    #[case::any_chars_only("%_%", false)]
    fn one_literal_run_is_checked_without_a_regex(#[case] pattern: &str, #[case] literal: bool) {
        let framed = gram::framed_pattern(&parse(pattern));
        assert_eq!(
            matches!(Matcher::new(&framed).unwrap(), Matcher::Literal { .. }),
            literal
        );
    }

    /// The rules of ScyllaDB's LIKE.
    #[rstest]
    #[case::literal("abc", "abc", true)]
    #[case::literal("abc", "abcd", false)]
    #[case::case_sensitive("abc", "ABC", false)]
    #[case::empty("", "", true)]
    #[case::empty("", "a", false)]
    #[case::underscore_start("_a", "Шa", true)]
    #[case::underscore_start("_a", "a", false)]
    #[case::underscore_middle("a_c", "abc", true)]
    #[case::underscore_middle("a_c", "ac", false)]
    #[case::underscore_end("a_", "ab", true)]
    #[case::underscore_end("a_", "abc", false)]
    #[case::underscore_consecutive("a__", "abc", true)]
    #[case::underscore_consecutive("a__", "ab", false)]
    #[case::percent_start("%a", "ba", true)]
    #[case::percent_start("%a", "ab", false)]
    #[case::percent_middle("a%z", "az", true)]
    #[case::percent_middle("a%z", "abz", true)]
    #[case::percent_middle("a%z", "za", false)]
    #[case::percent_end("a%", "a", true)]
    #[case::percent_end("a%", "ba", false)]
    #[case::percent_multiple("%a%z%", "xaxzx", true)]
    #[case::percent_multiple("%a%z%", "xzxax", false)]
    #[case::escape_percent(r"a\%", "a%", true)]
    #[case::escape_percent(r"a\%", "ab", false)]
    #[case::escape_underscore(r"a\_", "a_", true)]
    #[case::escape_underscore(r"a\_", "ab", false)]
    #[case::escape_any_char(r"a\b", "ab", true)]
    #[case::single_backslash_at_end(r"a\", r"a\", true)]
    #[case::single_backslash_at_end(r"a\", "a", false)]
    #[case::double_backslash_at_end(r"a\\", r"a\", true)]
    #[case::regex_special_characters(".*+?^$()[]{}|", ".*+?^$()[]{}|", true)]
    #[case::regex_special_characters("a.c", "abc", false)]
    #[case::any_seq_spans_newlines("a%z", "a\nb\nz", true)]
    #[case::any_char_matches_a_newline("a_z", "a\nz", true)]
    #[case::any_char_is_a_code_point_not_a_byte("a_c", "a€c", true)]
    #[case::cjk_any_char_is_one_code_point("__将军", "宇将军", false)]
    fn matcher_matches_like_scylladb(
        #[case] pattern: &str,
        #[case] value: &str,
        #[case] expected: bool,
    ) {
        assert_eq!(like(pattern, value), expected);
    }
}
