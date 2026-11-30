/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use anyhow::anyhow;
use std::collections::BTreeSet;
use tantivy::tokenizer::NgramTokenizer;
use tantivy::tokenizer::TextAnalyzer;
use tantivy::tokenizer::Token as Gram;
use tantivy::tokenizer::TokenStream;
use tantivy::tokenizer::Tokenizer;

// A gram is a short piece of a value: from `min_gram` to `max_gram` characters that stand next to
// each other, the two lengths being options of the index. The index keeps all grams of every
// value. For example, with 1 and 3 the value `abcd` gives `a`, `b`, `c`, `d`, `ab`, `bc`, `cd`,
// `abc` and `bcd`. The marks around the value (see [`VALUE_START`]) are part of the grams too.

/// Every value is indexed and stored between these two marks. The marks are an optimization for
/// patterns tied to the start or the end of a value: the regex would reject wrong values anyway,
/// but with the marks it has fewer candidates to check. For example, `ab%` looks for the gram
/// `\u{2}ab`, so only values that start with `ab` are candidates. Without the marks it would
/// look for `ab`, so values like `xaby` would be candidates too, and only the regex would reject
/// them. The marks also give the empty pattern a gram, `\u{2}\u{3}`, which only empty values
/// hold. Values that hold these characters themselves still get correct LIKE results.
const VALUE_START: char = '\u{2}';
const VALUE_END: char = '\u{3}';

pub(super) fn framed(value: &str) -> String {
    format!("{VALUE_START}{value}{VALUE_END}")
}

/// The value of a text made by [`framed`], or `None` when the text is not framed.
pub(super) fn unframed(text: &str) -> Option<&str> {
    text.strip_prefix(VALUE_START)?.strip_suffix(VALUE_END)
}

/// With `positions`, each gram is recorded with the place of its first character in the framed
/// value, counted in characters, and a value that holds a frame mark of its own gets the gram
/// [`MARKED`] too: see [`Positioned`].
pub(super) fn build_ngram_analyzer(
    min_gram: usize,
    max_gram: usize,
    positions: bool,
) -> anyhow::Result<TextAnalyzer> {
    let tokenizer = NgramTokenizer::new(min_gram, max_gram, false)
        .map_err(|e| anyhow!("pattern: failed to create the n-gram tokenizer: {e}"))?;
    Ok(if positions {
        TextAnalyzer::builder(Positioned(tokenizer)).build()
    } else {
        TextAnalyzer::builder(tokenizer).build()
    })
}

/// The gram of a value that holds a frame mark of its own, in an index that keeps positions. No
/// framed value without such a mark holds an end mark before a start mark, so the gram is in a
/// value exactly when the value holds a mark. A pattern tied to the end of a value is proven by
/// positions only where no value is marked: in `ab\u{3}x` the gram `ab\u{3}` does not end the
/// value.
pub(super) const MARKED: &str = "\u{3}\u{2}";

/// The n-gram tokenizer with the place of each gram: Tantivy's own reports 0 for every one.
#[derive(Clone)]
struct Positioned(NgramTokenizer);

struct PositionedStream<'a> {
    grams: <NgramTokenizer as Tokenizer>::TokenStream<'a>,
    text: &'a str,
    /// A byte offset in `text` and the number of characters before it.
    at: (usize, usize),
    /// Whether [`MARKED`] is still to come after the grams.
    marked: bool,
}

impl Tokenizer for Positioned {
    type TokenStream<'a> = PositionedStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> PositionedStream<'a> {
        let marks = text
            .bytes()
            .filter(|&byte| byte == VALUE_START as u8 || byte == VALUE_END as u8)
            .count();
        PositionedStream {
            grams: self.0.token_stream(text),
            text,
            at: (0, 0),
            // A framed value has its own two.
            marked: marks > 2,
        }
    }
}

impl PositionedStream<'_> {
    /// The number of characters before byte `offset`, which is not before the last one asked.
    fn chars_before(&mut self, offset: usize) -> usize {
        let (from, chars) = self.at;
        self.at = (offset, chars + self.text[from..offset].chars().count());
        self.at.1
    }
}

impl TokenStream for PositionedStream<'_> {
    fn advance(&mut self) -> bool {
        if self.grams.advance() {
            // The grams come by the place they start at, the shortest first.
            let position = self.chars_before(self.grams.token().offset_from);
            self.grams.token_mut().position = position;
            return true;
        }
        if !std::mem::take(&mut self.marked) {
            return false;
        }
        // After every gram: a term's positions in a value are recorded in the order they come,
        // and a value may hold this gram itself.
        let position = self.chars_before(self.text.len());
        let token = self.grams.token_mut();
        token.text.clear();
        token.text.push_str(MARKED);
        token.position = position;
        token.offset_from = self.text.len();
        token.offset_to = self.text.len();
        true
    }

    fn token(&self) -> &Gram {
        self.grams.token()
    }

    fn token_mut(&mut self) -> &mut Gram {
        self.grams.token_mut()
    }
}

/// A run of characters a matching value holds whole, and where: what a pattern with one run of
/// literal characters and no wildcard but `%` at its ends asks for. In an index that keeps
/// positions the grams of the run, each at its place, prove the match.
pub(super) struct Phrase {
    /// Grams of the run that cover it, each with the places it starts at in the run.
    pub(super) grams: Vec<(String, Vec<u32>)>,
    /// The run starts with the start mark: it is at place 0 of the value.
    pub(super) at_start: bool,
    /// The run ends with the end mark.
    pub(super) at_end: bool,
}

/// The phrase of a framed pattern, or `None` for a pattern that is not one run, whose run is
/// shorter than `min_gram`, or that holds a frame mark typed by the user.
pub(super) fn phrase(framed: &[Token], min_gram: usize, max_gram: usize) -> Option<Phrase> {
    let run = framed.strip_prefix(&[Token::AnySeq]).unwrap_or(framed);
    let run = run.strip_suffix(&[Token::AnySeq]).unwrap_or(run);
    let typed_mark = |token: &Token| matches!(token, Token::Literal(literal) if *literal == VALUE_START || *literal == VALUE_END);
    if run.len() < min_gram.max(1) || run.iter().any(typed_mark) {
        return None;
    }
    let chars = run.iter().map(Token::as_char).collect::<Option<Vec<_>>>()?;
    // Grams of the longest kind end to end, and one more that ends where the run does.
    let length = chars.len().min(max_gram);
    let last = chars.len() - length;
    let mut grams: Vec<(String, Vec<u32>)> = Vec::new();
    for place in (0..last).step_by(length).chain([last]) {
        let gram: String = chars[place..place + length].iter().collect();
        match grams.iter_mut().find(|(known, _)| *known == gram) {
            Some((_, places)) => places.push(place as u32),
            None => grams.push((gram, vec![place as u32])),
        }
    }
    Some(Phrase {
        grams,
        at_start: run.first() == Some(&Token::ValueStart),
        at_end: run.last() == Some(&Token::ValueEnd),
    })
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Token {
    /// A character that must be in the value as it is.
    Literal(char),
    /// `_`: exactly one character.
    AnyChar,
    /// `%`: a sequence of zero or more characters.
    AnySeq,
    /// The start mark of a stored value.
    ValueStart,
    /// The end mark of a stored value.
    ValueEnd,
}

impl Token {
    /// The character the token stands for in a stored value, or `None` for a wildcard.
    pub(super) fn as_char(&self) -> Option<char> {
        match self {
            Token::Literal(literal) => Some(*literal),
            Token::ValueStart => Some(VALUE_START),
            Token::ValueEnd => Some(VALUE_END),
            Token::AnyChar | Token::AnySeq => None,
        }
    }
}

/// The tokens of the pattern as it applies to a stored value: the start mark comes first unless
/// the pattern starts with `%`, and the end mark comes last unless it ends with `%`.
pub(super) fn framed_pattern(tokens: &[Token]) -> Vec<Token> {
    let start = (tokens.first() != Some(&Token::AnySeq)).then_some(Token::ValueStart);
    let end = (tokens.last() != Some(&Token::AnySeq)).then_some(Token::ValueEnd);
    start
        .into_iter()
        .chain(tokens.iter().copied())
        .chain(end)
        .collect()
}

/// A literal run of `min_gram` to `max_gram` characters is a gram itself; a longer one gives all
/// its `max_gram`-long grams, as each shorter piece of it lies inside one of them. A run shorter
/// than `min_gram` gives none: the index keeps no gram that short.
pub(super) fn grams(framed: &[Token], min_gram: usize, max_gram: usize) -> BTreeSet<String> {
    framed
        .split(|token| token.as_char().is_none())
        .filter(|run| run.len() >= min_gram)
        .flat_map(|run| run.windows(run.len().min(max_gram)))
        .map(|gram| gram.iter().filter_map(Token::as_char).collect())
        .collect()
}

/// Only `%`, which matches every value, and `%literal%` with a literal of `min_gram` to
/// `max_gram` characters and no frame mark are proven by their grams: a value holds the gram of
/// the literal exactly when it contains the literal.
pub(super) fn grams_prove_match(framed: &[Token], min_gram: usize, max_gram: usize) -> bool {
    if framed == [Token::AnySeq] {
        return true;
    }
    let [Token::AnySeq, run @ .., Token::AnySeq] = framed else {
        return false;
    };
    (min_gram..=max_gram).contains(&run.len())
        && run.iter().all(|token| {
            // If the pattern holds a start or end mark typed by the user, the grams cannot prove
            // the match, so the regex is needed.
            matches!(
                token,
                Token::Literal(literal) if *literal != VALUE_START && *literal != VALUE_END
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn grams_of(text: &str) -> BTreeSet<String> {
        let mut analyzer = build_ngram_analyzer(1, 3, false).unwrap();
        let mut stream = analyzer.token_stream(text);
        let mut grams = BTreeSet::new();
        while stream.advance() {
            grams.insert(stream.token().text.clone());
        }
        grams
    }

    fn set_of(grams: &[&str]) -> BTreeSet<String> {
        grams.iter().map(|gram| gram.to_string()).collect()
    }

    #[test]
    fn ngram_analyzer_emits_a_gram_for_the_empty_value() {
        assert_eq!(
            grams_of(&framed("")),
            set_of(&["\u{2}", "\u{2}\u{3}", "\u{3}"])
        );
    }

    #[test]
    fn ngram_analyzer_emits_grams_with_frame_marks() {
        assert_eq!(
            grams_of(&framed("ab")),
            set_of(&[
                "\u{2}", "\u{2}a", "\u{2}ab", "a", "ab", "ab\u{3}", "b", "b\u{3}", "\u{3}",
            ])
        );
    }

    fn placed_grams_of(text: &str) -> Vec<(String, usize)> {
        let mut analyzer = build_ngram_analyzer(2, 3, true).unwrap();
        let mut stream = analyzer.token_stream(text);
        let mut grams = Vec::new();
        while stream.advance() {
            grams.push((stream.token().text.clone(), stream.token().position));
        }
        grams
    }

    #[test]
    fn positioned_analyzer_places_each_gram_by_its_first_character() {
        let placed = |grams: &[(&str, usize)]| -> Vec<(String, usize)> {
            grams
                .iter()
                .map(|(gram, place)| (gram.to_string(), *place))
                .collect()
        };
        // Characters, not bytes.
        assert_eq!(
            placed_grams_of(&framed("将a军")),
            placed(&[
                ("\u{2}将", 0),
                ("\u{2}将a", 0),
                ("将a", 1),
                ("将a军", 1),
                ("a军", 2),
                ("a军\u{3}", 2),
                ("军\u{3}", 3),
            ])
        );
    }

    #[test]
    fn positioned_analyzer_marks_a_value_that_holds_a_frame_mark() {
        assert!(
            placed_grams_of(&framed("ab"))
                .iter()
                .all(|(gram, _)| gram != MARKED)
        );
        // After the grams, the value's own among them.
        let grams = placed_grams_of(&framed("\u{3}\u{2}"));
        assert_eq!(grams.last(), Some(&(MARKED.to_string(), 4)));
        assert_eq!(grams.iter().filter(|(gram, _)| gram == MARKED).count(), 2);
    }

    #[test]
    fn phrase_covers_the_run_with_grams_at_their_places() {
        let run = |text: &str| -> Vec<Token> { text.chars().map(Token::Literal).collect() };
        let framed = |tokens: Vec<Token>| -> Vec<Token> {
            [vec![Token::AnySeq], tokens, vec![Token::AnySeq]].concat()
        };
        let grams = |phrase: &Phrase| -> Vec<(String, Vec<u32>)> { phrase.grams.clone() };

        let phrase = phrase(&framed(run("abcdefg")), 2, 3).unwrap();
        assert_eq!(
            grams(&phrase),
            [
                ("abc".to_string(), vec![0]),
                ("def".to_string(), vec![3]),
                ("efg".to_string(), vec![4]),
            ]
        );
        assert!(!phrase.at_start && !phrase.at_end);

        // A gram the run holds twice is looked up once.
        let repeated = super::phrase(&framed(run("aaaaaaa")), 2, 3).unwrap();
        assert_eq!(grams(&repeated), [("aaa".to_string(), vec![0, 3, 4])]);

        // The marks of a pattern tied to the ends are part of the run.
        let tied = super::phrase(&framed_pattern(&run("ab")), 2, 3).unwrap();
        assert_eq!(
            grams(&tied),
            [
                ("\u{2}ab".to_string(), vec![0]),
                ("ab\u{3}".to_string(), vec![1]),
            ]
        );
        assert!(tied.at_start && tied.at_end);

        // Not one run, too short a run, a mark typed by the user.
        let two_runs = [run("abc"), vec![Token::AnyChar], run("def")].concat();
        assert!(super::phrase(&framed(two_runs), 2, 3).is_none());
        assert!(super::phrase(&framed(run("a")), 2, 3).is_none());
        assert!(super::phrase(&framed(run("ab\u{3}c")), 2, 3).is_none());
        assert!(super::phrase(&[Token::AnySeq], 2, 3).is_none());
    }

    #[test]
    fn ngram_analyzer_keeps_whitespace_and_letter_case() {
        let grams = grams_of("a B");

        assert!(grams.contains("a "));
        assert!(grams.contains(" B"));
        assert!(!grams.contains("b"));
    }

    #[test]
    fn ngram_analyzer_emits_cjk_grams_of_up_to_max_gram_chars() {
        assert_eq!(
            grams_of(&framed("将军来了")),
            set_of(&[
                "\u{2}",
                "\u{2}将",
                "\u{2}将军",
                "将",
                "将军",
                "将军来",
                "军",
                "军来",
                "军来了",
                "来",
                "来了",
                "来了\u{3}",
                "了",
                "了\u{3}",
                "\u{3}",
            ])
        );
    }
}
