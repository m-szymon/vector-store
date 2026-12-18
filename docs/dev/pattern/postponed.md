# Pattern index: postponed topics

Things that were implemented in the PoC and taken out, or designed and not started. Each entry
says where the code is, why it is out, and what has to be measured or decided before it returns.

The whole PoC as it stood before any of this was removed is on the branch
`pattern-index-poc-before-rebase-20261118` (vector-store, tip `9c059d2`; ScyllaDB has a branch of
the same name).

## Implemented, then taken out

### 1. Repair order by where searches go ("heat")

- **What it did:** a stretch's fresh rows counted up to nine times as much in the repair's choice
  where the last 4096 searches had opened segments in vain, so that the stretches searched most
  were repaired first.
- **Code:** added in `20a25f3`, removed in `81a5cff`.
- **Why out:** benefit never measured. The one measurement (10M shuffled rows into an empty
  index, searches kept on the middle, the newest or the oldest end) could not show any: there is
  one stretch until ordered segments exist.
- **Before it returns:** measure on a settled index under steady scattered writes, with searches
  (a) kept on one place away from the lowest keys, (b) moving from one place to another,
  (c) spread evenly. It comes back as an index option, off by default, unless (b) and (c) are no
  worse with it.
- **Needs first:** nothing; the handover between the repair's holds (`d07c363`) is in.

### 2. Verification only above the highest unread key ("deferred verification")

- **What it did:** the candidates of a pass of the walk were verified only over the highest key
  left unread; the rest waited for the rows that might push them out of the page.
- **Code:** part of `0ef6d84`, removed in `879932a`.
- **Why out:** on one index of each state, off and on by turns, no cell of the matrix differed in
  time. It saved store reads on an unrepaired index only (49 against 103 a search at most).
- **Before it returns:** measure where the document store is not in memory, which is where a
  store read costs more than a few microseconds.

### 3. Verification on the coordinator

- **What it did:** past `max_gram` ScyllaDB sent `verify: false`, the index answered with
  candidates in order and `verified: false`, and ScyllaDB applied the pattern to the value it
  reads anyway. ScyllaDB index option `verify_candidates`.
- **Code:** vector-store: added in `673e9e2` (stage 5 of the design note), removed in `2044e34`.
  ScyllaDB: `a02f63b420` (the option), `5381acd20c` and `b9d7c4048f` (the request flag and the
  matcher), removed in `a485a1fd8d`.
- **Why out:** measured in September on a design that is gone; never measured on the current walk.
- **Before it returns:** measure store reads and query capacity for a keyword past `max_gram`,
  index verifying against ScyllaDB verifying, on the current walk.

### 4. The `unordered` index

- **What it did:** `'order_by': 'unordered'` kept no sort or token columns, never repaired, and a
  search stopped at the first `n` live matches. No cursor; the request's `offset` paged through
  the matches, stable only between writes.
- **Code:** vector-store: added in `673e9e2`, `4c245c8`, `125900f`; removed in `1c781c6`. ScyllaDB: `422602bda3`, `41da8b3405`, removed in `a485a1fd8d`.
- **Why out:** benefit never measured. It is plausible on a write-heavy table with random keys,
  where table order writes every row twice and searches pay for the fresh tier until the repair
  catches up.
- **Back on a branch (2026-12-17):** vector-store `pattern-index-poc-unordered` (`9faeb226`),
  ScyllaDB `pattern-index-poc-followup` (`6f764b2680`, `068975e2c4`). The index keeps no sort
  slots, caps no segments and rewrites no rows; a search takes the first `limit` live matches,
  segment by segment, and answers one page with no cursor. ScyllaDB asks for the query's whole
  LIMIT, at most 1000 whether paged or not, in one request; it refuses ORDER BY, a range and a
  paging state, and sends a LIKE to an index in table order when the column has both.
- **Measured locally** (3M rows written in random key order beside 8 searchers, three runs of
  each): indexed in 11 s for 18-21 s, 7-24 segments for 115-172, no rows written again for
  about 940,000, 174 MiB of index for 181-190 and a memory peak of 365-370 MiB for 467-479. A
  search took 0.51 ms at p50 for 1.50 and 155-164 ms at p99 for 357-404, at 525-560 searches a
  second for 470-520.
- **Measured on AWS** (run `5b8fca60`, 10M names, two tables loaded one after the other, one
  index each, both built while their table loaded): the ScyllaDB node was at about 99% CPU in
  nearly every phase, so most phases measure it. A keyword of 8 characters was answered 13,633
  times a second for 10,749 (+27%), opening 11.8 segments a search for 52.8; one of 16
  characters 21,151 for 15,076 (+40%), 9.5 segments for 30.2. Short and common keywords, pages
  of 200 and 256 clients did not differ (under 12%). Both indexes caught up 225.8 s after the
  load; the unordered one settled at 19 segments in 31 s for 80 in 73 s. Beside 5,000 new rows a
  second: no rows written again for 201,000 and 295,000 in the two phases, 25 segments at the
  end for 83, the same lag, searches a second +4% and +8%. With 256 clients one ScyllaDB shard
  was at 100% for both indexes, so this run does not say whether an unordered index spreads the
  first pages that table order sends to one shard (run `0818814c`).
- **The walk of a short keyword is slower:** 77 us a search for 10 on AWS, with the index node at
  58% CPU for 35%, though it reads 20 postings for 44. The ordered walk opens a segment's primary
  id column once and keeps it (`layout_for`); the unordered walk opens it on every search, for
  every segment it reads, which is the likely cost (read from the code, not measured). Its walk
  time is the whole search: it records no prepare or page resolve time, so those read 0.
- **The column kept open** (`7984eae1`): the unordered walk keeps a segment's primary id column,
  pruned on the tick like the ordered cache. Locally (3M rows) a page of 20 over every row took
  3.4 us for 10.4 in table order, pages of 200 and 1000 3-10 times less; misses and rare
  keywords stayed slower there, over 370 unmerged segments for 21.
- **Measured on AWS again** (run `b9c2768f`, the same plan with the column kept open; each set
  asked for every match, `limit` 1000 for the common ones; both indexes returned the same mean
  row count in every phase): a keyword of 8 characters 24,098 searches a second for 10,819
  (+123%), p99 3.7 ms for 7.6, 16 segments opened for 53; 16 characters 33,018 for 14,583
  (+126%); 32 characters +85%; a rare keyword of 4 characters +88%; 12-character common keywords
  at `limit` 1000 +76%. Misses +15%; rare keywords of 1 and 2 characters and 8-character common
  ones at 1000 rows level, bound by the ScyllaDB node. The walk took 104 us for 289 (8
  characters) and 10 us for 32 (rare 1 character). Table order's numbers match run `5b8fca60`
  (10,819 for 10,749), so the gain is the kept column. Beside 5,000 new rows a second: +130% and
  +73%, no rows written again for 205,000 and 286,000, 18-19 segments for 83. The ScyllaDB node
  was at 100% CPU under the unordered index in nearly every phase; the index node at 80-85%.
- **Before it returns:** decide what a query without paging means to a user.
- **Cost of leaving it out:**
  - A table whose partitioner is not Murmur3, or whose primary key has a column of a type table
    order does not support, gets no pattern index at all; `unordered` was its way out.
  - The request has no `offset` any more; pages come by `cursor` only.

## Designed or proposed, not started

### 5. Work limit per request

Done (2026-11-23): a request has a budget of time and returns a short page with a cursor when
it ends; see "A budget for a request" in `stage-2-ordering.md`. Left out, each a small addition:

- **A budget in the request.** Done in vector-store (2026-11-30): a request may bring
  `budget_ms`, which shortens the budget the index would give it and never extends it
  (`SearchBudget::for_request`). ScyllaDB sends the time its statement has left for asking
  the index: see the ScyllaDB branch `pattern-index-poc-followup`.
- **A budget per index.** Done in vector-store (2026-11-30): the `search_budget_ms` option
  stands in place of the node's `VECTOR_STORE_PATTERN_SEARCH_BUDGET` for that index, `'0'`
  for no limit. No measurement asks for it yet; it is there for an index whose pages are
  known to be dear, or one that must answer in one request.
- **Reading the rows of one round while the node works on the next.** ScyllaDB does the two in
  turn. It would shorten a page of several rounds.
- **Unsorted segments.** A request over one takes its whole reading and as much again, not the
  budget. Sorting each commit (7) leaves none but what commits of under a block's rows make.

### 6. Positions option

Done in vector-store (2026-11-30): `'positions': 'true'` keeps the place of each gram, and a
pattern of one run of characters is decided by them; see "The places of the grams kept" in
`stage-2-ordering.md`. No stored value is read for such a pattern; the worst cell of the matrix
goes from 1.9 s to 0.1 s; the index is 53% larger and builds about 45% slower. On AWS (runs
`f7f4fb79` and `9c3cdbb2`, 10M names of up to 32 characters): 32% larger; a keyword of 4
characters at the same queries a second with half the index node's CPU; keywords of 8
characters and more between 1% more and 31% fewer queries a second, 16 characters 31% and
16% fewer. So an option, not the default. Left:

- **ScyllaDB does not know the option**, so an index cannot be created with it from CQL yet.
- **Patterns with `_` or an inner `%`** are verified against the stored values as before.
- **A page far into rows in no order** pays a check per posting read, 2.4 times the old cost
  in one cell of 150.
- **Places are kept for every gram**, though only those of `max_gram` characters are asked.
  A second field for the longest grams alone would keep the size down; not tried.

### 7. Sorting each commit

Done (2026-11-23): a commit's rows are held and written in the order of their keys; see "A
commit written in the order of its keys" in `stage-2-ordering.md`. Left open:

- **Rows in no order that do not come from a build.** Since 2026-11-30 the changes read
  from CDC while the index lags are held by stretch as a build's are ("A load through CDC
  held by stretch" in `stage-2-ordering.md`): a 10M load is in order 37% sooner, a 3M one no
  sooner. Left: scattered writes the index keeps up with, and lagging ones on an index with
  over half a million rows in order, are written as they come and repaired; the cuts are
  blind to how long the load goes on, so between an eighth and a quarter of its rows are
  written again (it was between an eighth and all: 37% and 74% of 10M in two AWS runs on
  2026-12-03; since 2026-12-04 a cut keeps the bounds and the documents of the two before
  it, "Cuts that keep the bounds of the ones before" in `stage-2-ordering.md`, measured
  locally, not on AWS); the rows held when a load ends are written a stretch of the earliest cut kept a
  commit, 16 s for a load of 10M; a repair step over a narrow stretch samples the whole fresh tier; the held rows are
  not counted against the memory limit; a lag that hovers around 3 s ends the hold and
  starts it again (a pause of under five ticks no longer does). Also left as before: a build in token order with ordering columns, whose
  rows come in no order of the columns. Run against a real scan once, on one node with 600,000
  rows; not yet on a cluster, nor at a size where the estimate matters more.
- **A keyword in few rows on rows in no order** still costs up to twice what the segment
  read whole does (0.9-1.0 ms for 0.55 ms, a page of 20 on 2M rows; 1.9 ms at first, 1.45 ms
  with the whole read after a pass that met few, and since 2026-11-29 the sweep after a pass
  that met nothing counts). Its bound on the matches is the rarest gram's rows, 25 times the
  candidates of `用户42号`, so a first pass is still made, a look at every run, and where it
  meets a candidate the walk goes on in passes. A closer bound before the first pass would
  save it; the intersection's own estimate takes the grams for independent and falls short.
- **The walk reads a segment at a time.** Since 2026-11-29 in rounds where segments overlap
  and the candidates are mostly false ("Overlapping segments read in rounds"), which took
  1.5 to 2.7 times off the cells that paid for it. Still not a merge by key: each round opens
  every overlapping segment again, and the segment that stops a round has read up to four
  times what the page needed of it. A keyword with a match in a thousand candidates is still
  64 ms a page on 2M unrepaired rows; storing positions (6) would take the candidates away.

### 8. Tuning left as found

- The per-run cap and the halving cost a keyword found only at the far end of the order twice
  (0.11 ms against 0.05 for a page of 20 on a stream index); they save 2 to 10 times in nine
  other cells. What they cost dense keywords before commits were sorted (1.6-1.8x) is gone:
  1.25x in one cell.
- A dense page of 1000 on a stream index costs about 1.5 ms in sorted-vector inserts.
- Time order under random writes: 123 us against 89 us before, one run each, not investigated.

### 9. A stretch of many runs written again

- **What it did:** a repair step leaves its rows a sorted run of their own in the stretch's
  segment, and on a table whose rows are written again and none added no stretch grows past
  the cap, the one thing that writes a segment again in one order. A stretch whose segment
  held more than 16 runs lying among one another was repaired as one past the cap.
- **Code:** on the branch `pattern-index-poc-followup`, in the form that waits for the fresh
  rows (below); it was on this branch from 2026-12-11 to 2026-12-14.
- **Measured locally** (2M rows, 100,000 at random written again 45 times, the index left to
  settle after each): a page of 200 went from 227 us to 465 us without the rule and from 233
  to 243 with it, for 2.3 rows written by the repair for each row written again instead of
  1.0.
- **Measured on AWS** (2026-12-11, 10M names, one index in the order of the sort column,
  6.3M rows given a new place in the order at 5,000 a second beside the searches; run
  `39bad5dd` with the rule, `46007f8d` without): after the writes the walk of a short keyword
  took 13 us with the rule and 25 us without, for 12 before them, and queries a second did
  not differ. Beside the writes the repair fell behind: 401 segments and 835,000 fresh rows
  at the end for 89 and 299,000, 14.5M rows written by the repair for 5.6M, and a keyword of
  8 characters was answered 1.29M times in ten minutes for 3.50M.
- **Why out:** the gain is tens of microseconds of a search on a settled index, and the cost
  under writes is most of the search rate.
- **The form that waits for the fresh rows, on AWS** (2026-12-14, the same plan, run
  `956dc0b1` on this branch at `c63319c2` with the follow-up commits, against the first half
  of run `7b8efcbd` on `c63319c2`): beside the writes it was as without the rule, 4.12M and
  8.12M searches in the two phases for 4.45M and 7.88M, 107 segments and 362,000 fresh rows
  at the end for 93 and 332,000, 5.5M rows written by the repair for 5.4M. After the writes
  the walk of a short keyword took 18 us for 22 without the rule (10 and 13 before the
  writes), short of the first form's 13, and no query a second changed. The burst after the
  writes made the index settle in 104 s for 41.
- **Before it returns:** a measurement where the runs cost a search what the client can
  see. In both forms the gain is under 10 us a search, inside what the client and ScyllaDB
  add to a query.

## Changed on the move onto upstream (2026-11-20)

The series was moved from upstream `4dd84dfe6` onto `25c9b70`, which had gained its own `LIKE`
search (`gram.rs`, `like.rs`). What changed in the series because of it:

- **Every `LIKE` pattern is served.** Upstream parses the whole pattern (`%`, `_`, `\`) and checks
  a candidate with a regex. The series served only `'%kw%'`, `'kw%'` and `'%kw'` and answered any
  other pattern with 400; its own parser and the keyword/kind pair of the search message are
  gone. The ordered walk takes upstream's query: the grams give the candidates, and a candidate
  is checked only when it could enter the page.
- **A pattern without a gram is refused only for `min_gram`.** A pattern whose literal characters
  all stand in runs shorter than `min_gram` is answered with 400, as a keyword shorter than
  `min_gram` was. A pattern with no literal character (`%`, `_`) is served, by reading every row
  of the segments the walk opens, as upstream does. An empty pattern is no longer an error: it
  matches the empty value.
- **A row indexed twice is returned once**, as upstream's search did: the page refuses a second
  document with the primary id of an entry it holds.
- **A stored value is checked as text where the pattern allows, not with upstream's regex.**
  The regex is built for every query and cost a verified query of a page of 20 about 55 us
  (97 us against 42 us on a stream-built index of 2M rows, 2026-11-20). A pattern of one literal
  run (`abc`, `abc%`, `%abc`, `%abc%`) is compared as text; `_` and an inner `%` keep the regex.
- **A pattern tied to an end of the value is always checked against the stored value**, as
  upstream does: a value may hold a frame mark itself. Before, a short `ab%` or `%ab` was one
  exact term and read nothing from the store. Measured on 2M rows (2026-11-20, matrix run
  `up3`): such a pattern costs what any verified one does, one store read per row it returns,
  about 1 us each on a page of 20 and 0.4 us on a page of 1000 (`%新人`: 50 us against 29 us
  for the unchecked `新人` at 20 rows, 1257 us against 876 us at 1000, settled).
- **Dropped: `VECTOR_STORE_PATTERN_INDEXES`.** Upstream removed the full-text flag it was modelled
  on (`6654aaa`), as a gate of a feature under development.
- **Dropped: operations applied in the order they came** (old commit 15). Upstream holds the
  removal of a row in the monitor until its add is applied (`5030ae4`), which covers the race
  the commit was written for. It also kept rows that arrive in the index's order in that order
  in a segment, whichever worker took which: without it, on a stream-built index of 2M rows,
  over 90% of the rows lay in coarse runs and a page of 20 scanned 10 to 70 times the postings
  (2026-11-20, matrix runs `up` and `up2`), and it was restored for that. A commit's rows are
  now written in the order of their keys however they arrive, which gives that layout and more:
  with the commit taken out again the stream state has about 200 sorted runs a segment and no
  coarse one, and the matrix is unchanged (2026-11-23, run `noturn`).
- **Dropped: the series' validator tests**, which called `/like` with keywords. Upstream's
  validator tests of the pattern index stay. None covers the order or the paging.
- **The index size in the statistics skips a segment whose files are gone.** A merge deletes the
  files of the segments it replaced while a searcher from before the reload still lists them;
  reading their size failed the whole statistics read, in about one unit-test run in three.

Measured again on the new base: the page-cost matrix (runs `up`, `up2`, `up3`: settled,
unrepaired and stream). Not measured again: the repair runs, so the repair figures in these
notes are those of the old base. The ScyllaDB side still sends what it
sent; what it may now send (any pattern) and what it must expect (the 400 above) is its part of
the move.

## The worker pool: left out (2026-11-24)

From the plan to give every kind of index one scheduling policy in the pool; see "A build
beside the searches of other indexes" in `stage-2-ordering.md` for what is done.

- **A budget for indexing by default.** Measured and not taken (2026-11-25, "The repair takes
  its turn in the pool" in `stage-2-ordering.md`): at 100 ms the writes under a heavy query
  load took 67% longer and the searches gained nothing. A budget would need the queue to hand
  over more than one short batch each time it runs out.
- **Searches beside several builds at once.** Four indexes built together on four CPUs
  cost the searches of a fifth a p99 of 12-14 ms, mostly for want of cores (4.4 ms on 16);
  see "Searches beside four builds at once". The reloads of a build's index are background
  work too since 2026-11-27. A writer has half as many threads as there are workers; one
  thread, or one background task at a time, would give the searches more and cost the repair
  or the build a third. The searches of 20 ms and more that are left are threads kept from
  a CPU by the writers' and the merges' threads, which run at the searches' own priority
  ("The long searches beside builds are threads without a CPU"). Since 2026-11-30 the
  indexing threads of an index being built run at a lower priority (p99 7.0-8.6 to 4.7-5.3
  ms). Not lowered: the merges' threads, and the indexing threads under a repair, whose
  commits are background work as well but whose index takes live writes meanwhile.
- **Merges are outside the pool.** They run on Tantivy's threads, as the repair's own writing
  of segments does; a place covers only the repair's thread.
- **The vector index's writes as indexing.** Everything of it is in the search class, its adds,
  removals and reserves too, which counts them into the share the searches' floor protects.
- **The build's own commit.** It holds two workers for about 30 ms, ten times a second: the
  rest of the p99 beside a build. A commit off the pool, or the writes of a build sent a batch
  at a time (VECTOR-1186), would leave them.
- **The monitor waits with its build.** While a build's rows wait for their share, the CDC
  changes of that index wait behind them. Harmless while the index does not serve; a priority
  inversion should a full scan ever run on one that does.
  With upstream's queue for each index (#698) this is how the queue works, not an accident
  of the pool.
- **Searches beside four builds after the merge**: 8.2-9.3 ms for 6.5-7.8, two runs each on
  a busy machine. To be measured again.

## Open problems

- **A stray row in the ordered tier made a wide cluster** (settled 2026-11-25). A segment that
  overlaps no other is adopted into the ordered tier; in a shuffled load an early commit of one
  row sometimes is such a segment (2 of 15 local runs of 10M rows on 2026-11-19). Neighbouring
  ordered clusters merged when they fit, so that row was merged with 287,286 rows at the other
  end of the key space, into a segment spanning 7M fresh rows. This caused the repair stall of
  about 930 s (2 of 18 runs on 2026-11-18, 1 of 15 on 2026-11-19): fixed by bounding a hold to
  the step's range. Each step over such a cluster then split it again. Ordered neighbours are
  no longer merged while a fresh piece reaches between them: see "Ordered neighbours are not
  merged across fresh pieces" in `stage-2-ordering.md`. To reproduce: `HEAT_STRAY=1` on the
  test `the_repair_under_searches_kept_on_one_place`, with `HEAT_MERGE_ACROSS=1` for the merges
  as they were (`HEAT_NO_HOLD_BOUND=1` switches the hold's bound off). The bound has a fast
  test, `a_step_over_a_wide_segment_moves_only_its_range`: a first commit of the lowest rows
  and one row above every other is such a segment at 3,000 rows.
- **Single cells of the page-cost matrix swing 3-6x between builds of one index.** Measured
  2026-11-19 at six commits from `69aeb32` to `2044e34`, one build of the index each: on an
  unrepaired index of 10M rows a keyword in one row of five, page of 1000, scanned 35k-57k
  postings at four commits and 170k and 398k at two; on a stream index of 2M rows two cells
  scanned 5x more at one commit. Runs of one binary on one build agree; builds differ.

  Found 2026-11-30 (`MATRIX_TRACE`, `swing_chain.sh`: the settled index of 1M rows built
  over and over, a keyword in the tenth of the rows at one end of the order, page of 1000,
  each pass of the walk printed): 1292 to 8000 postings, 0.12 to 0.57 ms, all of it in one
  segment, the one the keyword's rows begin in. Where they begin at the segment's edge, the
  first stretch, sized for two pages at the segment's density, meets them and the page is
  full: 1300-3600 postings. Where the segment reaches past them, the first passes meet
  nothing, each four times as wide as the last; the third is sixteen times the first
  (9584 doc ids a run for 599), and of the 24,000 rows it reads over its floor every one of
  the four runs it reads offers its cap, two pages' worth: 7668 and 8000 postings. With few
  matches in the segment it is read whole. Where a segment's edge falls against a keyword's
  rows follows the repair's parts and the merges, and those the timing of the ticks. So a
  cell costs between a page and two pages for each run the page is read from, by the
  layout, and a comparison between builds decides nothing inside that; the same index with
  a mechanism off and on by turns (`MATRIX_WHOLE`, `MATRIX_AB`) does. What would narrow it:
  the matches a run may offer divided among the runs a pass reads, as the stretch is, so
  that a pass offers two pages in all.

  Tried 2026-11-30 and not taken (`split_chain.sh`, `split2_chain.sh`: the matrix of 75
  cells with the division off and on by turns over one index of 2M rows, in four states;
  the change is kept as `/home/szymon/sct-results/tools/split_take.patch`). With a run's
  share no less than 8 matches: the cells it was meant for 15-19% faster with half the
  postings, a frequent keyword on rows in no order twice as fast, but a page of 20 over
  many overlapping runs 3.3 times slower with twelve times the postings, since a run cut
  short keeps keys the page still needs and costs another pass. With a share no less than
  a page: those losses gone, the cells it was meant for 13-17% faster, and others worse, a
  verified suffix read upwards on a settled index 5.7 times slower (7390 postings for 48).
  Over all cells the time was the same either way, 0.98-1.03, in every state. A cell's
  cost between builds stays within a page and two pages a run.
