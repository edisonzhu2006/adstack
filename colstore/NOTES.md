# colstore design notes

The decisions behind colstore, the alternatives considered, and the defects
found in testing. The byte-level format is in [FORMAT.md](FORMAT.md); the
comparison with SQLite (machine, commands, every run) is in
[BENCHMARKS.md](BENCHMARKS.md).

## Overview

colstore is a columnar store for integer tables. It ingests the adstack event
table (10 columns, from `.ads` files) and streamkit's per-window aggregate
table (6 columns, from streamkit's CSV). A `.col` file is a sequence of row
groups, one chunk per column per group, each chunk with its own encoding,
followed by a footer holding the schema, per-chunk metadata (offset, length,
encoding, min, max) and CRC-32C checksums. Queries decode the chunks they
need, filter them in batches with selection vectors and zone-map skipping,
and feed a hash aggregate followed by ORDER BY / LIMIT.

Unless stated otherwise, numbers are for 10,000,000 events from
`gen --n 10000000 --seed 1` (520,000,008 bytes of `.ads`, 153 row groups of
65,536 rows), Release build, Apple M5 Pro (18 cores), files in the page cache,
from `bench/colstore_bench.sh`. Cold-cache numbers are not measured. Headline
results:

- `.col` is 160,201,178 bytes, 0.31x the raw input; SQLite's table plus
  indexes is 899,682,304 bytes (1.73x).
- Ingest 1.215 s against 15.223 s for SQLite's load (insert, three indexes,
  ANALYZE).
- Single-threaded, 42.4x faster than SQLite's best plan on Q2 (one-hour
  range, GROUP BY) and 30.0x on Q3 (full GROUP BY, four aggregates). SQLite
  is 22.5x faster on Q1 (equality filter + count), which a covering index
  answers.

## File format

**Footer at the end, not a header up front.** The writer learns a chunk's
offset, length, min and max only after writing it. Metadata up front means
buffering the whole file or patching a placeholder header, and a writer killed
between writing data and patching leaves a file whose header claims it is
valid. With the footer last, "no trailer with the right magic" means
"incomplete file". Cost: two reads before the first chunk (12-byte trailer,
then a 74 KB footer at 10M rows), once per open. Parquet and ORC do the same.

**64K rows per row group.** A row group is the unit of skipping and of I/O.
Smaller groups skip more finely but cost footer metadata and smaller reads;
larger groups force decoding 64K values to use one. At 64K a wide column's
chunk is 512 KiB, large enough that per-read overhead does not matter, and
the footer is 0.014% of the file. This is not an industry default (parquet-mr
uses 128 MB row groups, Arrow C++ about 1M rows, DuckDB 122,880 rows, ORC 64 MB
stripes). The knob is `ingest --row-group N`; tuning it means measuring rows
decoded against rows passing for Q1-Q3 at 8K / 16K / 64K / 256K, plus footer
size and open time.

**fseek + fread instead of mmap.** One read per large contiguous chunk costs
nothing measurable next to decoding (`verify` reads all 1,530 chunks of the
PLAIN file and rebuilds every event in about 0.33 s). mmap would save a copy
but turns a truncated file into a SIGBUS instead of an exception, hides memory
use in the page cache, and still copies to decode any non-PLAIN chunk. Worth
revisiting only for random point reads.

**Little-endian by fiat.** The host layout is the wire layout on arm64 and
x86-64; a `static_assert` on `std::endian::native` states the assumption.
Decoding PLAIN into a typed array is one `memcpy`; into the 64-bit patterns
the scanner uses it is one load-and-widen loop per chunk (`widen_bytes`),
which replaced an earlier per-value switch and bounds check.

**Encoding id per chunk.** The best encoding can differ between row groups of
one column (a quiet minute versus a spike, a sorted backfill versus live
data); the id costs 4 bytes per chunk and needs no format change to vary.

**min/max as raw 64-bit patterns plus the schema's type** (sign-extended for
i64, zero-extended otherwise) rather than two typed fields or a type tag per
chunk. **`null_count` is reserved and written as 0**: no column is nullable,
but adding the field later would be a version bump.

### The schema is data in the file (format version 2)

The first format hardcoded the ten event columns in a global column table used
by the writer, reader, scanner, parsers and key packer. Adding the six-column
aggregate table forced a choice:

- *A second hardcoded table.* Smallest diff, but every further table is a fork
  and the reader cannot open a file without being told what it is. Parquet,
  ORC and Arrow carry the schema so a reader can open a file it was not
  compiled for.
- *A sidecar schema file.* Two files to keep together.
- *Schema in the footer* (chosen). Per column a `uint32 type`, a `uint32
  name_len` and the name: 181 bytes for the event table, 113 for the
  aggregate table.

A `Schema` is a vector of `{name, type}` and a `ColumnId` is an index into it
(the named `ColumnId::` members are the event table's indices). The writer gets
the schema from its constructor, the reader from the footer, the scanner from
the reader, the parsers from an argument. Version-1 files are refused with a
clear message. Per-group chunk metadata became vectors sized once per scanner,
and the hot loops did not change (Q1-Q3 at one thread 0.050 / 0.094 / 0.180 s
against 0.051 / 0.092 / 0.177 s before). Inferring types from the CSV header
was rejected: decimal text does not say whether `campaign_id` is u32 or u64,
and a wrong guess silently changes what `campaign_id < 0` means. The CSV
reader takes the schema it must match and checks the exact header string.

### Checksums (format version 3)

Found in testing: one flipped bit in a DELTA_BP chunk produced
`max(campaign_id) = 549755913527` for a u32 column, with exit code 0. The
decoders validated structure, but a flipped value bit leaves a chunk
structurally valid (in DELTA_BP a flipped bit in a block's first value shifts
the whole block), and the narrow-width check that would have caught this case
existed only in `read_column<T>`, which the scanner does not use. Fixed twice
over:

- Version 3 stores a CRC-32C of every chunk and of the footer, in fields that
  were reserved, so no offset changed. The footer CRC is checked before any
  other footer field is trusted, each chunk's before any decoder sees it.
- DELTA_BP, the one codec whose output is computed rather than read at the
  column's width, ORs its decoded values and checks once per chunk that they
  fit a u8/u16/u32 column.

CRC-32C rather than xxHash or a cryptographic hash because the threat is media
and transfer corruption, not an adversary; it detects every burst error up to
32 bits, and arm64 and x86-64 (SSE4.2) have an instruction for it, so checking
every chunk on every read costs about a millisecond per 10 MB (other targets
use an identical slicing-by-8 table). The structural checks stay, because they
catch a buggy writer, whose checksum would be "correct".
`Corruption.EverySingleBitFlipInTheFileIsDetected` flips a bit in every byte
of a file that uses every codec and expects each flip to be reported.

## Writer

**One natural-width byte buffer per column.** The writer originally held ten
typed vectors. The generic schema replaced them with one buffer per column,
sized once for a full row group and filled at the column's width. A row
arrives as one widened 64-bit pattern per column, and `append(Event)` is
`event_row_bits()` plus `append_row()`. Natural width makes the buffer the
PLAIN chunk: flushing PLAIN is one write, min/max run typed on the buffer, and
the 64-bit view the codecs need is built only under `--encoding auto`. A
`std::variant` of typed vectors would need a visitor, a switch, per append.

Found in testing: the first generic version took the 10M-row PLAIN ingest from
0.47 s to 0.83 s and auto from 1.26 s to 1.59 s (`vector::insert` per value, a
widen pass PLAIN did not need, a branchy 64-bit min/max, a switch per field
per row). Fixed with pre-sized buffers, a fixed-size `memcpy` per width, typed
min/max, widening only under auto and a field-by-field `event_row_bits()`:
PLAIN 0.467 s, auto 1.226 s best of 3. A test writes 1,000 events through both
entry points and compares the files byte for byte.

**Static library plus CLI.** `colstore_core` holds everything but `main.cpp`;
the CLI and the tests both link it, so the tests exercise the shipped code.

## Encodings

PLAIN; DICT (sorted dictionary, bit-packed codes); DELTA_BP (blocks of 128:
first value, minimum delta, bit-packed deltas); RLE_DICT (dictionary,
bit-packed run codes and run lengths). On the 10M-row file:

| column | type | encoded bytes | ratio | encoding (all 153 chunks) |
|---|---|---:|---:|---|
| event_id | u64 | 16,043,404 | 4.99x | delta_bp |
| event_time_us | i64 | 33,512,388 | 2.39x | delta_bp |
| ingest_time_us | i64 | 1,328,737 | 60.21x | delta_bp |
| event_type | u8 | 2,048,858 | 4.88x | rle_dict |
| advertiser_id | u32 | 19,923,780 | 2.01x | delta_bp |
| campaign_id | u32 | 23,672,487 | 1.69x | delta_bp |
| video_id | u64 | 27,422,487 | 2.92x | delta_bp |
| country | u16 | 5,004,437 | 4.00x | dict |
| device | u8 | 2,501,836 | 4.00x | dict |
| cost_micros | i64 | 28,668,487 | 2.79x | delta_bp |

The 60x on `ingest_time_us` is mostly the generator's fixed 100 us step; the
2.39x on `event_time_us` is the honest number for a timestamp with 5% of
values up to 30 s late.

**Chosen per chunk by encoding and keeping the smallest, not a rule table.** A
static mapping is right for this schema today and wrong once the data changes
shape: a sorted ingest gives `campaign_id` long runs, a backfill makes
timestamps random, and the aggregate table's `window_start_us` is one run per
window (it lands on RLE_DICT untuned). Trial encoding has no model to drift
from the encoder and never exceeds PLAIN. It chose RLE_DICT for `event_type`
(90% impressions, runs averaging ten: 13,288 bytes against 16,396 for DICT in
one chunk) and DICT for `device` (60/40 random: 16,396 against 30,446), where
a rule table would say "enum, DICT" for both. Cost: about 0.76 s per 10M rows
at ingest (PLAIN 0.467 s, auto 1.226 s) for a 3.25x smaller file. Ties go to
PLAIN, then DELTA_BP, then the dictionary codecs: decode-cost order, and the
trial order, so the DELTA_BP size can bound the dictionary scan.

**The dictionary scan stops at a proven lower bound.** The first version
sorted a copy of every chunk to count distinct values: 6.4 ms of 6.8 ms per
high-cardinality chunk, 0.704 s per 1M rows. A sampled cardinality estimate is
fooled by sorted input; Parquet falls back past a fixed dictionary size cap.
Instead DELTA_BP is encoded first, then values go into a hash map while the
exact lower bound of what DICT and RLE_DICT could still cost (given distinct
and run counts so far) is maintained. Both bounds only grow, so stopping once
both pass the best size gives the same answer as encoding all four
(`Selector.PruningMatchesTryingEveryCodec`, 60 random shapes). 1M rows now
take 0.121 s (PLAIN 0.051 s).

**No dictionary on high-cardinality columns, no per-file dictionary.** A
dictionary costs d * w bytes before the first code. One 64K-row chunk of
`campaign_id` has 47,599 distinct values: DICT 321,477 bytes, PLAIN 262,144,
DELTA_BP 155,140. Break-even is about d < 15K for 4-byte values. A per-file
dictionary would make no row group decodable on its own and no writer able to
stream, for a gain DELTA_BP mostly captures (2.37 bytes per row).

**Delta, not frame-of-reference, for timestamps.** For a regular clock, FOR
still encodes each value's position in the block's span while deltas are all
equal: 123,396 bytes FOR against 8,708 delta for one chunk of
`ingest_time_us`. Delta costs about one bit per value on random columns
(`campaign_id` 155,140 against 147,972, 5%); a per-block flag would recover
it. Block size 128 is a compromise: 32 helps `event_id` (68,710 against
99,750 bytes) and hurts `ingest_time_us` (34,820 against 8,708, the 17-byte
header dominating). `event_time_us` stays at 2.39x because almost every block
of 128 contains a late event and needs about 26-bit deltas.

**Wrapping 64-bit deltas, no zigzag.** Deltas are computed in uint64 and the
decoder adds in the same arithmetic, so the round trip is exact for every
input, INT64 extremes and unsigned columns included. Subtracting the block's
signed minimum delta already makes every packed value non-negative.

**RLE_DICT as two bit-packed arrays**, so codes (`bits(d-1)`) and lengths
(`bits(max_run)`) each get their own width; interleaved pairs would force the
larger width or a varint per run.

**Bit packing is a 64-bit accumulator, LSB first**: bit k of the stream is bit
`k % 8` of byte `k / 8`, checked at every width 0..64 against a bit-by-bit
reference so another implementation can read the files. Found in testing: the
first version reset the pending-bit count before using it for a value that
straddles two words; UBSan caught it on the first ingest, which is the
argument for building the sanitizer tree before the first run.

**Decoders validate everything and never read outside the chunk**: value
count against the footer, header lengths, code width against dictionary size,
codes below d, run lengths summing to n, packed sections against remaining
bytes, no trailing bytes, strictly ascending dictionaries. A test truncates
every encoding at every length and expects an exception, under ASan.
`--encoding plain` stays as a writer policy so the baseline comes from the
same binary and run.

## Scan and filter

Four predicates, each projecting `campaign_id, cost_micros` (`scan --count`):

| | predicate | rows passed | groups scanned | time |
|---|---|---:|---:|---:|
| P1 | `event_time_us BETWEEN t AND t+60s` | 599,888 | 15 of 153 | 0.006 s |
| P2 | `country=840 AND event_time_us BETWEEN t AND t+60s` | 180,421 | 15 of 153 | 0.008 s |
| P3 | `event_type=1 AND cost_micros >= 1000` | 899,878 | 153 of 153 | 0.061 s |
| P4 | `campaign_id BETWEEN 50000 AND 50100` | 10,284 | 153 of 153 | 0.042 s |

Decoding the two projected columns of all rows with no predicate takes
0.036 s, P3's three columns 0.055 s, so filtering costs 6-7 ms per 10M rows,
under 1 ns per row. Decode dominates, which is why the choices below are about
decoding less.

**Decode a whole chunk, filter in batches of 1024.** The batch is a window into
the decoded row group. `--vector N` runs the same filter at any batch size (1
is row-at-a-time filter dispatch, not a row-at-a-time engine). On P3: 0.137 s
at 1, 0.068 s at 16, 0.065 s at 128, 0.062 s at 1024 and 65,536. Batching is
worth 2.2x and saturates by 128; 1024 is the default as safely past that
point. Batch size does not change what is decoded or where it sits in cache,
so there is no L1 argument for 1024, and with the aggregate attached
1024 / 8192 / 65,536 give 0.180 / 0.184 / 0.184 s on Q3, because the hash
table's random access dominates. The loops are branch-free and scalar.

**Selection vector, not a compacted copy or a bitmap.** The filter writes
indices of passing rows into `sel` and consumers read `cols[c].at(sel[k])`. A
copy would move most of the data at P1's selectivity for nothing; a bitmap
needs a scan and a branch per bit to find survivors. The vector is written
branch-free (`sel[k] = i; k += pass`), since at 10-90% selectivity a
conditional store mispredicts constantly, and each later predicate visits
only rows the earlier ones kept.

**Every operator is one closed range over an order key.** `<`, `<=`, `=`,
`>=`, `>` and `BETWEEN` become `[lo, hi]` on a 64-bit key whose unsigned order
is the column's order (sign bit flipped for i64). The row test is
`(key - lo) <= (hi - lo)`, with no branch on the operator, and the same code
serves the filter, the zone map and the dictionary mapping. Edge cases are
empty ranges, not wrapped ones (`x < 0` on an unsigned column). A literal that
does not fit the column (`country = 70000`) is a parse error, being far more
likely a typo than intent.

**Zone maps have three outcomes.** Disjoint from the chunk's `[min, max]`: skip
the group unread. Containing it: the predicate is dropped for that group and
its column not decoded unless projected (P1 decodes 43 chunks, not 45).
Otherwise: decode and test. On `event_time_us`, stored in arrival order, a
10 s / 60 s / 300 s range scans 7 / 15 / 52 groups against ideals of
2 / 10 / 46. The late events (5% up to 30 s late) put each group's `min` about
30 s early, worth 30 / 6.55 = 4.6 groups at 6.55 s per group, and the
measured overhead is 5, 5 and 6 groups: a constant, not a fraction of the
data. Sorting each group by time at ingest would remove it at a compression
cost on arrival-order columns; not done, because the arrival-order number is
the useful one. On an unsorted column zone maps do nothing: `campaign_id` is
uniform in every group, so P4 skips 0 of 153. They cost one compare per group
and pay off on time and what correlates with it.

**Dictionary columns are filtered on codes.** Each chunk's dictionary is
sorted, so a value range maps to a code range with two binary searches per row
group. A constant absent from the chunk's dictionary (`country = 500` where
the chunk holds 356 and 840) skips the group before any projected column is
read, which the zone map cannot see. A column used only in WHERE is never
expanded to values. The compare itself is not much faster on codes (3 ms
against 5 ms for `country=840`); the gain is no expansion pass.

**Decode only touched columns, predicate columns first.** Predicates are
compiled against a group's predicate columns (when the dictionary mapping can
skip the group) before projected columns are decoded; a column both filtered
and projected is decoded once. `--stats` reports chunks decoded.

**Time the engine, not the terminal.** The first scan timings printed rows to
`/dev/null`: 0.68 s, of which 0.66 s was `printf`; with `--count` it is
0.026 s. Scan numbers use `--count`, aggregate numbers the `q --stats` total.

## Hash aggregation

Q1 is `country=840 AND event_type=1 -> count()`; Q2 a one-hour range on
`event_time_us`, `GROUP BY campaign_id -> sum(cost_micros), count()`; Q3 all
rows, `GROUP BY campaign_id` with three `count_if(event_type=k)` and
`sum(cost_micros)` (SQL in BENCHMARKS.md). `q --stats` total, median of 3:

| threads | Q1 | Q2 | Q3 |
|---:|---:|---:|---:|
| 1 | 0.051 s | 0.092 s | 0.177 s |
| 2 | 0.026 s | 0.055 s | 0.113 s |
| 4 | 0.014 s | 0.042 s | 0.084 s |
| 8 | 0.008 s | 0.040 s | 0.068 s |

The SQLite comparison run measured 0.063 / 0.098 / 0.181 s at one thread and
0.009 / 0.040 / 0.068 s at eight; BENCHMARKS.md documents the run-to-run
spread on a machine with background load.

**A hand-written open-addressing table, not `std::unordered_map`.** A node per
key behind a bucket array means two dependent cache misses per lookup and a
malloc per insert. `GroupTable` is one power-of-two array of 24-byte slots
(16-byte key, 4-byte group index); a hit is one access, and the probe count is
reported: 1.32 per row on Q2 and Q3 (100,000 groups in 262,144 slots after 8
doublings). The table maps keys to dense group indices and knows nothing of
aggregates, whose state is a flat `uint64_t` array, `n_aggs` cells per group;
each update is then a plain array loop and the merge a loop over keys.

**Linear probing, doubling at half load, a mixer.** Linear probing stays in one
or two cache lines; the load cap bounds clustering (1.5 probes per hit and 2.5
per miss at 0.5, against about 50 per miss at 0.9), and memory is cheap here
(6 MB of slots for 100K groups). The hash is splitmix64's finalizer, not the
identity hash libc++ uses for integers: slots come from the low bits and a
packed key puts the second group column in the high bits, so identity would
collide every `(campaign, country)` pair sharing a campaign. Growth rehashes
from the key instead of caching the hash, saving 8 bytes per slot.

**Group keys packed into 128 bits.** Each group column takes its width
(8/16/32/64 bits), placed first-fit in two 64-bit words so none straddles a
word; pack and unpack are a shift and a mask and "same group" is a 128-bit
compare. One word per column would allow only two columns; hashing columns
separately is slower and makes the table know the column list. Keys over 128
bits are rejected at plan time with the bit count.

**Two passes per batch.** The batch is first mapped to group indices (one probe
per selected row, a 4 KB vector that stays in L1), then each aggregate runs
its own loop with its kind switched once outside it, instead of
`for row: for agg: switch(kind)`. `count_if` adds 0 or 1 without a branch.
Measured: the four Q3 aggregates cost about the same with 3 groups (all state
in L1) as with 100,000, so the per-aggregate cost is not the state write.

**Conditional aggregates** (`count_if`, `sum_if`, SQL's `FILTER (WHERE ...)`)
let Q3 read `event_type` once instead of running three filtered queries that
each decode and probe again. The condition reuses the `--where` parser and
`Predicate::matches`.

**MIN / MAX as order keys, SUM as wrapping `uint64_t`.** MIN / MAX are one
unsigned compare for every type. SUM adds raw patterns; two's complement makes
an i64 sum exact whenever it fits in int64, and unsigned sums are exact while
they fit in uint64. Beyond that the sum wraps silently, where SQLite raises
"integer overflow". No current column comes close (10M events sum
`cost_micros` to about 10^13); summing a u64 id would.

**A global aggregate returns one row even over zero rows.** Found in testing:
the cross-engine diff showed a global aggregate whose filter matched nothing
returning no rows, where SQL returns COUNT 0 and NULL for SUM / MIN / MAX.
`--check` had not caught it because its brute force made the same mistake.
Fixed: a global aggregate skips the hash table and group 0 exists from
construction; result cells carry NULL flags and print as empty fields, as
SQLite prints NULL. The brute force now states the SQL rule independently, and
every benchmark run diffs two empty-result cases against SQLite (a global
aggregate, one row with NULLs; a GROUP BY, no rows).

**Sort after aggregation, as a permutation, partial under LIMIT.** The sort
input is the 100K-row result, never the events, and `sort_limit` returns row
indices because the result is columnar. Under `LIMIT N` it uses
`std::partial_sort`: on the Q3 result, full sort 7.1 ms, `LIMIT 20` 0.2 ms,
`LIMIT 1000` 0.6 ms. `nth_element` would save microseconds. Ties fall through
to the next key, and the group columns are appended to the ORDER BY, so the
output does not depend on which thread saw a group first (tested at 1, 2, 3, 5
and 17 threads). With LIMIT and no ORDER BY, rows are ordered by group
columns; with neither, they come out in first-seen order, thread 0's groups
first, which SQL permits.

**Threads: interleaved row groups, a reader and table per thread, serial
merge.** Thread t of T scans groups t, t + T, and so on; a contiguous split
would idle threads on Q2, whose zone map skips the first 45 groups. Each
thread owns its reader (a `FILE*` is not shareable) and its table, so nothing
is shared, there are no locks, and TSan is clean. After join, tables merge into
table 0. Q1 (one group) scales 6x to 7x on 8 threads, Q3 only 2.6x to 2.7x:
every thread sees every campaign and builds a full 100,000-group table, and
the merge is serial at 1.2 ms per table (8.4 ms at 8 threads, 18.5 ms at 16,
where 16 threads are no faster than 8). `--stats` sums table counters across
threads and the merge, and says so.

**GROUP BY on a dictionary column goes through the dictionary.** Codes differ
per chunk, so a code-keyed table would need remapping per row group, and the
lookup is not the cost (`GROUP BY country` 0.094 s for 10 groups against
0.104 s for `campaign_id` with 100K). Not done.

## Generic schema: two tables, one engine

**Predicates and aggregate specs carry their column's type and name**, copied
from the schema they were parsed against. `Predicate::matches()` runs per row
inside `count_if` and must not look a type up, and the copies make cross-table
mistakes detectable: the scanner, `HashAggregate` and `run_aggregate_query`
check index, type and name against the file. A `--where campaign_id = 7`
parsed for the event table (index 5, u32) on an aggregate file (index 5 is
`cost_micros`, i64) is an error naming the column, not a compare of the wrong
bytes. The cost is a `std::string` in each, never copied on a hot path
(`CompiledPredicate` is, and holds only integers).

**One `RowSource` for the original rows.** `verify`, `verify --where`,
`q --check` and ingest walk source rows through `RowSource::next`, implemented
by `AdsRowSource` and `CsvRowSource`, so the aggregate table got `verify --csv`
and `q --check-csv` with no new checking code. The CSV reader is strict (exact
header, six decimal integers per line, each fitting its type, line numbers in
errors): it exists to prove a pipeline, and a tolerant parser would turn a
corrupted row into a plausible number.

## Boundary with streamkit

streamkit's per-window aggregates reach colstore as CSV, not a binary record or
an Arrow stream (the producer's side is in `streamkit/NOTES.md`). The CSV
already existed, is what `bench/compare.sh` diffs against the oracle, and its
length is its state, which streamkit's checkpoint resume relies on. 3,735,840
aggregate rows (127 MB of text) parse at about 7.2M rows/s, roughly half in
`from_chars`. A binary record would make parsing a `memcpy` but save almost no
bytes (decimal integers are short); an Arrow stream would also carry types
with the data (today `write_csv_header` and `aggregate_schema()` are two
copies of one convention, checked by a header compare) and allow ingest as
windows close. Neither matters while stages run one after another on one
machine; live ingest, or a column added on one side only, would change that.

`bench/e2e.sh` proves the pipeline: gen (5M events at `--rate 1000`, so an
hour-long range is selective), oracle, streamkit at 4 threads with
checkpoints, `compare.sh`, ingest and verify of both tables, Q1-Q3 with
`--check`, top-10 spend in an hour on the aggregate table with `--check-csv`,
and the same top 10 recomputed by awk from the oracle's CSV. Results: 3,735,840
windows identical between streamkit and the oracle; events 260,000,008 ->
80,386,496 bytes (0.31x), aggregates 127,086,825 -> 16,587,534 (0.13x); 13 of
58 aggregate row groups skipped; the same top 10 from all three paths. The
script exits 1 if any step fails. With an `oracle` wrapper that adds 1 to one
row's cost, `compare.sh` fails and the script exits 1, while the awk top-10
check still passes (the altered campaign is not in the top 10), which is why
the byte-for-byte compare is not redundant with end-answer checks.

## Comparison with SQLite

Tables, settings, plans and all runs are in [BENCHMARKS.md](BENCHMARKS.md).

**A C++ loader over the sqlite3 C API, not the shell's `.import`.** It gives
the documented fast load (one transaction, one prepared `INSERT`), PRAGMAs as
code the binary prints, and rows from the same `event_field_bits()` view
`verify` uses, so both engines provably get the same bits, with no CSV round
trip or second language. sqlite3 is the only third-party dependency and is
fenced: its own library and binary, skipped with a status message when
absent. The SQLite DDL is generated from colstore's column table, so it cannot
fall behind a schema change. u64 columns are stored as the same 64 bits
reinterpreted as signed and round-trip exactly; BLOBs would make every compare
a memcmp, for columns no query reads.

**Fairness.** Bulk-load settings, indexes built after the rows, `ANALYZE`; a
1 GiB cache and `mmap_size`; three timed runs on a warm connection after an
untimed one (colstore runs a fresh process each time). Every query runs both
as planned and with `NOT INDEXED`, and the faster counts. That mattered: the
planner chose an index range scan for Q2 (5.18 s) over a faster table scan
(4.16 s). Reporting only the planner's plan would have given 52.8x on Q2
instead of 42.4x; only `NOT INDEXED` would have given 38.1x on Q3 instead of
30.0x. Not tried: a covering index for Q2 and 64 KiB pages.

**Why colstore wins Q2 and Q3** (30x to 42x on one thread, 80x to 104x on 8):
no row reconstruction (SQLite walks each record header, 544 ns per row on Q3's
best plan; colstore reads three chunk sequences, 18.1 ns per row);
encoding-aware scans (Q3 reads 54.4 MB of chunks against 488 MB of records);
zone maps (Q2 skips 2,949,120 rows from the footer, where SQLite's index plan
does 7M rowid lookups); and a dense hash aggregate against a sorted temp
B-tree. **Why it loses Q1** (2.8 ms against 63 ms): the `(country,
event_type)` index covers `COUNT(*)`, so SQLite counts 269,609 index entries
and never opens the table, while colstore decodes two columns of all 10M rows
because every row group contains country 840. An equality filter with a small
answer is what a B-tree is for. The fix (bitmaps, below) was not built so the
comparison would not be tuned after seeing the opponent's result.

**One run is the headline; all seven are published.** The machine had
background load, so the benchmark ran seven times. Counts, sizes, plans, the
zone-map skip and the cross-engine diff were identical every time; timings
moved, and not equally for both engines (Q2 ratio 22.7x to 50.1x, Q3 8.7x to
30.4x). A median of medians mixes loaded and quiet runs, and a best-cell table
is one no single command produced. Instead each run has controls with known
quiet values (colstore ingest about 1.21-1.23 s, SQLite's index build about
11.9 s), and the headline is the one run where they stayed quiet throughout.
The one-minute load average proved a poor gate: a single-threaded process at
100% barely moves an 18-core load average but still takes shared cache and
memory bandwidth.

## Correctness testing

- **Round trip.** `colstore verify` compares every field of every row with
  the `.ads` source (or every column with the CSV) and names the first
  mismatch. PASS on the 10M-row file in both encodings and on both e2e tables.
- **Scan against brute force.** `verify --where` runs a predicate through the
  vectorized scan and through a plain loop over source rows, requiring equal
  counts and per-column sums. PASS for P1-P4.
- **Aggregates against brute force.** `q --check` recomputes the plan with a
  `std::map` and plain compares, sharing no code with the table, packer or
  scanner, and diffs every group, plus the emitted rows against a
  `std::stable_sort` under ORDER BY / LIMIT. PASS for Q1-Q3, Q2 / Q3 top-20 at
  8 threads, and a 991,852-group two-column GROUP BY. A test corrupts a cell,
  swaps rows and drops a group and expects FAIL each time. Stated blind spot:
  it shares the parsed plan, `Predicate::matches`, type ordering and the
  tiebreak, so a misreading of the query's meaning passes it.
- **Cross-engine diff.** The benchmark sorts and diffs each query's CSV from
  colstore and SQLite. SQLite's reading of the same SQL is independent of
  colstore's code, which covers the blind spot above; it found the zero-row
  aggregate bug. Identical for Q1-Q3 and the empty-result cases in every run.
- **Corruption.** Every single-bit flip in a test file is detected, a flipped
  value bit is a checksum error rather than a wrong answer, an over-wide
  DELTA_BP value throws, and every codec throws at every truncation length.
- **Unit tests.** 142 colstore GoogleTest cases, from bit packing at every
  width and codec edge shapes through zone-map boundaries, scans at batch
  sizes 1 to 100,000 against brute force, table growth and agreement with
  `std::unordered_map` on 300K keys, partial sort against the full sort,
  identical answers across thread counts, the SQLite loader, both schemas,
  malformed CSV rows, cross-table guards and CRC-32C against the standard
  check value (hardware path against table path at every length and
  alignment).
- **Sanitizers and CI.** The suite and the 10M-row queries (8 and 16 threads
  included) run clean under ASan+UBSan and TSan, as does the e2e at 1M events.
  CI builds and tests on Ubuntu and macOS, with ASan+UBSan on Ubuntu. Project
  sources compile with zero warnings; the one warning in the tree is inside
  GoogleTest's `gtest-printers.h` under clang 21.

Found in testing: under `ctest -j 8`, 10 fixture tests failed with "unknown
file: Failure" and passed when rerun alone. ctest runs each discovered gtest
case as a separate process, and the test helper used fixed temp file names, so
two processes wrote and deleted the same file; the engine was never wrong.
Temp names now carry a per-process 64-bit token from `std::random_device`. A
per-test counter would not help (the colliding tests are the same code in
different processes), `std::tmpfile` cannot be used because the code opens
files by path, and `getpid()` would work but needs a platform header in the
tests. Verified with 8 consecutive `ctest -j 8` runs in each of the Release,
ASan and TSan trees.

## Known limitations and what I would change next

In order:

1. **Small-domain bitmaps for dictionary columns, to stop losing Q1.** One
   bitmap per dictionary value per chunk (13 of 8 KiB per row group for
   `country` and `event_type`, 16.3 MB uncompressed for 153 groups before the
   `event_type` runs compress). `country = 840 AND event_type = 1` becomes an
   AND and a popcount per row group with nothing decoded. To measure: ingest
   cost and footer growth. No help for high-cardinality columns, which are
   GROUP BY keys rather than filters.
2. **Parallel aggregation that scales.** A tree merge first, then
   hash-partitioned aggregation (each row routed to the thread owning
   `hash(key) % T`, so tables are disjoint, smaller and need no merge). The
   ceiling is Q1's 7x on 8 threads against Q3's 2.7x. Related, unmeasured
   hypothesis: colstore's Q3 slowed 3-5x under background load while SQLite's
   slowed about 2x, plausibly because the 9.5 MB table is probed at random and
   depends on shared cache, while SQLite's index-ordered scan is sequential.
   Cache-miss counters with and without a synthetic neighbour would tell;
   partitioning is also the fix.
3. **A load-aware benchmark harness.** Each section would first run a fixed
   calibration (the 10M-row auto ingest, 1.2 s when quiet), refuse to time
   while it is more than 10% off, and print it beside every table;
   `colstore_sqlite` would print its own control (the Q1 covering-index count,
   the most stable cell across runs). A published number would then be a
   quiet-machine number by construction.
4. **Cold-cache and larger-than-memory runs.** All numbers are warm, where
   both engines are CPU-bound; cold, colstore's 54 MB against SQLite's 488 MB
   for Q3 should widen the gap. Without `sudo purge`, 100M events (5.2 GB
   raw) would do it through the script's `n_events` argument.
5. **Optional LZ4 / zstd per chunk**, chosen by the same keep-the-smaller
   selector and decided by the cold measurement: it would slow warm queries
   and speed cold ones. `campaign_id` (1.7x) and `video_id` (2.9x) have room.
6. **Statistics-based encoding choice.** Most of auto ingest is encoding
   candidates that lose; one statistics pass (distinct count, maximum delta
   width, mean run length) could pick directly, with an upper bound of the
   0.76 s between PLAIN and auto ingest. Keep the exhaustive mode behind a
   flag and test that the two agree on the real-data adapters' output.
7. **Late materialization.** A 1%-selective predicate projecting five columns
   wastes 99% of the decode on four; DELTA_BP's 128-value blocks and DICT
   codes allow decoding only what is selected. Q1-Q3 do not need it.
8. **A SQL frontend** over the existing operators, so the benchmark feeds the
   same text to both engines and `count_if(...) AS name` becomes
   `COUNT(*) FILTER (WHERE ...)`. It would bring OR, NOT and `!=`, which
   `--where` lacks.
9. **Better skipping on time and encoding refinements.** Sorting each row
   group by time at ingest (removes the constant five extra groups, at a
   compression cost to measure), per-block zone maps (a page index), a
   per-chunk delta block size, a per-block delta-or-FOR flag (about 5% on
   random columns), and the row-group size sweep from "File format".
10. **Hash table layout at very high group counts.** The 991,852-group query
    uses 48 MB of slots; 4-byte indices in slots with keys in a dense array
    would be about 8 MB and is worth measuring.
11. **Stated limits.** Group keys over 128 bits are rejected; SUM wraps
    silently past the int64 / uint64 range and `--check` cannot see it (a
    per-batch overflow check would fix it); no nulls, strings, updates,
    deletes or concurrent writers, since chunks are immutable.
12. **The CSV path.** A `--schema "name:type,..."` flag would make any integer
    CSV a `.col` file (`CsvRowSource` already takes any schema). A step that
    diffs Q2 on the event table against the same question on the aggregate
    table, after deduplication, would tie the two engines to each other.
    `compare.sh` (about 10 s, two `sort(1)` passes) is the e2e's slowest step;
    sorted oracle output and a `cmp` would do.
13. **Small cleanups that change no number.** `effective_order()` ignores its
    `schema` argument; `HashAggregate::consume` rebuilds `columns_needed()`
    per batch; the GoogleTest warning would go with
    `-Wno-character-conversion` on the `gtest` target in the root CMakeLists
    (marking gtest's includes SYSTEM does not help, because the warning is
    raised compiling gtest itself).
