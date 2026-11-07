# colstore

A columnar analytics store for adstack events, in C++20 with only the
standard library (SQLite is used solely as a benchmark baseline). It
stores the raw `.ads` event stream, or streamkit's per-window aggregates,
in a row-group columnar file with per-chunk encodings and zone maps, and
answers filter + GROUP BY + ORDER BY / LIMIT queries over it. Every query
can be re-derived from the source file by brute force with one flag.

## Results

10M synthetic ad events (520 MB raw), Apple M5 Pro, Release build, data in
the page cache. Full methodology, query plans and run-to-run spread are in
[BENCHMARKS.md](BENCHMARKS.md).

| | raw `.ads` | `.col` | SQLite table | SQLite + indexes |
|---|---:|---:|---:|---:|
| size | 520.0 MB | **160.2 MB (0.31x)** | 488.3 MB (0.94x) | 899.7 MB (1.73x) |
| load | | **1.2 s** | 2.8 s | 15.2 s |

| query | best SQLite plan | colstore, 1 thread | colstore, 8 threads | 1 thread vs SQLite |
|---|---:|---:|---:|---:|
| Q1 point filter + count | **0.003 s** | 0.063 s | 0.009 s | SQLite 22.5x faster (covering index) |
| Q2 1 h range, GROUP BY campaign_id | 4.155 s | 0.098 s | 0.040 s | **42.4x** |
| Q3 full GROUP BY, 4 aggregates | 5.439 s | 0.181 s | 0.068 s | **30.0x** |

Answers are identical across the two engines (CSV diff). colstore wins the
GROUP BY queries because it reads three columns instead of whole rows,
filters on encoded data, and skips row groups from the footer. SQLite wins
the selective count because a covering B-tree index answers it in time
proportional to the 269,609 matches, and colstore has no secondary index.

## How it works

- **File format** ([FORMAT.md](FORMAT.md)). Row groups of 65,536 rows,
  one chunk per column, and a footer holding the schema plus per-chunk
  offset, length, encoding, min/max and a CRC-32C. The footer is
  checksummed too, so a flipped bit anywhere is an error, not a wrong
  answer.
- **Encodings**, chosen per chunk by actually encoding each candidate and
  keeping the smallest:

  | encoding | used for | layout |
  |---|---|---|
  | PLAIN | fallback | values at natural width |
  | DICT | low cardinality (`country`, `device`) | sorted dictionary + bit-packed codes |
  | DELTA_BP | near-monotone or high-cardinality ints (ids, timestamps) | blocks of 128: first value, min delta, bit-packed deltas |
  | RLE_DICT | long runs (`event_type`) | dictionary + bit-packed run codes and lengths |

  The dictionary codecs are abandoned early when a running lower bound
  proves they cannot win, which keeps ingest fast on high-cardinality
  columns.
- **Scan.** Zone maps decide per row group whether a predicate matches
  none, all or some of it. Only the needed columns are decoded; filtering
  runs in 1024-row batches with selection vectors, and dictionary columns
  are filtered on codes without being expanded.
- **Aggregation.** A custom open-addressing hash table keyed by group
  columns packed into 128 bits, with count / sum / min / max / count_if /
  sum_if. With `--threads`, each thread scans a stride of row groups into
  its own table and the tables are merged; ORDER BY appends the group
  columns as a tiebreak so output is identical at any thread count, and
  LIMIT uses a partial sort.
- **Verification.** `verify` checks a round trip value by value; `q
  --check` recomputes the whole GROUP BY from the `.ads` file with a
  `std::map` and diffs; the benchmark diffs every answer against SQLite.

Design decisions, alternatives and limitations are in [NOTES.md](NOTES.md).

## Build and test

From the repository root (CMake 3.24+, Ninja, a C++20 compiler):

```
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
build/bin/colstore_tests        # colstore's unit tests only; ctest --test-dir build runs everything
```

When CMake finds sqlite3 (the macOS SDK has it; Linux needs
`libsqlite3-dev`) it also builds `colstore_sqlite` for the benchmark;
without it those targets are skipped and everything else builds.

## Usage

```
# .ads -> .col (event table) or streamkit's CSV -> .col (aggregate table)
build/bin/colstore ingest --in events.ads --out events.col [--row-group 65536] [--encoding auto|plain]
build/bin/colstore ingest --in-csv aggregates.csv --out aggregates.col

# what is in the file: schema, row groups, per-column bytes and encodings
build/bin/colstore info --in events.col [--groups [--col event_time_us]]
build/bin/colstore dump --in events.col --col campaign_id --n 20

# round trip: every value of every row equal to the original
build/bin/colstore verify --col events.col --ads events.ads
build/bin/colstore verify --col aggregates.col --csv aggregates.csv

# scan / filter / project (--where is "col op const" terms ANDed; ops < <= = >= > BETWEEN)
build/bin/colstore scan --in events.col \
  --where "country=840 AND event_time_us BETWEEN 1767225900000000 AND 1767225960000000" \
  --cols campaign_id,cost_micros --limit 10 --stats

# aggregate query, CSV on stdout, checked against a brute-force recompute
build/bin/colstore q --in events.col \
  --where "event_time_us BETWEEN 1767225900000000 AND 1767229500000000" \
  --group campaign_id --agg "sum(cost_micros),count()" \
  --order "sum_cost_micros desc" --limit 20 --threads 4 --stats --check events.ads
```

`q` options:

| flag | meaning |
|---|---|
| `--group a,b` | group columns (any set up to 128 bits of key). Omitted: one global row, emitted even when nothing matches (count 0, other aggregates NULL, as in SQL) |
| `--agg "..."` | `count()`, `sum(c)`, `min(c)`, `max(c)`, `count_if(cond)`, `sum_if(c, cond)`, each optionally `AS name` |
| `--order "a desc, b"` | output column names; group columns are appended as a tiebreak |
| `--limit N` | 0 = all rows |
| `--threads T` | row groups t, t+T, ... per thread, one hash table each, merged at the end |
| `--stats` | row groups skipped, rows, groups, table slots, probes per row, timings |
| `--check FILE.ads` / `--check-csv FILE.csv` | recompute the query from the source rows and diff; exit 1 on any difference |

Column names are the file's own (`info` prints them). Event table:
`event_id event_time_us ingest_time_us event_type advertiser_id
campaign_id video_id country device cost_micros`. Aggregate table:
`window_start_us campaign_id impressions clicks conversions cost_micros`.
A query parsed for one table is refused on a file of the other.

## Benchmark queries

`T0 = 1767225900000000` (300 s into the generated stream; `gen` emits
10,000 events per second of event time, so 10M events span 1,000 s).

| | SQL | colstore |
|---|---|---|
| Q1 | `SELECT COUNT(*) WHERE country=840 AND event_type=1` | `q --where "country=840 AND event_type=1" --agg "count()"` |
| Q2 | `SELECT campaign_id, SUM(cost_micros), COUNT(*) WHERE event_time_us BETWEEN T0 AND T0+3600s GROUP BY campaign_id` | `q --where "event_time_us BETWEEN $T0 AND $((T0+3600000000))" --group campaign_id --agg "sum(cost_micros),count()"` |
| Q3 | `SELECT campaign_id, COUNT(*) FILTER (WHERE event_type=0), ... =1, ... =2, SUM(cost_micros) GROUP BY campaign_id` | `q --group campaign_id --agg "count_if(event_type=0) AS impressions,count_if(event_type=1) AS clicks,count_if(event_type=2) AS conversions,sum(cost_micros) AS cost_micros"` |

`bench/colstore_bench.sh build 10000000` runs everything below plus the
SQLite comparison; `bench/e2e.sh build` runs the whole adstack pipeline
(gen, streamkit, both colstore tables) with every step checked.

## More numbers

Same machine and 10M-row file. Times vary roughly 5-20% between runs on
this machine; each table below is from one run of the script.

**Compression per column** (`colstore info`), 153 row groups:

| column | type | PLAIN bytes | encoded bytes | ratio | encoding |
|---|---|---:|---:|---:|---|
| event_id | u64 | 80,000,000 | 16,043,404 | 4.99x | delta_bp |
| event_time_us | i64 | 80,000,000 | 33,512,388 | 2.39x | delta_bp |
| ingest_time_us | i64 | 80,000,000 | 1,328,737 | 60.21x | delta_bp |
| event_type | u8 | 10,000,000 | 2,048,858 | 4.88x | rle_dict |
| advertiser_id | u32 | 40,000,000 | 19,923,780 | 2.01x | delta_bp |
| campaign_id | u32 | 40,000,000 | 23,672,487 | 1.69x | delta_bp |
| video_id | u64 | 80,000,000 | 27,422,487 | 2.92x | delta_bp |
| country | u16 | 20,000,000 | 5,004,437 | 4.00x | dict |
| device | u8 | 10,000,000 | 2,501,836 | 4.00x | dict |
| cost_micros | i64 | 80,000,000 | 28,668,487 | 2.79x | delta_bp |
| **total** | | 520,000,000 | 160,126,901 | **3.25x** | plus ~74 KB footer |

The 60x on `ingest_time_us` is mostly an artifact of the generator's fixed
100 us step; the 2.39x on `event_time_us`, with 5% of events up to 30 s
late, is the realistic number. Encoding costs about 0.75 s per 10M rows on
ingest (PLAIN ingest takes about 0.5 s).

**Scan** (`scan --count --stats`, projecting `campaign_id, cost_micros`):

| predicate | rows passed | row groups scanned | time |
|---|---:|---:|---:|
| `event_time_us BETWEEN t AND t+60s` | 599,888 | 15 of 153 | 0.006 s |
| `country=840 AND event_time_us BETWEEN t AND t+60s` | 180,421 | 15 of 153 | 0.008 s |
| `event_type=1 AND cost_micros >= 1000` | 899,878 | 153 of 153 | 0.062 s |
| `campaign_id BETWEEN 50000 AND 50100` (unsorted column) | 10,284 | 153 of 153 | 0.041 s |
| no predicate (decode-only reference) | 10,000,000 | 153 of 153 | 0.037 s |

Filtering costs 6-7 ms per 10M rows; the rest is decode. Late events widen
each row group's time range by about 30 s, so a time-range query scans
about 5 more row groups than ideal. Batching matters up to about 16 rows
(1 row per batch: 0.138 s; 1024: 0.062 s) and is flat beyond that.

**Thread scaling** (`q --stats`, median of 3):

| threads | Q1 | Q2 | Q3 |
|---:|---:|---:|---:|
| 1 | 0.051 s | 0.092 s | 0.177 s |
| 2 | 0.026 s | 0.055 s | 0.113 s |
| 4 | 0.014 s | 0.042 s | 0.084 s |
| 8 | 0.008 s | 0.040 s | 0.068 s |

Q1 (one group) scales 6x on 8 threads; Q3 only 2.6x, because each thread
builds a full 100,000-group table and the merge is serial (about 1.2 ms
per merged table). At one thread Q3 spends 0.055 s decoding, about 5 ns
per row in the hash lookup (1.32 probes per row) and about 1.8 ns per row
per aggregate. ORDER BY on its 100,000 rows: full sort 7.1 ms, `LIMIT 20`
0.2 ms.

## Library API

Reading (`src/reader.h`):

```cpp
colstore::ColReader r("events.col");
for (size_t g = 0; g < r.num_row_groups(); ++g) {
  std::vector<uint32_t> campaigns = r.read_column<uint32_t>(g, colstore::ColumnId::CampaignId);
  const colstore::ChunkMeta& m = r.chunk(g, colstore::ColumnId::EventTimeUs);  // offset, length, encoding, min, max
}
```

Writing any schema (`src/writer.h`, `src/row_source.h`):

```cpp
colstore::ColWriter w("aggregates.col", colstore::aggregate_schema(), 65536, colstore::EncodingPolicy::Auto);
colstore::CsvRowSource src("aggregates.csv", colstore::aggregate_schema());  // or AdsRowSource
std::vector<uint64_t> row;
while (src.next(row)) w.append_row(row);
w.finish();
```

Querying (`src/query.h`):

```cpp
colstore::QueryPlan plan;
plan.where = colstore::parse_where("event_type=1");
plan.group = {colstore::ColumnId::CampaignId};
plan.aggs = colstore::parse_aggs("sum(cost_micros) AS cost, count()");
plan.order = colstore::parse_order("cost desc", colstore::output_columns(plan.group, plan.aggs));
plan.limit = 20;
plan.threads = 4;
colstore::QueryResult r = colstore::run_aggregate_query("events.col", plan);
colstore::write_csv(stdout, r);
colstore::CheckReport c = colstore::check_against_ads("events.ads", plan, r);  // c.ok, c.detail
```

Lower level, `run_query` in `src/exec.h` streams filtered `Batch`es
(column vectors plus a selection vector) to a callback.

## Layout

```
src/format.*        layout constants, Schema, footer encode/decode
src/bitpack.h       bit packing
src/encoding.*      PLAIN, DICT, DELTA_BP, RLE_DICT codecs and the per-chunk selector
src/writer.*        ColWriter: buffer a row group, encode chunks, write the footer
src/reader.*        ColReader: footer, schema, chunk decode by (row group, column)
src/row_source.*    original rows from .ads or streamkit's CSV, for ingest and --check
src/predicate.*     --where parser, predicates, zone-map decision
src/exec.*          Scanner, selection-vector filter, projection
src/hash_table.*    open-addressing GroupTable
src/aggregate.*     key packing, --agg parser, HashAggregate (consume / merge / finish)
src/sort.*          --order parser, sort / partial sort
src/query.*         plan -> threads -> merge -> sort -> result; CSV; brute-force checks
src/main.cpp        CLI
src/sqlite_loader.*, src/bench_sqlite.cpp   SQLite baseline (optional target)
tests/              GoogleTest unit and end-to-end tests
```
