# adstack

[![ci](https://github.com/edisonzhu2006/adstack/actions/workflows/ci.yml/badge.svg)](https://github.com/edisonzhu2006/adstack/actions/workflows/ci.yml)

A miniature ads data pipeline in C++20: a streaming aggregation engine
(`streamkit`) and a columnar analytics store (`colstore`), sharing one
event schema. Built to be measured: every number in the docs comes from a
script in `bench/`, with the machine and command next to it, and every
result is checked against an independent brute-force answer.

```
ad events  -->  streamkit (windowed aggregates)  -->  colstore (columnar storage + queries)
```

| | what it does | headline (10M events, Apple M5 Pro) |
|---|---|---|
| [streamkit](streamkit/README.md) | event-time windows with a watermark, bounded exact dedup, hash-partitioned worker threads over lock-free SPSC queues, exactly-once checkpoint/resume | 28M events/s on 8 threads (5.6x); output identical to a batch recompute across 50 SIGKILL-and-resume trials |
| [colstore](colstore/README.md) | row-group columnar file, per-chunk dictionary / delta / RLE encodings, zone-map pruning, batched scans, custom hash aggregation | 3.25x smaller than raw; GROUP BY queries 25-42x faster than SQLite on the same rows (SQLite wins point lookups via its index) |

## Build

Requires CMake 3.24+, Ninja, and a C++20 compiler (Apple clang 15+, GCC 12+,
Clang 16+); GoogleTest is fetched by CMake. sqlite3 is optional: when CMake
finds it, the SQLite comparison benchmark (`colstore_sqlite`) is built too
(Linux needs `libsqlite3-dev`).

```
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build
```

Sanitizer builds: `-DADSTACK_SANITIZE=address` or `thread`. CI builds and
tests on Linux and macOS, plus an AddressSanitizer build on Linux.

## Quickstart

```
# 1M synthetic events with 1% duplicates and 5% arriving up to 30s late
build/bin/gen --n 1000000 --seed 1 --out events.ads
build/bin/evdump --in events.ads --n 5

# ground truth: dedup + per-campaign per-minute totals
build/bin/oracle --in events.ads --out truth.csv

# streaming: same totals, computed incrementally with a watermark
build/bin/streamkit --in events.ads --out results.csv --lateness-s 60 --late-out late.ads
bench/compare.sh truth.csv results.csv

# columnar: store the raw events, query them, and check the answer by brute force
build/bin/colstore ingest --in events.ads --out events.col
build/bin/colstore q --in events.col --group campaign_id --agg "sum(cost_micros),count()" \
  --order "sum_cost_micros desc" --limit 10 --check events.ads

# streamkit's output is colstore's second table
build/bin/colstore ingest --in-csv results.csv --out results.col
build/bin/colstore q --in results.col --group campaign_id --agg "sum(cost_micros) AS spend" \
  --order "spend desc" --limit 10 --check-csv results.csv
```

`bench/smoke.sh` runs gen -> oracle -> streamkit -> compare at 1, 2, 4 and
8 threads, tumbling and sliding, and is what CI runs. `bench/e2e.sh` runs
the whole pipeline, checkpoints on, with every step checked against an
independent answer, and exits 1 on any mismatch.

## Real data

Synthetic data is for determinism (crash tests need a replayable stream).
Two adapters run the engine on real traffic:

**Criteo Attribution Modeling dataset** (real impressions, clicks and
conversions, 30 days, ~16M rows). Download from
<https://ailab.criteo.com/criteo-attribution-modeling-bidding-dataset/>, then:

```
gunzip -c criteo_attribution_dataset.tsv.gz | build/bin/criteo2events --out criteo.ads
build/bin/oracle --in criteo.ads --out criteo_truth.csv
build/bin/streamkit --in criteo.ads --out criteo_results.csv --lateness-s 3600
```

**Wikimedia EventStreams** (live, public, genuinely out-of-order, no key):

```
curl -sN https://stream.wikimedia.org/v2/stream/recentchange \
  | build/bin/wiki2events --out - \
  | build/bin/streamkit --in - --out - --window-s 10 --lateness-s 5
```

With `--out -` rows go to stdout as their windows close. With `--out FILE`
the file appears only when the input ends (each worker writes its own part
and the parts are merged then), so a stream that never ends needs `-`.

The field mapping is documented at the top of each adapter. It is real
traffic shaped like the schema, not real ads.

## Layout

```
common/      event schema + binary format, aggregates, CSV, arg parsing
tools/       gen (synthetic stream), oracle (batch ground truth), evdump
streamkit/   streaming engine, its tests, README / NOTES / BENCHMARKS
colstore/    columnar store and query engine, its tests, README / NOTES / BENCHMARKS / FORMAT
adapters/    criteo2events, wiki2events
tests/       GoogleTest unit tests for common/
bench/       compare.sh, smoke.sh, e2e.sh, throughput.sh and crash.sh (streamkit),
             colstore_bench.sh (colstore vs SQLite)
```

## Event format

52-byte fixed-width little-endian records after an 8-byte header. See
`common/event.h`. Fixed width keeps the reader a single `fread`, lets
streamkit's reader route a record by peeking `campaign_id` at a fixed byte
offset, and lets a resumed run seek straight to record k at byte `8 + 52k`.

## Docs

Each project's README covers usage, its NOTES.md every design decision,
and its BENCHMARKS.md every measured number:
[streamkit](streamkit/README.md) ([notes](streamkit/NOTES.md),
[benchmarks](streamkit/BENCHMARKS.md)) and
[colstore](colstore/README.md) ([notes](colstore/NOTES.md),
[benchmarks](colstore/BENCHMARKS.md), [file format](colstore/FORMAT.md)).
