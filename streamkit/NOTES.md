# streamkit design notes

How the streaming engine works and why it is built this way: for each
subsystem, the decision, the alternatives rejected, and what the choice
costs. Performance figures are the ones in [BENCHMARKS.md](BENCHMARKS.md),
which has the machine, load and exact command for each. A few ablations
(batch size, decode placement, sliding windows) were measured only during
development on the same machine; they are marked as such and are meaningful
as comparisons, not as absolute levels.

## Overview

streamkit reads 52-byte `.ads` event records in ingest order, drops
re-delivered duplicates, assigns each event to its event-time window(s),
closes windows with a watermark, and writes one CSV row per
`(window_start, campaign_id)`. Events whose window already closed go to a
late side file and are counted; nothing is dropped silently. The output is
byte-compatible with `tools/oracle`, a deliberately unoptimized batch
implementation that is the ground truth for every test.

```
input -> reader --hash(campaign_id)--> SPSC queue --> worker i (dedup set,
                                                      open-window map,
                                                      watermark, <out>.part<i>)
end of input: concatenate parts in partition order, rename to <out>
```

Source map: `dedup.h` (bounded exact dedup), `spsc_queue.h`,
`pipeline.h/.cpp` (reader, workers, merge, resume planning),
`checkpoint.h/.cpp` (formats and commit protocol), `latency.h`, and
`common/agg.h` (window arithmetic shared with the oracle).

## Event-time windows and the watermark

Each worker keeps `watermark = max(event_time seen) - lateness` and closes
every open window with `window_start + window <= watermark`. An event is
late when its (earliest) window is already closed by that rule. Open windows
live in a `std::map` keyed by `(window_start, campaign_id)`; since all
windows have the same length, the smallest key is also the earliest end, and
closing is "pop from the front while closable". The event that raises the
watermark can never be late under it (`window_end > event_time >=
watermark`).

Timestamps are bounded: `common/agg.h` accepts `|event_time| <= 2^62` us
(about 146,000 years around 1970) and durations up to `2^50` us, which keeps
all window arithmetic below `2^63` by construction. Records outside the
range are corruption and both streamkit and the oracle reject them with the
same error (`check_event_time`). This was a bug found in testing: a
timestamp near `INT64_MIN` made `for_each_window_start` overflow and loop
forever, and one near `INT64_MAX` was silently called late, in the oracle as
well. Tests: `ExtremeEventTimesFailLoudlyInsteadOfOverflowing`,
`EventTimesAtTheSupportedLimitsAreAggregatedExactly`.

## Deduplication

The input re-delivers some events (same `event_id` and `event_time`, new
`ingest_time`). Counting them twice overstates impressions and cost, which
in ads is double billing. The oracle keeps a set of every id ever seen:
correct for a batch job, unbounded memory for a stream.

**Decision: an exact set of event_ids bucketed by event time, whole buckets
dropped once they fall behind a horizon derived from the late rule**
(`dedup.h`).

### The horizon, derived rather than guessed

An id only needs to be remembered while a second copy could still be
counted. An event is late when `window_start(t) + window <= watermark`. Let
`H = watermark - window`. For any `t < H`:

```
window_start(t) <= t < H   =>   window_start(t) + window < watermark
```

so the event is late whichever window it belongs to. A duplicate has the
same `event_time` as its original, so once `t < H` every copy is diverted
to the late output and never aggregated, and forgetting the id changes
nothing. The structure rounds down to a bucket boundary
(`forget_before = floor_to_bucket(watermark - window)`), which keeps up to
one extra bucket of ids, never fewer. With sliding windows the late rule
uses the earliest window, so the same inequality holds unchanged.

`insert` returns `kNew` (stored), `kDuplicate` (dropped, counted in
`dups`) or `kExpired` (`event_time < forget_before`, not stored). `kExpired`
is not an error path: by the proof, the late check that follows always
diverts the event. `ExpiredImpliesLateForEveryTimestampNearTheHorizon`
checks that implication for every microsecond in a band around the horizon,
for several watermarks and bucket widths including an odd one (7.000003 s).

A tighter horizon exists: the exact late line `t < window_start(watermark)`
lies between `H` and `H + window`. I kept `H` because the proof is one
inequality; the exact line would retain up to one window fewer of ids.

### Why advance before insert

The worker calls `dedup.advance(watermark)` before `dedup.insert(...)` for
the same event. If one event jumps the watermark far ahead (the Wikimedia
adapter can produce this), advancing first drops every stale bucket before
the new one is appended, so the retained span never exceeds
`(lateness + window) / bucket + 2` buckets. Since that event cannot be late
under the watermark it set, the order changes no verdict.

### Alternatives rejected

- **Unbounded hash set (the oracle).** About 1.7 GB per hour at the
  generator's 10K events/s and 48 bytes per id, forever.
- **A ring of Bloom filters.** Constant memory, but a false positive
  silently drops a real billable event: invisible, unauditable, and money.
  As a negative pre-check in front of the exact set it would be sound but
  redundant; the exact set already answers "not seen" in one lookup.
- **Per-id expiry (heap or ordered map).** Exact, but O(log n) per insert.
  Buckets make insert one hash insert (freeing still costs one free per id
  either way) at the price of up to one extra bucket of retention.

Smaller choices: buckets are a `std::deque<unordered_set>` (append, prepend
for an out-of-order event older than anything retained, pop to expire; the
span depends on runtime flags, so a fixed ring does not fit). Expired sets
are cleared and reused through a free list of 4, keeping their bucket arrays,
and a new bucket reserves its neighbour's size to skip the rehash cascade.
`--dedup-bucket-s` (default 1 s) trades granularity for bucket count;
`--no-dedup` exists only to measure overhead.

### Cost

- **About 51 ns per event** at one worker (BENCHMARKS.md section 2), the
  same with 1% duplicates or none: one cache-missing hash insert, paid
  whether or not a duplicate is found. That is 25.7% of one worker's
  throughput; an earlier build that read input on the same thread showed the
  same cost as about 13%. The nanoseconds are the stable figure.
- **About 48 bytes per retained id**: a libc++ node (next pointer, cached
  hash, 8-byte key, rounded to 32 by malloc), the bucket array at load
  factor 1, and allocator slack. Retention is bounded by the 120 s horizon
  (`lateness + window`) at about 9,900 unique ids per simulated second: a
  10M-event (1000 s) stream holds about 1.19M ids in steady state, and a
  1M-event (100 s) stream, which never reaches the horizon, holds 0.99M. Ten
  times the events costs 11.5% more RSS at one thread (92.5 to 103.2 MiB,
  BENCHMARKS.md section 4).

## Partitioning and threading

A single thread does two random memory accesses per event (dedup insert,
window map update) and tops out around 5M events/s. Using more cores
without a lock per event means sharing no mutable state on the hot path.

**Decision: one reader thread, P workers, events hash-partitioned by
`campaign_id`, one bounded SPSC queue per worker** (`pipeline.h`,
`spsc_queue.h`).

### Why campaign_id

Every output row is keyed by `(window_start, campaign_id)`, so if a
campaign's events all reach one worker, it computes the row alone. The same
fact makes dedup exact without a shared set: a duplicate is a byte copy of
its original, so it lands on the same worker, which still remembers the id.
Round-robin or `event_id` partitioning would need a shared dedup set and a
merge of partial rows per window.

`partition_of()` is the splitmix64 finalizer reduced to `[0, P)` by
multiply-and-shift, not `campaign_id % P`: structured ids (all multiples of
8) would pile onto one worker, and a multiply is cheaper than a 64-bit
division in the reader's inner loop. `Partition.SpreadsSequentialAndStructuredIds`
keeps sequential and stride-8 ids within 3% of even; on the 10M-event input
the eight workers received 1,231,823 to 1,264,230 events (2.6% spread). It
is deterministic across runs and machines on purpose: resume must put each
campaign back on the worker whose part file and snapshot hold its state.

### Why SPSC queues

With one reader and one owner per partition, each queue has one producer and
one consumer, so no lock is needed: the producer alone writes `tail_`, the
consumer alone writes `head_`, and a release store of an index after writing
a slot, paired with an acquire load before reading it, is the whole
synchronization (`spsc_queue.h` spells out the ordering). An MPMC queue
needs CAS loops and one contended cache line for every handoff; a mutex
around a deque is simpler, and I expect it to be several times slower, but
that variant was never benchmarked.

- **Batches, not events.** A slot carries `--batch` events (default 128),
  so the cache-line transfer that publishes data happens once per 128
  events. In development runs batches of 16, 128 and 1024 gave the same P=8
  throughput within noise.
- **Slots reused in place**, pre-sized and filled with `memcpy`: no
  allocation or cross-thread free per batch. (An early `vector::insert`
  append was slower than decoding the record.)
- **Cached indices.** Each side re-reads the other's index only when the
  queue looks full or empty, so cores do not ping-pong lines per batch.
- **Backpressure, never drop.** A blocked side spins 64 times, yields up to
  1024 times, then sleeps 50 us between checks, so a paced stream does not
  burn eight cores. `Pipeline.TinyQueueAndBatchExerciseBackpressure` runs
  with 2 one-event slots and is still exact. The summary's `reader stalls`
  and `worker idle waits` show which side is the bottleneck.

### Per-worker watermark

Each worker computes its own watermark. A global one (minimum over workers)
would need a cross-thread read on the hot path, and a stalled partition (one
advertiser pauses) would hold every partition's windows open. Per worker, a
stall delays only its own partition, and the late rule stays exact per key
range. Costs: output is sorted within a partition, not globally
(`compare.sh` sorts; colstore does not depend on row order), and an event
for campaign 3 can be late because campaign 0 on the same worker already
advanced the watermark (`Pipeline.LateEventsEndUpInOneMergedSideFile`).
That is correct, and at P=1 it is exactly the single-threaded behaviour.

### Where to decode

The reader only needs `campaign_id`. It peeks the 4 bytes at
`kWireOffsetCampaignId` (pinned to `decode()` by
`Wire.CampaignIdOffsetMatchesDecode`), copies the raw record into the batch,
and the worker decodes. `--reader-decode` measures the alternative: in
development runs the two were within 1% at P=8, where workers are the
bottleneck, and at P=16, where the reader is, decoding in the reader was
about 2% slower and doubled worker idle waits. The reader touches every
byte, so anything generic in its loop shows: replacing `vector::insert` and
the modulo is what moved it from bottleneck to comfortably ahead at P=8.

### Per-worker output files

Each worker appends rows to `<out>.part<i>` through a 1 MiB stdio buffer; at
end of input the main thread writes the header, concatenates the parts into
`<out>.tmp` and renames it to `<out>` (the late file likewise). A shared
output would need a lock per row, and, more importantly, the checkpoint
protocol truncates each part to a recorded length, which is only meaningful
if one worker owns the file. The cost is a serial copy of the output at the
end, about a tenth of wall time at P=8. With `--out -` there are no parts:
each worker writes a batch's rows to stdout under a mutex as windows close,
so a consumer sees them during the run; that mode cannot be checkpointed.

### Scaling

BENCHMARKS.md section 1: 4.97M / 9.36M / 18.7M / 28.0M events/s at
1 / 2 / 4 / 8 threads on the quietest run (5.63x), with the same shape on
every run. Reader stalls fall from ~72K to ~2K while idle waits rise, so the
workers are the bottleneck up to 8. The missing factor at P=8, from the
per-worker busy times of a development run: each worker is 5 to 13% slower
next to seven others (eight dedup sets and maps, ~300 MB of randomly
accessed state, share memory bandwidth and last-level cache); the merge is
serial; and the others idle while the slowest worker finishes. Past 8 the
reader is the ceiling: in development runs P=12 and P=16 both gave about
34M events/s with zero reader stalls, and one thread doing `read(2)`, a
peek, a hash and a 52-byte copy per event tops out near 40M events/s. So
the default `--threads` is the hardware thread count clamped to 8.

### Alternatives rejected

A shared map and dedup set behind a mutex takes two locks per event. A
concurrent hash map would scale dedup, but windows need ordered closing per
key and the standard library has no lock-free ordered map. Round-robin
partitioning balances perfectly under skew but needs a shared dedup set and
a reduce per window; keyed partitioning is what Flink and Beam do for keyed
state, with skew handled by a high-cardinality key (100K campaigns here).
One shared output file, or rows sent back to the main thread, loses the
one-writer-per-file property resume needs. Having every worker scan the
whole input costs P times the memory traffic and cannot work on a pipe.

## Sliding windows

`--slide-s` (default = window) makes windows overlap: an event belongs to
every start `s` that is a multiple of `slide` with `s <= t < s + window`.
Streamkit and the oracle enumerate windows through the same functions in
`common/agg.h` (`first_window_start`, `for_each_window_start`, ...), so they
cannot disagree on membership, and tumbling is just `slide == window`.
`tests/window_test.cpp` brute-forces the enumeration over a grid including
negative times and a window that is not a multiple of the slide.

Closing is unchanged (equal lengths, so the smallest start is the earliest
end). An event is late if its earliest window is closed, and then the whole
event goes to the side file: counting it in its still-open windows as well
would let output and side file both claim part of it. This also keeps the
dedup proof valid. With `lateness >= max delay` the partial case cannot
occur.

Cost: with `window / slide = 5`, five map updates per event and five times
the open state. In a development run on 10M events (300 s windows, 60 s
slide) P=8 was 10.1x faster than P=1, superlinear because one million-entry
map misses cache on nearly every update, with 2,105,868 windows identical to
the oracle.

## Checkpoints and exactly-once resume

The process will die (crash, deploy, OOM kill, reboot). It must continue
without counting any event twice or losing any, and its final output must be
byte-identical to an uninterrupted run's.

**Decision: in-band marker checkpoints (Chandy-Lamport style), per-worker
atomic snapshots, a MANIFEST rename as the single commit point, and
truncate-and-replay of per-worker output files on resume** (`checkpoint.h`;
`Reader::inject_marker`, `Worker::checkpoint`, `plan_start` in
`pipeline.cpp`).

### Protocol

Every N events (`--checkpoint-every-events`, default 1,000,000) the reader
has handed out every byte before input offset X. It flushes partial batches
and puts a marker (epoch k, offset X) in every queue behind the last event
before X. Queues are FIFO, so a worker that dequeues the marker has
processed exactly its share of the events before X. It then:

1. flushes and durably syncs its part file(s), so the recorded lengths are
   on disk;
2. writes open windows, dedup buckets, part lengths, watermark and counters
   to `epoch-k/worker-i.tmp`, syncs, renames to `worker-i.snap`, syncs the
   directory;
3. reports to a coordinator; the last of the P workers writes and renames
   `MANIFEST`, then deletes `epoch-(k-1)`.

`--resume` reads `MANIFEST`, deletes every other `epoch-*`, loads the
snapshots, truncates each part to its recorded length, seeks the input to X
and continues; rows written after the checkpoint are regenerated by the
replay. Snapshots are binary (fixed-width, versioned, FNV-1a checksum,
documented in `checkpoint.h`); the manifest is `key value` text because
`cat MANIFEST` is the first debugging step.

### Why markers, not stop-the-world

Stop-the-world is a barrier on the hot path: the reader stops, every worker
drains a queue of up to 4096 x 128 events, all threads rendezvous, and P-1
cores idle while the slowest drains. The marker costs one slot per worker
per epoch, and the reader keeps reading while workers snapshot. Both give
the same cut ("everything before X") because the queues are the only
communication between threads, so the marker's position in each captures
every in-flight message: the Chandy-Lamport observation for a pipeline with
one source.

### Why truncate-and-replay, not deduplicated output

Letting a resumed run re-emit rows and dropping second copies downstream
needs a memory of what was emitted and turns the output from append-only
rows into rows that may supersede earlier ones. Truncation needs one
integer per worker and single ownership of each file. After `truncate(2)`
the file is exactly as it was at the marker, and replay rewrites the tail
deterministically (same events, partitioning, per-worker order, bytes). The
late side file works the same way, so the audit trail is exactly-once too.

### Rename as the commit, and what each sync buys

`rename(2)` is atomic on POSIX, so every file is written under `.tmp` and
renamed, and snapshots are renamed before the manifest: either `MANIFEST`
names k and all P snapshots of k exist, or it does not. The file is synced
before the rename (so a power loss cannot leave a renamed but empty file)
and the directory after it (the name is data of the directory; on ext4 or
APFS a crash soon after a rename can keep the file and lose the name). On
macOS `fsync` only reaches the drive's write cache, so `durable_sync()` and
`durable_sync_dir()` use `fcntl(F_FULLFSYNC)`, falling back to `fsync` where
the file system refuses. A snapshot thus costs three full syncs (part,
snapshot, directory), four with `--late-out`. The checksum turns a bug or
disk fault into a loud error (`Snapshot.TruncationAndCorruptionAreLoudErrors`
flips single bits and cuts the file at every boundary).

Two durability gaps were found in review and fixed. The output rename was
not followed by a directory sync, and `run_pipeline` deletes the checkpoint
directory right after it, so a power loss could persist the deletion and
lose the rename, leaving neither output nor MANIFEST. SIGKILL testing cannot
expose this (the kernel already has the rename); one `durable_sync_dir` per
run closes it. And directory syncs used plain `fsync`, which on macOS stops
at the drive cache; they now use `F_FULLFSYNC`. Deletions are not synced:
losing one leaves a state the crash table covers.

### Crash points

| crash while | on disk | on resume |
|---|---|---|
| snapshots of epoch k being written | `epoch-k/` partial, MANIFEST says k-1 | `epoch-k/` deleted, resume from k-1 |
| all snapshots of k written, manifest not renamed | `epoch-k/` complete, MANIFEST says k-1 | same: only the rename commits |
| after MANIFEST rename, before deleting k-1 | both epochs, MANIFEST says k | k-1 deleted, resume from k |
| final merge | `<out>.tmp` partial, parts intact | tail replayed, merge redone |
| after output rename, before deleting the checkpoint dir | output complete, MANIFEST says k | tail replayed, same bytes rewritten |
| while deleting the checkpoint dir | MANIFEST removed and synced first: complete checkpoint or none | as the row above or below |
| after deleting the checkpoint dir, before deleting parts | output complete, no MANIFEST | start from byte 0, same bytes |
| before the first epoch commits | no MANIFEST | start from byte 0 |

The order of the final steps in `run_pipeline` (late file, output,
checkpoint directory, parts) makes every row hold. The cleanup row was a bug
found in testing: `fs::remove_all` deletes in directory order, and on APFS
it often removed the epoch directory before `MANIFEST`, so a crash there
left a MANIFEST naming a missing epoch and resume refused to run. Removing
and syncing `MANIFEST` first turns any crash during cleanup into the
start-over path (`CrashDuringCleanupNeverLeavesAManifestWithoutItsEpoch`).
Without `--resume`, a checkpoint directory holding state is an error:
starting over on top of it would hide a bug.

### What the MANIFEST pins

Resume is only exactly-once if it continues the same computation, so the
MANIFEST records, and `--resume` checks, the thread count, window, slide,
lateness, dedup bucket width and dedup on/off; whether `--late-out` is on;
the checkpoint interval; and an input fingerprint (size plus FNV-1a of the
first and last MiB). Any mismatch is refused with the field named, and an
older snapshot format version is refused rather than guessed at. The last
two were bugs found in review: resuming against a different file produced
wrong output and exited 0 (`ResumeAgainstADifferentInputIsRefused`), and
since epoch numbers derive from the interval, a resume with a different
interval could overwrite the committed epoch's snapshots, after which a
crash was unrecoverable (`ResumeWithADifferentIntervalIsRefused`).

### Pipe input and progress

Resume seeks the input to X, which a pipe (stdin, the Wikimedia adapter)
cannot do, so `--ckpt-dir` with a non-seekable input, or with `--out -`,
fails at startup with the reason (`PipelineCheckpoint.PipeInputCannotBeCheckpointed`
uses a FIFO). The real fix is an upstream replayable log; the engine's half
is in place, since the manifest records an input offset, not an event count.

Progress requires the interval to be shorter than the time between failures:
under TSan with a kill every 2 s, a resume plus 2 s of processing covered
less than one 100K-event epoch, so every resume restarted from the same
place (with 4 s between kills it converged). The crash harness, at 100K
events per ~0.25 s and kills every 0.2 to 3 s, satisfies the constraint.

### Cost

BENCHMARKS.md section 3: at P=8 a checkpoint stalls each worker for 30 to
40 ms (total snapshot time / 80 snapshots, across runs), and ten epochs of
that matches the wall-time increase, so nothing else slows down. Most of it
is the syncs, serialized by one drive across eight workers: in a development
`--no-fsync` comparison, serializing ~2.3 MB per worker took about 7 ms.
Size is deterministic, 44 bytes per open window and 8 per dedup id: 9,072,065
bytes for 97,952 open windows (1 thread, `--lateness-s 0`, 1M events), about
2.3 MB per worker at P=8 on the benchmark input, half of it dedup ids.

At benchmark speed the default interval checkpoints every 70 to 120 ms and
costs 22% to 32%. At the generator's native 10K events/s it is one
checkpoint per 100 s, so 30 to 40 ms is 0.03 to 0.04%; that is arithmetic,
not a measured run. `--no-fsync` is a measurement knob (survives SIGKILL,
not power loss).

### Alternatives rejected

Beyond stop-the-world and output deduplication (above): a write-ahead log
of every event doubles hot-path writes when the input file already is the
log; incremental snapshots make resume replay a chain of deltas, each a
correctness risk, which ~2.3 MB per worker does not justify; a coordinator
thread with a condition variable does what "last arriver commits" under one
mutex does, with an extra thread and a wake-up; text snapshots are 3 to 5
times the bytes plus a parser on resume; and Bloom-filter dedup state would
silently lose a billable event on a false positive after resume.

## Emit latency

**Definition.** For each window a worker's watermark closes, the sample is
`t_row - t_block`: `t_block` is `steady_clock` read by the reader right after
`read(2)` returned the block holding the event that pushed this worker's
watermark past the window's end; `t_row` is read by the worker right after
the row was written (with `--out FILE`, appended to the part's stdio buffer,
not yet visible to anyone, as the summary line says; with `--out -`, after
the batch's rows were flushed to stdout). p50 and p99 are nearest-rank, so
always observed values. It is the time from "the process could first have
known the window was closable" to "the row exists", and excludes the
configured lateness, producer buffering, fsync, the merge, and windows
closed by end of input. `latency.h` has the arithmetic.

Why this definition:

- **Not `t_row - ingest_time`**: that is data, and would measure gen's
  pacing and write buffer (or, on a historical file, days).
- **One stamp per block, not per event**: a per-event stamp costs 8 bytes
  through the queue and a clock read against a ~200 ns budget, and events in
  a block arrived together. A batch straddling blocks carries the earlier
  stamp, so samples are never understated.
- **Per-worker watermark**, since that is the semantics; a global one closes
  later, never earlier.
- **Stop at the write, not a flush or fsync**, which belong to no window.
- **Rows stamped one by one**, so a row behind others in a closing call is
  charged for them; that is why samples spread uniformly from min to max.
- **Exact samples**, 4 bytes per window while enabled; with
  `--latency-stats` off nothing is read or stored
  (`Latency.OffByDefaultRecordsNothing`).

### What the measurements say

BENCHMARKS.md section 5 (200K events/s paced through a pipe, 1 s windows,
2 s lateness, 100K campaigns, about 86K windows closing per second): **p50
7.9 ms, p99 16.1 ms at 8 threads; p50 14.4 ms, p99 25.5 ms at 1**, on top of
the lateness. The decomposition:

1. **A producer floor.** gen buffers 1 MiB, so the pipe gets ~1 MB bursts
   every ~100 ms. With 1K campaigns (almost no rows) the p99 is still 1.7 ms
   at 8 threads and 4.6 ms at 1: the closing event waits behind its burst.
2. **Above it, rows written one after another** in one closing call per
   worker per second. `--no-dedup` and `--batch 16` moved the p99 by under
   1 ms.
3. **A per-row cost that grows with concurrently emitting workers**: 0.24 us
   with one, 0.44 with four, 1.34 with eight, and constant per row across
   50K to 200K campaigns, so not a per-burst cost such as one `write(2)` per
   flush. The row path shares two things across threads, `fprintf` (FILE
   lock, formatter) and `std::map::erase` (a free through the process-wide
   allocator); separating them needs a code change. The 6 + 12 core layout
   was checked and ruled out (P=5 and P=6 give the same p99).
4. **So 4 threads give the lowest p99** (11.2 ms): throughput and emit
   latency have different optimal P on this machine.

## Measurement method

Variants are runtime flags (`--no-dedup`, `--queue-depth`, `--reader-decode`,
`--checkpoint-every-events`), so each comparison is one binary with one
variable changed. Every timing cell shows all three runs, because a median
hides spread. Latency uses `gen --pace` into a pipe, not `--throttle-eps`,
which paces after `read(2)` and would put the sleep inside the sample. The
harness checks the exit status of both sides of the paced pipeline
(`lat_run` in `bench/throughput.sh`) after an unreproducible SIGPIPE exit
once lost a run's logs. And a run without its stderr summary line is not a
measurement: flags passed through an unquoted zsh variable once arrived as
one unknown argument, so a set of "checkpoint" runs had no checkpoints. The
harnesses run under bash.

## Boundary with colstore

colstore ingests streamkit's CSV as is (`--in-csv`, six integer columns,
schema in the `.col` footer). `bench/e2e.sh` chains gen, the oracle,
streamkit (4 threads, checkpoints), `compare.sh`, colstore ingest, `verify`,
queries, and an awk recomputation from the oracle's CSV on 5M dirty events,
and exits 1 on any mismatch (checked with a wrapper oracle that adds 1 to one
cost).

Why CSV: it was already proved against the oracle, so integration added no
new way for the engines to disagree; checkpointing needs an append-only byte
stream whose length is the state, while `.col` writes 65,536-row groups and
a footer last and would need its own recovery protocol; and it is not where
the time goes (for 5M events streamkit writes 3,735,840 rows, 127 MB, in
under a second, colstore parses them at about 7M rows/s into 16.6 MB, and
`compare.sh` spends over ten seconds sorting the same rows). A binary or
Arrow-style boundary would buy a `memcpy` instead of six `from_chars` per
row, types carried with the data instead of a convention held in
`write_csv_header` and colstore's `aggregate_schema()`, and ingest as windows
close; it would cost a third format, a block-aware resume rule and a second
diff tool. The trigger is an ingest that must keep up live, or a column one
side must pick up without a code change.

## Correctness testing

- **Oracle diff.** `bench/smoke.sh` runs streamkit at 1, 2, 4 and 8 threads,
  tumbling and sliding, and `compare.sh` requires the oracle's windows and
  duplicate count exactly. Larger inputs (1M events over several seeds, 10M
  at P=8) were compared the same way during development.
- **Unit tests** cover the dedup horizon (including the exhaustive check),
  the SPSC queue under two-thread stress, partition spread, workers and
  pipeline against a brute-force reference, snapshot corruption, manifest
  parsing, partial epochs, truncate-and-replay to identical bytes, every
  pinned MANIFEST field, crash during cleanup, latency arithmetic, and
  strict flag parsing (`--threads 8x` is an error, not a silent prefix).
- **Crash harness.** `bench/crash.sh`: 50 trials of 2M events at 4 threads,
  a checkpoint every 100K events, reader throttled to 400K events/s, SIGKILL
  at a random 0.2 to 3.0 s, resume until exit 0; each trial must match the
  oracle, be byte-identical (`cmp`, CSV and late file) to an uninterrupted
  run, and leave no part, `.tmp` or checkpoint files. BENCHMARKS.md section
  6: 50/50 pass, 138 kills.
- **Sanitizers, warnings, CI.** Unit tests, the smoke diff and kill-and-resume
  runs pass under ASan+UBSan and TSan, including maximum handoff rate
  (`--threads 8 --batch 4 --queue-depth 4`). Sources are clean under `-Wall
  -Wextra -Wpedantic -Wshadow -Wconversion`. `.github/workflows/ci.yml` runs
  the tests and smoke diff on Ubuntu and macOS, and under ASan on Ubuntu.

## Known limitations and what I would change next

Limitations:

- **The late side file is not deduplicated past the horizon.** A copy
  re-delivered after the horizon reaches the side file although its original
  was counted. Aggregates are unaffected (checked against an unbounded
  reference); such events are counted as `expired`, not `late`, and the
  counter survives resume (`ExpiredLateEventsAreCountedSeparately`).
- **Cost sums are unchecked int64**; within the supported ranges a window
  would need about 10^12 billable events to overflow.
- **Checkpoints need a seekable input**, and `--out -` cannot be checkpointed.
- **8-thread memory past 10M events is unmeasured**: with shallow queues,
  10M events use about 31 MiB more than 1M, roughly 10 MiB of it dedup ids
  and the rest allocator slack (BENCHMARKS.md section 4).

What I would change, roughly in priority order:

1. **CPU time and spread in the harness**: one `getrusage` per run, a
   `(max - min) / median` column, no bold median above 15% spread, so dedup
   cost is `(cpu_on - cpu_off) / events` and immune to neighbouring load.
2. **Rows without `printf`, closed windows erased in bulk**: worker-owned
   formatting buffer flushed with `write(2)`, `open_.erase(begin, it)` or a
   node arena. Target: the one-worker per-row cost at eight workers, taking
   the latency p99 from 16 ms to about 4 ms.
3. **A replayable-log source with offsets committed per epoch**, only after
   the MANIFEST rename: exactly-once end to end and no seekable-file limit.
4. **Syncs off the worker and batched**: encode in the worker (~7 ms), let a
   writer thread sync and rename; one `F_FULLFSYNC` after all P snapshots
   (the drive flush is global) instead of P x 3.
5. **A flat open-addressing dedup set and the exact horizon**: about half
   the bytes per id, no per-insert allocation, one window less retained.
6. **Smaller snapshots**: delta-encoded sorted dedup buckets (4 to 5x on
   half the bytes); incremental snapshots only once state is far larger.
7. **A time-based checkpoint interval** alongside the event count.
8. **Overlap or remove the final merge**, e.g. colstore ingesting the parts.
9. **Optional watermark alignment** for globally ordered output, behind a
   flag, since a slow partition would then hold back every row.
10. **A second reader** past ~40M events/s, and a lower default
    `--queue-depth` (256 cuts 8-thread RSS on 10M events from 346 to
    119 MiB, at some throughput cost).
11. **`gen --pace` flushing on every sleep**, removing the 100 ms bursts and
    the 1.7 to 4.6 ms producer floor from latency measurements.
