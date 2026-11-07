# Design notes: shared foundation

Decisions behind the pieces both projects share (event format, generator,
oracle). Each project's own decisions are in
[streamkit/NOTES.md](streamkit/NOTES.md) and
[colstore/NOTES.md](colstore/NOTES.md).

**Fixed-width binary events (52 bytes) instead of JSON or protobuf.**
Reader is one `fread`, no parser, no allocation per event, and colstore can
compute a row's byte offset arithmetically. Cost: schema changes need a
version bump (`kFileVersion`) and a migration. Acceptable for a pipeline
whose schema is owned end to end. Protobuf would be the choice if other
teams produced the events.

**Events are emitted and processed in ingest order, aggregated by event
time.** This is the whole reason streaming is hard: the order we see events
in is not the order they happened in. The generator makes the two diverge on
purpose (late events, duplicates) so correctness has to be earned.

**Watermark = max(event_time) - allowed lateness.** A window closes when the
watermark passes its end. Events whose window already closed go to a side
file, never dropped silently; in ads this is money, and a counter plus a
file is the minimum audit trail. The tradeoff: longer lateness means fewer late
events but more open-window state and higher emit latency.

**`std::map<WindowKey, Agg>` ordered by (window_start, campaign).** Closing
windows becomes "pop from the front while window_end <= watermark", O(log n)
per insert. A hash map would be faster per insert but would need a separate
structure to find closable windows.

**Oracle is single-threaded and dumb on purpose.** Its value is that it is
obviously correct. Never optimize it.

**Dedup must be bounded.** Doing it naively (an unbounded `unordered_set`)
is trivial and wrong for a stream: memory grows forever. streamkit's set
expires IDs once any later copy would be rejected as late anyway, so they no
longer need remembering (derivation in streamkit/NOTES.md). The oracle, as a
batch job, keeps every ID.
