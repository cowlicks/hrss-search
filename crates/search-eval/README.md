# search-eval

The harness that compares backends. It builds each backend's index from the same corpus, has a
sparse replica read it over a simulated network, and counts what that costs. The numbers decide
which backend hrss uses; the workspace README lists the candidates.

Run it with `cargo run --release -p search-eval` (feed counts 1k, 10k and 50k), or pass your own:
`cargo run --release -p search-eval -- 1000 200000`.

## Setup

```text
  generate_feeds(n, seed)  ---- FeedRecords ---->  Backend::open_writer + upsert_feeds
                                                          |
                                                          v
                                                     writer core (in memory)
                                                          |
                         connected_pair: encrypted in-memory pipe
                         reader-bound frames delayed by one round trip,
                         bytes counted in LinkCounters
                                                          |
                                                          v
                                                     reader core (in memory, sparse:
                                                          |       starts with no blocks)
                                                          v
                         Backend::open_reader, then pick_queries(...) one by one
```

[`measure_backend`] does all of it for one [`Backend`] and returns [`Measurements`]. Each backend
gets a small [`Backend`] impl saying how to open its writer and reader; the rest goes through the
`search-core` traits. [`SnapshotBackend`] is the only one so far.

Nothing is spawned: the writer's replication, the reader's replication and the measurements are
three futures polled together in one `tokio::select!`, so both peers keep replicating for the
whole run, as connected peers would.

## Counting round trips

[`connected_pair`] delays every frame the reader receives by one round-trip latency, and delivers
frames to the writer at once. A request and its answer then cost exactly one latency. The
harness runs on a tokio runtime with a paused clock, where sleeping costs no real time and
advances the clock exactly, so

```text
  round trips = elapsed clock time / round-trip latency
```

Frames stay pipelined: requests sent together are answered together and cost one round trip, so
this counts *sequential* round trips, which is what a user waits for.

```text
  reader                         writer
    | --- request block 0 ---------> |
    | <-------- block 0 ------------ |   one round trip
    | --- request block 1 ---------> |
    | <-------- block 1 ------------ |   another: blocks fetched one after another
    |                                |
    | --- request 0, 1, 2 ---------> |
    | <-------- 0, 1, 2 ------------ |   one round trip: blocks fetched together
```

## What it measures

A [`Cost`] is blocks fetched (blocks the reader did not hold before and does after), bytes
received including protocol overhead, and round trips. [`Measurements`] holds one for each step:

```text
  connect ---> [ open ] ---> [ query ] x N ---> writer adds a feed ---> reader learns the new
  (not          blocks,       per query,                                length (not measured)
  measured)     bytes,        each                                             |
                round trips                                                    v
                                                                         [ reopen ]
```

| Field | Step |
|---|---|
| [`Measurements::open`] | opening a reader on a replica that knows the length but holds nothing |
| [`Measurements::per_query`] | each query, in order |
| [`Measurements::reopen_after_update`] | opening a reader again after the writer added one feed |

Connecting and learning a new length are left out: they are the same for every backend, and a
connected reader is told new lengths without asking. The harness fails, rather than reporting
numbers, if a query matches nothing or the added feed is not found after the update.

## The corpus

[`generate_feeds`] makes a deterministic synthetic corpus: words `w<rank>` drawn log-uniformly
over a 50,000-word vocabulary, which roughly follows Zipf's law as real text does. Titles have 3
to 6 words, descriptions 20 to 60, and up to 3 tags, about 290 bytes per feed. [`pick_queries`]
takes the first two title words of random feeds, so every query matches something.

A real corpus (an OPML export or the Podcast Index dump) would give truer term distributions.
For the snapshot it does not matter: only the total size does.

## Results so far

100 ms round trips, 20 queries:

| Backend | Feeds | Index blocks | Open: blocks | Open: KiB | Open: round trips | Query: blocks | Reopen: blocks | Reopen: round trips |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| snapshot | 1,000 | 6 | 6 | 285 | 2 | 0 | 6 | 2 |
| snapshot | 10,000 | 46 | 46 | 2,870 | 4 | 0 | 46 | 4 |
| snapshot | 50,000 | 225 | 225 | 14,369 | 15 | 0 | 225 | 15 |
| snapshot | 200,000 | 899 | 899 | 57,629 | 58 | 0 | 899 | 58 |

The snapshot behaves as designed: opening fetches every block, queries are free, and any update
means fetching everything again. Opening costs one round trip for the manifest and one per 16
data blocks, `hypercore`'s fixed request window. At 100 ms that is 0.4 s to open 10k feeds and
5.8 s for 200k.

The harness found two `hypercore` issues on the way (both in `TODO.md`). Before, the snapshot
fetched blocks one after another, one round trip each: 46 for 10k feeds. Fetching them with
concurrent `get`s hung once more than 32 were waiting, because each `get` asks through a lossy
event queue of 32. Downloading the range avoids that.
