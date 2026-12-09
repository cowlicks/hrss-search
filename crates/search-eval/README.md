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
`search-core` traits: [`SnapshotBackend`], [`BeeBackend`] and [`SegmentsBackend`].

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
                                                                         [ refresh ]
                                                                               |
                                                                               v
                                                                  [ same queries again ]
```

| Field | Step |
|---|---|
| [`Measurements::open`] | opening a reader on a replica that knows the length but holds nothing |
| [`Measurements::per_query`] | each query, in order |
| [`Measurements::update_appended_block_count`], [`Measurements::update_appended_byte_length`] | what the writer appended to add one feed |
| [`Measurements::refresh_after_update`] | refreshing the reader after the writer added one feed |
| [`Measurements::per_query_after_update`] | the same queries on the refreshed reader |

Each query asks for [`RESULTS_PER_QUERY`] (20) results, a page, so a backend that fetches each
result over the network only pays for that many. [`Measurements::per_query_match_count`] records
how many came back.

The last two rows are what staying current costs. A backend that downloads everything pays in
the refresh; one that reads lazily pays in the queries after it, as its cached blocks go stale.

Connecting and learning a new length are left out: they are the same for every backend, and a
connected reader is told new lengths without asking. The harness fails, rather than reporting
numbers, if a query matches nothing or the added feed is not found after the update.

## The corpus

[`generate_feeds`] makes a deterministic synthetic corpus: words `w<rank>` drawn log-uniformly
over a 50,000-word vocabulary, which roughly follows Zipf's law as real text does. Titles have 3
to 6 words, descriptions 20 to 60, and up to 3 tags, about 290 bytes per feed. [`pick_queries`]
takes the first two title words of random feeds, so every query matches something. Most
queries match a few feeds; the few made of the most common words match nearly all of them,
which is why the table reports medians and maximums rather than means.

A real corpus (an OPML export or the Podcast Index dump) would give truer term distributions.
For the snapshot it does not matter: only the total size does.

## Results so far

100 ms round trips; 20 queries of up to 20 results each; medians, with the maximum in brackets:

| Backend | Feeds | Index | Open | Query | Update appends | Refresh after update | Query after update |
|---|---:|---:|---:|---:|---:|---:|---:|
| snapshot | 1,000 | 6 blocks, 0.3 MiB | 6 blocks, 2 round trips | 0 | 6 blocks, 284 KiB | 6 blocks, 2 | 0 |
| bee | 1,000 | 15,430 blocks, 0.8 MiB | 10 blocks, 10 round trips | 34 blocks, 17.5 (34) | 9 blocks, 1 KiB | 1 block, 1 | 0 |
| segments | 1,000 | 10 blocks, 0.5 MiB | 1 block, 1 round trip | 0 blocks, 0 (2) | 4 blocks, 0.4 KiB | 1 block, 1 | 0 |
| snapshot | 10,000 | 46 blocks, 2.8 MiB | 46 blocks, 4 round trips | 0 | 46 blocks, 2.8 MiB | 46 blocks, 4 | 0 |
| bee | 10,000 | 70,728 blocks, 6.2 MiB | 14 blocks, 14 round trips | 42 blocks, 27 (40) | 9 blocks, 1 KiB | 1 block, 1 | 0 |
| segments | 10,000 | 68 blocks, 4.1 MiB | 1 block, 1 round trip | 2 blocks, 1 (2) | 4 blocks, 1 KiB | 1 block, 1 | 0 |
| snapshot | 50,000 | 225 blocks, 14 MiB | 225 blocks, 15 round trips | 0 | 225 blocks, 14 MiB | 225 blocks, 15 | 0 |
| bee | 50,000 | 199,889 blocks, 28.2 MiB | 15 blocks, 15 round trips | 70 blocks, 29 (53) | 9 blocks, 1 KiB | 1 block, 1 | 0 |
| segments | 50,000 | 316 blocks, 19.5 MiB | 1 block, 1 round trip | 3 blocks, 2 (2) | 4 blocks, 3 KiB | 1 block, 1 | 0 |
| snapshot | 200,000 | 899 blocks, 56 MiB | 899 blocks, 58 round trips | 0 | | 899 blocks, 58 | 0 |

**Snapshot**: opening fetches every block, queries are free, and any update means fetching
everything again. Opening costs one round trip for the manifest and one per 16 data blocks,
`hypercore`'s fixed request window: 0.4 s to open 10k feeds at 100 ms, 5.8 s for 200k.

**Hyperbee**: opening is one key lookup, and each query is two rounds of lookups (posting lists,
then records), 2 to 3 s at the median. Staying current is nearly free: after an update, the
reader fetches only the changed paths. The index is 2 to 3 times the snapshot's, since every key
is its own block; each update is one Hyperbee batch, which writes each changed tree node once.
Before batches it was 6 to 12 times, every block carrying the whole path to its key.

**Segments**: opening fetches only the manifest, and a query fetches the posting blocks of its
terms in every segment together, then the record blocks of its results together: at most 2
round trips at any size. Blocks already fetched are reused, so at 1k feeds, where the whole
segment is 10 blocks, most queries fetch nothing. An update appends a delta segment for just
the changed feeds, 4 blocks, so a reader's cached blocks stay valid: after it, the same queries
fetch nothing new at the median. Not measured here: later updates merge small segments
together, which `search-segments` tests separately.

**So far**: segments win. They open in 1 round trip, answer a query in at most 2 at any size,
and an update costs 4 blocks, with an index 1.4 times the snapshot's. The snapshot only wins
once it is loaded, and loading and every update grow with the index. Hyperbee also keeps readers
current cheaply, but pays about 15 sequential round trips per lookup (small nodes, keys outside
them, no prefetch).

The harness found two `hypercore` issues on the way (both in `TODO.md`). Before, the snapshot
fetched blocks one after another, one round trip each: 46 for 10k feeds. Fetching them with
concurrent `get`s hung once more than 32 were waiting, because each `get` asks through a lossy
event queue of 32. Downloading the range avoids that. It also showed that returning every match
does not work for a lazy backend: one query matching 47k feeds took Hyperbee over 6,000 round
trips, which is why queries now take `max_results`.
