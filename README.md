# search

Experiments with a Hypercore-based search index for hyperrss feeds: a way to find p2p feeds
without being handed an id or a `hyperrss://` link, and to notice when an RSS feed has already
been mirrored. The design notes are in `../hrss/SEARCH_DESIGN.md`; this README compares the
approaches, and each crate's docs (`cargo doc --open`) describe its own approach in detail, with
diagrams.

Every backend implements the traits in `search-core`, so `search-eval` can compare them on the
same corpus by blocks fetched and round trips per query. Every backend stays until the winner
has been tested in the hrss app itself; only then are the others deleted.

## Crates

| Crate | Status |
|---|---|
| `search-core` | Feed record, term and source URL normalization, `SearchIndexWriter` / `SearchIndexReader` |
| `search-snapshot` | Works. Whole-index snapshot in a core; the baseline |
| `search-bee` | Works. Inverted index in a Hyperbee: one key per term, posting list as the value |
| `search-segments` | Works. Sorted segments with a manifest as the last block; updates append delta segments |
| `search-eval` | Works. Synthetic corpus, simulated network; counts blocks, bytes and round trips per step |

## The problem

One curator writes an index of feeds. Many readers query it, usually from a sparse replica: they
hold none of the index to begin with and fetch blocks from peers as they need them.

```text
                      writes                      replicates on demand
  curator's indexer ----------> index hypercore <---------------------- reader
  (one writer)                  (signed, append-only)                   (sparse replica)
                                                                            |
                                                         query "rust podcast"
```

A query does two things:

- **Term search**: feeds whose title, description or tags contain every query term (AND).
- **Source lookup**: the feed already mirrored from an RSS URL, so nobody mirrors it twice.

The cost that matters is network: how many blocks a reader fetches, and how many sequential round
trips that takes, since each round trip to a peer is tens to hundreds of milliseconds.

### What Hypercore gives, and what it doesn't

| Gives | Doesn't give |
|---|---|
| One signed writer, append-only log | Multiple writers (Autobase is not in the Rust stack) |
| Random access to any block by index | Content addressing |
| Sparse replication, a merkle proof per block | Cheap rewrites: truncating forks the core |
| `clear` to drop old blocks locally | |

Anything built on a core has to be append-only and find its data by block index.

## The approaches

### 1. Whole-index snapshot (`search-snapshot`)

The index is one blob. Readers download all of it, then search in memory.

```text
  core:  [ data 0 ][ data 1 ] ... [ data n-1 ][ manifest ]
           \___________ snapshot ___________/      ^ last block, says where the data is

  reader: fetch manifest -> fetch all data blocks -> decode -> build index in memory -> query
```

As built, the blob holds feed records only, and readers build the term index themselves. Storing
postings would make the blob bigger, not smaller, and readers would then depend on the writer's
normalizer.

- **Lookup cost**: the whole snapshot once, then nothing. 1 + ceil(size / 64 KiB) blocks.
- **Update cost**: rewrite the whole snapshot, then `clear` the old one.
- **Good**: least code; no dependency on sparse replication working well; queries are free after
  loading; any in-memory search (fuzzy, ranked) is possible.
- **Bad**: every update means every reader downloads everything again. Fine for a few MB,
  painful at tens of MB.

### 2. Hyperbee (`search-bee`)

A B-tree in a core (the `bee` crate). As built, there is one key per term, `t/<term>`, with the
whole posting list of `u32` doc ids as its value, plus a key per feed record. A term search is
one key lookup per term, then one per result.

```text
             [ node: 8 keys max ]                each key's bytes live in another block,
            /        |          \                so searching one node costs extra fetches
     [ node ]     [ node ]     [ node ]
      /  \          ...          /  \            3M entries: about 7 levels deep
   [leaf][leaf]               [leaf][leaf]
```

- **Lookup cost**: one node per level, plus the key blocks needed to binary-search it. Measured:
  about 15 sequential round trips per key at 10k to 50k feeds, so a query (term lookups, then
  record lookups) takes 27 to 29 at the median.
- **Update cost**: each `put` appends a block that rewrites the path from the root. Readers then
  fetch only the changed paths: after adding a feed, the same queries fetched nothing new.
- **Good**: already written; incremental updates; only the needed blocks are fetched; query
  latency does not grow with the number of feeds.
- **Bad**: small fanout, keys outside nodes and no prefetch make every lookup slow; every key is
  its own block, making the index 2 to 3 times the snapshot's size, even with each update written
  as one atomic Hyperbee batch.

### 3. Immutable segments (`search-segments`)

An LSM tree: sorted, immutable segments with large blocks, plus a manifest as the last block.
Effectively a static B+tree with a fanout in the thousands. As built, each segment holds records,
postings and sources, and the manifest holds the first key of every block in every live segment,
so it alone says where any key is. An update appends a delta segment for the changed feeds.

```text
  core:  [ seg A: postings ... | term index ][ seg B (delta) ... | term index ][ manifest ]
                                    ^                                ^              ^
               first term of each posting block       newest first      lists live segments

  reader: manifest -> term index blocks (cached) -> one posting block per segment
```

- **Lookup cost**: measured: opening is 1 round trip (the manifest), and a query is 2 at most
  (posting blocks, then record blocks), at any size.
- **Update cost**: measured: a delta segment and a new manifest, 4 blocks for one feed. Readers
  fetch the new manifest, and their cached blocks stay valid. Updates also merge the newest,
  small segments and `clear` them, so sizes grow geometrically, 5 or 6 segments at 50k feeds,
  and each feed is rewritten about once per level.
- **Good**: best read latency of the three; an index about the snapshot's size; atomic updates,
  since the manifest is the commit point; simple to build (no rebalancing).
- **Bad**: a custom format; fetches whole 64 KiB blocks for one posting list or record.

### Building blocks for any of the above

- **Dense integer doc ids**: map each 32-byte feed id to a `u32` once. With full ids in every
  posting, 3M postings carry 96 MB of ids alone.
- **Roaring bitmaps** for posting lists: small, and AND/OR are fast bitmap operations.
- **FST** term dictionary: compact, with prefix and fuzzy matching. Practical when downloaded
  whole (a snapshot or segment), not when walked block by block over the network.

### Ruled out

- **Merkle search trees / prolly trees** (Bluesky's AT Protocol, Dolt): nodes point to each other
  by hash, so they need a second index from hash to block number. Their payoff is shared
  structure between forks, which a Hypercore never realizes: each fork is its own core with its
  own blocks, and replication is per core.
- **DHT keyword search**: no curator needed, but open to Sybil attacks and spam, no ranking, and
  each keyword lives on different nodes, so AND queries take many lookups. Not built on a core.
  A possible fallback for feeds no index covers.

## Comparison

| | Snapshot | Hyperbee | Segments |
|---|---|---|---|
| Blocks to open | all of them | 14 at 10k | 1, the manifest |
| Round trips to open | 1 + blocks / 16: 4 at 10k, 15 at 50k | about 15 per key: 14 at 10k | 1 |
| Round trips per query, median (max) | 0 | 27 (40) at 10k | 1 (2) at 10k, 2 (2) at 50k |
| Cost of an update for readers | download everything again | the changed paths | the new manifest, then the delta's blocks as queries need them |
| Cost of an update for the writer | append everything again | the changed paths: 9 blocks for one feed | a delta: 4 blocks for one feed, plus merges of small segments |
| Index size, 10k feeds | 2.8 MiB | 6.2 MiB | 4.1 MiB |
| Code to write | done | done | done |
| Fuzzy / ranked search | yes, in memory | prefix only | prefix only (FST: fuzzy) |
| Good up to | a few MB | depends on round-trip latency | large |

All numbers are measured by `search-eval` with 100 ms round trips. The snapshot opens 10k feeds
in 4 round trips and 200k in 58, then answers queries from memory. Hyperbee answers a query in
about 27 round trips at the median at any size but keeps readers current almost for free.
Segments open in 1 round trip, answer a query in at most 2 at any size, and update with a
4-block delta, at about the snapshot's index size. See `crates/search-eval/README.md` for the full table.

## Who writes, and forks

Only the curator writes to an index, so it cannot be spammed. People ask for a feed to be listed
by appending to their own small core or announcing it, and the curator decides. Instead of
merging writers, a client follows several index keys, queries each, and unions the results:
trust is which indexes you follow, and forking is starting your own. This works with any backend.

## Formatting

`rustfmt` needs nightly for some options in `.rustfmt.toml`: `cargo +nightly fmt`.

## Releasing

Run `cargo release ...`. All crates are `publish = false` for now.
