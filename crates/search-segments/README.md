# search-segments

The index as a sorted, immutable segment in a Hypercore, with a manifest as the last block. A
reader fetches the manifest once, then each query fetches only the few blocks that hold its keys,
in two rounds. The approaches are compared in the workspace README.

- Write with [`SegmentIndexWriter`], read with [`SegmentIndexReader`].
- Both implement the traits from `search-core`: [`search_core::SearchIndexWriter`] and
  [`search_core::SearchIndexReader`].
- Errors are [`SegmentIndexError`].

So far there is one segment, rewritten on every update. Delta segments come next (see
[Staying current](#staying-current)).

## Layout

```text
  core:  [ records ... ][ postings ... ][ sources ... ][ manifest ]
          \___________________ segment ______________/   ^ last block

  records    FeedRecords in doc id order
  postings   (term, posting list) in term order
  sources    (normalized source URL, doc id) in URL order
  manifest   format, term normalizer, where the segment starts,
             and the first key of every block in each section
```

A doc id is a feed's position in the segment, in feed id order: a `u32`, which makes posting
lists far smaller than 32-byte [`search_core::FeedId`]s.

Each section is a run of blocks filled with whole entries, sorted by key, up to
[`TARGET_BLOCK_SIZE`] (64 KiB). Since entries are sorted, the first key of each block says which
block holds any key: the block with the greatest first key not after it. The manifest keeps
those first keys, a few KB even at 50k feeds, so a reader knows where every key is from one
block:

```text
  manifest: first term per posting block   [ "a",  "fish",  "nut",  "w12",  "w4471" ]
                                                     |
  "podcast" sorts after "nut" and before "w12" ----> posting block 2 of the section
```

An entry bigger than a block, such as the posting list of a term in nearly every feed, gets a
block of its own. Posting lists store the first doc id and then the gap to each next one, so a
common term's list costs about a byte per feed.

The manifest records which term normalizer built the segment;
[`SegmentIndexReader::open`] and [`SegmentIndexWriter::open`] refuse a different one
([`SegmentIndexError::NormalizerMismatch`]).

## A query

```text
  open:  fetch the manifest (1 round trip, once)

  "Rust podcast"  ->  normalize_terms  ->  ["podcast", "rust"]
                                              |           |
                       manifest: which posting block holds each term
                                              |           |
                                  fetch posting blocks 2 and 5 together     1 round trip
                                              |           |
                                          [4, 7, 9]   [0, 4, 9]
                                               \         /
                                    intersect, take max_results
                                                   |
                                                [4, 9]
                                                   |
                       manifest: which record block holds each doc id
                                                   |
                                  fetch those record blocks together        1 round trip
                                                   |
                                              FeedRecords
```

- [`find_feeds_matching_all_terms`](search_core::SearchIndexReader::find_feeds_matching_all_terms)
  costs two round trips, whatever the size of the index: one for the posting blocks, one for the
  record blocks of the first `max_results` matches. Blocks are fetched at most 16 at once, so
  results spread over more than 16 record blocks take a third.
- Matches come in feed id order. There is no ranking.
- [`find_feed_by_source_url`](search_core::SearchIndexReader::find_feed_by_source_url) fetches
  the source block that would hold the URL, then the feed's record block: two round trips.
- Blocks fetched are kept, so later queries touching the same blocks cost less.

Measured by `search-eval` (100 ms round trips): opening is 1 block and 1 round trip at 1k, 10k
and 50k feeds; a query takes 1 to 2 round trips at the median and never more than 2.

## Writing

[`upsert_feeds`](search_core::SearchIndexWriter::upsert_feeds) checks the source URLs of every
feed (the batch and those already indexed), then builds a whole new segment and appends it with
its manifest in one batch, so the core never ends without a manifest:

```text
  feeds + feeds already indexed ──> validate source URLs ──> doc ids in feed id order
                                                                       |
                       records, postings and sources, each packed into blocks
                                                                       |
  core:  [ old segment ][ old manifest ][ new segment ... ][ new manifest ]
          \______ cleared ____________/
```

The writer keeps every feed in memory, as the snapshot writer does, and loads them from the
record blocks when opened on an existing index.

## Staying current

A reader that learns a new length fetches the new manifest: 1 block. Since every update writes a
whole new segment, its cached blocks are then stale, and each query fetches its few blocks again.
That is cheap for readers, but the writer appends the whole index on every update, 19.5 MiB at
50k feeds.

The next step fixes the writer's side: an update appends a small delta segment with only the
changed feeds, and a manifest listing the live segments, newest first. A query then fetches its
blocks from each segment, all at once, and newer segments win. Merging deltas back into one
segment, and clearing the old ones, keeps the list short.

## Limitations

- **Every update rewrites everything** until delta segments exist.
- **The index is bigger than the snapshot's**: it adds postings and sources to the records,
  4.1 MiB against 2.8 at 10k feeds.
- **Fetching is by whole block.** A query fetches a 64 KiB posting block for one posting list,
  and a 64 KiB record block for one record.
