# search-segments

The index as sorted, immutable segments in a Hypercore, with a manifest as the last block: an LSM
tree. A reader fetches the manifest once, then each query fetches only the few blocks that hold
its keys, from every segment at once, in two rounds. An update appends a small delta segment.
The approaches are compared in the workspace README.

- Write with [`SegmentIndexWriter`], read with [`SegmentIndexReader`].
- Both implement the traits from `search-core`: [`search_core::SearchIndexWriter`] and
  [`search_core::SearchIndexReader`].
- Errors are [`SegmentIndexError`].

## Layout

```text
  core:  [ segment 0 ............................... ][ segment 1 (delta) ][ manifest ]
                                                                               ^ last block
  each segment:  [ records ... ][ postings ... ][ sources ... ]

  records    FeedRecords in doc id order
  postings   (term, posting list) in term order
  sources    (normalized source URL, doc id) in URL order
  manifest   format, term normalizer, and for each live segment, oldest first:
             where it starts, the first key of every block in each section
             (for records, both the first doc id and the first feed id),
             and its replaced doc ids
```

A doc id is a feed's position in its segment, in feed id order: a `u32`, which makes posting
lists far smaller than 32-byte [`search_core::FeedId`]s. A feed updated after its segment was
written has a newer record in a newer segment; the manifest lists its old doc id as replaced, so
queries skip it.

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

The manifest records which term normalizer built the segments;
[`SegmentIndexReader::open`] and [`SegmentIndexWriter::open`] refuse a different one
([`SegmentIndexError::NormalizerMismatch`]).

## A query

```text
  open:  fetch the manifest (1 round trip, once)

  "Rust podcast"  ->  normalize_terms  ->  ["podcast", "rust"]
                                              |           |
               manifest: which posting block holds each term, in each segment
                                              |           |
                     fetch every segment's posting blocks together          1 round trip
                                              |           |
                    per segment, newest first: intersect, skip replaced doc ids,
                    until max_results matches
                                                   |
                          (segment 1, doc 0), (segment 0, doc 4), ...
                                                   |
                       manifest: which record block holds each match
                                                   |
                                  fetch those record blocks together        1 round trip
                                                   |
                                              FeedRecords
```

- [`find_feeds_matching_all_terms`](search_core::SearchIndexReader::find_feeds_matching_all_terms)
  costs two round trips, whatever the size of the index: one for the posting blocks of every
  segment, one for the record blocks of the first `max_results` matches. Blocks are fetched at
  most 16 at once, so more than 16 blocks in a round take another.
- Matches come newest segment first, in feed id order within a segment. There is no ranking.
- [`find_feed_by_id`](search_core::SearchIndexReader::find_feed_by_id) fetches the record block
  that would hold the feed in every segment at once, since records are in feed id order too,
  and returns the newest record not replaced: one round trip.
- [`find_feed_by_source_url`](search_core::SearchIndexReader::find_feed_by_source_url) fetches
  the source block that would hold the URL in every segment, then the record block of the
  newest match not replaced: two round trips.
- Blocks fetched are kept, so later queries touching the same blocks cost less.

Measured by `search-eval` (100 ms round trips): opening is 1 block and 1 round trip at 1k, 10k
and 50k feeds; a query takes 1 to 2 round trips at the median and never more than 2.

## Writing

[`upsert_feeds`](search_core::SearchIndexWriter::upsert_feeds) checks the source URLs of every
feed (the batch and those already indexed), then appends a delta segment holding only the feeds
in the batch, and a manifest that lists it and marks those feeds' older records replaced. Both
go in one batch, so the core never ends without a manifest, and the previous manifest is
cleared:

```text
  before:  [ segment 0 ][ manifest ]
  after:   [ segment 0 ][ cleared  ][ delta: records | postings | sources ][ manifest ]
                                                                              lists 0 and 1;
                                                                              0's replaced doc ids
```

### Removing

[`remove_feeds`](search_core::SearchIndexWriter::remove_feeds) writes no segment: every feed's
record is already in one, so the update is only a new manifest, 1 block, that marks the removed
feeds' doc ids replaced. A segment left with no live feeds is dropped from the manifest and
cleared, since queries would still fetch its blocks. Other removed records take space until a
merge rewrites their segment.

### Merging

Left alone, segments would pile up, one per update, and each adds blocks to every query. So an
update also merges: it folds into its new segment the newest segments that are not much bigger
than what it is writing, and clears them. Walking from the newest segment back, a segment joins
the merge if it holds at most [`MERGE_SIZE_RATIO`] (8) times the live feeds gathered so far:

```text
  live feeds per segment, oldest first          update of 1 feed
  [ 1000 ][ 120 ][ 9 ][ 1 ]                      gathered: 1
                       ^ 1 <= 8 x 1: merge       gathered: 2
                  ^ 9 <= 8 x 2: merge            gathered: 11
           ^ 120 > 8 x 11: stop

  after:  [ 1000 ][ 120 ][ 11 ]
```

Sizes then grow about 8 times from newest to oldest, like the levels of an LSM tree: 5 or 6
segments at 50k feeds, so a two-term query's first round stays within 16 blocks. A feed is
rewritten about once per level as small segments merge into bigger ones, not with the whole
index. A plain delta is the case where nothing is merged, and a full merge the case where
everything is: an update as big as the index merges it all.

[`SegmentIndexWriter::merge_segments`] rewrites everything as one segment on request. An empty
batch writes nothing. After an update, a segment with no live feeds left is dropped and cleared,
as when removing.

The writer keeps every feed in memory, for validation and merging, and loads them from the
record blocks when opened on an existing index.

## Staying current

An update for one feed appends 4 blocks, about 3 KiB at 50k feeds: the delta's record, posting
and source blocks, and the manifest. Older segments are untouched, so a reader's cached blocks
stay valid. After learning the new length, a reader's
[`refresh`](search_core::SearchIndexReader::refresh) fetches the new manifest, 1 block, and each
query fetches at most the delta's posting block, once. Measured: the same queries after an update
fetch nothing new at the median.

Merges are the rest of the write cost. In a test of 300 one-feed updates on 1000 feeds, the
updates appended 4.7 times the base index; rewriting everything every 8 updates would append 37
times. After a merge, readers fetch the merged segment's blocks afresh, but only for the small,
recent segments; the big old ones stay cached.

## Limitations

- **A stale reader can hang.** The writer clears merged segments. A reader still on the manifest
  from before a merge asks for those blocks, which no peer has any more, and waits forever.
  Calling `refresh` when the core grows makes this unlikely, not impossible. (In `TODO.md`.)

- **More segments, more blocks per query.** Each segment adds a posting block per term to a
  query's first round; past 16 blocks in a round, it takes another round trip. With 5 or 6
  segments, that happens from 3 or 4 query terms on.
- **Replaced records in big segments stay** until a merge reaches them. Their live feed count
  drops, so they merge sooner, but nothing compacts them on a schedule.
- **The index is bigger than the snapshot's**: it adds postings and sources to the records,
  4.1 MiB against 2.8 at 10k feeds.
- **Fetching is by whole block.** A query fetches a 64 KiB posting block for one posting list,
  and a 64 KiB record block for one record.
