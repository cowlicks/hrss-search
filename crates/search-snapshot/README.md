# search-snapshot

The baseline backend: the whole index is one snapshot in a Hypercore. Readers download all of it
and search in memory. It is the simplest approach that works, and the one the others are measured
against. The approaches are compared in the workspace README.

- Write with [`SnapshotIndexWriter`], read with [`SnapshotIndexReader`].
- Both implement the traits from `search-core`: [`search_core::SearchIndexWriter`] and
  [`search_core::SearchIndexReader`].
- Errors are [`SnapshotError`].

## What the snapshot holds

Feed records only, no postings. A reader builds the term index itself after downloading:

```text
  writer                                          reader
  ------                                          ------
  feeds ---encode---> snapshot bytes ---> core ---> snapshot bytes ---decode---> feeds
                                                                                   |
                                                         normalize_terms on each   |
                                                         title, description, tag   v
                                                                          term index in memory
```

Two reasons. Postings would make the snapshot bigger, not smaller, since every term would be
stored next to the records it came from. And a reader that indexes itself always uses its own
[`search_core::normalize_terms`], so a normalizer change cannot leave old snapshots unreadable.

## Layout in the core

```text
  block:   0          1                n-1        n
         [ data 0 ][ data 1 ] ... [ data n-1 ][ manifest ]
           \_______ snapshot bytes, cut _____/      |
                   into DATA_BLOCK_SIZE pieces      +-- always the last block:
                   (the last one may be shorter)        format tag "search-snapshot-v1",
                                                        first data block, data block count
```

The snapshot bytes are a count followed by each record, in compact encoding, ordered by
[`search_core::FeedId`]:

```text
  [ feed count ][ record ][ record ] ... [ record ]

  record = [ feed_id: 32 bytes ][ title ][ description ][ source_url ][ tags ]
                                  \____ length-prefixed strings ____/  \ list of strings
```

The data is cut into [`DATA_BLOCK_SIZE`] (64 KiB) blocks rather than stored as one block so each
block stays small enough to fetch, verify and retry on its own.

## Writing

[`SnapshotIndexWriter::open`] loads the snapshot already in the core, if any, and keeps every
feed in memory. Each [`upsert_feeds`](search_core::SearchIndexWriter::upsert_feeds) rewrites the
whole snapshot:

```text
  before:   [ old data ... ][ old manifest ]

  append_batch, one call:
            [ old data ... ][ old manifest ][ new data ... ][ new manifest ]

  clear the previous snapshot:
            [ ...cleared...  ...cleared... ][ new data ... ][ new manifest ]
                                                                  ^ the last block again
```

- The new data and its manifest go in one batch, so the core never ends in data blocks without a
  manifest: a reader that sees the new length always finds a manifest at the end.
- The previous snapshot is cleared locally, since readers only ever need the latest. Indexes stay
  stable: block numbers never move, the old ones just hold no data.
- Before writing anything, the whole batch is checked. A source URL that does not parse gives
  [`FeedValidationError::InvalidSourceUrl`](search_core::FeedValidationError::InvalidSourceUrl).
  Two feeds with the same normalized source URL give
  [`FeedValidationError::DuplicateSourceUrl`](search_core::FeedValidationError::DuplicateSourceUrl): this is where the "already mirrored?" rule is enforced.
  Either way nothing is appended and the writer's memory is unchanged.
- [`remove_feeds`](search_core::SearchIndexWriter::remove_feeds) rewrites the snapshot without
  the removed feeds, the same way, or writes nothing if none of them were in it.

## Reading

[`SnapshotIndexReader::load`] reads the snapshot at the core's current length:

```text
  info().length = n + 1
        |
        v
  get(n) ---> manifest: data is blocks first..n          (fails: EmptyCore, InvalidManifest)
        |
        v
  download(first..n), then get each ---> snapshot bytes ---> feeds
        |
        v
  index in memory:
    feed_indexes_by_term:                 "rust"    -> [0, 4, 9]     sorted positions in feeds
                                          "podcast" -> [4, 7, 9]
    feed_index_by_normalized_source_url:  "https://example.com/rust.xml" -> 4
```

A term query normalizes the query, looks up each term's list, and intersects them starting from
the shortest:

```text
  "Rust podcast"  ->  ["podcast", "rust"]
                       podcast -> [4, 7, 9]   shortest first
                       rust    -> [0, 4, 9]   binary search each candidate
                                     => [4, 9]
```

Any term with no list means no matches, and a query with no terms matches nothing. Queries are
answered from memory, with no network at all.
[`refresh`](search_core::SearchIndexReader::refresh) downloads and indexes the whole snapshot
again once the core's length changes.

## Costs

| | Cost |
|---|---|
| Blocks to load | 1 + ceil(snapshot size / 64 KiB) |
| Round trips to load | 1 for the manifest, then 1 per 16 data blocks (`hypercore`'s request window) |
| Per query | none, in memory |
| Per update, writer | encode and append the whole snapshot |
| Per update, reader | download the whole snapshot again |
| Memory | every record, plus the term index, on both sides |

At about 300 bytes per feed, 10k feeds is about 3 MB (around 47 blocks), and 100k feeds about
30 MB.

## Limitations

- [`SnapshotIndexReader::load`] downloads the data blocks as one range with
  `Hypercore::download`, so the replicator requests them several at a time. `hypercore` keeps at
  most 16 requests in flight per peer, so loading costs a round trip per 16 blocks: 4 to open
  10k feeds, 15 for 50k. JS scales its window from 32 up to 512 with latency; matching it would
  make this about 2 at any size. (Fetching with concurrent `get`s instead hangs past 32 blocks in
  `hypercore`; both issues are in `TODO.md`.)
- [`SnapshotIndexReader::load`] uses the length the core already knows. On a replica, that length
  must be up to date before loading, and replication must be driven while it waits for blocks.
- The writer keeps everything in memory and rewrites everything on each update. That is the
  trade this baseline makes on purpose.
