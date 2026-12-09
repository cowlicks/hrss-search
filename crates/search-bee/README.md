# search-bee

The index as an inverted index in a Hyperbee, the B-tree on a Hypercore from the `hyperbee`
crate (`../bee`). Readers fetch only the parts of the tree a query touches, and an update only
replaces the paths it changed. The approaches are compared in the workspace README.

- Write with [`BeeIndexWriter`], read with [`BeeIndexReader`].
- Both implement the traits from `search-core`: [`search_core::SearchIndexWriter`] and
  [`search_core::SearchIndexReader`].
- Errors are [`BeeIndexError`].

## Keys

```text
  key                              value
  ---                              -----
  normalizer                       TERM_NORMALIZER_VERSION the index was built with
  next-doc-id                      the next unused doc id (u32)
  t/<term>                         sorted doc ids of the feeds with that term, 4 bytes each
  f/<doc id, big endian>           the FeedRecord
  i/<feed id>                      the feed's doc id
  s/<normalized source URL>        the doc id of the feed mirrored from it
```

A doc id is a feed's position in the index, a `u32` handed out in the order feeds are first
added. Posting lists hold doc ids instead of 32-byte [`search_core::FeedId`]s, which makes them 8
times smaller.

There is one key per *term* with the whole posting list as its value, not one key per posting.
That keeps the tree small: about as many keys as distinct terms plus three per feed, instead of
about 40 per feed.

Unlike the snapshot, this index stores terms, so a reader must normalize queries exactly as the
writer normalized feeds. The `normalizer` key records which normalizer that was;
[`BeeIndexReader::open`] and [`BeeIndexWriter::open`] refuse an index built with a different one
([`BeeIndexError::NormalizerMismatch`]).

## What a lookup costs

Every key lookup walks the tree from the root. A Hyperbee node holds at most 8 keys, and its keys
are stored in other blocks, so searching one node can take a few block fetches before it knows
which child to follow:

```text
  block n (newest): [ root node: keys k1..k8 as block numbers ] --+
                                                                   |  compare the query key
         fetch block of k4 ---> "s/https://..."  < query?  <-------+  with keys, fetching each
         fetch block of k6 ---> "t/w1249"        > query?             key's block: a binary
                                                                      search over blocks
                     follow child 5 --> [ node ] --> ... --> [ leaf: key found, value in its block ]

  each step down needs the node's block and then key blocks, one after another
```

Measured by `search-eval` (100 ms round trips): one lookup, [`BeeIndexReader::open`] reading the
`normalizer` key, takes 10 round trips at 1k feeds, 14 at 10k and 15 at 50k. Blocks already
fetched are cached, so repeated lookups get cheaper.

## A query

```text
  "Rust podcast"  ->  normalize_terms  ->  ["podcast", "rust"]
                                              |            |
                                    get t/podcast    get t/rust        both lookups at once
                                              |            |
                                          [4, 7, 9]    [0, 4, 9]
                                              \          /
                                        intersect, shortest first
                                                   |
                                               [4, 9]  -> take max_results
                                                   |
                                     get f/4, get f/9  (16 at a time)
                                                   |
                                            FeedRecords
```

- [`find_feeds_matching_all_terms`](search_core::SearchIndexReader::find_feeds_matching_all_terms)
  looks up every term's posting list concurrently, intersects them, then fetches only the first
  `max_results` records, at most 16 at once. More at once would run into a `hypercore` bug that
  loses `get`s past 32 waiting at once (in `TODO.md`).
- Matches come in doc id order, the order feeds were first added. There is no ranking.
- [`find_feed_by_source_url`](search_core::SearchIndexReader::find_feed_by_source_url) is two
  lookups: `s/<url>` for the doc id, then `f/<doc id>`.
  [`find_feed_by_id`](search_core::SearchIndexReader::find_feed_by_id) is the same through
  `i/<feed id>`.
- [`refresh`](search_core::SearchIndexReader::refresh) does nothing: every lookup reads the core
  at whatever length it knows.

A query costs two rounds of lookups, terms and then records: 17 to 29 round trips at the median,
up to about 50.

## Writing

[`upsert_feeds`](search_core::SearchIndexWriter::upsert_feeds) checks the whole batch before
writing anything, then plans every change in memory and writes each changed key once:

```text
  feeds ──> validate: source URLs parse; no two feeds share one, in the batch or with the index
              |       (FeedValidationError::InvalidSourceUrl / DuplicateSourceUrl)
              v
          for each feed:
            doc id      i/<feed id>, or the next unused one
            old terms   from the previous record, if any
            postings    remove the doc id from terms it lost, add it to terms it gained
            records     f/<doc id>, s/<url> (and drop the old s/ key if the URL changed)
              |
              v
          one Hyperbee batch: a put per changed posting list (a del if it is now empty),
          then the records, then next-doc-id; appended at once
```

Gathering the posting lists first matters: a batch of 10k feeds changes each common term's
list thousands of times, but writes it once.

[`remove_feeds`](search_core::SearchIndexWriter::remove_feeds) works the same way, in one batch:
it takes each feed's doc id out of its terms' posting lists (deleting lists left empty) and
deletes its `i/`, `f/` and `s/` keys. Doc ids are not reused.

Hyperbee writes every `put` as its own block, and a lone `put`'s block carries the tree nodes
on the path to its key. In a batch, a block keeps only the nodes no later `put` in the batch
rewrote, and only the last block keeps the root, so each changed node is written about once:

```text
  one put at a time:  [ t/w7, path ][ f/12, path ][ s/..., path ]      every path rewritten
  one batch:          [ t/w7, -    ][ f/12, -    ][ s/..., nodes ]     nodes written once,
                                                       ^ root          the root in the last
```

So an index costs one block per key written: 70,728 blocks and 6.2 MiB for 10k feeds, against
the snapshot's 46 blocks and 2.8 MiB. Before the batch, rewriting the path in every block made it
23.8 MiB.

## Staying current

Because a `put` rewrites only the path to its key, a reader that has the old tree cached fetches
only what changed. After the writer adds a feed, the first lookup fetches 1 block and the same queries
fetch nothing new at the median. The snapshot downloads the whole index again: 14 MiB at 50k
feeds.

## Limitations

- **Lookups are slow.** About 15 sequential round trips per key at 10k feeds and up, because of
  the small nodes and keys stored outside them. JS Hyperbee prefetches the blocks a lookup will
  need with a protocol extension that the Rust crate lacks. (In `TODO.md`.)
- **Bigger index.** 2 to 3 times the snapshot's bytes: every key is its own block, with
  the posting lists and source keys on top of the records.
- **Hot posting lists are big.** The most common term's list holds nearly every doc id: about
  200 KB at 50k feeds, rewritten whenever a feed with that term changes.
- A source URL cannot move from one feed to another within one batch: it is refused as a
  duplicate. Do it in two batches.
