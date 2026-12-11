# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

* Workspace from `rust_template`: `search-core` (feed record, term and source URL
  normalization, index traits), and stub `search-snapshot` and `search-eval` crates.
* `search-snapshot`: `SnapshotIndexWriter` and `SnapshotIndexReader`. The snapshot is the encoded
  feed records in 64 KiB blocks with a manifest as the last block; each update appends a new
  snapshot and clears the previous one. Feeds with invalid or duplicate source URLs are refused.
* `search-eval`: `measure_backend` builds a backend's index, replicates it to a sparse reader over
  an in-memory link that delays and counts traffic, and measures blocks, bytes and round trips to
  open, per query, and to reopen after an update. A paused clock turns elapsed time into round
  trips. A binary prints a table for synthetic corpora of several sizes. Every step has a
  timeout, so a stuck replication fails instead of hanging.

* `search-bee`: `BeeIndexWriter` and `BeeIndexReader`, an inverted index in a Hyperbee: one key
  per term with its posting list of `u32` doc ids, a key per feed record, and keys from feed id
  and source URL to doc id. Records the term normalizer and refuses indexes built with another.
* `search-eval`: `BeeBackend`; the table reports index size, median and maximum query costs, and
  the same queries again after an update.
* `search-core`: `FeedRecord::indexed_terms`, a compact encoding of `FeedRecord`, and
  `FeedValidationError`, shared by every backend.

* `search-segments`: `SegmentIndexWriter` and `SegmentIndexReader`. One sorted segment (records,
  gap-encoded posting lists, source URLs, each in 64 KiB blocks of whole entries) and a manifest
  holding the first key of every block. Opening fetches the manifest; a query fetches its posting
  blocks, then its record blocks. Each update writes a new segment and clears the old one.
* `search-eval`: `SegmentsBackend`.
* `search-core`: `feed_ids_by_normalized_source_url` and `intersect_sorted_posting_lists`, used
  by every backend instead of their own copies.
* `search-segments`: delta segments. An update appends a segment with only the batch's feeds and
  a manifest listing every live segment with its replaced doc ids; queries read all segments at
  once, newest first. An update also merges the newest segments holding at most
  `MERGE_SIZE_RATIO` (8) times the feeds gathered so far, so segment sizes grow geometrically;
  `SegmentIndexWriter::merge_segments` merges everything on request. An empty batch writes
  nothing.
* `search-eval`: the table reports what the writer appends for an update.

### Changed

* `SearchIndexReader::find_feeds_matching_all_terms` takes `max_results`: a lazy backend fetches
  every result's record, and one query matching 47k feeds took Hyperbee over 6,000 round trips.
* `normalize_source_url` returns `FeedValidationError`. `SnapshotError`'s source URL variants are
  replaced by `SnapshotError::Validation`.

* `SnapshotIndexReader::load` downloads the data blocks as one range instead of one at a time:
  4 round trips to open 10k feeds instead of 46.
* `SearchIndexWriter::Error` and `SearchIndexReader::Error` must be `Send + Sync + 'static`.
* The workspace README compares the approaches. Each crate's README is its crate docs, with
  diagrams of its approach and links to its items.
* `search-bee` writes each update as one Hyperbee batch (`Hyperbee::batch`, local `bee` branch
  `batch`): updates are atomic, and the index is 6.2 MiB at 10k feeds instead of 23.8, since
  each changed tree node is written once rather than in every block.
* `SearchIndexWriter::remove_feeds` delists feeds and frees their source URLs, in every backend.
  Segments write only a manifest marking the records replaced, and drop and clear any segment
  left with no live feeds (after upserts too). Bee removes the feed from its posting lists and
  deletes its keys in one batch.
* `SearchIndexReader::find_feed_by_id`. Segments find it in one round trip: the manifest now
  keeps each record block's first feed id, so its format is `search-segments-v2`.
* `SearchIndexReader::refresh` catches a long-lived reader up once the core grows: the snapshot
  reloads, segments fetch the new manifest, bee has nothing to do. The harness measures it in
  place of opening a new reader ("refresh after update").
* Segments: a manifest need not directly follow the newest segment, since a removal appends a
  manifest alone; and the writer updates its state before clearing, so a failed `clear` leaves
  it matching the core.
* `SearchIndexWriter::upsert_feeds` skips feeds whose record is unchanged, and writes nothing if
  every one is, in every backend. An app can upsert after each check of a feed without growing
  the index.

### Removed

<!-- next-url -->
[Unreleased]: https://github.com/cowlicks/search/compare/v0.1.0...HEAD
