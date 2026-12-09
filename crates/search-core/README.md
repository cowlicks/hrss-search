# search-core

The pieces every search backend shares: the feed record, normalization of terms and source URLs,
and the traits a backend implements. Backends depend on this crate and on nothing in each other.
The approaches are compared in the workspace README; design notes are in `hrss/SEARCH_DESIGN.md`.

## Where it sits

```text
                         search-core
        FeedRecord, normalize_terms, normalize_source_url,
          SearchIndexWriter, SearchIndexReader
             ^                 ^                 ^
             |                 |                 |
     search-snapshot      search-bee       search-segments      <- backends, one per approach
             ^                 ^                 ^
             +--------- search-eval -------------+               <- runs each on the same corpus
```

`search-eval` and, later, hrss only use the traits, so swapping one backend for another changes
which type is constructed and nothing else.

## The feed record

A [`FeedRecord`] is what the index knows about one feed:

```text
  FeedRecord
  +-------------+------------------------------------------+-----------------------+
  | feed_id     | FeedId, the feed's 32-byte Hypercore key | returned, not indexed |
  | title       | free text                                | indexed               |
  | description | free text                                | indexed               |
  | tags        | list of short strings                    | indexed               |
  | source_url  | the RSS URL it was mirrored from         | looked up exactly     |
  +-------------+------------------------------------------+-----------------------+
```

[`FeedId`] is the key a reader follows once it has found the feed. A [`FeedRecord`] has a compact
encoding (`compact_encoding::CompactEncoding`: the fields in the order above), shared by every
backend that stores records.

## Normalization

Writers and readers must turn text into terms the same way, or a query never matches what was
indexed. That is why normalization lives here and not in a backend.

[`normalize_terms`] is a fixed pipeline:

```text
  "Ｒｕｓｔ-Podcast: Ep.1"
        |  NFKC          fullwidth letters, ligatures and the like fold to plain forms
        v
  "Rust-Podcast: Ep.1"
        |  lowercase
        v
  "rust-podcast: ep.1"
        |  split on anything that is not a letter or digit, drop empty pieces
        v
  ["rust", "podcast", "ep", "1"]
```

Non-ASCII letters are kept (`"Größe"` gives `["größe"]`); there is no stemming and no stop-word
list. [`TERM_NORMALIZER_VERSION`] names this behavior. A backend that stores terms records it, so
a reader can tell when the index was built with a different normalizer. Change it whenever the
output of [`normalize_terms`] changes.

[`normalize_source_url`] decides when two source URLs are the same feed. It only merges URLs that
certainly are:

```text
  merged                                          kept apart
  ------                                          ----------
  HTTPS://Example.COM:443/feed.xml#latest         http://example.com/feed
    -> https://example.com/feed.xml               https://example.com/feed
  (scheme and host lowercased, default port       https://example.com/feed/
   and fragment dropped)                          (scheme and trailing slash can matter)
```

Merging too much would hide a real feed behind another one; merging too little only lets a
duplicate mirror through, which a curator can fix.

## The traits

```text
  curator                                      reader
  -------                                      ------
  SearchIndexWriter                            SearchIndexReader
    upsert_feeds(&[FeedRecord])                  find_feeds_matching_all_terms("rust podcast", 20)
    remove_feeds(&[FeedId])                      find_feed_by_source_url("https://...")
        |                                        find_feed_by_id(&feed_id)
        |                                        refresh()  when the core grows
        v                                               ^
     backend writes to the index core  ---- replication ----+
```

- [`SearchIndexWriter::upsert_feeds`] adds feeds and replaces any with the same [`FeedId`]. Only
  the curator writes.
- [`SearchIndexWriter::remove_feeds`] delists feeds by id, freeing their source URLs. Unknown ids
  are ignored, and if none are known nothing is written.
- [`SearchIndexReader::find_feeds_matching_all_terms`] takes raw query text and normalizes it
  itself with [`normalize_terms`], so callers cannot get normalization wrong. A feed matches if
  every query term appears in its title, description or tags: its
  [`FeedRecord::indexed_terms`]. It returns at most `max_results` feeds, so a backend that fetches
  each result over the network only pays for one page. Which matches come first is up to the
  backend; there is no ranking yet. A query with no terms matches nothing.
- [`SearchIndexReader::find_feed_by_source_url`] takes a raw URL and compares it after
  [`normalize_source_url`].
- [`SearchIndexReader::find_feed_by_id`] says whether the index lists a feed, so a submitter's
  app can tell its feed was listed.
- [`SearchIndexReader::refresh`] catches up with the index after the replica learns a new length.
  A long-lived reader calls it then; backends that read the core at its current length on every
  query have nothing to do.

A writer refuses a batch with an unparseable or shared source URL, with a
[`FeedValidationError`]; every backend wraps it in its own `Error` type. Errors are
`Send + Sync + 'static`, so generic code can use `?` on them.

Two helpers keep backends from repeating these rules:
[`feed_ids_by_normalized_source_url`] checks a set of feeds' source URLs and returns them sorted,
and [`intersect_sorted_posting_lists`] does the AND of a query's posting lists.

The traits use `async fn` without a `Send` bound: under
structured concurrency nothing is spawned, so the futures never cross threads.
