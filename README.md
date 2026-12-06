# search

Experiments with a Hypercore-based search index for hyperrss feeds. The design notes, and the
reasons for trying several backends, are in `../hrss/SEARCH_DESIGN.md`.

Every backend implements the traits in `search-core`, so `search-eval` can compare them on the
same corpus by blocks fetched and round trips per query. When a backend wins, the others are
deleted.

| Crate | Status |
|---|---|
| `search-core` | Feed record, term and source URL normalization, `SearchIndexWriter` / `SearchIndexReader` |
| `search-snapshot` | Whole-index snapshot in a core; the baseline. Stores feed records only; readers download them all and index locally |
| `search-eval` | Stub. Corpus loader and harness that counts block requests |

Planned: `search-bee` (the traits over `../bee`), then `search-segments` only if the harness
shows the snapshot becoming impractical.

## Formatting

`rustfmt` needs nightly for some options in `.rustfmt.toml`: `cargo +nightly fmt`.

## Releasing

Run `cargo release ...`. All crates are `publish = false` for now.
