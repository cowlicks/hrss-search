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

### Changed

* The workspace README compares the approaches. Each crate's README is its crate docs, with
  diagrams of its approach and links to its items.

### Removed

<!-- next-url -->
[Unreleased]: https://github.com/cowlicks/search/compare/v0.1.0...HEAD
