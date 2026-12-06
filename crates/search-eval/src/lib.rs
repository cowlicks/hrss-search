//! Harness for comparing search index backends.
//!
//! Loads a feed corpus, builds each backend's index in one Hypercore, replicates it to a sparse
//! reader, and counts blocks fetched and round trips per query. Not implemented yet.
