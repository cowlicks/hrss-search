#![doc = include_str!("../README.md")]

mod backend;
mod corpus;
mod harness;
mod link;

pub use backend::{Backend, BeeBackend, SegmentsBackend, SnapshotBackend};
pub use corpus::{generate_feeds, pick_queries};
pub use harness::{Cost, Measurements, RESULTS_PER_QUERY, measure_backend};
pub use link::{LinkCounters, connected_pair};

#[cfg(test)]
mod tests;
