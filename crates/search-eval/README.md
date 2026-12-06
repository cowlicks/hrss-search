# search-eval

Not built yet. This is the plan.

The harness that compares backends. It builds each backend's index from the same corpus, has a
sparse replica query it, and counts what that costs over the network. The numbers decide which
backend hrss uses; the workspace README lists the candidates.

## Setup

```text
  corpus (OPML export or Podcast Index dump)
        |
        |  FeedRecords
        v
  writer core  <---- SearchIndexWriter (one backend at a time)
        |
        |  replication, in process, optional injected latency
        |  counting every block request and every round trip
        v
  reader core (sparse: starts with nothing)
        |
        +---- SearchIndexReader: a fixed list of queries
```

Both cores live in one process and replicate over an in-memory stream. Nothing is spawned: the
harness polls the replication futures alongside the query.

## What it measures, per backend

| Metric | Why |
|---|---|
| Blocks fetched to open the reader | the up-front cost: all of it for the snapshot |
| Blocks fetched per query | the steady-state cost |
| Sequential round trips per query | what users feel as latency |
| Bytes on disk in the core, before and after an update | write amplification |
| Blocks a reader fetches again after an update | the cost of staying current |

Each is reported for corpora of several sizes, so the crossover where the snapshot stops being
good enough shows up as a curve rather than a guess.

## Open question

Counting needs a hook in the replication path: either a storage wrapper that counts reads and
writes on the reader's core, or events from the replicator. The first step is checking what
`hypercore`'s `event_subscribe` and the replicator already report.
