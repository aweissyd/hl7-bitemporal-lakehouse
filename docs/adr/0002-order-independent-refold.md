# ADR 0002 — Re-fold touched keys from the full fact set

**Status:** accepted

## Context

HL7 feeds are at-least-once and not ordered: interface engines retry on lost ACKs and replay
queues after outages. The two usual responses both fail:

* **apply in arrival order** (upsert): a late A08 overwrites a newer address, and a late A01
  reopens a finished stay;
* **watermark and drop late data** (the streaming default): this silently loses clinical facts.
  A correction that arrives 30 hours late is still a correction.

## Decision

Each entity's history is a *pure function of the set of its facts*, deduplicated on
`MSH-10:n` and ordered by `(event_ts, event_id)`. Per micro-batch, the writer:

1. finds the keys the batch touched (`events ⋉ batch`);
2. re-reads **all** facts for those keys and re-folds them with `applyInPandas` (one group per
   key);
3. diffs the new history against the open versions by `row_hash`, then closes or opens
   versions (ADR 0001).

Untouched keys are never read. Cost is proportional to the keys a batch touches, not to the
table, so a 48-hour-late message costs the same as an on-time one.

## Why not a Spark streaming aggregation with state?

`flatMapGroupsWithState` keeps per-key state in the checkpoint. That state is opaque, cannot be
queried as-of, is lost when the checkpoint is reset, and still needs custom logic for late data.
Here, the Delta fact table *is* the state: replayable, inspectable and shared by batch and
streaming.

## Verification

* `tests/test_fold.py`: Hypothesis property tests. A shuffled, duplicated fact set folds to the
  identical history (200 examples per fold).
* `tests/test_spark_lake.py`: the Spark writer equals an in-memory oracle row for row under the
  severe fault profile.
* Benchmark: three different arrival orders give identical Gold fingerprints for every patient.
