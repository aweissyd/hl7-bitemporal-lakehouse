# hl7-bitemporal-lakehouse

A clinical lakehouse for HL7 v2 feeds that arrive **out of order, late, and more than once**,
built on Spark + Delta Lake with a Kafka streaming path. Patient identity is resolved at read
time, and every report can be reproduced "as of" any past moment.

Hospital interface engines deliver ADT and lab messages at-least-once and out of event order.
Queues replay after outages, offline systems batch-upload, and ACKs get lost. The pipelines
most teams run handle this in one of two ways. Some upsert in arrival order, so a late update
overwrites a newer one and a late admit reopens a finished stay. Others apply patient merges
(A40) destructively, so a record filed under a retired MRN becomes a ghost patient and an
erroneous merge can never be undone. This project measures those failures against an
independent ground truth and removes them.

## Results

Synthetic but realistic feed: **3,000 patients, 28,568 HL7 messages** (6,097 encounters,
27,387 lab results, 150 duplicate registrations later merged, 30 erroneous merges later
reversed by A37). The simulator records the truth as it generates events, independently of the
messages, so scoring is not circular. Full output: [`reports/bench.json`](reports/bench.json).

**Severe delivery profile**: 36% of messages out of event order, 1,517 redeliveries, 10% held
back 2–48 h.

| | Naive upsert (arrival order) | Event-time-guarded upsert + merge redirect | **Bitemporal lakehouse** |
|---|---|---|---|
| Ghost patients (retired MRNs shown as people) | 44 | 0 | **0** |
| Facts filed under the wrong patient | 212 | 187 | **0** |
| Records restored after an erroneous merge is reversed | 55% | 49% | **100%** |
| Encounter status/location correct | 98.2% | 100% | **100%** |
| Lab value correct (corrections applied) | 99.5% | 100% | **100%** |
| Demographics exactly right | 99.6% | 99.5% | **100%** |

The careful upsert ("guarded") fixes reordering. It is a fair baseline, not a strawman. What it
cannot fix is identity: once a merge is applied at write time, which record came from which MRN
is gone. The lakehouse scores 100% on every metric under **all four** delivery profiles
(clean, jitter, moderate, severe).

**Guarantees, verified:**

| Property | Result |
|---|---|
| Spark/Delta silver == in-memory oracle, row for row (severe profile, 24 micro-batches) | ✅ equal |
| Gold reports snapshotted after each of 24 batches, re-derived later with `tx_at = that batch` | **24 / 24 identical** |
| Same feed in 3 different arrival orders → per-patient Gold fingerprints | ✅ identical (3,000 patients) |
| Redelivered messages (1,517) | all dropped by MSH-10 idempotency |
| Kafka → Structured Streaming → Delta, scored against truth (1,000 patients, 9,943 msgs) | 0 misattributed facts, 0 ghost patients |

**Throughput (honest numbers):** on a 12-core laptop with `local[4]`, the batch engine applied
**~40 messages/s** (median micro-batch 31 s), and another benchmark was sharing the machine
during that run. Streaming at a sustained 100 msg/s gave a median end-to-end latency (produce →
visible in silver) of **57 s**. At 400 msg/s the producer outran the local cluster and latency
grew with the backlog (max 105 s). Each micro-batch has a fixed cost of three entity MERGEs and
their Delta commits. This design trades latency for correctness: minute-level freshness with
zero misattribution. Scaling is by keys touched per batch, not table size (ADR 0002).

## How it works

```
HL7 v2 (MLLP/Kafka) ──► bronze.raw_hl7 ──► bronze.events (one fact per PID/PV1/OBX/MRG)
                         MSH-10 dedup        partitioned by fact kind
                                                    │  touched keys only
                                                    ▼
                         re-fold ALL facts of each touched key (order-independent)
                                                    │
                                                    ▼  one atomic SCD2 MERGE per entity
              silver_demographics / silver_encounters / silver_labs  (valid_from/to + tx_from/to)
              silver_identity (A40 merges, A37 unlinks: immutable facts)
                                                    │
                                                    ▼  build_view(valid_at, tx_at)
              gold_patients / gold_encounters  ──►  FastAPI (as-of queries, FHIR R4 export)
```

* **Order-independent folds** ([`fold.py`](src/hl7lake/fold.py)): an entity's history is a pure
  function of the *set* of its facts, ordered by `(event_ts, event_id)`. Hypothesis property tests
  shuffle and duplicate inputs (200 examples per fold).
* **Bitemporal silver** ([ADR 0001](docs/adr/0001-explicit-bitemporal-columns.md)): explicit
  valid-time and transaction-time columns, not Delta time travel. Audit answers must survive
  `VACUUM`, and must combine with a valid-time predicate.
* **Identity at read time** ([ADR 0003](docs/adr/0003-identity-at-read-time.md)): merges and
  unlinks are resolved per view; the survivor's own record is authoritative.
* **Version-pinned reads**: every Delta read inside a batch is pinned to a version captured in
  that batch. An unpinned read resolves to the latest version when Spark recomputes a plan. In an
  early version, "new messages = incoming minus bronze" silently became empty right after the
  bronze append.

## Run it

```bash
make install          # .venv with Spark, Delta, Kafka client, dev tools (Java 17 required)
make test             # 32 fast tests: parser, property-based folds, as-of views, API (~2 s)
make test-all         # + Spark/Delta writer == oracle (~2 min)
make bench            # full benchmark -> reports/bench.json
make demo             # small feed -> Delta lake -> API on :8000
make stream-demo      # Redpanda + Structured Streaming
```

API examples:

```bash
curl localhost:8000/patients/M0000049                         # current, merges resolved
curl "localhost:8000/patients/D0000026"                       # retired MRN -> redirects to survivor
curl "localhost:8000/patients/M0000049?tx_at=2026-01-20T00:00:00Z"   # what we knew then
curl "localhost:8000/patients/M0000049?valid_at=2026-01-10T00:00:00Z" # what was true then
curl localhost:8000/patients/M0000049/history                # every version, both time axes
curl localhost:8000/patients/M0000049/fhir                   # FHIR R4 Bundle, Patient.link replaces
curl -X POST --data-binary @msg.hl7 localhost:8000/hl7       # returns an HL7 ACK (AA / AE)
```

## Layout

```
src/hl7lake/hl7/        HL7 v2 parser (escapes, custom encoding chars, MLLP) and builder
src/hl7lake/events.py   message -> facts, MSH-10:n idempotency keys
src/hl7lake/fold.py     order-independent valid-time folds
src/hl7lake/identity.py merge/unlink resolution (chains, cycles, as-of)
src/hl7lake/lake/       spark_lake.py (Delta writer), memory.py (oracle), gold.py (views)
src/hl7lake/sim/        hospital simulator with independent truth + transport faults
src/hl7lake/baseline.py naive and guarded upsert pipelines used for comparison
src/hl7lake/streaming.py Kafka -> Structured Streaming -> Delta
docs/adr/               design decisions
```

## Limits

* Data is synthetic. Message structure follows HL7 v2.5.1 but covers ADT A01/A02/A03/A04/A08/A40/A37
  and ORU^R01 only.
* Identity is recomputed per view. At MPI scale (millions of links), it would be materialised
  per transaction time.
* Throughput was measured on one laptop with `local[4]`, not a cluster.
