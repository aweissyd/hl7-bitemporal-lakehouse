# ADR 0003 — Resolve patient identity at read time

**Status:** accepted

## Context

Duplicate MRNs are routine (a registration under a typo, an ED "John Doe"). An A40 merges the
duplicate into the surviving record. Merges can also be wrong, and are then reversed by an
unlink (A37). The common implementation re-points the prior MRN's rows to the survivor when the
A40 is processed. That design has three failure modes:

1. a record for the prior MRN that arrives *after* the merge is filed under a patient who no
   longer exists (a ghost patient);
2. a merge that arrives late cannot restate reports that were already produced;
3. an erroneous merge cannot be undone, because which rows came from which MRN was overwritten.

## Decision

Silver keeps every fact under the MRN it was **filed** under (`src_mrn`) and never rewrites it.
Merges and unlinks are immutable facts in `silver_identity`. `build_view` resolves identity for
the requested `(valid_at, tx_at)`:

* for each MRN pair only the latest identity fact counts (merge → unlink → merge resolves
  deterministically in any arrival order);
* chains are followed (A→B→C), and a cycle resolves to its smallest member;
* demographics come from the **survivor's own record**. A retired MRN's demographics are a
  fallback only. Recency across the cluster must not decide: an A40 re-asserting unchanged
  values adds no new version, so a duplicate registered later, with its typo, would otherwise
  win. (An early version made exactly this mistake and scored 95.5% on demographics; the
  simulator's independent truth caught it.)

## Consequences

* After an erroneous merge is reversed, 100% of the prior patient's records return to them.
  The event-time-guarded upsert baseline restores well under half (README).
* Retired MRNs stay resolvable: the API redirects them, and FHIR export emits
  `Patient.link(type=replaces)`.
* Identity is recomputed per view. At MPI scale (millions of links) the resolver would be
  materialised as a Gold `identity_map` per transaction time. At this scale it adds
  milliseconds.
