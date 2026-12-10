# ADR 0001 — Explicit bitemporal columns instead of Delta time travel

**Status:** accepted

## Context

Clinical data has two clocks. *Valid time* is when something was true for the patient (the
address changed on the 3rd). *Transaction time* is when the platform learned it (the A08 arrived
on the 9th, after an interface outage). Quality reviews, billing disputes and regulators ask
both kinds of question: "what was true on the 3rd?" and "what did the census report we sent on
the 5th actually say?"

Delta time travel (`VERSION AS OF`) looks like transaction time, but it is a storage feature:

* versions disappear with `VACUUM` and log retention (7–30 days by default), while clinical
  audit horizons are years;
* a version is a *commit*, not a business time. Several commits can share a business tx time,
  and compaction (`OPTIMIZE`) adds versions with no business meaning;
* it cannot be combined with a valid-time predicate in one query.

## Decision

Every silver row carries `valid_from/valid_to` (from EVN-2 / OBX-14) and `tx_from/tx_to`
(the micro-batch's transaction time). A late fact never updates a row in place. The writer
closes the open versions whose content changed (`tx_to = now`) and inserts the new ones
(`tx_from = now`) in **one** Delta `MERGE`, so readers never see a half-applied batch.

Time travel is still used, but only for what it is good at: operational rollback of a bad
deploy.

## Consequences

* Any report is reproducible from the current tables (`tx_at = the moment it was sent`). The
  benchmark recomputes every one of the 24 intermediate reports this way and compares
  fingerprints.
* Storage grows with restatements, not with commits. In the severe-fault benchmark, closed
  versions are a small share of silver rows (see README).
* `VACUUM` and `OPTIMIZE` are safe again, because no audit answer depends on old files.
