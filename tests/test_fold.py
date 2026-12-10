"""The convergence guarantee: a fold depends on the set of facts, never on their order."""

import random

from hypothesis import given, settings
from hypothesis import strategies as st

from hl7lake.fold import fold_demographics, fold_encounter, fold_lab
from hl7lake.identity import active_links, resolver

T0 = 1767225600


def demo(i, ts, **vals):
    return {"event_id": f"m{i}:0", "event_ts": ts, **{k: None for k in ("family", "given", "dob", "sex", "zip")}, **vals}


demo_events = st.lists(
    st.builds(lambda i, dt, z, fam: demo(i, T0 + dt, zip=z, family=fam),
              st.integers(0, 40), st.integers(0, 10_000), st.sampled_from(["30301", "10001", None]),
              st.sampled_from(["Kim", "Ali", None])),
    min_size=1, max_size=25, unique_by=lambda e: e["event_id"])


def shuffled_with_dupes(events, seed):
    rng = random.Random(seed)
    out = events + rng.sample(events, k=len(events) // 2)  # redeliveries
    rng.shuffle(out)
    return out


@settings(max_examples=200, deadline=None)
@given(demo_events, st.integers(0, 10**6))
def test_demographics_fold_is_order_and_duplicate_invariant(events, seed):
    assert fold_demographics(events) == fold_demographics(shuffled_with_dupes(events, seed))


@settings(max_examples=200, deadline=None)
@given(st.lists(st.tuples(st.integers(0, 30), st.integers(0, 9_000), st.sampled_from(["in-progress", "finished"]),
                          st.sampled_from(["ED", "ICU", None])), min_size=1, max_size=15, unique_by=lambda t: t[0]),
       st.integers(0, 10**6))
def test_encounter_fold_is_order_invariant(raw, seed):
    events = [{"event_id": f"e{i}:0", "event_ts": T0 + dt, "enc_status": s, "location": loc, "src_mrn": "P1"}
              for i, dt, s, loc in raw]
    assert fold_encounter(events) == fold_encounter(shuffled_with_dupes(events, seed))


def test_valid_time_history_is_contiguous():
    rows = fold_demographics([demo(1, T0, zip="1"), demo(2, T0 + 50, zip="2"), demo(3, T0 + 90, family="X")])
    assert [r["valid_from"] for r in rows] == [T0, T0 + 50, T0 + 90]
    assert [r["valid_to"] for r in rows] == [T0 + 50, T0 + 90, None]
    assert rows[-1]["zip"] == "2" and rows[-1]["family"] == "X"  # partial update inherits zip


def test_repeating_unchanged_values_adds_no_version():
    rows = fold_demographics([demo(1, T0, zip="1"), demo(2, T0 + 5, zip="1")])
    assert len(rows) == 1


def test_late_admit_cannot_reopen_a_discharge():
    admit = {"event_id": "a:0", "event_ts": T0, "enc_status": "in-progress", "location": "ED", "src_mrn": "P"}
    disch = {"event_id": "d:0", "event_ts": T0 + 99, "enc_status": "finished", "location": "ED", "src_mrn": "P"}
    assert fold_encounter([disch, admit])[-1]["status"] == "finished"


def test_correction_wins_regardless_of_arrival():
    final = {"event_id": "f:0", "msg_ts": T0, "obs_ts": T0, "value": "5.1", "result_status": "F", "src_mrn": "P"}
    corr = {"event_id": "c:0", "msg_ts": T0 + 3600, "obs_ts": T0, "value": "4.2", "result_status": "C", "src_mrn": "P"}
    assert fold_lab([corr, final])[0]["value"] == fold_lab([final, corr])[0]["value"] == "4.2"


def fact(kind, survivor, prior, ts, i):
    return {"event_id": f"x{i}", "kind": kind, "src_mrn": survivor, "other_mrn": prior, "event_ts": ts}


def test_merge_chain_and_unlink():
    facts = [fact("merge", "B", "A", 10, 1), fact("merge", "C", "B", 20, 2)]
    resolve = resolver(active_links(facts))
    assert resolve("A") == resolve("B") == "C"
    facts.append(fact("unlink", "C", "B", 30, 3))  # the B->C merge was wrong
    resolve = resolver(active_links(facts))
    assert resolve("A") == "B" and resolve("B") == "B" and resolve("C") == "C"


def test_identity_as_of_valid_time_and_order_invariance():
    facts = [fact("merge", "S", "D", 100, 1), fact("unlink", "S", "D", 200, 2)]
    assert resolver(active_links(facts, valid_at=150))("D") == "S"
    assert resolver(active_links(facts, valid_at=250))("D") == "D"
    assert active_links(facts) == active_links(list(reversed(facts)))


def test_merge_cycle_resolves_deterministically():
    facts = [fact("merge", "B", "A", 10, 1), fact("merge", "A", "C", 11, 2), fact("merge", "C", "B", 12, 3)]
    resolve = resolver(active_links(facts))
    assert {resolve(m) for m in "ABC"} == {"A"}
