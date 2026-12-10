"""As-of semantics on both axes, using the in-memory lake (same semantics as Delta)."""

from hl7lake.hl7 import builder as b
from hl7lake.lake.gold import build_view, patient_record, view_fingerprint
from hl7lake.lake.memory import MemoryLake
from hl7lake.sim.simulator import SimConfig, simulate
from hl7lake.sim.transport import PROFILES, deliver

T = 1767225600
D = {"family": "Kim", "given": "Ava", "dob": "19800102", "sex": "F", "zip": "11111"}


def adt(trigger, ts, mrn, demo, mid, *extra):
    return mid, b.message(b.msh(ts, "ADT", trigger, mid), b.evn(trigger, ts), b.pid(mrn, demo), *extra)


def test_late_update_is_restated_but_old_report_is_reproducible():
    lake = MemoryLake()
    lake.ingest([adt("A04", T, "P1", D, "m1")], tx_ts=T + 10)
    lake.ingest([adt("A08", T + 500, "P1", {"zip": "33333"}, "m3")], tx_ts=T + 600)
    # an older update (event T+100) is delivered late, after the newer one
    lake.ingest([adt("A08", T + 100, "P1", {"zip": "22222"}, "m2")], tx_ts=T + 900)
    s = lake.silver()
    now = build_view(s)
    assert now["patients"]["P1"]["zip"] == "33333"  # late stale update did not win
    # valid-time history now includes the late fact
    assert build_view(s, valid_at=T + 200)["patients"]["P1"]["zip"] == "22222"
    # ...but what we *believed* at tx T+700 about valid time T+200 was still 11111
    assert build_view(s, valid_at=T + 200, tx_at=T + 700)["patients"]["P1"]["zip"] == "11111"


def test_late_merge_restates_identity_and_unlink_restores_it():
    lake = MemoryLake()
    oru = ("L1", b.message(b.msh(T + 50, "ORU", "R01", "L1"), b.pid("DUP", D),
                           b.obr(1, "O1", ("24323-8", "Panel"), T + 50),
                           b.obx(1, "2345-7", "Glucose", "99.0", "mg/dL", "F", T + 50)))
    lake.ingest([adt("A04", T, "S", D, "s1"), adt("A04", T + 20, "DUP", D, "d1"), oru], tx_ts=T + 100)
    assert set(build_view(lake.silver())["patients"]) == {"S", "DUP"}
    lake.ingest([adt("A40", T + 60, "S", D, "mg", b.mrg("DUP"))], tx_ts=T + 200)
    v = build_view(lake.silver())
    assert set(v["patients"]) == {"S"} and v["labs"][("O1", "2345-7")]["patient"] == "S"
    assert patient_record(v, "DUP")["mrn"] == "S"  # retired MRN redirects
    # before the merge was *known*, the report showed two patients - and still does as-of then
    assert set(build_view(lake.silver(), tx_at=T + 150)["patients"]) == {"S", "DUP"}
    second = b.pid("DUP", D, set_id="2")
    lake.ingest([adt("A37", T + 300, "S", D, "ul", second)], tx_ts=T + 400)
    v = build_view(lake.silver())
    assert v["labs"][("O1", "2345-7")]["patient"] == "DUP"  # provenance kept, so the unlink gives it back


def test_any_arrival_order_converges_to_the_same_gold():
    sim = simulate(SimConfig(n_patients=80, days=20, seed=9))
    fingerprints = []
    for seed, profile in ((1, "clean"), (2, "severe"), (3, "severe")):
        dl = deliver(sim.messages, PROFILES[profile], seed=seed)
        lake = MemoryLake()
        for i in range(0, len(dl), 97):
            chunk = dl[i:i + 97]
            lake.ingest([(d.msg.msg_id, d.msg.raw) for d in chunk], tx_ts=chunk[-1].arrival_ts)
        fingerprints.append(view_fingerprint(build_view(lake.silver())))
    assert fingerprints[0] == fingerprints[1] == fingerprints[2]
