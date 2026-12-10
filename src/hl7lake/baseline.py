"""The two pipelines most teams actually run, for comparison with the bitemporal lake.

Both deduplicate on MSH-10, so neither is a strawman for redelivery.

* ``naive``   - upsert by entity key in arrival order (last arrival wins); A40 re-points the
                prior MRN's records to the survivor when the merge is processed.
* ``guarded`` - the careful version: every write is guarded by event time (stale updates are
                dropped), merges are applied at write time and remembered so later records for
                a retired MRN are redirected. It fixes reordering, but it still destroys
                provenance at merge time, so an A37 cannot give the records back, and it keeps
                only "now", so it cannot answer what a report showed last week.
"""

from __future__ import annotations

from typing import Any

from .events import parse_events
from .fold import DEMO_FIELDS, STATUS_RANK
from .sim.transport import Delivery


def run_baseline(deliveries: list[Delivery], mode: str = "naive") -> dict[str, Any]:
    assert mode in ("naive", "guarded")
    guarded = mode == "guarded"
    seen: set[str] = set()
    demo: dict[str, dict[str, Any]] = {}
    demo_ts: dict[str, int] = {}
    enc: dict[str, dict[str, Any]] = {}
    enc_ts: dict[str, int] = {}
    labs: dict[tuple[str, str], dict[str, Any]] = {}
    lab_key: dict[tuple[str, str], tuple] = {}
    redirect: dict[str, str] = {}

    def owner(mrn: str) -> str:
        hops = 0
        while guarded and mrn in redirect and hops < 50:
            mrn, hops = redirect[mrn], hops + 1
        return mrn

    for d in deliveries:
        if d.msg.msg_id in seen:
            continue
        seen.add(d.msg.msg_id)
        for e in parse_events(d.msg.raw):
            kind, ts = e["kind"], e["event_ts"]
            if kind == "demo":
                mrn = owner(e["src_mrn"])
                if guarded and demo_ts.get(mrn, -1) > ts:
                    continue
                cur = demo.setdefault(mrn, dict.fromkeys(DEMO_FIELDS))
                for f in DEMO_FIELDS:
                    if e.get(f):
                        cur[f] = e[f]
                demo_ts[mrn] = max(ts, demo_ts.get(mrn, ts))
            elif kind == "enc":
                v = e["visit_id"]
                if guarded and enc_ts.get(v, -1) > ts:
                    continue
                cur = enc.setdefault(v, {"patient": None, "status": None, "location": None})
                cur["patient"] = owner(e["src_mrn"])
                cur["status"] = e["enc_status"] or cur["status"]
                cur["location"] = e["location"] or cur["location"]
                enc_ts[v] = max(ts, enc_ts.get(v, ts))
            elif kind == "lab":
                k = (e["order_id"], e["loinc"])
                order = (e["msg_ts"], STATUS_RANK.get(e["result_status"] or "F", 1), e["event_id"])
                if guarded and k in lab_key and lab_key[k] > order:
                    continue
                labs[k] = {"patient": owner(e["src_mrn"]), "value": e["value"], "status": e["result_status"]}
                lab_key[k] = order
            elif kind == "merge":
                prior, survivor = e["other_mrn"], owner(e["src_mrn"])
                for rec in (*enc.values(), *labs.values()):
                    if rec["patient"] == prior:
                        rec["patient"] = survivor
                demo.pop(prior, None)
                if guarded:
                    redirect[prior] = survivor
            elif kind == "unlink" and guarded:
                # the prior MRN comes back, but which records were its own is no longer known
                a, other = e["src_mrn"], e["other_mrn"]
                for k in (a, other):
                    if redirect.get(k) in (a, other):
                        redirect.pop(k)
                        demo.setdefault(k, dict.fromkeys(DEMO_FIELDS))

    patients = dict(demo)
    for rec in (*enc.values(), *labs.values()):
        patients.setdefault(rec["patient"], dict.fromkeys(DEMO_FIELDS))
    return {"patients": patients, "encounters": enc, "labs": labs, "merged_from": {}}
