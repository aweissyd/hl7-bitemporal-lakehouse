"""Score a final patient view against the simulator's ground truth."""

from __future__ import annotations

from typing import Any

from .fold import DEMO_FIELDS
from .sim.simulator import Truth


def score(view: dict[str, Any], truth: Truth) -> dict[str, Any]:
    pats = view["patients"]
    demo_ok = sum(1 for m, d in truth.patients.items() if m in pats and all(pats[m].get(f) == d[f] for f in DEMO_FIELDS))
    enc_owner = sum(1 for v, t in truth.encounters.items() if view["encounters"].get(v, {}).get("patient") == t["patient"])
    enc_state = sum(1 for v, t in truth.encounters.items()
                    if (r := view["encounters"].get(v)) and r["status"] == t["status"] and r["location"] == t["location"])
    lab_owner = sum(1 for k, t in truth.labs.items() if view["labs"].get(k, {}).get("patient") == t["patient"])
    lab_value = sum(1 for k, t in truth.labs.items() if view["labs"].get(k, {}).get("value") == t["value"])
    facts = len(truth.encounters) + len(truth.labs)
    wrong_owner_facts = facts - enc_owner - lab_owner
    true_ids = set(truth.patients)
    # records of patients whose wrong merge was later reversed: the hardest identity case
    wm_priors = {p for p, _ in truth.wrong_merges}
    wm_facts = [(k, t) for k, t in [*truth.encounters.items(), *truth.labs.items()] if t["patient"] in wm_priors]
    wm_ok = sum(1 for k, t in wm_facts
                if (view["encounters"] if isinstance(k, str) else view["labs"]).get(k, {}).get("patient") == t["patient"])
    return {
        "patients_true": len(true_ids),
        "patients_reported": len(pats),
        "ghost_patients": len(set(pats) - true_ids),      # retired/duplicate MRNs still shown as people
        "missing_patients": len(true_ids - set(pats)),
        "demographics_exact": round(demo_ok / len(truth.patients), 4),
        "encounter_owner": round(enc_owner / len(truth.encounters), 4),
        "encounter_state": round(enc_state / len(truth.encounters), 4),
        "lab_owner": round(lab_owner / len(truth.labs), 4),
        "lab_value": round(lab_value / len(truth.labs), 4),
        "facts_misattributed": wrong_owner_facts,
        "wrong_merge_records_restored": round(wm_ok / len(wm_facts), 4) if wm_facts else None,
    }
