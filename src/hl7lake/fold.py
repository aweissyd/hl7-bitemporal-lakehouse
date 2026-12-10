"""Order-independent folds: the set of facts for one entity -> its valid-time history.

Every fold is a pure function of the *set* of events (deduplicated on ``event_id``, ordered by
``(event_ts, event_id)``), never of arrival order. That one property is what makes the lake
converge under reordering, redelivery and late arrival, and it is property-tested in
``tests/test_fold.py``. Transaction time is not handled here: the silver writer compares each
new history with the open rows and closes/opens versions (see ``lake/silver.py``).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from typing import Any

DEMO_FIELDS = ("family", "given", "dob", "sex", "zip")
STATUS_RANK = {"P": 0, "F": 1, "C": 2}  # preliminary < final < corrected at equal assertion time


def _dedupe_sorted(events: Iterable[dict[str, Any]], key=("event_ts", "event_id")) -> list[dict[str, Any]]:
    unique = {e["event_id"]: e for e in events}
    return sorted(unique.values(), key=lambda e: tuple(e[k] for k in key))


def row_hash(row: dict[str, Any], fields: Iterable[str]) -> str:
    payload = json.dumps([row.get(f) for f in fields], default=str, separators=(",", ":"))
    return hashlib.sha1(payload.encode()).hexdigest()


def _close_intervals(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    for i, row in enumerate(rows):
        row["valid_to"] = rows[i + 1]["valid_from"] if i + 1 < len(rows) else None
    return rows


def fold_demographics(events: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """One source MRN's demographic history. Partial updates inherit unset fields."""
    rows: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for e in _dedupe_sorted(events):
        values = {f: (e.get(f) if e.get(f) not in (None, "") else (current or {}).get(f)) for f in DEMO_FIELDS}
        if values == current:
            continue  # no change in valid time: extend the open version
        if rows and rows[-1]["valid_from"] == e["event_ts"]:
            rows.pop()  # two assertions at the same instant: the later id wins, no zero-length version
            if rows and all(rows[-1][f] == values[f] for f in DEMO_FIELDS):
                current = values  # the same-instant pair cancelled out: keep the earlier open version
                continue
        rows.append({"valid_from": e["event_ts"], **values, "source_event": e["event_id"]})
        current = values
    _close_intervals(rows)
    fields = ("valid_from", "valid_to", *DEMO_FIELDS)
    for r in rows:
        r["row_hash"] = row_hash(r, fields)
    return rows


def fold_encounter(events: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """One visit: status/location over valid time. A late A01 cannot reopen a finished stay."""
    rows: list[dict[str, Any]] = []
    state: dict[str, Any] = {"status": None, "location": None, "src_mrn": None}
    for e in _dedupe_sorted(events):
        nxt = dict(state)
        nxt["status"] = e.get("enc_status") or state["status"]
        nxt["location"] = e.get("location") or state["location"]
        nxt["src_mrn"] = e.get("src_mrn") or state["src_mrn"]
        if nxt == state:
            continue
        if rows and rows[-1]["valid_from"] == e["event_ts"]:
            rows.pop()
        rows.append({"valid_from": e["event_ts"], **nxt, "source_event": e["event_id"]})
        state = nxt
    _close_intervals(rows)
    for r in rows:
        r["row_hash"] = row_hash(r, ("valid_from", "valid_to", "status", "location", "src_mrn"))
    return rows


def fold_lab(events: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """One result (order, LOINC). The latest assertion wins; a correction is a *transaction-time*
    revision of the same valid-time fact, so there is a single valid-time row whose value the
    silver layer versions when a correction (or a late original) arrives."""
    evs = list({e["event_id"]: e for e in events}.values())
    if not evs:
        return []
    win = max(evs, key=lambda e: (e["msg_ts"], STATUS_RANK.get(e.get("result_status") or "F", 1), e["event_id"]))
    row = {
        "valid_from": win["obs_ts"], "valid_to": None, "value": win.get("value"), "units": win.get("units"),
        "result_status": win.get("result_status"), "src_mrn": win.get("src_mrn"), "asserted_at": win["msg_ts"],
        "source_event": win["event_id"],
    }
    row["row_hash"] = row_hash(row, ("valid_from", "value", "units", "result_status", "src_mrn", "asserted_at"))
    return [row]
