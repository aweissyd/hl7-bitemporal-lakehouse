"""Gold: a bitemporal view of silver, resolved to surviving patients.

``build_view(silver, valid_at, tx_at)`` answers "what did the lake believe at transaction time
``tx_at`` about the world at valid time ``valid_at``". ``None`` means "now" on either axis. It is
the single read path used by the API, the benchmark, the reproducibility check and the Gold
Delta tables, so there is exactly one definition of a patient view.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

import pandas as pd

from ..fold import DEMO_FIELDS
from ..identity import active_links, resolver


@dataclass
class Silver:
    demographics: pd.DataFrame
    encounters: pd.DataFrame
    labs: pd.DataFrame
    identity: pd.DataFrame  # immutable merge/unlink facts with tx_from


def _known_at(df: pd.DataFrame, tx_at: int | None) -> pd.DataFrame:
    if df.empty:
        return df
    if tx_at is None:
        return df[df["tx_to"].isna()]
    to = df["tx_to"].fillna(2**62)
    return df[(df["tx_from"] <= tx_at) & (to > tx_at)]


def _valid_at(df: pd.DataFrame, valid_at: int | None) -> pd.DataFrame:
    if df.empty:
        return df
    if valid_at is None:
        return df[df["valid_to"].isna()]
    to = df["valid_to"].fillna(2**62)
    return df[(df["valid_from"] <= valid_at) & (to > valid_at)]


def build_view(silver: Silver, valid_at: int | None = None, tx_at: int | None = None) -> dict[str, Any]:
    ident = silver.identity
    if not ident.empty and tx_at is not None:
        ident = ident[ident["tx_from"] <= tx_at]
    links = active_links(ident.to_dict("records"), valid_at) if not ident.empty else {}
    resolve = resolver(links)

    demo = _valid_at(_known_at(silver.demographics, tx_at), valid_at)
    patients: dict[str, dict[str, Any]] = {}
    merged_from: dict[str, set[str]] = {}
    if not demo.empty:
        demo = demo.assign(survivor=demo["src_mrn"].map(resolve))
        # The surviving MRN's own record is authoritative (MPI rule); a retired MRN's demographics
        # are used only while the survivor has none. Recency across the cluster must NOT decide:
        # an A40 that re-asserts unchanged values adds no version, so a duplicate registered later
        # (with its typo) would otherwise win.
        demo = demo.assign(own=(demo["src_mrn"] == demo["survivor"]).astype(int))
        demo = demo.sort_values(["survivor", "own", "valid_from", "source_event"])
        for survivor, grp in demo.groupby("survivor", sort=True):
            last = grp.iloc[-1]
            patients[survivor] = {f: (None if pd.isna(last[f]) else last[f]) for f in DEMO_FIELDS}
            merged_from[survivor] = set(grp["src_mrn"]) - {survivor}

    encounters: dict[str, dict[str, Any]] = {}
    enc = _valid_at(_known_at(silver.encounters, tx_at), valid_at)
    for r in enc.itertuples(index=False):
        encounters[r.visit_id] = {"patient": resolve(r.src_mrn), "status": r.status, "location": r.location}

    labs: dict[tuple[str, str], dict[str, Any]] = {}
    lab = _known_at(silver.labs, tx_at)
    if valid_at is not None and not lab.empty:
        lab = lab[lab["valid_from"] <= valid_at]
    for r in lab.itertuples(index=False):
        labs[(r.order_id, r.loinc)] = {"patient": resolve(r.src_mrn), "value": r.value, "status": r.result_status}

    for e in encounters.values():  # a visit/result filed under an MRN with no ADT yet still names a patient
        patients.setdefault(e["patient"], dict.fromkeys(DEMO_FIELDS))
    for v in labs.values():
        patients.setdefault(v["patient"], dict.fromkeys(DEMO_FIELDS))
    return {"patients": patients, "encounters": encounters, "labs": labs,
            "merged_from": {k: sorted(v) for k, v in merged_from.items() if v}}


def patient_record(view: dict[str, Any], mrn: str) -> dict[str, Any] | None:
    """One patient's slice of a view (accepts a retired MRN and redirects to its survivor)."""
    survivor = mrn
    if mrn not in view["patients"]:
        survivor = next((s for s, olds in view["merged_from"].items() if mrn in olds), None)
        if survivor is None:
            return None
    return {
        "mrn": survivor,
        "requested_mrn": mrn,
        "merged_from": view["merged_from"].get(survivor, []),
        "demographics": view["patients"][survivor],
        "encounters": {k: v for k, v in view["encounters"].items() if v["patient"] == survivor},
        "labs": {f"{o}|{loinc}": v for (o, loinc), v in view["labs"].items() if v["patient"] == survivor},
    }


def view_fingerprint(view: dict[str, Any]) -> dict[str, str]:
    """Per-patient content hash: two views are the same report iff their fingerprints are equal."""
    out: dict[str, str] = {}
    for mrn in view["patients"]:
        rec = patient_record(view, mrn)
        payload = json.dumps(rec, sort_keys=True, default=str)
        out[mrn] = hashlib.sha1(payload.encode()).hexdigest()
    return out
