"""Synthetic hospital ADT/ORU traffic with an independently tracked ground truth.

The truth is written by the generator as it decides what happens (who a visit belongs to, what
a result's final value is), not derived from the messages, so evaluating the lake against it is
not circular. Scenarios that break naive pipelines are generated on purpose:

* demographic updates (A08), including partial corrections;
* duplicate registrations that are later merged (A40) into the surviving MRN;
* erroneous merges that are reversed by an unlink (A37);
* lab corrections (OBX-11 = C) issued hours after the final result.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any

from ..hl7 import builder as b

FAMILY = ["Nguyen", "Garcia", "Smith", "Okafor", "Kowalski", "Haddad", "Johansson", "Patel", "O'Brien",
          "Kim", "Rossi", "Mensah", "Novak", "Silva", "Cohen", "Murphy", "Tanaka", "Dubois", "Ali", "Brown"]
GIVEN = ["Ava", "Liam", "Noah", "Mia", "Zoe", "Omar", "Ivy", "Leo", "Nora", "Eli", "Maya", "Kai", "Ana",
         "Raj", "Ines", "Tom", "Lena", "Sam", "Yara", "Ben"]
LOCATIONS = ["ED", "ICU", "MED4", "SURG2", "CARD1", "ONC3", "PEDS", "OBS"]
PANEL = [("2345-7", "Glucose", "mg/dL", 70, 180), ("2160-0", "Creatinine", "mg/dL", 0.5, 2.5),
         ("718-7", "Hemoglobin", "g/dL", 8, 17), ("2823-3", "Potassium", "mmol/L", 3.0, 5.8),
         ("6690-2", "WBC", "10*3/uL", 3, 18), ("1742-6", "ALT", "U/L", 7, 120)]
START = 1767225600  # 2026-01-01T00:00:00Z
HOUR, DAY = 3600, 86400


@dataclass
class SimConfig:
    n_patients: int = 3000
    days: int = 30
    dup_rate: float = 0.05          # share of patients that get a duplicate registration, later merged
    wrong_merge_rate: float = 0.01  # share of patients merged into the wrong record, later unlinked
    update_rate: float = 0.6        # mean A08 updates per patient
    correction_rate: float = 0.06   # share of results corrected later
    seed: int = 7


@dataclass
class SimMessage:
    msg_id: str
    event_ts: int
    kind: str
    raw: str


@dataclass
class Truth:
    patients: dict[str, dict[str, Any]] = field(default_factory=dict)
    encounters: dict[str, dict[str, Any]] = field(default_factory=dict)
    labs: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    merged: dict[str, str] = field(default_factory=dict)        # duplicate MRN -> true survivor
    wrong_merges: list[tuple[str, str]] = field(default_factory=list)


@dataclass
class SimResult:
    messages: list[SimMessage]
    truth: Truth
    config: SimConfig


class _Gen:
    def __init__(self, cfg: SimConfig):
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        self.msgs: list[SimMessage] = []
        self.truth = Truth()
        self.timelines: dict[str, list[tuple[int, dict]]] = {}  # mrn -> [(ts, full demographics)]
        self._n = 0

    def mid(self) -> str:
        self._n += 1
        return f"MSG{self._n:09d}"

    def emit(self, ts: int, kind: str, *segments: str, msg_id: str) -> None:
        self.msgs.append(SimMessage(msg_id, ts, kind, b.message(*segments)))

    def demo_at(self, mrn: str, ts: int) -> dict:
        cur = self.timelines[mrn][0][1]
        for t, d in self.timelines[mrn]:
            if t <= ts:
                cur = d
        return cur

    def new_demo(self) -> dict:
        r = self.rng
        return {"family": r.choice(FAMILY), "given": r.choice(GIVEN),
                "dob": f"{r.randint(1935, 2020)}{r.randint(1, 12):02d}{r.randint(1, 28):02d}",
                "sex": r.choice("MF"), "zip": f"{r.randint(10000, 99999)}"}

    def adt(self, trigger: str, ts: int, mrn: str, demo: dict, visit: str | None = None,
            location: str | None = None) -> None:
        m = self.mid()
        segs = [b.msh(ts, "ADT", trigger, m), b.evn(trigger, ts), b.pid(mrn, demo)]
        if visit:
            segs.append(b.pv1(visit, location or "ED"))
        self.emit(ts, f"ADT^{trigger}", *segs, msg_id=m)

    def encounter(self, owner: str, filed_mrn: str, start: int, end_by: int) -> None:
        """A stay filed under ``filed_mrn`` that truly belongs to ``owner``."""
        r = self.rng
        visit = f"V{self.mid()[3:]}"
        loc = r.choice(LOCATIONS)
        demo = self.demo_at(filed_mrn, start)
        self.adt("A01", start, filed_mrn, demo, visit, loc)
        status, t = "in-progress", start
        if r.random() < 0.4:
            t += r.randint(2 * HOUR, 30 * HOUR)
            loc = r.choice([x for x in LOCATIONS if x != loc])
            self.adt("A02", t, filed_mrn, self.demo_at(filed_mrn, t), visit, loc)
        n_orders = r.randint(1, 2)
        for o in range(n_orders):
            obs_ts = start + r.randint(HOUR, 20 * HOUR) + o * 6 * HOUR
            order = f"ORD{self.mid()[3:]}"
            tests = r.sample(PANEL, r.randint(2, 4))
            m = self.mid()
            segs = [b.msh(obs_ts + 1800, "ORU", "R01", m), b.pid(filed_mrn, self.demo_at(filed_mrn, obs_ts)),
                    b.obr(1, order, ("24323-8", "Metabolic panel"), obs_ts)]
            for i, (loinc, name, units, lo, hi) in enumerate(tests, start=1):
                val = f"{r.uniform(lo, hi):.1f}"
                segs.append(b.obx(i, loinc, name, val, units, "F", obs_ts))
                self.truth.labs[(order, loinc)] = {"patient": owner, "value": val}
                if r.random() < self.cfg.correction_rate:
                    cm = self.mid()
                    cts = obs_ts + 1800 + r.randint(HOUR, 24 * HOUR)
                    cval = f"{float(val) * r.uniform(0.6, 1.4):.1f}"
                    self.emit(cts, "ORU^R01", b.msh(cts, "ORU", "R01", cm),
                              b.pid(filed_mrn, self.demo_at(filed_mrn, cts)),
                              b.obr(1, order, ("24323-8", "Metabolic panel"), obs_ts),
                              b.obx(1, loinc, name, cval, units, "C", obs_ts), msg_id=cm)
                    self.truth.labs[(order, loinc)]["value"] = cval
            self.emit(obs_ts + 1800, "ORU^R01", *segs, msg_id=m)
        if r.random() < 0.85:
            t = min(max(t, start) + r.randint(6 * HOUR, 6 * DAY), end_by)
            status = "finished"
            self.adt("A03", t, filed_mrn, self.demo_at(filed_mrn, t), visit, loc)
        self.truth.encounters[visit] = {"patient": owner, "status": status, "location": loc}


def simulate(cfg: SimConfig | None = None) -> SimResult:
    cfg = cfg or SimConfig()
    g = _Gen(cfg)
    r = g.rng
    end = START + cfg.days * DAY
    mrns = [f"M{i:07d}" for i in range(1, cfg.n_patients + 1)]

    for mrn in mrns:
        reg = START + r.randint(0, 5 * DAY)
        demo = g.new_demo()
        g.timelines[mrn] = [(reg, dict(demo))]
        g.adt("A04", reg, mrn, demo)
        t = reg
        for _ in range(int(r.expovariate(1 / cfg.update_rate)) if cfg.update_rate else 0):
            t += r.randint(HOUR, 6 * DAY)
            if t >= end - DAY:
                break
            demo = dict(demo)
            if r.random() < 0.5:
                demo["zip"] = f"{r.randint(10000, 99999)}"
                partial = {"zip": demo["zip"]}
            else:
                demo["family"] = r.choice(FAMILY)
                partial = {"family": demo["family"], "given": demo["given"]}
            g.timelines[mrn].append((t, dict(demo)))
            g.adt("A08", t, mrn, partial)  # partial A08: unset PID fields mean "unchanged"
        g.truth.patients[mrn] = dict(demo)
        for _ in range(r.randint(1, 3)):
            g.encounter(mrn, mrn, min(reg + r.randint(HOUR, (cfg.days - 4) * DAY), end - 3 * DAY), end)

    # duplicate registrations, later merged into the true record
    for dup_n, mrn in enumerate(r.sample(mrns, int(cfg.dup_rate * len(mrns))), start=1):
        dup = f"D{dup_n:07d}"
        dts = g.timelines[mrn][0][0] + r.randint(DAY, 8 * DAY)
        typo = dict(g.demo_at(mrn, dts))
        typo["given"] = typo["given"][:-1] + "y"
        typo["dob"] = typo["dob"][:6] + f"{(int(typo['dob'][6:]) % 28) + 1:02d}"
        g.timelines[dup] = [(dts, typo)]
        g.adt("A04", dts, dup, typo)
        g.encounter(mrn, dup, dts + HOUR, end)
        mts = dts + r.randint(2 * DAY, 6 * DAY)
        m = g.mid()
        g.emit(mts, "ADT^A40", b.msh(mts, "ADT", "A40", m), b.evn("A40", mts),
               b.pid(mrn, g.demo_at(mrn, mts)), b.mrg(dup), msg_id=m)
        g.truth.merged[dup] = mrn

    # erroneous merges reversed by an unlink: both patients must end up intact
    others = [m for m in mrns if m not in g.truth.merged.values()]
    for prior in r.sample(others, int(cfg.wrong_merge_rate * len(mrns))):
        survivor = r.choice([m for m in others if m != prior])
        mts = START + r.randint(8 * DAY, (cfg.days - 6) * DAY)
        m = g.mid()
        g.emit(mts, "ADT^A40", b.msh(mts, "ADT", "A40", m), b.evn("A40", mts),
               b.pid(survivor, g.demo_at(survivor, mts)), b.mrg(prior), msg_id=m)
        uts = mts + r.randint(2 * HOUR, 3 * DAY)
        m2 = g.mid()
        g.emit(uts, "ADT^A37", b.msh(uts, "ADT", "A37", m2), b.evn("A37", uts),
               b.pid(survivor, g.demo_at(survivor, uts)), b.pid(prior, g.demo_at(prior, uts), set_id="2"),
               msg_id=m2)
        g.truth.wrong_merges.append((prior, survivor))

    g.msgs.sort(key=lambda m: (m.event_ts, m.msg_id))
    return SimResult(g.msgs, g.truth, cfg)
