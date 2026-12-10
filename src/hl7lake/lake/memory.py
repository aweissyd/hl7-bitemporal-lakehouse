"""In-memory bitemporal silver with the same semantics as the Spark/Delta writer.

Used as the test oracle and for fast what-if runs. ``tests/test_spark_lake.py`` asserts that the
Delta tables written by Spark are row-for-row identical to this implementation.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable

import pandas as pd

from ..events import parse_events
from ..fold import fold_demographics, fold_encounter, fold_lab
from .gold import Silver

TABLES = {
    # table: (event kind, key columns, fold)
    "demographics": ("demo", ("src_mrn",), fold_demographics),
    "encounters": ("enc", ("visit_id",), fold_encounter),
    "labs": ("lab", ("order_id", "loinc"), fold_lab),
}


def scd2_diff(open_rows: list[dict], new_rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Rows to close (open versions no longer in the history) and rows to open (new versions)."""
    open_h = {r["row_hash"] for r in open_rows}
    new_h = {r["row_hash"] for r in new_rows}
    return [r for r in open_rows if r["row_hash"] not in new_h], [r for r in new_rows if r["row_hash"] not in open_h]


class MemoryLake:
    def __init__(self) -> None:
        self.msg_ids: set[str] = set()
        self.events: dict[str, dict[str, list[dict]]] = {t: defaultdict(list) for t in TABLES}
        self.rows: dict[str, list[dict]] = {t: [] for t in TABLES}
        self.identity: list[dict] = []
        self.stats = {"messages": 0, "redeliveries_dropped": 0, "versions_closed": 0, "versions_opened": 0}

    def ingest(self, raws: Iterable[tuple[str, str]], tx_ts: int) -> dict[str, int]:
        """``raws`` is (msg_id, raw HL7). One call = one transaction (micro-batch)."""
        touched: dict[str, set[tuple]] = {t: set() for t in TABLES}
        closed = opened = 0
        for msg_id, raw in raws:
            if msg_id in self.msg_ids:
                self.stats["redeliveries_dropped"] += 1
                continue
            self.msg_ids.add(msg_id)
            self.stats["messages"] += 1
            for e in parse_events(raw):
                if e["kind"] in ("merge", "unlink"):
                    self.identity.append({**{k: e[k] for k in ("event_id", "kind", "src_mrn", "other_mrn", "event_ts")},
                                          "tx_from": tx_ts})
                    continue
                for table, (kind, keys, _) in TABLES.items():
                    if e["kind"] == kind:
                        key = tuple(e[k] for k in keys)
                        self.events[table][key].append(e)
                        touched[table].add(key)
        for table, (_, keys, fold) in TABLES.items():
            by_key: dict[tuple, list[dict]] = defaultdict(list)
            for r in self.rows[table]:
                if r["tx_to"] is None:
                    by_key[tuple(r[k] for k in keys)].append(r)
            for key in touched[table]:
                hist = fold(self.events[table][key])
                to_close, to_open = scd2_diff(by_key.get(key, []), hist)
                for r in to_close:
                    r["tx_to"] = tx_ts
                for r in to_open:
                    self.rows[table].append({**dict(zip(keys, key, strict=True)), **r, "tx_from": tx_ts, "tx_to": None})
                closed += len(to_close)
                opened += len(to_open)
        self.stats["versions_closed"] += closed
        self.stats["versions_opened"] += opened
        return {"closed": closed, "opened": opened}

    def write_delta(self, root: str) -> None:
        """Materialise silver as Delta tables with delta-rs (no JVM): fixtures, demos, the API."""
        import pyarrow as pa
        from deltalake import write_deltalake

        s = self.silver()
        for name, df in (("silver_demographics", s.demographics), ("silver_encounters", s.encounters),
                         ("silver_labs", s.labs), ("silver_identity", s.identity)):
            table = pa.Table.from_pandas(df.reset_index(drop=True), preserve_index=False)
            write_deltalake(f"{root}/{name}", table, mode="overwrite")

    def silver(self) -> Silver:
        def frame(rows: list[dict], cols: list[str]) -> pd.DataFrame:
            df = pd.DataFrame(rows) if rows else pd.DataFrame(columns=cols)
            for c in ("tx_to", "valid_to"):
                if c in df:
                    df[c] = df[c].astype("Int64")
            return df

        return Silver(
            demographics=frame(self.rows["demographics"], ["src_mrn", "valid_from", "valid_to", "tx_from", "tx_to"]),
            encounters=frame(self.rows["encounters"], ["visit_id", "valid_from", "valid_to", "tx_from", "tx_to"]),
            labs=frame(self.rows["labs"], ["order_id", "loinc", "valid_from", "valid_to", "tx_from", "tx_to"]),
            identity=pd.DataFrame(self.identity) if self.identity
            else pd.DataFrame(columns=["event_id", "kind", "src_mrn", "other_mrn", "event_ts", "tx_from"]),
        )
