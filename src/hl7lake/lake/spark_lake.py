"""Bronze -> Silver (bitemporal) -> Gold on Delta Lake with Spark.

Per micro-batch, one transaction time ``tx_ts``:

1. **Bronze** ``raw_hl7``: append only messages whose MSH-10 is new (redelivery is a no-op).
2. **Bronze** ``events``: parse new messages to facts with ``mapInPandas``.
3. **Silver** (one table per entity): find the keys the batch touched, re-fold *all* facts for
   those keys with ``applyInPandas`` (order-independent folds), then one atomic SCD2 ``MERGE``:
   open versions missing from the new history get ``tx_to = tx_ts``, new versions are inserted
   with ``tx_from = tx_ts``. Untouched keys are never read.
4. **Silver** ``identity``: merge/unlink facts, append-only, resolved at read time.
5. **Gold**: ``build_view`` over silver, materialised as ``gold_patients`` / ``gold_encounters``.

The semantics match ``lake/memory.py`` row for row (asserted in ``tests/test_spark_lake.py``).
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from ..events import EVENT_COLUMNS, EVENT_SCHEMA_DDL, parse_events
from ..fold import fold_demographics, fold_encounter, fold_lab
from .gold import Silver, build_view

SILVER = {
    "demographics": dict(
        kind="demo", keys=["src_mrn"], fold=fold_demographics,
        ddl="src_mrn string, valid_from bigint, valid_to bigint, family string, given string, dob string, "
            "sex string, zip string, source_event string, row_hash string"),
    "encounters": dict(
        kind="enc", keys=["visit_id"], fold=fold_encounter,
        ddl="visit_id string, valid_from bigint, valid_to bigint, status string, location string, src_mrn string, "
            "source_event string, row_hash string"),
    "labs": dict(
        kind="lab", keys=["order_id", "loinc"], fold=fold_lab,
        ddl="order_id string, loinc string, valid_from bigint, valid_to bigint, value string, units string, "
            "result_status string, src_mrn string, asserted_at bigint, source_event string, row_hash string"),
}
INT_COLS = ("event_ts", "msg_ts", "obs_ts")
IDENTITY_DDL = "event_id string, kind string, src_mrn string, other_mrn string, event_ts bigint, tx_from bigint"


def _records(pdf: pd.DataFrame) -> list[dict[str, Any]]:
    """Arrow hands nullable bigints over as float64; restore ints so hashes match the oracle."""
    recs = pdf.astype(object).where(pdf.notna(), None).to_dict("records")
    for r in recs:
        for c in INT_COLS:
            if r.get(c) is not None:
                r[c] = int(r[c])
    return recs


def _fold_udf(fold, keys: list[str], cols: list[str]):
    def run(pdf: pd.DataFrame) -> pd.DataFrame:
        recs = _records(pdf)
        key_vals = {k: recs[0][k] for k in keys}
        rows = [{**key_vals, **r} for r in fold(recs)]
        out = pd.DataFrame(rows, columns=cols)
        for c in ("valid_from", "valid_to", "asserted_at"):
            if c in out:
                out[c] = out[c].astype("Int64")
        return out

    return run


def _parse_partition(batches):
    cols = list(EVENT_COLUMNS)
    for pdf in batches:
        rows: list[dict[str, Any]] = []
        for raw in pdf["raw"]:
            try:
                rows.extend(parse_events(raw))
            except Exception:  # noqa: BLE001 - malformed messages are quarantined upstream (bronze keeps raw)
                continue
        out = pd.DataFrame(rows, columns=cols)
        for c in INT_COLS:
            out[c] = out[c].astype("Int64")
        yield out


@dataclass
class BatchResult:
    tx_ts: int
    received: int
    new_messages: int
    redeliveries: int
    facts: int
    closed: int
    opened: int
    seconds: float


class DeltaLake:
    def __init__(self, spark, root: str | Path):
        self.spark = spark
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._ensure("raw_hl7", "msg_id string, raw string, tx_ts bigint")
        self._ensure("events", f"{EVENT_SCHEMA_DDL}, tx_ts bigint", partition_by=["kind"])
        self._ensure("silver_identity", IDENTITY_DDL)
        for name, spec in SILVER.items():
            self._ensure(f"silver_{name}", f"{spec['ddl']}, tx_from bigint, tx_to bigint")

    # -- plumbing ---------------------------------------------------------------------------
    def path(self, name: str) -> str:
        return str(self.root / name)

    def _ensure(self, name: str, ddl: str, partition_by: list[str] | None = None) -> None:
        if not (self.root / name / "_delta_log").exists():
            w = self.spark.createDataFrame([], ddl).write.format("delta")
            if partition_by:
                w = w.partitionBy(*partition_by)  # each entity's re-fold reads only its own fact kind
            w.save(self.path(name))

    def table(self, name: str, version: int | None = None):
        reader = self.spark.read.format("delta")
        if version is not None:
            reader = reader.option("versionAsOf", version)
        return reader.load(self.path(name))

    def version(self, name: str) -> int:
        from delta.tables import DeltaTable

        return DeltaTable.forPath(self.spark, self.path(name)).history(1).select("version").first()[0]

    # -- ingest -----------------------------------------------------------------------------
    def ingest(self, raws: list[tuple[str, str]], tx_ts: int) -> BatchResult:
        df = self.spark.createDataFrame(raws, "msg_id string, raw string")
        return self.ingest_df(df, tx_ts)

    def ingest_df(self, df, tx_ts: int) -> BatchResult:
        from delta.tables import DeltaTable
        from pyspark.sql import functions as F

        t0 = time.perf_counter()
        received = df.count()
        batch = df.dropDuplicates(["msg_id"])
        # Every read is pinned to a Delta version captured inside this batch. An unpinned read
        # resolves to the *latest* version whenever Spark recomputes a plan, so "new = incoming
        # minus raw_hl7" silently became empty once this batch was appended to raw_hl7. Caching
        # cannot fix that (blocks can be evicted or cleaned between streaming micro-batches);
        # version pinning makes every recomputation see the same snapshot. persist() is speed only.
        v_raw = self.version("raw_hl7")
        new = batch.join(self.table("raw_hl7", v_raw).select("msg_id"), "msg_id", "left_anti") \
                   .withColumn("tx_ts", F.lit(tx_ts).cast("bigint")).persist()
        n_new = new.count()
        if n_new == 0:
            new.unpersist()
            return BatchResult(tx_ts, received, 0, received, 0, 0, 0, time.perf_counter() - t0)
        new.write.format("delta").mode("append").save(self.path("raw_hl7"))

        events = new.select("raw").mapInPandas(_parse_partition, EVENT_SCHEMA_DDL) \
                    .withColumn("tx_ts", F.lit(tx_ts).cast("bigint")).persist()
        n_facts = events.count()
        events.write.format("delta").mode("append").save(self.path("events"))
        (events.filter(F.col("kind").isin("merge", "unlink"))
               .select("event_id", "kind", "src_mrn", "other_mrn", "event_ts", F.lit(tx_ts).cast("bigint").alias("tx_from"))
               .write.format("delta").mode("append").save(self.path("silver_identity")))

        all_events = self.table("events", self.version("events"))  # includes this batch, pinned
        closed = opened = 0
        for name, spec in SILVER.items():
            keys, cols = spec["keys"], [c.strip().split(" ")[0] for c in spec["ddl"].split(",")]
            touched = events.filter(F.col("kind") == spec["kind"]).select(*keys).distinct()
            if touched.isEmpty():
                continue
            hist = (all_events.filter(F.col("kind") == spec["kind"]).join(touched, keys, "left_semi")
                    .groupBy(*keys).applyInPandas(_fold_udf(spec["fold"], keys, cols), spec["ddl"]))
            target = DeltaTable.forPath(self.spark, self.path(f"silver_{name}"))
            v_t = self.version(f"silver_{name}")
            open_rows = self.table(f"silver_{name}", v_t).filter(F.col("tx_to").isNull()).join(touched, keys, "left_semi")
            hist = hist.persist()
            to_close = open_rows.select(*cols).join(hist.select(*keys, "row_hash"), [*keys, "row_hash"], "left_anti")
            to_open = hist.join(open_rows.select(*keys, "row_hash"), [*keys, "row_hash"], "left_anti")
            staged = (to_close.withColumn("merge_hash", F.col("row_hash"))
                      .unionByName(to_open.withColumn("merge_hash", F.lit(None).cast("string")))).persist()
            # to_close was derived from the target itself; fresh aliases give the MERGE source new
            # attribute ids, otherwise Delta cannot tell t.<key> from s.<key>.
            staged = staged.select(*[F.col(c).alias(c) for c in staged.columns])
            counts = staged.agg(F.count("merge_hash").alias("c"), F.count("*").alias("n")).first()
            n_close, n_open = counts["c"], counts["n"] - counts["c"]
            cond = " AND ".join([f"t.{k} = s.{k}" for k in keys] + ["t.row_hash = s.merge_hash", "t.tx_to IS NULL"])
            (target.alias("t").merge(staged.alias("s"), cond)
                   .whenMatchedUpdate(set={"tx_to": F.lit(tx_ts).cast("bigint")})
                   .whenNotMatchedInsert(condition="s.merge_hash IS NULL",
                                         values={**{c: F.col(f"s.{c}") for c in cols},
                                                 "tx_from": F.lit(tx_ts).cast("bigint"),
                                                 "tx_to": F.lit(None).cast("bigint")})
                   .execute())
            staged.unpersist()
            hist.unpersist()
            closed += n_close
            opened += n_open
        new.unpersist()
        events.unpersist()
        return BatchResult(tx_ts, received, n_new, received - n_new, n_facts, closed, opened, time.perf_counter() - t0)

    # -- read side --------------------------------------------------------------------------
    def silver(self) -> Silver:
        def pdf(name: str) -> pd.DataFrame:
            df = self.table(name).toPandas()
            for c in ("valid_to", "tx_to"):
                if c in df:
                    df[c] = df[c].astype("Int64")
            return df

        return Silver(pdf("silver_demographics"), pdf("silver_encounters"), pdf("silver_labs"), pdf("silver_identity"))

    def publish_gold(self, view: dict[str, Any] | None = None) -> dict[str, int]:
        view = view or build_view(self.silver())
        pats = [{"mrn": m, **d, "merged_from": json.dumps(view["merged_from"].get(m, []))} for m, d in view["patients"].items()]
        encs = [{"visit_id": v, **e} for v, e in view["encounters"].items()]
        pd_p = pd.DataFrame(pats, columns=["mrn", "family", "given", "dob", "sex", "zip", "merged_from"])
        pd_e = pd.DataFrame(encs, columns=["visit_id", "patient", "status", "location"])
        for name, frame in (("gold_patients", pd_p), ("gold_encounters", pd_e)):
            self.spark.createDataFrame(frame.astype(object).where(frame.notna(), None)).write.format("delta") \
                .mode("overwrite").option("overwriteSchema", "true").save(self.path(name))
        return {"patients": len(pd_p), "encounters": len(pd_e)}
