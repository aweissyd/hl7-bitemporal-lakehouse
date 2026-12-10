"""End-to-end benchmark behind the README numbers. Writes reports/bench.json.

1. Accuracy of naive upsert, event-time-guarded upsert and the bitemporal lake against the
   simulator's ground truth, under four delivery fault profiles.
2. The Spark/Delta engine on the severe profile in micro-batches: per-batch latency,
   throughput, restatement volume, and equality with the in-memory oracle.
3. As-of reproducibility: the Gold report snapshotted after every batch must be re-derivable
   later from the final tables with ``tx_at = that batch``.
4. Convergence: three different arrival orders must give identical Gold fingerprints.
"""

from __future__ import annotations

import json
import statistics
import tempfile
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any

from .baseline import run_baseline
from .evaluate import score
from .lake.gold import build_view, view_fingerprint
from .lake.memory import MemoryLake
from .sim.simulator import SimConfig, simulate
from .sim.transport import PROFILES, Delivery, deliver, disorder


def micro_batches(deliveries: list[Delivery], n: int):
    size = len(deliveries) // n + 1
    for i in range(n):
        chunk = deliveries[i * size:(i + 1) * size]
        if chunk:
            yield [(d.msg.msg_id, d.msg.raw) for d in chunk], chunk[-1].arrival_ts


def memory_run(deliveries: list[Delivery], n_batches: int) -> MemoryLake:
    lake = MemoryLake()
    for raws, tx in micro_batches(deliveries, n_batches):
        lake.ingest(raws, tx)
    return lake


def accuracy_matrix(sim, n_batches: int, seed: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name, prof in PROFILES.items():
        dl = deliver(sim.messages, prof, seed=seed)
        row = {"deliveries": len(dl), "redeliveries": sum(d.redelivery for d in dl),
               "out_of_order_share": round(disorder(dl), 4)}
        row["naive"] = score(run_baseline(dl, "naive"), sim.truth)
        row["guarded"] = score(run_baseline(dl, "guarded"), sim.truth)
        row["bitemporal_lake"] = score(build_view(memory_run(dl, n_batches).silver()), sim.truth)
        out[name] = row
    return out


def spark_run(sim, n_batches: int, seed: int, root: Path | None = None) -> dict[str, Any]:
    from .lake.spark_lake import DeltaLake
    from .lake.spark_session import get_spark

    dl = deliver(sim.messages, PROFILES["severe"], seed=seed)
    spark = get_spark("hl7lake-bench")
    root = root or Path(tempfile.mkdtemp(prefix="hl7lake-bench-"))
    lake = DeltaLake(spark, root / "lake")
    batches, snapshots, view_ms = [], [], []
    t_all = time.perf_counter()
    for raws, tx in micro_batches(dl, n_batches):
        res = lake.ingest(raws, tx)
        t = time.perf_counter()
        snapshots.append((tx, view_fingerprint(build_view(lake.silver()))))
        view_ms.append((time.perf_counter() - t) * 1000)
        batches.append(asdict(res))
    wall = time.perf_counter() - t_all
    ingest_s = sum(b["seconds"] for b in batches)
    silver = lake.silver()
    final = score(build_view(silver), sim.truth)
    gold = lake.publish_gold()

    # as-of reproducibility: every past report must be re-derivable from today's tables
    reproduced = sum(view_fingerprint(build_view(silver, tx_at=tx)) == fp for tx, fp in snapshots)

    # equality with the oracle on the same batches
    oracle = memory_run(dl, n_batches).silver()
    equal = all(
        len(getattr(oracle, t)) == len(getattr(silver, t))
        and set(getattr(oracle, t)["row_hash"] + getattr(oracle, t)["tx_from"].astype(str))
        == set(getattr(silver, t)["row_hash"] + getattr(silver, t)["tx_from"].astype(str))
        for t in ("demographics", "encounters", "labs")
    )
    closed = int(sum(getattr(silver, t)["tx_to"].notna().sum() for t in ("demographics", "encounters", "labs")))
    rows = int(sum(len(getattr(silver, t)) for t in ("demographics", "encounters", "labs")))
    ident = silver.identity
    late_identity = int(((ident["tx_from"] - ident["event_ts"]) > 2 * 3600).sum()) if len(ident) else 0
    per_batch = [b["seconds"] for b in batches]
    spark.stop()
    return {
        "profile": "severe", "micro_batches": len(batches), "deliveries": len(dl),
        "messages_new": sum(b["new_messages"] for b in batches),
        "redeliveries_dropped": sum(b["redeliveries"] for b in batches),
        "facts": sum(b["facts"] for b in batches),
        "ingest_seconds_total": round(ingest_s, 1), "wall_seconds_total": round(wall, 1),
        "throughput_msgs_per_s": round(sum(b["new_messages"] for b in batches) / ingest_s, 1),
        "batch_seconds_p50": round(statistics.median(per_batch), 2),
        "batch_seconds_p95": round(sorted(per_batch)[int(0.95 * (len(per_batch) - 1))], 2),
        "gold_view_ms_p50": round(statistics.median(view_ms), 1),
        "silver_rows": rows, "silver_versions_closed": closed,
        "identity_facts": len(ident), "identity_facts_arrived_late_gt_2h": late_identity,
        "accuracy": final, "gold_published": gold,
        "asof_reports_reproduced": f"{reproduced}/{len(snapshots)}",
        "spark_equals_oracle": equal,
        "batches": batches,
    }


def convergence(sim, n_batches: int) -> dict[str, Any]:
    prints, runs = [], []
    for seed, prof in ((101, "clean"), (202, "severe"), (303, "severe")):
        dl = deliver(sim.messages, PROFILES[prof], seed=seed)
        t = time.perf_counter()
        prints.append(view_fingerprint(build_view(memory_run(dl, n_batches).silver())))
        runs.append({"profile": prof, "seed": seed, "seconds": round(time.perf_counter() - t, 2)})
    return {"runs": runs, "identical_gold": all(p == prints[0] for p in prints), "patients": len(prints[0])}


def main(n_patients: int = 3000, n_batches: int = 24, seed: int = 7, out: str = "reports/bench.json",
         skip_spark: bool = False) -> dict[str, Any]:
    t0 = time.perf_counter()
    sim = simulate(SimConfig(n_patients=n_patients, seed=seed))
    report: dict[str, Any] = {
        "dataset": {"patients": len(sim.truth.patients), "messages": len(sim.messages),
                    "encounters": len(sim.truth.encounters), "lab_results": len(sim.truth.labs),
                    "duplicate_registrations_merged": len(sim.truth.merged),
                    "erroneous_merges_reversed": len(sim.truth.wrong_merges)},
    }
    report["accuracy_by_profile"] = accuracy_matrix(sim, n_batches, seed=seed)
    report["convergence"] = convergence(sim, n_batches)
    if not skip_spark:
        report["spark_engine"] = spark_run(sim, n_batches, seed=seed)
    report["bench_seconds"] = round(time.perf_counter() - t0, 1)
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    Path(out).write_text(json.dumps(report, indent=2))
    return report
