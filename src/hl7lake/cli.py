"""hl7lake command line: simulate | ingest | bench | stream | produce | serve."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def _simulate(a) -> None:
    from .sim.simulator import SimConfig, simulate
    from .sim.transport import PROFILES, deliver

    sim = simulate(SimConfig(n_patients=a.patients, seed=a.seed))
    dl = deliver(sim.messages, PROFILES[a.profile], seed=a.seed)
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w") as fh:
        for d in dl:
            fh.write(json.dumps({"msg_id": d.msg.msg_id, "arrival_ts": d.arrival_ts, "raw": d.msg.raw}) + "\n")
    print(f"wrote {len(dl)} deliveries ({a.profile}) for {len(sim.truth.patients)} patients -> {out}")


def _ingest(a) -> None:
    from .bench import micro_batches  # noqa: F401  (same batching as the benchmark)
    from .lake.spark_lake import DeltaLake
    from .lake.spark_session import get_spark

    rows = [json.loads(line) for line in Path(a.input).read_text().splitlines() if line.strip()]
    spark = get_spark("hl7lake-ingest")
    lake = DeltaLake(spark, a.lake)
    size = len(rows) // a.batches + 1
    for i in range(0, len(rows), size):
        chunk = rows[i:i + size]
        res = lake.ingest([(r["msg_id"], r["raw"]) for r in chunk], tx_ts=chunk[-1]["arrival_ts"])
        print(f"tx={res.tx_ts} new={res.new_messages} dup={res.redeliveries} facts={res.facts} "
              f"closed={res.closed} opened={res.opened} {res.seconds:.1f}s")
    print("gold:", lake.publish_gold())
    spark.stop()


def _bench(a) -> None:
    from .bench import main

    rep = main(n_patients=a.patients, n_batches=a.batches, seed=a.seed, out=a.out, skip_spark=a.skip_spark)
    print(json.dumps({k: v for k, v in rep.items() if k != "spark_engine"} | (
        {"spark_engine": {k: v for k, v in rep["spark_engine"].items() if k != "batches"}} if "spark_engine" in rep else {}),
        indent=2))


def _stream(a) -> None:
    from .streaming import run_stream

    run_stream(a.bootstrap, a.topic, a.lake, a.checkpoint, trigger_seconds=a.trigger, stop_after=a.stop_after,
               report=a.report)


def _produce(a) -> None:
    from .streaming import produce

    produce(a.input, a.bootstrap, a.topic, rate=a.rate)


def _serve(a) -> None:
    import uvicorn

    uvicorn.run("hl7lake.api:app", host=a.host, port=a.port)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="hl7lake")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("simulate", help="generate an HL7 v2 feed with transport faults (jsonl)")
    s.add_argument("--patients", type=int, default=500)
    s.add_argument("--profile", default="moderate", choices=["clean", "jitter", "moderate", "severe"])
    s.add_argument("--seed", type=int, default=7)
    s.add_argument("--out", default="data/feed.jsonl")
    s.set_defaults(fn=_simulate)
    s = sub.add_parser("ingest", help="replay a jsonl feed into the Delta lake in micro-batches")
    s.add_argument("--input", default="data/feed.jsonl")
    s.add_argument("--lake", default="data/lake")
    s.add_argument("--batches", type=int, default=12)
    s.set_defaults(fn=_ingest)
    s = sub.add_parser("bench", help="full benchmark -> reports/bench.json")
    s.add_argument("--patients", type=int, default=3000)
    s.add_argument("--batches", type=int, default=24)
    s.add_argument("--seed", type=int, default=7)
    s.add_argument("--out", default="reports/bench.json")
    s.add_argument("--skip-spark", action="store_true")
    s.set_defaults(fn=_bench)
    s = sub.add_parser("stream", help="Kafka -> Spark Structured Streaming -> Delta")
    s.add_argument("--bootstrap", default="localhost:19092")
    s.add_argument("--topic", default="hl7.adt-oru")
    s.add_argument("--lake", default="data/lake")
    s.add_argument("--checkpoint", default="data/checkpoints/hl7")
    s.add_argument("--trigger", type=int, default=5)
    s.add_argument("--stop-after", type=int, default=0, help="stop after N idle seconds (0 = run forever)")
    s.add_argument("--report", default="reports/stream.json")
    s.set_defaults(fn=_stream)
    s = sub.add_parser("produce", help="publish a jsonl feed to Kafka (key = MSH-10)")
    s.add_argument("--input", default="data/feed.jsonl")
    s.add_argument("--bootstrap", default="localhost:19092")
    s.add_argument("--topic", default="hl7.adt-oru")
    s.add_argument("--rate", type=float, default=0, help="messages/second (0 = as fast as possible)")
    s.set_defaults(fn=_produce)
    s = sub.add_parser("serve", help="FastAPI over the lake")
    s.add_argument("--host", default="0.0.0.0")
    s.add_argument("--port", type=int, default=8000)
    s.set_defaults(fn=_serve)
    a = p.parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
