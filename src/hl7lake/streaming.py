"""Kafka -> Spark Structured Streaming -> bitemporal Delta, plus a feed producer.

Exactly-once into silver comes from two independent mechanisms: the streaming checkpoint
(offsets commit only after ``foreachBatch`` returns) and the MSH-10 idempotency of the writer.
A replayed micro-batch after a crash therefore re-applies nothing, which the redelivery test
covers at the writer level.
"""

from __future__ import annotations

import json
import statistics
import time
from pathlib import Path


def produce(input_path: str, bootstrap: str, topic: str, rate: float = 0) -> int:
    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all", "linger.ms": 5})
    n = 0
    t0 = time.perf_counter()
    with open(input_path) as fh:
        for line in fh:
            if not line.strip():
                continue
            rec = json.loads(line)
            p.produce(topic, key=rec["msg_id"], value=rec["raw"])
            n += 1
            if n % 1000 == 0:
                p.poll(0)
            if rate:
                ahead = n / rate - (time.perf_counter() - t0)
                if ahead > 0:
                    time.sleep(ahead)
    p.flush(30)
    print(f"produced {n} messages to {topic} in {time.perf_counter() - t0:.1f}s")
    return n


def run_stream(bootstrap: str, topic: str, lake_path: str, checkpoint: str, trigger_seconds: int = 5,
               stop_after: int = 0, report: str | None = None) -> None:
    from pyspark.sql import functions as F

    from .lake.spark_lake import DeltaLake
    from .lake.spark_session import get_spark

    spark = get_spark("hl7lake-stream", kafka=True)
    lake = DeltaLake(spark, lake_path)
    stats: list[dict] = []

    def apply(batch_df, batch_id: int) -> None:
        # Spark scans a failed batch's exception message with a regex (to tell a stop request
        # from a real failure); a Py4J error embedding a full query plan overflows that regex
        # and hides the real cause. Fail with a short, readable message instead.
        try:
            _apply(batch_df, batch_id)
        except Exception as exc:  # noqa: BLE001
            import traceback

            msg = "".join(traceback.format_exception_only(type(exc), exc))
            java = getattr(exc, "java_exception", None)
            while java is not None:  # walk the JVM cause chain: the useful line is usually the root
                msg += f"\n  caused by: {java.toString()[:400]}"
                java = java.getCause()
            msg = msg[:3000]
            print(f"[batch {batch_id}] FAILED: {msg}", flush=True)
            raise RuntimeError(f"hl7lake batch {batch_id} failed: {type(exc).__name__}") from None

    def _apply(batch_df, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        oldest_produce = batch_df.agg(F.min("kafka_ts")).first()[0]
        tx_ts = int(time.time())
        res = lake.ingest_df(batch_df.select("msg_id", "raw"), tx_ts)
        visible = time.time()
        stats.append({"batch_id": batch_id, "messages": res.received, "new": res.new_messages,
                      "redeliveries": res.redeliveries, "facts": res.facts, "apply_s": round(res.seconds, 2),
                      "e2e_latency_s_max": round(visible - oldest_produce.timestamp(), 2)})
        print(f"[batch {batch_id}] {res.received} msgs ({res.redeliveries} redelivered) -> {res.facts} facts, "
              f"closed={res.closed} opened={res.opened}, apply {res.seconds:.1f}s, "
              f"oldest message visible after {visible - oldest_produce.timestamp():.1f}s")

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", bootstrap)
              .option("subscribe", topic)
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 4000)
              .load()
              .select(F.col("key").cast("string").alias("msg_id"), F.col("value").cast("string").alias("raw"),
                      F.col("timestamp").alias("kafka_ts")))
    query = (stream.writeStream.foreachBatch(apply).option("checkpointLocation", checkpoint)
             .trigger(processingTime=f"{trigger_seconds} seconds").start())
    idle_since = time.time()
    seen = 0
    while query.isActive:
        time.sleep(2)
        status = query.status
        busy = status.get("isTriggerActive") or status.get("isDataAvailable")
        if len(stats) != seen or busy:
            # never stop mid-batch: stopping interrupts the running MERGE (InterruptedException),
            # and the first batch (JVM warm-up + table creation) is slower than any sane idle window
            seen, idle_since = len(stats), time.time()
        if stop_after and time.time() - idle_since > stop_after:
            query.stop()
    if report and stats:
        lat = [s["e2e_latency_s_max"] for s in stats]
        summary = {"batches": len(stats), "messages": sum(s["messages"] for s in stats),
                   "facts": sum(s["facts"] for s in stats),
                   "redeliveries_dropped": sum(s["redeliveries"] for s in stats),
                   "apply_s_p50": statistics.median(s["apply_s"] for s in stats),
                   "e2e_latency_s_p50": statistics.median(lat), "e2e_latency_s_max": max(lat),
                   "trigger_seconds": trigger_seconds, "batches_detail": stats}
        Path(report).parent.mkdir(parents=True, exist_ok=True)
        Path(report).write_text(json.dumps(summary, indent=2))
        print(json.dumps({k: v for k, v in summary.items() if k != "batches_detail"}, indent=2))
    spark.stop()
