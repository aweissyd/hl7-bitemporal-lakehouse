"""FastAPI over the lake.

Reads Delta with delta-rs (``deltalake``), so serving needs no JVM. Silver is cached per Delta
table version: a new commit from the Spark writer invalidates it on the next request.

* ``POST /hl7``                 accept one ER7 message, answer with an HL7 ACK (AA / AE)
* ``GET  /patients/{mrn}``      Gold record; ``valid_at`` / ``tx_at`` make it an as-of query
* ``GET  /patients/{mrn}/history``  every stored version with valid and transaction time
* ``GET  /patients/{mrn}/fhir`` FHIR R4 Bundle for the same record
"""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any

import pandas as pd
from fastapi import FastAPI, HTTPException, Query, Request, Response

from .events import parse_events
from .fhir import to_bundle
from .hl7 import builder as b
from .hl7.parser import HL7ParseError
from .lake.gold import Silver, build_view, patient_record

LAKE = Path(os.environ.get("HL7LAKE_LAKE", "data/lake"))
LANDING = Path(os.environ.get("HL7LAKE_LANDING", "data/landing/inbound.jsonl"))
KAFKA = os.environ.get("HL7LAKE_KAFKA_BOOTSTRAP")
TOPIC = os.environ.get("HL7LAKE_TOPIC", "hl7.adt-oru")
HL7_MEDIA = "x-application/hl7-v2+er7"

app = FastAPI(title="hl7lake", version="0.1.0")
_lock = threading.Lock()
_cache: dict[str, Any] = {"key": None, "silver": None}
_producer = None


def _ts(value: str | None) -> int | None:
    """Accept epoch seconds or ISO-8601."""
    if value in (None, ""):
        return None
    if value.lstrip("-").isdigit():
        return int(value)
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(422, f"bad timestamp {value!r}: use epoch seconds or ISO-8601") from exc
    return int((dt if dt.tzinfo else dt.replace(tzinfo=UTC)).timestamp())


def _read(name: str) -> tuple[int, pd.DataFrame]:
    from deltalake import DeltaTable

    dt = DeltaTable(str(LAKE / name))
    df = dt.to_pandas()
    for c in ("valid_to", "tx_to"):
        if c in df:
            df[c] = df[c].astype("Int64")
    return dt.version(), df


def silver() -> Silver:
    names = ("silver_demographics", "silver_encounters", "silver_labs", "silver_identity")
    if not all((LAKE / n / "_delta_log").exists() for n in names):
        raise HTTPException(503, f"lake not initialised at {LAKE}")
    from deltalake import DeltaTable

    key = tuple(DeltaTable(str(LAKE / n)).version() for n in names)
    with _lock:
        if _cache["key"] != key:
            frames = [_read(n)[1] for n in names]
            _cache.update(key=key, silver=Silver(*frames))
        return _cache["silver"]


@app.get("/healthz")
def healthz() -> dict[str, Any]:
    return {"status": "ok", "lake": str(LAKE), "lake_ready": (LAKE / "silver_identity" / "_delta_log").exists()}


@app.post("/hl7")
async def ingest(request: Request) -> Response:
    raw = (await request.body()).decode("utf-8", errors="replace")
    now = int(time.time())
    try:
        facts = parse_events(raw)
        msg_id = facts[0]["msg_id"] if facts else ""
    except HL7ParseError as exc:
        return Response(b.ack("UNKNOWN", "AE", str(exc), ts=now), status_code=400, media_type=HL7_MEDIA)
    record = {"msg_id": msg_id, "arrival_ts": now, "raw": raw}
    if KAFKA:
        global _producer
        if _producer is None:
            from confluent_kafka import Producer

            _producer = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True, "acks": "all"})
        _producer.produce(TOPIC, key=msg_id, value=raw)
        _producer.flush(5)
    else:
        LANDING.parent.mkdir(parents=True, exist_ok=True)
        with LANDING.open("a") as fh:
            fh.write(json.dumps(record) + "\n")
    # AA = durably accepted into the landing zone / topic; the lake applies it on the next batch
    return Response(b.ack(msg_id, "AA", f"{len(facts)} facts", ts=now), media_type=HL7_MEDIA)


@app.get("/patients/{mrn}")
def patient(mrn: str, valid_at: Annotated[str | None, Query()] = None,
            tx_at: Annotated[str | None, Query()] = None) -> dict[str, Any]:
    view = build_view(silver(), valid_at=_ts(valid_at), tx_at=_ts(tx_at))
    rec = patient_record(view, mrn)
    if rec is None:
        raise HTTPException(404, f"no patient {mrn} as of the requested times")
    return {"as_of": {"valid_at": _ts(valid_at), "tx_at": _ts(tx_at)}, **rec}


@app.get("/patients/{mrn}/history")
def history(mrn: str) -> dict[str, Any]:
    s = silver()
    rec = patient_record(build_view(s), mrn)
    cluster = [mrn] if rec is None else [rec["mrn"], *rec["merged_from"]]
    demo = s.demographics[s.demographics["src_mrn"].isin(cluster)].sort_values(["valid_from", "tx_from"])
    if demo.empty:
        raise HTTPException(404, f"no patient {mrn}")
    cols = ["src_mrn", "valid_from", "valid_to", "tx_from", "tx_to", "family", "given", "dob", "sex", "zip", "source_event"]
    rows = demo[cols].astype(object).where(demo[cols].notna(), None).to_dict("records")
    ident = s.identity
    facts = ident[ident["src_mrn"].isin(cluster) | ident["other_mrn"].isin(cluster)].sort_values("event_ts")
    return {"mrn": mrn, "versions": rows, "identity_facts": facts.to_dict("records")}


@app.get("/patients/{mrn}/fhir")
def fhir(mrn: str, valid_at: Annotated[str | None, Query()] = None,
         tx_at: Annotated[str | None, Query()] = None) -> dict[str, Any]:
    rec = patient_record(build_view(silver(), valid_at=_ts(valid_at), tx_at=_ts(tx_at)), mrn)
    if rec is None:
        raise HTTPException(404, f"no patient {mrn}")
    return to_bundle(rec)
