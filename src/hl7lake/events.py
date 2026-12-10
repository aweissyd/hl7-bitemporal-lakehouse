"""HL7 v2 message -> flat clinical facts.

One message can carry several facts (an A40 asserts the survivor's demographics *and* a merge;
an ORU carries one result per OBX), so every fact gets ``event_id = <MSH-10>:<n>``. That id is
the idempotency key used all the way down the lake: redelivered messages produce the same ids.
"""

from __future__ import annotations

from typing import Any

from .hl7.parser import HL7ParseError, Message, parse, parse_ts

EVENT_COLUMNS: dict[str, str] = {
    "event_id": "string", "msg_id": "string", "kind": "string", "trigger": "string",
    "event_ts": "bigint", "msg_ts": "bigint", "src_mrn": "string", "other_mrn": "string",
    "family": "string", "given": "string", "dob": "string", "sex": "string", "zip": "string",
    "visit_id": "string", "enc_status": "string", "location": "string",
    "order_id": "string", "loinc": "string", "value": "string", "units": "string",
    "result_status": "string", "obs_ts": "bigint",
}
EVENT_SCHEMA_DDL = ", ".join(f"{c} {t}" for c, t in EVENT_COLUMNS.items())

ENCOUNTER_STATUS = {"A01": "in-progress", "A02": "in-progress", "A03": "finished"}
DEMOGRAPHIC_TRIGGERS = {"A01", "A04", "A08", "A40"}


def _blank() -> dict[str, Any]:
    return dict.fromkeys(EVENT_COLUMNS)


def _demographics(seg) -> dict[str, str | None]:
    vals = {
        "family": seg.get(5, 1), "given": seg.get(5, 2), "dob": seg.get(7),
        "sex": seg.get(8), "zip": seg.get(11, 5),
    }
    return {k: (v or None) for k, v in vals.items()}


def to_events(msg: Message) -> list[dict[str, Any]]:
    mtype, trigger = msg.message_type
    msg_id = msg.control_id
    if not msg_id:
        raise HL7ParseError("MSH-10 message control id is required (it is the idempotency key)")
    msg_ts = parse_ts(msg.msh.get(7))
    evn = msg.first("EVN")
    event_ts = parse_ts(evn.get(2)) if evn and evn.get(2) else msg_ts
    out: list[dict[str, Any]] = []

    def emit(kind: str, **vals: Any) -> None:
        row = _blank()
        row.update(event_id=f"{msg_id}:{len(out)}", msg_id=msg_id, kind=kind, trigger=trigger,
                   event_ts=event_ts, msg_ts=msg_ts, **vals)
        out.append(row)

    pids = msg.all("PID")
    if not pids:
        raise HL7ParseError(f"{mtype}^{trigger} without PID")
    mrn = pids[0].get(3, 1)

    if mtype == "ADT":
        if trigger in DEMOGRAPHIC_TRIGGERS:
            emit("demo", src_mrn=mrn, **_demographics(pids[0]))
        if trigger in ENCOUNTER_STATUS:
            pv = msg.first("PV1")
            if pv is None or not pv.get(19):
                raise HL7ParseError(f"ADT^{trigger} needs PV1-19 visit number")
            emit("enc", src_mrn=mrn, visit_id=pv.get(19), enc_status=ENCOUNTER_STATUS[trigger],
                 location=pv.get(3, 1) or None)
        if trigger == "A40":
            mrg = msg.first("MRG")
            if mrg is None or not mrg.get(1, 1):
                raise HL7ParseError("ADT^A40 needs MRG-1 prior patient identifier")
            emit("merge", src_mrn=mrn, other_mrn=mrg.get(1, 1))
        if trigger == "A37":
            if len(pids) < 2:
                raise HL7ParseError("ADT^A37 needs two PID segments")
            emit("unlink", src_mrn=mrn, other_mrn=pids[1].get(3, 1))
    elif mtype == "ORU" and trigger == "R01":
        order_id = None
        for seg in msg.segments:
            if seg.id == "OBR":
                order_id = seg.get(3, 1)
            elif seg.id == "OBX":
                if not order_id:
                    raise HL7ParseError("OBX before any OBR")
                obs_ts = parse_ts(seg.get(14)) or event_ts
                emit("lab", src_mrn=mrn, order_id=order_id, loinc=seg.get(3, 1), value=seg.get(5),
                     units=seg.get(6, 1) or None, result_status=seg.get(11) or "F", obs_ts=obs_ts)
    return out


def parse_events(raw: str) -> list[dict[str, Any]]:
    return to_events(parse(raw))
