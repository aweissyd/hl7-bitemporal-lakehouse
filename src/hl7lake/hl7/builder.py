"""Build HL7 v2.5.1 messages. Values are escaped here, so callers pass plain text."""

from __future__ import annotations

from collections.abc import Sequence

from .parser import DEFAULT_ENCODING, Encoding, escape, format_ts

Value = str | Sequence[str] | None


def _field(value: Value, enc: Encoding) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return escape(value, enc)
    return enc.component.join(escape(v or "", enc) for v in value).rstrip(enc.component)


def segment(seg_id: str, *values: Value, enc: Encoding = DEFAULT_ENCODING) -> str:
    return enc.field.join([seg_id, *(_field(v, enc) for v in values)]).rstrip(enc.field)


def msh(ts: int, mtype: str, trigger: str, control_id: str, sender: str = "EPIC", facility: str = "MAINHOSP",
        enc: Encoding = DEFAULT_ENCODING) -> str:
    # MSH-1 is the separator itself and MSH-2 the raw encoding characters: neither may be escaped.
    rest = [sender, facility, "LAKE", "DATAPLAT", format_ts(ts), "", (mtype, trigger, f"{mtype}_{trigger}"),
            control_id, "P", "2.5.1"]
    return enc.field.join(["MSH", enc.msh2, *(_field(v, enc) for v in rest)])


def evn(trigger: str, ts: int) -> str:
    return segment("EVN", trigger, format_ts(ts))


def pid(mrn: str, demo: dict, set_id: str = "1") -> str:
    return segment(
        "PID", set_id, "", (mrn, "", "", "MAINHOSP", "MR"), "",
        (demo.get("family") or "", demo.get("given") or ""), "", demo.get("dob") or "", demo.get("sex") or "",
        "", "", ("", "", "", "", demo.get("zip") or ""),
    )


def pv1(visit_id: str, location: str, patient_class: str = "I") -> str:
    return segment("PV1", "1", patient_class, (location,), *[""] * 15, visit_id)


def mrg(prior_mrn: str) -> str:
    return segment("MRG", (prior_mrn, "", "", "MAINHOSP", "MR"))


def obr(set_id: int, order_id: str, test: tuple[str, str], ts: int) -> str:
    return segment("OBR", str(set_id), "", (order_id, "LAB"), (test[0], test[1], "LN"), "", "", format_ts(ts))


def obx(set_id: int, loinc: str, name: str, value: str, units: str, status: str, obs_ts: int) -> str:
    return segment("OBX", str(set_id), "NM", (loinc, name, "LN"), "", value, (units,), "", "", "", "", status,
                   "", "", format_ts(obs_ts))


def message(*segments: str) -> str:
    return "\r".join(segments)


def ack(control_id: str, code: str = "AA", text: str = "", ts: int = 0) -> str:
    """MSA acknowledgement for an inbound message (AA accept, AE error, AR reject)."""
    return message(msh(ts, "ACK", "", f"ACK{control_id}"), segment("MSA", code, control_id, text))
