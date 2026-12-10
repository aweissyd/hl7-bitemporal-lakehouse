import pytest

from hl7lake.events import parse_events
from hl7lake.hl7 import builder as b
from hl7lake.hl7.parser import HL7ParseError, escape, parse, parse_ts, unescape

DEMO = {"family": "O'Brien", "given": "Ava", "dob": "19800102", "sex": "F", "zip": "30301"}


@pytest.mark.parametrize("text", ["a|b", "x^y&z~w", "back\\slash", "plain", "mix|^~\\&"])
def test_escape_roundtrip(text):
    assert unescape(escape(text)) == text


def test_hex_and_linebreak_escapes():
    assert unescape("A\\X0D\\B") == "A\rB"
    assert unescape("line1\\.br\\line2") == "line1\nline2"
    assert unescape("keep \\Z99\\ vendor") == "keep \\Z99\\ vendor"  # unknown escapes are preserved


def test_msh_numbering_and_custom_encoding():
    raw = "MSH#$%*@#APP#FAC#LAKE#DP#20260105101500##ADT$A08#C123#P#2.5.1\rPID#1##MRN9$$$H$MR##DOE$JANE"
    msg = parse(raw)
    assert msg.msh.get(1) == "#" and msg.msh.get(2) == "$%*@"
    assert msg.message_type == ("ADT", "A08") and msg.control_id == "C123"
    assert msg.first("PID").get(5, 2) == "JANE"


def test_lf_and_mllp_framing_are_tolerated():
    raw = b.message(b.msh(1767225600, "ADT", "A04", "M1"), b.evn("A04", 1767225600), b.pid("MRN1", DEMO))
    framed = "\x0b" + raw.replace("\r", "\n") + "\x1c\r"
    assert parse_events(framed) == parse_events(raw)


def test_parse_ts_variants():
    assert parse_ts("20260101") == 1767225600
    assert parse_ts("202601010130") == 1767231000
    assert parse_ts("20260101013000.123") == 1767231000
    assert parse_ts("20260101063000+0500") == 1767231000
    with pytest.raises(HL7ParseError):
        parse_ts("2026010")


def test_a40_yields_demographics_and_merge():
    raw = b.message(b.msh(1767225600, "ADT", "A40", "M2"), b.evn("A40", 1767225600), b.pid("S1", DEMO), b.mrg("D1"))
    kinds = [(e["kind"], e["src_mrn"], e["other_mrn"]) for e in parse_events(raw)]
    assert kinds == [("demo", "S1", None), ("merge", "S1", "D1")]


def test_oru_one_fact_per_obx_with_stable_ids():
    ts = 1767225600
    raw = b.message(b.msh(ts, "ORU", "R01", "L9"), b.pid("P1", DEMO), b.obr(1, "ORD1", ("24323-8", "Panel"), ts),
                    b.obx(1, "2345-7", "Glucose", "101.0", "mg/dL", "F", ts),
                    b.obx(2, "718-7", "Hgb", "13.1", "g/dL", "F", ts))
    facts = parse_events(raw)
    assert [f["event_id"] for f in facts] == ["L9:0", "L9:1"]
    assert {f["loinc"]: f["value"] for f in facts} == {"2345-7": "101.0", "718-7": "13.1"}
    assert parse_events(raw) == facts  # redelivery produces identical idempotency keys


@pytest.mark.parametrize("raw, match", [
    ("PID|1", "MSH"),
    ("MSH|^~\\&|A|B|C|D|20260101||ADT^A04^ADT_A04||P|2.5.1\rPID|1||X", "control id"),
    ("MSH|^~\\&|A|B|C|D|20260101||ADT^A01^ADT_A01|9|P|2.5.1\rPID|1||X\rPV1|1|I|ED", "PV1-19"),
])
def test_bad_messages_are_rejected(raw, match):
    with pytest.raises(HL7ParseError, match=match):
        parse_events(raw)


def test_ack():
    ack = parse(b.ack("M7", "AE", "bad PID"))
    assert ack.first("MSA").get(1) == "AE" and ack.first("MSA").get(2) == "M7"
