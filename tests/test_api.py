import importlib

import pytest
from fastapi.testclient import TestClient

from hl7lake.hl7 import builder as b
from hl7lake.hl7.parser import parse
from hl7lake.lake.memory import MemoryLake

T = 1767225600
D = {"family": "Kim", "given": "Ava", "dob": "19800102", "sex": "F", "zip": "11111"}


def adt(trigger, ts, mrn, demo, mid, *extra):
    return mid, b.message(b.msh(ts, "ADT", trigger, mid), b.evn(trigger, ts), b.pid(mrn, demo), *extra)


@pytest.fixture()
def client(tmp_path, monkeypatch):
    lake = MemoryLake()
    lake.ingest([adt("A04", T, "S", D, "s1"), adt("A04", T + 20, "DUP", {**D, "given": "Avy"}, "d1")], tx_ts=T + 100)
    lake.ingest([adt("A01", T + 30, "DUP", D, "a1", b.pv1("V1", "ICU")),
                 adt("A40", T + 60, "S", D, "mg", b.mrg("DUP"))], tx_ts=T + 200)
    lake.write_delta(str(tmp_path / "lake"))
    monkeypatch.setenv("HL7LAKE_LAKE", str(tmp_path / "lake"))
    monkeypatch.setenv("HL7LAKE_LANDING", str(tmp_path / "landing.jsonl"))
    monkeypatch.delenv("HL7LAKE_KAFKA_BOOTSTRAP", raising=False)
    import hl7lake.api as api

    importlib.reload(api)
    return TestClient(api.app), tmp_path


def test_current_record_resolves_merge(client):
    c, _ = client
    body = c.get("/patients/S").json()
    assert body["merged_from"] == ["DUP"] and body["demographics"]["given"] == "Ava"
    assert body["encounters"]["V1"]["patient"] == "S"
    assert c.get("/patients/DUP").json()["mrn"] == "S"  # retired MRN redirects


def test_as_of_transaction_time_shows_what_was_known(client):
    c, _ = client
    assert c.get("/patients/DUP", params={"tx_at": T + 150}).json()["mrn"] == "DUP"
    iso = "2026-01-01T00:02:30Z"  # == T + 150
    assert c.get("/patients/DUP", params={"tx_at": iso}).json()["mrn"] == "DUP"
    assert c.get("/patients/S", params={"tx_at": "not-a-time"}).status_code == 422


def test_history_and_fhir(client):
    c, _ = client
    h = c.get("/patients/S/history").json()
    assert {v["src_mrn"] for v in h["versions"]} == {"S", "DUP"}
    assert [f["kind"] for f in h["identity_facts"]] == ["merge"]
    bundle = c.get("/patients/S/fhir").json()
    pat = bundle["entry"][0]["resource"]
    assert pat["birthDate"] == "1980-01-02" and pat["link"][0]["type"] == "replaces"
    assert {e["resource"]["resourceType"] for e in bundle["entry"]} == {"Patient", "Encounter"}


def test_ingest_acks(client):
    c, tmp = client
    _, raw = adt("A08", T, "S", {"zip": "99999"}, "new1")
    ok = c.post("/hl7", content=raw)
    assert ok.status_code == 200 and parse(ok.text).first("MSA").get(1) == "AA"
    assert "new1" in (tmp / "landing.jsonl").read_text()
    bad = c.post("/hl7", content="PID|1||X")
    assert bad.status_code == 400 and parse(bad.text).first("MSA").get(1) == "AE"


def test_unknown_patient_404(client):
    c, _ = client
    assert c.get("/patients/NOPE").status_code == 404
