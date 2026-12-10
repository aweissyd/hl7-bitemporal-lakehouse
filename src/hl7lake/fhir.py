"""Gold patient record -> FHIR R4 searchset Bundle (Patient, Encounter, Observation)."""

from __future__ import annotations

from datetime import date
from typing import Any

ENC_STATUS = {"in-progress": "in-progress", "finished": "finished"}
OBS_STATUS = {"F": "final", "C": "corrected", "P": "preliminary"}


def _birth(dob: str | None) -> str | None:
    if not dob or len(dob) != 8:
        return None
    try:
        return date(int(dob[:4]), int(dob[4:6]), int(dob[6:])).isoformat()
    except ValueError:
        return None


def to_bundle(record: dict[str, Any]) -> dict[str, Any]:
    mrn, d = record["mrn"], record["demographics"]
    patient: dict[str, Any] = {
        "resourceType": "Patient", "id": mrn,
        "identifier": [{"system": "urn:mainhosp:mrn", "value": mrn}],
        "name": [{"family": d.get("family"), "given": [d["given"]] if d.get("given") else []}],
        "gender": {"M": "male", "F": "female"}.get(d.get("sex") or "", "unknown"),
        "address": [{"postalCode": d["zip"]}] if d.get("zip") else [],
    }
    if (birth := _birth(d.get("dob"))) is not None:
        patient["birthDate"] = birth
    # retired MRNs stay resolvable: the survivor "replaces" them (FHIR Patient.link)
    patient["link"] = [{"other": {"identifier": {"system": "urn:mainhosp:mrn", "value": old}}, "type": "replaces"}
                       for old in record.get("merged_from", [])]
    entries: list[dict[str, Any]] = [{"resource": patient}]
    for visit, e in sorted(record["encounters"].items()):
        entries.append({"resource": {
            "resourceType": "Encounter", "id": visit, "status": ENC_STATUS.get(e["status"], "unknown"),
            "class": {"system": "http://terminology.hl7.org/CodeSystem/v3-ActCode", "code": "IMP"},
            "subject": {"reference": f"Patient/{mrn}"},
            "location": [{"location": {"display": e["location"]}}] if e.get("location") else [],
        }})
    for key, lab in sorted(record["labs"].items()):
        order, loinc = key.split("|")
        entries.append({"resource": {
            "resourceType": "Observation", "id": f"{order}-{loinc}",
            "status": OBS_STATUS.get(lab.get("status") or "F", "final"),
            "code": {"coding": [{"system": "http://loinc.org", "code": loinc}]},
            "subject": {"reference": f"Patient/{mrn}"},
            "valueString": lab.get("value"),
            "basedOn": [{"identifier": {"value": order}}],
        }})
    return {"resourceType": "Bundle", "type": "searchset", "total": len(entries), "entry": entries}
