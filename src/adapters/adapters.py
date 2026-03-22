from __future__ import annotations

import csv
import json
import logging

import polars as pl

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


class BaseAdapter(ABC):
    """Converts a source into a Polars DataFrame."""

    @abstractmethod
    def read(self, source_config: dict[str, Any]) -> pl.DataFrame: ...

    @classmethod
    def for_key(cls, key: str) -> "BaseAdapter":
        registry = {
            "fixed_width": FixedWidthAdapter,
            "xml": XmlAdapter,
            "hl7": Hl7Adapter,
            "fedex": FedExAdapter,
            "dhl": DhlAdapter,
            "jandt": JandTAdapter,
        }
        klass = registry.get(key)
        if not klass:
            raise ValueError(
                f"Unknown adapter '{key}'. Available: {sorted(registry)}")
        return klass()


class FixedWidthAdapter(BaseAdapter):
    """
    Reads fixed-width flat files (mainframe .dat exports).
    Column layout is defined in source_config.schema:
        [{"name": "col", "start": 0, "end": 10, "type": "string"}, ...]
    Supports schema_version for breaking-change detection.
    """

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        path = source_config["path"]
        schema = source_config.get("schema", [])
        encoding = source_config.get("encoding", "utf-8")
        schema_version = source_config.get("schema_version", "1.0.0")

        logger.info(
            f"[FixedWidthAdapter] Reading '{path}' "
            f"schema_version={schema_version} columns={len(schema)}"
        )

        lines = Path(path).read_text(encoding=encoding).splitlines()
        records: list[dict] = []

        for line_no, line in enumerate(lines, 1):
            if not line.strip():
                continue
            record: dict[str, Any] = {}
            for col_def in schema:
                name = col_def["name"]
                start = col_def["start"]
                end = col_def["end"]
                raw = line[start:end].strip() if len(line) >= end else ""
                record[name] = self._cast(raw, col_def.get("type", "string"))
            records.append(record)

        if not records:
            columns = {c["name"]: [] for c in schema}
            return pl.DataFrame(columns)

        return pl.DataFrame(records)

    def _cast(self, value: str, dtype: str) -> Any:
        if not value:
            return None
        try:
            if dtype == "int":
                return int(value)
            if dtype == "float":
                return float(value)
            if dtype == "bool":
                return value.upper() in ("Y", "1", "TRUE", "YES")
        except (ValueError, TypeError):
            return None
        return value


class XmlAdapter(BaseAdapter):
    """
    Reads XML files and flattens a specified record element into rows.
    source_config:
        path: /data/permits.xml
        record_tag: "permit"         # XPath element to treat as one row
        field_map: {"permit_no": "PERMIT_NUMBER", ...}  # optional rename
    """

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        import xml.etree.ElementTree as ET

        path = source_config["path"]
        record_tag = source_config.get("record_tag", "record")
        field_map: dict[str, str] = source_config.get("field_map", {})

        logger.info(f"[XmlAdapter] Parsing '{path}' record_tag='{record_tag}'")

        tree = ET.parse(path)
        root = tree.getroot()

        records = []
        for element in root.iter(record_tag):
            record: dict[str, Any] = {}
            for child in element:
                tag = child.tag
                # Strip namespace if present: {ns}tag → tag
                if "}" in tag:
                    tag = tag.split("}")[1]
                col_name = field_map.get(tag, tag)
                record[col_name] = child.text
            # Also capture attributes
            for attr, val in element.attrib.items():
                col_name = field_map.get(attr, attr)
                record[col_name] = val
            records.append(record)

        if not records:
            return pl.DataFrame()

        # Normalise: ensure all records have same keys
        all_keys = set().union(*[r.keys() for r in records])
        for r in records:
            for k in all_keys:
                r.setdefault(k, None)

        return pl.DataFrame(records)


class Hl7Adapter(BaseAdapter):
    """
    Reads HL7 v2 pipe-delimited messages OR FHIR JSON bundles.
    Auto-detects format from source_config.format or file extension.

    HL7 v2 segments supported: PID (patient), OBX (observation), PV1 (visit).
    FHIR: flattens resource entries to rows.
    """

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        path = source_config.get("path")
        fmt = source_config.get("format", "auto")

        if path:
            content = Path(path).read_text()
            if fmt == "auto":
                fmt = "fhir" if path.endswith(".json") else "hl7v2"
        else:
            # In-memory content (e.g. from HTTP endpoint)
            content = source_config.get("content", "")
            fmt = source_config.get("format", "hl7v2")

        logger.info(f"[Hl7Adapter] Parsing format='{fmt}'")

        if fmt == "fhir":
            return self._parse_fhir(content)
        return self._parse_hl7v2(content)

    def _parse_hl7v2(self, content: str) -> pl.DataFrame:
        """Parse HL7 v2 pipe-delimited message into a flat DataFrame."""
        records = []
        current: dict[str, Any] = {}

        for line in content.splitlines():
            line = line.strip()
            if not line:
                continue
            fields = line.split("|")
            segment = fields[0]

            if segment == "PID":
                if current:
                    records.append(current)
                current = {}
                current["patient_id"] = fields[3] if len(fields) > 3 else None
                current["patient_name"] = fields[5] if len(
                    fields) > 5 else None
                current["dob"] = fields[7] if len(fields) > 7 else None
                current["sex"] = fields[8] if len(fields) > 8 else None

            elif segment == "OBX":
                current["observation_id"] = fields[3] if len(
                    fields) > 3 else None
                current["observation_value"] = fields[5] if len(
                    fields) > 5 else None
                current["units"] = fields[6] if len(fields) > 6 else None

            elif segment == "PV1":
                current["visit_id"] = fields[19] if len(fields) > 19 else None
                current["attending_doctor"] = fields[7] if len(
                    fields) > 7 else None

        if current:
            records.append(current)

        return pl.DataFrame(records) if records else pl.DataFrame()

    def _parse_fhir(self, content: str) -> pl.DataFrame:
        """Parse a FHIR Bundle JSON into a flat DataFrame."""
        bundle = json.loads(content)
        entries = bundle.get("entry", [])
        records = []

        for entry in entries:
            resource = entry.get("resource", {})
            rtype = resource.get("resourceType", "unknown")

            record: dict[str, Any] = {
                "resource_type": rtype, "id": resource.get("id")}

            if rtype == "Patient":
                names = resource.get("name", [])
                if names:
                    record["family_name"] = names[0].get("family")
                    record["given_name"] = " ".join(names[0].get("given", []))
                record["birth_date"] = resource.get("birthDate")
                record["gender"] = resource.get("gender")

            elif rtype == "Claim":
                record["status"] = resource.get("status")
                record["total_value"] = (
                    resource.get("total", {}).get("value")
                )
                record["created"] = resource.get("created")

            elif rtype == "Observation":
                coding = resource.get("code", {}).get("coding", [{}])[0]
                record["code"] = coding.get("code")
                record["display"] = coding.get("display")
                vq = resource.get("valueQuantity", {})
                record["value"] = vq.get("value")
                record["unit"] = vq.get("unit")

            records.append(record)

        return pl.DataFrame(records) if records else pl.DataFrame()


CARRIER_SCHEMA = [
    "tracking_number", "carrier", "status", "origin", "destination",
    "estimated_delivery", "actual_delivery", "weight_kg", "events",
]


class BaseCarrierAdapter(BaseAdapter):
    CARRIER_NAME: str = "unknown"

    def _empty(self) -> pl.DataFrame:
        return pl.DataFrame({col: [] for col in CARRIER_SCHEMA})

    def _normalise(self, records: list[dict]) -> pl.DataFrame:
        # Ensure all columns present
        for r in records:
            for col in CARRIER_SCHEMA:
                r.setdefault(col, None)
        return pl.DataFrame(records)


class FedExAdapter(BaseCarrierAdapter):
    """
    Normalises FedEx tracking API JSON response.
    Expected source_config: { path: "fedex_shipments.json" }
    """
    CARRIER_NAME = "FedEx"

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        data = json.loads(Path(source_config["path"]).read_text())
        shipments = data.get("TrackPackagesResponse",
                             {}).get("packageList", [])
        records = []
        for s in shipments:
            records.append({
                "tracking_number":   s.get("trackingNumber"),
                "carrier":           "FedEx",
                "status":            s.get("keyStatus"),
                "origin":            s.get("originLocation"),
                "destination":       s.get("destinationLocation"),
                "estimated_delivery": s.get("standardTransitTimeGuarantee"),
                "actual_delivery":   s.get("deliveryDate"),
                "weight_kg":         self._lbs_to_kg(s.get("totalWeight")),
                "events":            json.dumps(s.get("scanEventList", [])),
            })
        return self._normalise(records) if records else self._empty()

    def _lbs_to_kg(self, lbs: Any) -> float | None:
        try:
            return round(float(lbs) * 0.453592, 3)
        except (TypeError, ValueError):
            return None


class DhlAdapter(BaseCarrierAdapter):
    """Normalises DHL tracking API JSON response."""
    CARRIER_NAME = "DHL"

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        data = json.loads(Path(source_config["path"]).read_text())
        shipments = data.get("shipments", [])
        records = []
        for s in shipments:
            events = s.get("events", [])
            status = events[0].get(
                "description") if events else s.get("status")
            records.append({
                "tracking_number":   s.get("id"),
                "carrier":           "DHL",
                "status":            status,
                "origin":            s.get("origin", {}).get("address", {}).get("addressLocality"),
                "destination":       s.get("destination", {}).get("address", {}).get("addressLocality"),
                "estimated_delivery": s.get("estimatedTimeOfDelivery"),
                "actual_delivery":   s.get("proofOfDelivery", {}).get("timestamp"),
                "weight_kg":         s.get("totalWeight"),
                "events":            json.dumps(events),
            })
        return self._normalise(records) if records else self._empty()


class JandTAdapter(BaseCarrierAdapter):
    """Normalises J&T Express (Philippines/SEA) CSV response."""
    CARRIER_NAME = "J&T"

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        path = source_config["path"]
        records = []
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                records.append({
                    "tracking_number":   row.get("WaybillNo"),
                    "carrier":           "J&T",
                    "status":            row.get("Status"),
                    "origin":            row.get("OriginCity"),
                    "destination":       row.get("DestCity"),
                    "estimated_delivery": row.get("EDD"),
                    "actual_delivery":   row.get("DeliveryDate") or None,
                    "weight_kg":         self._safe_float(row.get("WeightKg")),
                    "events":            json.dumps([row.get("Remark", "")]),
                })
        return self._normalise(records) if records else self._empty()

    def _safe_float(self, val: Any) -> float | None:
        try:
            return float(val)
        except (TypeError, ValueError):
            return None
