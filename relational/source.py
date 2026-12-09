"""Streaming, dependency-free validation of the v1.1 JSONL handoff."""
import hashlib
import json
import math
import re
from datetime import datetime
from pathlib import Path

from relational.runtime import check_snapshot_id
from contracts.dates import calendar_date

CONTRACT_PATH = Path(__file__).resolve().parents[1] / "contracts/entities.json"
TIMESTAMPS = {"first_seen_at", "fetched_at", "reviewed_at", "occurred_at", "started_at", "finished_at"}
TYPES = {"string": (str,), "integer": (int,), "number": (int, float), "boolean": (bool,)}


def validate_row(row, definition):
    fields = definition["fields"]
    if not isinstance(row, dict) or row.keys() != fields.keys():
        raise ValueError("Fields differ from contract")
    for key, spec in fields.items():
        value = row[key]
        if value is None and spec.endswith("|null"):
            continue
        if type(value) not in TYPES[spec.split("|")[0]]:
            raise ValueError(f"Invalid type for {key}")
        if key in definition["primary_key"] and isinstance(value, str) and not value:
            raise ValueError(f"Empty primary key {key}")
        if key in TIMESTAMPS:
            if datetime.fromisoformat(value.replace("Z", "+00:00")).utcoffset() is None:
                raise ValueError(f"{key} requires a UTC offset")
        elif key == "release_date":
            calendar_date(value)
        elif isinstance(value, float) and not math.isfinite(value):
            raise ValueError(f"Nonfinite {key}")


def inspect_manifest(source):
    raw = (Path(source) / "manifest.json").read_bytes()
    manifest = json.loads(raw)
    contract = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
    definitions = contract["entities"]
    try:
        check_snapshot_id(manifest["snapshot_id"])
        for key in ("batch_id", "rule_version"):
            if not isinstance(manifest[key], str) or not manifest[key]:
                raise ValueError("Invalid manifest identity")
        if not isinstance(manifest["final_status_counts"], dict):
            raise ValueError("Invalid status counts")
        if manifest["schema_version"] != contract["schema_version"]:
            raise ValueError("Unsupported schema version")
        if manifest["files"].keys() != definitions.keys():
            raise ValueError("Manifest entity list differs from contract")
        if not isinstance(manifest["counts"], dict):
            raise ValueError("Invalid manifest counts")
        for name in definitions:
            info = manifest["files"][name]
            if (info["path"] != f"{name}.jsonl" or type(info["rows"]) is not int or info["rows"] < 0
                    or type(manifest["counts"].get(name, 0)) is not int or manifest["counts"].get(name, 0) != info["rows"]
                    or not isinstance(info["sha256"], str) or not re.fullmatch(r"[a-f0-9]{64}", info["sha256"])):
                raise ValueError(f"{name}: inconsistent manifest")
    except (KeyError, TypeError, AttributeError):
        raise ValueError("Malformed source manifest") from None
    return manifest, hashlib.sha256(raw).hexdigest(), definitions
