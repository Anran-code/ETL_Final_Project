"""Check the frozen ETL handoff before interpreting it as Spark data."""
import hashlib
import json
import math
import re
from datetime import date, datetime
from pathlib import Path

from pyspark.sql import types as T


CONTRACT_PATH = Path(__file__).resolve().parents[1] / "contracts" / "entities.json"
JSON_TYPES = {"string": (str,), "integer": (int,), "number": (int, float), "boolean": (bool,)}
SPARK_TYPES = {"string": T.StringType(), "integer": T.LongType(),
               "number": T.DoubleType(), "boolean": T.BooleanType()}
TIMESTAMPS = {"first_seen_at", "fetched_at", "reviewed_at", "occurred_at", "started_at", "finished_at"}


def check_snapshot_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", value):
        raise ValueError("Invalid snapshot_id")
    return value


def entity_schema(definition):
    fields = []
    for name, spec in definition["fields"].items():
        data_type = SPARK_TYPES[spec.split("|")[0]]
        if name in TIMESTAMPS:
            data_type = T.TimestampType()
        elif name == "release_date":
            data_type = T.DateType()
        fields.append(T.StructField(name, data_type, spec.endswith("|null")))
    return T.StructType(fields)


def verify_input(path, info, definition):
    """Hash and validate one UTF-8 record at a time, retaining no entity rows."""
    fields = definition["fields"]
    types = {key: JSON_TYPES[spec.split("|")[0]] for key, spec in fields.items()}
    nullable = {key for key, spec in fields.items() if spec.endswith("|null")}
    digest = hashlib.sha256()
    count = 0
    with path.open("rb") as stream:
        for count, raw in enumerate(stream, 1):
            digest.update(raw)
            row = json.loads(raw.decode("utf-8"))
            if not isinstance(row, dict) or row.keys() != fields.keys():
                raise ValueError(f"{path.name} row {count}: fields differ from contract")
            for name, value in row.items():
                if value is None and name in nullable:
                    continue
                # bool is a subclass of int; JSON booleans and numbers are separate.
                if type(value) not in types[name]:
                    raise ValueError(f"{path.name} row {count}: invalid type for {name}")
                if name in TIMESTAMPS:
                    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                    if parsed.utcoffset() is None:
                        raise ValueError(f"{path.name} row {count}: {name} needs a UTC offset")
                elif name == "release_date":
                    date.fromisoformat(value)
                elif isinstance(value, float) and not math.isfinite(value):
                    raise ValueError(f"{path.name} row {count}: nonfinite {name}")
    if count != info["rows"] or digest.hexdigest() != info["sha256"]:
        raise ValueError(f"{path.name}: source hash or row count mismatch")


def inspect_source(root, *, expected_manifest=None):
    raw_manifest = (root / "manifest.json").read_bytes()
    manifest_hash = hashlib.sha256(raw_manifest).hexdigest()
    if expected_manifest is not None:
        expected_hash = hashlib.sha256(Path(expected_manifest).read_bytes()).hexdigest()
        if manifest_hash != expected_hash:
            raise ValueError(f"Source manifest SHA-256 mismatch: expected {expected_hash}, got {manifest_hash}")
    manifest = json.loads(raw_manifest)
    check_snapshot_id(manifest["snapshot_id"])
    contract = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
    definitions = contract["entities"]
    if manifest["schema_version"] != contract["schema_version"]:
        raise ValueError("Unsupported source schema version")
    if manifest["files"].keys() != definitions.keys():
        raise ValueError("Manifest entity list differs from contract")
    for name, definition in definitions.items():
        info = manifest["files"][name]
        if info["path"] != f"{name}.jsonl" or manifest["counts"].get(name, 0) != info["rows"]:
            raise ValueError(f"{name}: inconsistent source manifest")
        verify_input(root / info["path"], info, definition)
    return manifest, manifest_hash, definitions
