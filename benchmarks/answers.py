"""Read independent answers and bind their exact bytes to a warehouse snapshot."""
import hashlib
import json
import re
from pathlib import Path

from contracts.queries import QUERIES, validate_params


FIXTURE = Path(__file__).resolve().parents[1] / "tests/fixtures/integration/query_cases.json"


def dataset_kind(snapshot_id, requested):
    if requested not in ("artificial", "snapshot", "unverified"):
        raise ValueError("Unknown dataset kind")
    if snapshot_id.lower().startswith("fixture"):
        if requested == "snapshot":
            raise ValueError("A fixture cannot be labeled as a formal snapshot")
        return "artificial"
    return requested


def load_answers(cases_path, receipt_path, snapshot_id, *, manifest_sha256=None, required_query_ids=None):
    """Keep each parameter case, including multiple requests for the same query."""
    path = Path(cases_path) if cases_path is not None else FIXTURE
    if receipt_path is None and (snapshot_id != "fixture-v1" or path.resolve() != FIXTURE):
        raise ValueError("Supply --cases and --reference-receipt for this snapshot")
    raw = path.read_bytes()
    answer_hash = hashlib.sha256(raw).hexdigest()
    if receipt_path is None:
        reference = {"method": "Repository hand-authored fixture", "snapshot_id": snapshot_id,
                     "source_manifest_sha256": None, "answer_sha256": answer_hash}
    else:
        reference = json.loads(Path(receipt_path).read_bytes())
        if (not isinstance(reference, dict) or reference.get("snapshot_id") != snapshot_id
                or reference.get("answer_sha256") != answer_hash):
            raise ValueError("Independent answer receipt does not match answers or snapshot")
        source = reference.get("source_manifest_sha256")
        if not isinstance(source, str) or not re.fullmatch(r"[0-9a-f]{64}", source):
            raise ValueError("Independent answer receipt requires a source manifest SHA-256")
        if manifest_sha256 is not None and source != manifest_sha256:
            raise ValueError("Independent answers and warehouse use different source manifests")
    cases = json.loads(raw)
    if not isinstance(cases, list) or not cases:
        raise ValueError("Supply a nonempty list of independent answer cases")
    query_ids = set()
    for index, case in enumerate(cases):
        if not isinstance(case, dict):
            raise ValueError(f"Invalid answer at case {index}")
        query_id = case.get("query_id")
        validate_params(query_id, case.get("params"), snapshot_id)
        columns = QUERIES[query_id]["columns"]
        if (case.get("columns") != columns or not isinstance(case.get("coverage"), dict)
                or not isinstance(case.get("rows"), list)
                or any(not isinstance(row, list) or len(row) != len(columns) for row in case["rows"])):
            raise ValueError(f"Invalid independent answer shape at case {index} ({query_id})")
        query_ids.add(query_id)
    missing = set(required_query_ids or ()) - query_ids
    if missing:
        raise ValueError("Missing independent answers for " + ", ".join(sorted(missing)))
    return cases, reference
