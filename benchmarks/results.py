"""Compare the adapter's public QueryResult against an independent answer."""
import hashlib
import json
import math


RANKED = {"Q11", "Q12", "Q14", "Q15"}
SCORE_TOLERANCE = 1e-6


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def normalized_rows(query_id, columns, rows, *, ordered=False):
    result = []
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) != len(columns):
            raise ValueError("Unexpected row shape")
        cells = list(row)
        if "average_score" in columns:
            index = columns.index("average_score")
            score = cells[index]
            if score is not None:
                if type(score) not in (int, float, str) or not math.isfinite(float(score)):
                    raise ValueError("Invalid average_score")
                cells[index] = float(score)
        result.append(cells)
    if not ordered and query_id not in RANKED:
        # Identity columns precede aggregates in the shared query definitions.
        result.sort(key=canonical)
    return result


def assess(response, case, snapshot_id, engine, schema_version, limit, *, ordered=False,
           aligned_rows=None):
    result = {"status": "error", "execution_ms": None, "row_count": None,
              "result_sha256": None, "error": None}
    if (response["query_id"], response["snapshot_id"], response["engine"]) != (
        case["query_id"], snapshot_id, engine
    ):
        raise ValueError("Response identity differs from request")
    status = response["status"]
    if status in ("error", "timeout"):
        if response["rows"] != [] or response["execution_ms"] is not None:
            raise ValueError("Failed query included results or execution time")
        error = response["error"]
        if not isinstance(error, dict) or not isinstance(error.get("code"), str):
            raise ValueError("Missing adapter error code")
        result.update(status=status, row_count=0, error={"code": error["code"], "message": error.get("message")})
        return result
    if status != "ok" or response["error"] is not None or response["schema_version"] != schema_version:
        raise ValueError("Unexpected response status, error or schema version")
    elapsed = response["execution_ms"]
    if type(elapsed) not in (float, int) or not math.isfinite(elapsed) or elapsed < 0:
        raise ValueError("Invalid adapter execution time")
    columns = response["columns"]
    rows = normalized_rows(case["query_id"], columns, response["rows"], ordered=ordered)
    if type(response["row_count"]) is not int or response["row_count"] != len(rows) or len(rows) > limit:
        raise ValueError("Invalid returned row count")
    if type(response["truncated"]) is not bool or not isinstance(response["coverage"], dict):
        raise ValueError("Invalid coverage or truncation flag")
    fingerprint = canonical([columns, rows, response["coverage"], response["truncated"]])
    result.update(row_count=len(rows), result_sha256=hashlib.sha256(fingerprint.encode()).hexdigest())
    expected = normalized_rows(case["query_id"], case["columns"], case["rows"][:limit], ordered=ordered)
    for field, wanted in (("columns", case["columns"]), ("coverage", case["coverage"]),
                          ("truncated", len(case["rows"]) > limit), ("row_count", len(expected))):
        if canonical(response[field]) != canonical(wanted):
            result.update(status="mismatch", error={"code": "ANSWER_MISMATCH", "message": field})
            return result
    first_score_error = None
    for row_number, (actual, wanted) in enumerate(zip(rows, expected)):
        for column, left, right in zip(columns, actual, wanted):
            if column == "average_score" and left is not None and right is not None:
                equal = math.isclose(left, right, rel_tol=0, abs_tol=SCORE_TOLERANCE)
                if not equal and aligned_rows is not None:
                    # Verify every remaining ID, count and null before pairing scores.
                    first_score_error = first_score_error or f"row {row_number + 1}, column {column}"
                    continue
            else:
                equal = canonical(left) == canonical(right)
            if not equal:
                result.update(status="mismatch", error={
                    "code": "ANSWER_MISMATCH", "message": f"row {row_number + 1}, column {column}"})
                return result
    if aligned_rows is not None:
        aligned_rows.extend(rows)
    if first_score_error:
        result.update(status="mismatch", error={"code": "ANSWER_MISMATCH", "message": first_score_error})
    else:
        result.update(status="ok", execution_ms=elapsed)
    return result
