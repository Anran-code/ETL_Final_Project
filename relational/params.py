"""Parameter rules aligned with the existing Spark adapter."""
import math
import re
from datetime import datetime, timezone
from relational.query_sql import QUERIES


OPTIONAL = {"year", "year_start", "year_end", "weekday", "start", "end"}
COUNT_PARAMS = {"min_movies", "min_positive_count", "top_k"}
INT_MAX = 2**31 - 1


def validate_params(query_id, params, snapshot_id):
    if not isinstance(query_id, str) or query_id not in QUERIES or not isinstance(params, dict):
        raise ValueError("Expected a registered query_id and a parameter object")
    allowed = set(re.findall(r":([a-z_]+)", QUERIES[query_id]))
    if query_id == "Q17":
        allowed.add("snapshot_id")
    if params.keys() - allowed:
        raise ValueError("Unexpected parameter for this query")
    defaults = {"min_movies": 1, "min_positive_count": 1, "min_score": 3, "top_k": 100}
    optional = OPTIONAL.copy()
    if query_id in ("Q13", "Q16"):
        optional.add("genre_id")
    if query_id == "Q16":
        optional.update(("director_id", "actor_id", "min_score"))
        defaults.pop("min_score")
    values = {}
    for key in allowed:
        value = params.get(key, defaults.get(key))
        if key == "snapshot_id":
            if params.get(key, snapshot_id) != snapshot_id:
                raise ValueError("Conflicting snapshot_id")
            continue
        if value is None and key in optional:
            values[key] = None
            continue
        if key in COUNT_PARAMS or key in ("year", "year_start", "year_end", "weekday"):
            maximum = 7 if key == "weekday" else INT_MAX
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError(f"{key} must be a positive integer in range")
        elif key == "min_score":
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError("min_score must be finite")
            value = float(value)
        elif key in ("start", "end"):
            if not isinstance(value, str):
                raise ValueError(f"{key} must be an ISO date or timestamp")
            instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if instant.tzinfo is None:
                instant = instant.replace(tzinfo=timezone.utc)
            value = instant.astimezone(timezone.utc).isoformat()
        elif not isinstance(value, str) or (not value and key != "title"):
            raise ValueError(f"{key} requires a string value")
        values[key] = value
    for lower, upper in (("start", "end"), ("year_start", "year_end")):
        if values.get(lower) is not None and values.get(upper) is not None and values[lower] > values[upper]:
            raise ValueError(f"{lower} exceeds {upper}")
    return values
