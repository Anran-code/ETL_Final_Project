"""Serial, snapshot-bound correctness and timing runs over query adapters."""
import hashlib
import math
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from threading import Thread
from time import perf_counter
from typing import Callable
from uuid import uuid4

from benchmarks.results import assess, canonical


@dataclass
class Target:
    engine: str
    version: str
    layout: str
    resources: dict
    manifest_sha256: str
    execute: Callable
    cancel: Callable | None = None
    get_receipt: Callable | None = None
    _pending: tuple = field(default=(), init=False, repr=False)

    def wait_for_idle(self, timeout_s=None):
        """Only needed before releasing resources after a wall-clock timeout."""
        deadline = None if timeout_s is None else perf_counter() + timeout_s
        for thread in self._pending:
            thread.join(None if deadline is None else max(0, deadline - perf_counter()))
            if thread.is_alive():
                return False
        self._pending = ()
        return True


def failure(status, code, message):
    return {"status": status, "execution_ms": None, "result_sha256": None, "row_count": None,
            "error": {"code": code, "message": message}}


def invoke(target, case, snapshot_id, schema_version, limit, timeout_s, *, ordered=False,
           aligned_rows=None):
    """An unfinished adapter stops the suite, including subsequent engines."""
    outcome = []
    started = perf_counter()

    def execute():
        try:
            response = target.execute(case["query_id"], deepcopy(case["params"]), snapshot_id, limit)
            receipt = (target.get_receipt() if target.get_receipt is not None
                       and response.get("status") == "ok" else None)
            outcome.append((perf_counter(), response, receipt, None))
        except Exception as exc:
            outcome.append((perf_counter(), None, None, exc))

    worker = Thread(target=execute, daemon=True)
    worker.start()
    worker.join(timeout_s)
    elapsed = perf_counter() - started
    over_deadline = not outcome or outcome[0][0] - started > timeout_s
    if over_deadline:
        target._pending = (worker,)
        if worker.is_alive() and target.cancel is not None:
            cancellation = Thread(target=target.cancel, daemon=True)
            cancellation.start()
            target._pending += (cancellation,)
        result = failure("timeout", "BENCHMARK_TIMEOUT", "Adapter call exceeded wall-clock deadline")
    else:
        _, response, receipt, error = outcome[0]
        if isinstance(error, TimeoutError):
            result = failure("timeout", "QUERY_TIMEOUT", "Adapter reported a timeout")
        elif error is not None:
            result = failure("error", "ADAPTER_ERROR", type(error).__name__)
        else:
            try:
                candidate = [] if aligned_rows is not None else None
                result = assess(response, case, snapshot_id, target.engine, schema_version, limit,
                                ordered=ordered, aligned_rows=candidate)
                if target.get_receipt is not None and response["status"] == "ok":
                    identity = receipt if isinstance(receipt, dict) else {}
                    if (identity.get("snapshot_id"), identity.get("schema_version"),
                        identity.get("source_manifest_sha256")) != (
                            snapshot_id, schema_version, target.manifest_sha256):
                        result = failure("error", "SOURCE_MISMATCH", "Query receipt differs from benchmark source")
                    result["source_manifest_sha256"] = identity.get("source_manifest_sha256")
                if aligned_rows is not None and result["status"] in ("ok", "mismatch"):
                    aligned_rows.extend(candidate)
            except (KeyError, ValueError, OverflowError, TypeError, AttributeError) as exc:
                result = failure("error", "INVALID_RESPONSE", type(exc).__name__)
    result["elapsed_ms"] = elapsed * 1000
    return result, over_deadline


def describe_targets(targets):
    return {label: {"engine": t.engine, "version": t.version, "layout": t.layout,
                    "resources": t.resources} for label, t in targets.items()}


def run_suite(targets, cases, *, snapshot_id, schema_version, version, manifest_sha256,
              cache_state, limit=100, repeats=5, timeout_s=120, ordered=False):
    """targets maps report labels to Target objects. cases carry complete independent answers."""
    if type(repeats) is not int or repeats < 5 or type(limit) is not int or limit < 1:
        raise ValueError("Use a positive limit and at least five measured repetitions")
    if not targets or not cases or not math.isfinite(timeout_s) or timeout_s <= 0:
        raise ValueError("Targets, cases and a finite positive timeout are required")
    if not manifest_sha256 or any(t.manifest_sha256 != manifest_sha256 for t in targets.values()):
        raise ValueError("Targets must use the same verified source manifest")
    labels = list(targets)
    report = {
        "run_id": uuid4().hex, "started_at": datetime.now(timezone.utc).isoformat(),
        "snapshot_id": snapshot_id, "schema_version": schema_version, "code_version": version,
        "source_manifest_sha256": manifest_sha256, "cache_state": cache_state, "limit": limit,
        "row_order": "ordered" if ordered else "ordered_rankings",
        "repeats": repeats, "timeout_s": timeout_s, "passed": True, "aborted": False,
        "targets": describe_targets(targets),
        "cases": [{"query_id": c["query_id"], "params": deepcopy(c["params"]),
                   "answer_sha256": hashlib.sha256(canonical(c).encode()).hexdigest()} for c in cases],
        "runs": [],
    }
    blocked = set()
    for repeat in range(repeats + 1):
        offset = repeat % len(labels)
        for index, case in enumerate(cases):
            # Examine every engine in the initial correctness/warm-up pass.
            if repeat and index in blocked:
                continue
            for label in labels[offset:] + labels[:offset]:
                result, over_deadline = invoke(targets[label], case, snapshot_id, schema_version,
                                               limit, timeout_s, ordered=ordered)
                report["runs"].append({"target": label, "case_index": index, "query_id": case["query_id"],
                                       "phase": "warmup" if repeat == 0 else "measurement",
                                       "repeat": repeat, **result})
                if result["status"] != "ok":
                    report["passed"] = False
                    blocked.add(index)
                if over_deadline:
                    report["aborted"] = True
                    return report
    return report
