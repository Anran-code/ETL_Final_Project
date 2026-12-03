"""Stream SNAP Movies reviews into a versioned, auditable JSONL snapshot.

Only reviewed catalog entries may become films. The SNAP review file itself has
no reliable cast, director, release-date, genre or movie/TV classification.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import re
import sqlite3
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

SCHEMA_VERSION = "v1.1"
RULE_VERSION = "snap-imdb-v3"
FIELDS = {
    "product/productId", "review/userId", "review/profileName",
    "review/helpfulness", "review/score", "review/time",
    "review/summary", "review/text",
}
ENTITIES = (
    "movie", "version", "source_item", "person", "credit", "genre",
    "movie_genre", "user", "review", "source_record", "lineage_event",
    "lineage_link", "batch",
)


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def source_id(asin: str) -> str:
    return f"snap:{asin}"


def read_records(path: Path) -> Iterator[tuple[int, dict[str, str], str]]:
    opener = gzip.open if path.suffix == ".gz" else open
    def parse(start_line, raw_bytes):
        try:
            raw = raw_bytes.decode('utf-8')
            encoding = 'utf-8'
        except UnicodeDecodeError:
            # Latin-1 is a reversible fallback, not a claim about source charset.
            raw = raw_bytes.decode('latin-1')
            encoding = 'latin-1-fallback'
        fields: dict[str, str] = {}
        last_key = None
        for line in raw.rstrip('\r\n').split('\n'):
            line = line.rstrip('\r')
            key, sep, value = line.partition(': ')
            if sep and key in FIELDS:
                if key in fields:
                    fields['_parse_error'] = 'duplicate_field'
                fields[key] = value
                last_key = key
            elif last_key in {'review/text', 'review/summary', 'review/profileName'}:
                fields[last_key] += '\n' + line
            elif line.strip():
                fields['_parse_error'] = 'unrecognized_line'
        fields['_encoding'] = encoding
        fields['_raw_hash'] = hashlib.sha256(raw_bytes).hexdigest()
        return start_line, fields, raw
    with opener(path, 'rb') as stream:
        raw_lines = []
        start_line = 1
        for line_no, line in enumerate(stream, 1):
            if line.startswith(b'product/productId:') and raw_lines:
                yield parse(start_line, b''.join(raw_lines))
                raw_lines = []
            if not raw_lines:
                start_line = line_no
            raw_lines.append(line)
        if raw_lines:
            yield parse(start_line, b''.join(raw_lines))


def load_catalog(path: Path) -> dict[str, dict]:
    data = json.loads(path.read_text(encoding="utf-8"))
    entries = data["sources"]
    catalog: dict[str, dict] = {}
    movies: dict[str, tuple] = {}
    versions: dict[str, tuple] = {}
    people: dict[str, str] = {}
    genres: dict[str, str] = {}
    credit_states: dict[tuple, bool | None] = {}
    for entry in entries:
        asin = entry["asin"]
        if asin in catalog or not re.fullmatch(r"[A-Z0-9]{10}", asin):
            raise ValueError(f"Duplicate or invalid ASIN: {asin}")
        classification = entry["classification"]
        if classification not in {"movie", "non_movie", "unknown"}:
            raise ValueError(f"Invalid classification: {classification}")
        if not entry.get("evidence"):
            raise ValueError(f"Missing classification evidence for {asin}")
        if classification == "movie":
            for key in ("movie_id", "version_id", "title", "first_seen_at"):
                if not entry.get(key):
                    raise ValueError(f"Missing {key} for {asin}")
            discovered = datetime.fromisoformat(entry['first_seen_at'].replace('Z', '+00:00'))
            if discovered.utcoffset() is None:
                raise ValueError('first_seen_at must include a timezone')
            if entry.get('release_year') is not None and (type(entry['release_year']) is not int or not 1800 <= entry['release_year'] <= 2100):
                raise ValueError('Invalid release_year')
            movie_key = (entry["title"], entry.get("release_year"), entry.get("release_date"),
                         entry.get("release_precision"), entry.get("series_id"), entry["first_seen_at"])
            version_key = (entry["movie_id"], entry.get("version_key", entry["version_id"]),
                           entry.get("format"), entry.get("edition"), entry.get("region"), entry.get("language"))
            if entry["movie_id"] in movies and movies[entry["movie_id"]] != movie_key:
                raise ValueError(f"Conflicting movie metadata for {entry['movie_id']}")
            if entry["version_id"] in versions and versions[entry["version_id"]] != version_key:
                raise ValueError(f"Conflicting version metadata for {entry['version_id']}")
            movies[entry["movie_id"]] = movie_key
            versions[entry["version_id"]] = version_key
            for credit in entry.get("credits", []):
                person_id, name = credit["person_id"], credit["name"]
                if credit.get('role') not in {'actor', 'director'} or type(credit.get('is_lead')) not in {bool, type(None)}:
                    raise ValueError(f'Invalid role or leading-role flag for {asin}')
                credit_key = (entry['movie_id'], person_id, credit['role'])
                lead = credit.get('is_lead') if credit['role'] == 'actor' else None
                if credit_key in credit_states and credit_states[credit_key] != lead:
                    raise ValueError(f'Conflicting leading-role metadata for {credit_key}')
                credit_states[credit_key] = lead
                if person_id in people and people[person_id] != name:
                    raise ValueError(f"Conflicting person name for {person_id}")
                people[person_id] = name
            for genre in entry.get("genres", []):
                genre_id, name = genre["genre_id"], genre["name"]
                if genre_id in genres and genres[genre_id] != name:
                    raise ValueError(f"Conflicting genre name for {genre_id}")
                genres[genre_id] = name
        elif entry.get("movie_id") or entry.get("version_id"):
            raise ValueError(f"Non-film entry has a film mapping: {asin}")
        catalog[asin] = entry
    return catalog


def checked_review(fields: dict[str, str]) -> tuple[dict | None, str | None]:
    asin = fields.get("product/productId", "")
    if fields.get("_parse_error") or not re.fullmatch(r"[A-Z0-9]{10}", asin):
        return None, "invalid_record_or_product_id"
    try:
        score = float(fields["review/score"])
        timestamp = int(fields["review/time"])
        helpful_yes, helpful_total = map(int, fields["review/helpfulness"].split("/"))
        reviewed_at = datetime.fromtimestamp(timestamp, timezone.utc).isoformat().replace("+00:00", "Z")
    except (KeyError, ValueError, OverflowError, OSError):
        return None, "invalid_score_time_or_helpfulness"
    if score not in (1, 2, 3, 4, 5) or not (0 <= helpful_yes <= helpful_total):
        return None, "score_or_helpfulness_out_of_range"
    return {
        "source_item_id": source_id(asin),
        "user_id": None if fields.get("review/userId", "").strip().lower() in {"", "unknown"} else fields["review/userId"],
        "profile_name_raw": fields.get("review/profileName") or None,
        "helpful_yes": helpful_yes,
        "helpful_total": helpful_total,
        "score": score,
        "reviewed_at": reviewed_at,
        "summary": fields.get("review/summary") or None,
        "text": fields.get("review/text") or None,
    }, None


def build_snapshot(input_path: Path, catalog_path: Path, output_dir: Path, snapshot_id: str) -> dict:
    """Publish only a completely written snapshot; failed staging remains inspectable."""
    if output_dir.exists():
        raise FileExistsError(output_dir)
    staging = output_dir.with_name(output_dir.name + '.building')
    result = _build_snapshot(input_path, catalog_path, staging, snapshot_id)
    staging.rename(output_dir)
    return result


def _build_snapshot(input_path: Path, catalog_path: Path, output_dir: Path, snapshot_id: str) -> dict:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", snapshot_id):
        raise ValueError("Unsafe snapshot_id")
    if output_dir.exists():
        raise FileExistsError(f"Refusing to overwrite snapshot: {output_dir}")
    catalog = load_catalog(catalog_path)
    input_hash = file_hash(input_path)
    # Only catalog entries present in this review input belong to its snapshot.
    observed = set()
    inventory = None
    inventory_path = input_path.with_suffix(input_path.suffix + '.inventory.json')
    if inventory_path.exists():
        inventory = json.loads(inventory_path.read_text(encoding='utf-8'))
        if inventory['sha256'] != input_hash:
            raise ValueError('Source inventory hash mismatch')
        if inventory.get('parser_version') != 'product-boundary-v2':
            raise ValueError('Source inventory uses an older parser; regenerate it')
        observed.update(inventory['product_counts'])
    else:
        print('Scanning input product IDs', flush=True)
        for _, fields, _ in read_records(input_path):
            observed.add(fields.get('product/productId', ''))
    catalog = {asin: item for asin, item in catalog.items() if asin in observed}
    catalog_hash = file_hash(catalog_path)
    output_dir.mkdir(parents=True)
    run_time = now()
    batch_id = f"batch:{snapshot_id}"
    counts: Counter = Counter()
    status_counts: Counter = Counter()
    coverage: Counter = Counter()
    dedup = sqlite3.connect(output_dir / '_dedup.sqlite')
    # This index is disposable: a failed build is never published and is rebuilt.
    dedup.execute('PRAGMA journal_mode=OFF')
    dedup.execute('PRAGMA synchronous=OFF')
    dedup.execute('PRAGMA cache_size=-1048576')
    dedup.execute('CREATE TABLE fingerprints (value TEXT PRIMARY KEY) WITHOUT ROWID')
    written: dict[str, set[str]] = defaultdict(set)
    handles = {name: (output_dir / f"{name}.jsonl").open("w", encoding="utf-8", newline="\n") for name in ENTITIES}

    def emit(entity: str, row: dict, identity: str | None = None) -> None:
        if identity is not None:
            if identity in written[entity]:
                return
            written[entity].add(identity)
        handles[entity].write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
        counts[entity] += 1

    def event(operation: str, inputs: list[tuple[str, str]], outputs: list[tuple[str, str]], reason: str) -> None:
        signature = json.dumps([operation, inputs, outputs, reason], ensure_ascii=False)
        event_id = "event:" + digest(signature)[:24]
        per_record = operation in {'review_decision', 'record_to_review'}
        if not per_record and event_id in written["lineage_event"]:
            return
        emit("lineage_event", {"event_id": event_id, "operation": operation,
                               "batch_id": batch_id, "rule_version": RULE_VERSION,
                               "reason": reason, "occurred_at": run_time}, None if per_record else event_id)
        for direction, links in (("input", inputs), ("output", outputs)):
            for entity_type, entity_id in links:
                emit("lineage_link", {"event_id": event_id, "direction": direction,
                                      "entity_type": entity_type, "entity_id": entity_id})

    try:
        for asin, item in sorted(catalog.items()):
            sid = source_id(asin)
            classification = item["classification"]
            emit("source_item", {"source_item_id": sid, "source_system": "snap",
                                 "source_key": asin, "source_url": item.get("source_url"),
                                 "fetched_at": item.get("fetched_at"),
                                 "classification": classification,
                                 "decision_reason": item["evidence"],
                                 "version_id": item.get("version_id")})
            event("classification", [("source_item", sid)], [], item["evidence"])
            if classification != "movie":
                continue
            movie_id, version_id = item["movie_id"], item["version_id"]
            release_date = item.get("release_date")
            release_year = item.get("release_year")
            if release_date:
                parsed_date = datetime.fromisoformat(release_date).date()
                if release_year is not None and release_year != parsed_date.year:
                    raise ValueError(f"Release year/date mismatch for {asin}")
                release_year = parsed_date.year
            if item.get("release_precision") == "year" and release_date:
                raise ValueError(f"Year-only precision with release_date for {asin}")
            emit("movie", {"movie_id": movie_id, "canonical_title": item["title"],
                           "first_seen_at": item.get("first_seen_at"),
                           "release_year": release_year, "release_date": release_date,
                           "release_precision": item.get("release_precision"),
                           "series_id": item.get("series_id"), "evidence_ref": item["evidence"]}, movie_id)
            emit("version", {"version_id": version_id, "movie_id": movie_id,
                             "version_key": item.get("version_key", version_id),
                             "format": item.get("format"), "edition": item.get("edition"),
                             "region": item.get("region"), "language": item.get("language")}, version_id)
            event("source_to_version", [("source_item", sid)], [("version", version_id)], item["evidence"])
            event("version_to_movie", [("version", version_id)], [("movie", movie_id)], item["evidence"])
            for credit in item.get("credits", []):
                person_id = credit["person_id"]
                role = credit["role"]
                if role not in {"actor", "director"}:
                    raise ValueError(f"Invalid credit role for {asin}")
                emit("person", {"person_id": person_id, "canonical_name": credit["name"]}, person_id)
                emit("credit", {"movie_id": movie_id, "person_id": person_id,
                                "role": role, "is_lead": credit.get("is_lead") if role == "actor" else None},
                     f"{movie_id}:{person_id}:{role}")
            for genre in item.get("genres", []):
                genre_id = genre["genre_id"]
                emit("genre", {"genre_id": genre_id, "genre_name": genre["name"]}, genre_id)
                emit("movie_genre", {"movie_id": movie_id, "genre_id": genre_id}, f"{movie_id}:{genre_id}")

        for start_line, fields, raw in read_records(input_path):
            record_id = "snap-record:" + digest(f"{input_hash}:{start_line}")[:24]
            review, error = checked_review(fields)
            asin = fields.get("product/productId", "")
            sid = source_id(asin) if re.fullmatch(r"[A-Z0-9]{10}", asin) else None
            # Precedence is invalid > duplicate > catalog classification.
            fingerprint = digest(json.dumps(review, sort_keys=True, ensure_ascii=False)) if review else None
            if error:
                status, reason = "invalid", error
            elif not dedup.execute('INSERT OR IGNORE INTO fingerprints VALUES (?)', (fingerprint,)).rowcount:
                status, reason = "duplicate", "identical_normalized_review"
            else:
                classification = catalog.get(asin, {}).get("classification", "unknown")
                status = {"movie": "retained", "non_movie": "non_movie", "unknown": "unknown"}[classification]
                reason = catalog.get(asin, {}).get("evidence", "asin_missing_from_catalog")
            status_counts[status] += 1
            if sum(status_counts.values()) % 100000 == 0:
                dedup.commit()
                print(f'Processed {sum(status_counts.values())} records: {dict(status_counts)}', flush=True)
                (output_dir / 'progress.json').write_text(json.dumps(dict(status_counts)), encoding='utf-8')
            emit("source_record", {"source_record_id": record_id, "input_file_id": input_hash,
                                   "record_locator": f"line:{start_line}", "raw_hash": fields['_raw_hash'],
                                   "source_encoding": fields['_encoding'],
                                   "source_item_id": sid, "final_status": status, "reason_code": reason})
            event("review_decision", [("source_record", record_id)], [], reason)
            if sid and asin not in catalog:
                emit("source_item", {"source_item_id": sid, "source_system": "snap",
                                     "source_key": asin, "source_url": None, "fetched_at": None,
                                     "classification": "unknown", "decision_reason": "asin_missing_from_catalog",
                                     "version_id": None}, sid)
                event("classification", [("source_item", sid)], [], "asin_missing_from_catalog")
            if status != "retained":
                continue
            review_id = "review:" + record_id.removeprefix("snap-record:")
            review.update({"review_id": review_id, "source_record_id": record_id})
            emit("review", review)
            if review["user_id"]:
                emit("user", {"user_id": review["user_id"],
                              "profile_name": review["profile_name_raw"]}, review["user_id"])
            event("record_to_review", [("source_record", record_id)], [("review", review_id)], "valid_movie_review")
        if sum(status_counts.values()) != counts["source_record"]:
            raise AssertionError("Record status conservation failed")
        if inventory and counts['source_record'] != inventory['record_count']:
            raise AssertionError('Parsed records differ from source inventory')
        for item in catalog.values():
            if item["classification"] == "movie":
                for field in ("release_year", "release_date", "credits", "genres"):
                    coverage[f"{field}_known_sources"] += bool(item.get(field))
        emit("batch", {"batch_id": batch_id, "snapshot_id": snapshot_id,
                       "schema_version": SCHEMA_VERSION, "rule_version": RULE_VERSION,
                       "started_at": run_time, "status": "complete", "finished_at": now()})
    finally:
        for handle in handles.values():
            handle.close()
        dedup.close()
    (output_dir / '_dedup.sqlite').unlink()
    (output_dir / 'progress.json').unlink(missing_ok=True)
    manifest = {"snapshot_id": snapshot_id, "schema_version": SCHEMA_VERSION,
                "rule_version": RULE_VERSION, "batch_id": batch_id,
                "created_at": run_time, "inputs": {str(input_path): input_hash, str(catalog_path): catalog_hash},
                "counts": dict(counts), "final_status_counts": dict(status_counts),
                "coverage": dict(coverage),
                "input_inventory": {k: v for k, v in inventory.items() if k != 'product_counts'} if inventory else None,
                "files": {name: {"path": f"{name}.jsonl", "rows": counts[name],
                                 "sha256": file_hash(output_dir / f"{name}.jsonl")}
                          for name in ENTITIES}}
    (output_dir / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return manifest


def file_hash(path: Path) -> str:
    sha = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(chunk)
    return sha.hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True, help="SNAP movies.txt or movies.txt.gz")
    parser.add_argument("--catalog", type=Path, required=True, help="Reviewed JSON catalog")
    parser.add_argument("--output", type=Path, required=True, help="New snapshot directory")
    parser.add_argument("--snapshot-id", required=True)
    args = parser.parse_args()
    print(json.dumps(build_snapshot(args.input, args.catalog, args.output, args.snapshot_id), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
