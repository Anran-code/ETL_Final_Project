"""Summarize two verified relational layouts; preserve per-query regressions and storage cost."""
import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from benchmarks.summarize import summarize_group


def measured_samples(report):
    repeats = report['repeats']
    if type(repeats) is not int or repeats < 5:
        raise ValueError('At least five repetitions are required')
    cases = report['cases']
    target, = report['targets']
    runs = report['runs']
    # Early in-memory callers supplied just phases and timings. Runner receipts carry
    # target, repeat and per-call evidence; missing evidence in those receipts is an error.
    legacy = 'run_id' not in report and not any('target' in row or 'result_sha256' in row for row in runs)
    numbered = any('repeat' in row for row in runs)
    grouped = defaultdict(list)
    for row in runs:
        index = row['case_index']
        if (type(index) is not int or not 0 <= index < len(cases)
                or row.get('target', target if legacy else None) != target
                or row.get('query_id', cases[index]['query_id'] if legacy else None) != cases[index]['query_id']):
            raise ValueError('Measured row differs from its target or case')
        if legacy and not numbered:
            row = dict(row, repeat=len(grouped[index]) if row['phase'] == 'measurement' else 0)
        grouped[index].append(row)
    samples = []
    for index in range(len(cases)):
        result = summarize_group(grouped[index], repeats, report['limit'], report['source_manifest_sha256'],
                                 False, legacy_samples=legacy)
        if not result['complete']:
            raise ValueError(f"Incomplete benchmark case {index}: {result['issues']} {result['failures']}")
        samples.append([row['execution_ms'] for row in result['measurements']])
    return samples


def compare(baseline, optimized):
    for key in ('snapshot_id', 'source_manifest_sha256', 'schema_version', 'limit', 'repeats', 'cases', 'code_version', 'cache_state'):
        if baseline[key] != optimized[key]:
            raise ValueError(f'Experiments differ in {key}')
    if not baseline['passed'] or not optimized['passed'] or baseline['aborted'] or optimized['aborted']:
        raise ValueError('Only complete, correct experiments may be compared')
    targets = [list(r['targets'].values()) for r in (baseline, optimized)]
    if any(len(t) != 1 for t in targets) or targets[0][0]['layout'] != 'baseline' or targets[1][0]['layout'] != 'optimized':
        raise ValueError('Expected one baseline and one optimized target')
    if targets[0][0]['resources'] != targets[1][0]['resources']:
        raise ValueError('Resource configurations differ')
    summaries = []
    groups = [measured_samples(report) for report in (baseline, optimized)]
    for i, case in enumerate(baseline['cases']):
        before, after = median(groups[0][i]), median(groups[1][i])
        summaries.append(dict(query_id=case['query_id'], params=case['params'], baseline_median_ms=before,
                              optimized_median_ms=after, speedup=before / after if after else None,
                              baseline_samples_ms=groups[0][i], optimized_samples_ms=groups[1][i]))
    before_bytes, after_bytes = [sum(t['total_bytes'] for t in r['storage']) for r in (baseline, optimized)]
    return dict(passed=True, snapshot_id=baseline['snapshot_id'], source_manifest_sha256=baseline['source_manifest_sha256'],
                repeats=baseline['repeats'], limit=baseline['limit'], queries=summaries,
                storage=dict(baseline_total_bytes=before_bytes, optimized_total_bytes=after_bytes,
                             added_bytes=after_bytes - before_bytes),
                limitations=['Sequential baseline then optimized runs on a shared workstation; not a cold-cache experiment.',
                             'Medians describe these fixed parameters and limits; no universal speedup claim.',
                             'One warmup per case is excluded. Adapter timing includes coverage queries.',
                             'Storage delta includes summary, secondary indices and layout metadata.'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', required=True, type=Path)
    parser.add_argument('--optimized', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    report = compare(json.loads(args.baseline.read_text(encoding='utf-8')), json.loads(args.optimized.read_text(encoding='utf-8')))
    report.update(baseline_report=str(args.baseline), optimized_report=str(args.optimized))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
