"""Summarize two verified relational layouts; preserve per-query regressions and storage cost."""
import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import median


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
    groups = []
    for report in (baseline, optimized):
        samples = defaultdict(list)
        for r in report['runs']:
            if r['phase'] == 'measurement' and r['status'] == 'ok':
                samples[r['case_index']].append(r['execution_ms'])
        if any(len(samples[i]) != report['repeats'] for i in range(len(report['cases']))):
            raise ValueError('Missing successful measured repetitions')
        groups.append(samples)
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
