"""Summarize measured successful runs without mixing them with live execution times."""
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import median


def read_history(path):
    if not path:
        return dict(status='not_configured', message='尚未配置历史基准记录。人工样本耗时不代表真实规模性能。')
    try:
        root = Path(path)
        if root.stat().st_size > 20 * 1024 * 1024:
            raise ValueError('Oversized report')
        report = json.loads(root.read_text(encoding='utf-8'))
        cases = report['cases']
        groups = defaultdict(list)
        for run in report['runs']:
            if run['phase'] == 'measurement' and run['status'] == 'ok':
                elapsed = run['execution_ms']
                if type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0:
                    raise ValueError('Invalid timing')
                case_index = run['case_index']
                if type(case_index) is not int or not 0 <= case_index < len(cases):
                    raise ValueError('Invalid case index')
                case = cases[case_index]
                if run['query_id'] != case['query_id'] or not isinstance(case['params'], dict):
                    raise ValueError('Invalid case identity')
                groups[(run['target'], case_index)].append(elapsed)
        return dict(status='ok', passed=report['passed'], snapshot_id=report['snapshot_id'],
                    dataset_kind=report.get('dataset_kind', 'unverified'),
                    source_manifest_sha256=report['source_manifest_sha256'], repeats=report['repeats'],
                    cache_state=report['cache_state'], started_at=report['started_at'],
                    summary=[dict(target=k[0], case_index=k[1], query_id=cases[k[1]]['query_id'],
                                  params=cases[k[1]]['params'], samples=len(v), median_ms=median(v))
                             for k, v in sorted(groups.items())])
    except (OSError, ValueError, TypeError, KeyError):
        return dict(status='unavailable', message='历史基准记录不可读取或格式无效。')
