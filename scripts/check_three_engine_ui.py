"""Check real three-engine results, timings and lineage in a desktop/mobile browser."""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.check_three_engines import read_answers, check_response
from contracts.queries import validate_params


def main():
    from playwright.sync_api import sync_playwright
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='http://127.0.0.1:8000')
    parser.add_argument('--snapshot-id', required=True)
    parser.add_argument('--dataset-kind', choices=('artificial', 'snapshot', 'unverified'), required=True)
    parser.add_argument('--cases', type=Path, required=True)
    parser.add_argument('--reference-receipt', type=Path, required=True)
    parser.add_argument('--channel', default='msedge')
    parser.add_argument('--limit', type=int, choices=(25, 100, 500, 1000), default=1000)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    cases, reference = read_answers(args.cases, args.reference_receipt, args.snapshot_id)
    errors, checks = [], []
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(channel=args.channel, headless=True)
        page = browser.new_page(viewport={'width': 1440, 'height': 1080})
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.on('console', lambda message: errors.append(message.text) if message.type == 'error' else None)
        page.goto(args.url, wait_until='networkidle')
        page.locator('.nav-item').first.wait_for()
        config = page.request.get(args.url + '/api/config').json()
        assert config['snapshot_id'] == args.snapshot_id
        assert config['dataset_kind'] == args.dataset_kind
        assert all(e['configured'] for e in config['engines'])
        assert page.locator('#fill-example').is_visible() == (args.dataset_kind == 'artificial')
        page.locator('#result-limit').select_option(str(args.limit))

        def choose(case):
            page.locator('.nav-item').filter(has=page.locator('.nav-id', has_text=case['query_id'])).click()
            for key, value in case['params'].items():
                page.locator('#param-' + key).fill('' if value is None else str(value))

        def submit(case):
            with page.expect_response(lambda r: r.url.endswith('/api/query') and r.request.method == 'POST',
                                      timeout=330000) as pending:
                page.locator('#run-query').click()
            response = pending.value.json()
            page.wait_for_function("!document.getElementById('run-query').disabled")
            assert response['limit'] == args.limit
            assert response['params'] == validate_params(case['query_id'], case['params'], args.snapshot_id)
            checked = check_response(response, case, args.snapshot_id, reference['source_manifest_sha256'], args.limit)
            assert checked['passed'], checked
            assert page.locator('#timing-chart .chart-row').count() == 3
            for result in response['results']:
                engine = result['engine']
                assert '—' not in page.locator(f'.engine-card.{engine} .engine-time').inner_text()
                page.locator('#tab-' + engine).click()
                assert reference['source_manifest_sha256'] in page.locator('#result-content').inner_text()
                assert page.locator('#result-content tbody tr').count() == min(25, result['row_count'])
            checks.append(dict(query_id=case['query_id'], params=case['params'], passed=True,
                               comparison=response['comparison']['status'], rows=response['results'][2]['row_count']))
            print(json.dumps(checks[-1]), flush=True)

        series = args.output.with_name(args.output.stem + '-series.png')
        for case in cases:
            choose(case)
            submit(case)
            if case['query_id'] == 'Q19':
                page.screenshot(path=str(series), full_page=True)
        score = next(c for c in cases if c['query_id'] == 'Q09')
        choose(dict(score, params={'min_score': 5}))
        submit(dict(score, params={'min_score': 5}, rows=[]))
        assert '没有符合条件' in page.locator('#result-content').inner_text()
        choose(score)
        page.locator('#clear-form').click()
        assert page.locator('#param-min_score').input_value() == '3'

        provenance = next(c for c in cases if c['query_id'] == 'Q20')
        choose(provenance)
        submit(provenance)
        desktop = args.output.with_name(args.output.stem + '-desktop.png')
        mobile = args.output.with_name(args.output.stem + '-mobile.png')
        lineage_image = args.output.with_name(args.output.stem + '-lineage.png')
        page.screenshot(path=str(desktop), full_page=True)
        with page.expect_popup() as popup:
            page.locator('#graph-browser-link').click()
        lineage = popup.value
        lineage.wait_for_load_state('networkidle')
        assert args.snapshot_id in lineage.locator('body').inner_text()
        origin = urlsplit(lineage.url)
        base = f'{origin.scheme}://{origin.netloc}'
        assert lineage.request.get(base + '/?snapshot_id=wrong-snapshot').status == 409
        from urllib.parse import quote
        mid = quote(provenance['params']['movie_id'], safe='')
        lineage.goto(base + '/movie/' + mid, wait_until='networkidle')
        detail = lineage.request.get(base + '/api/movie/' + mid).json()
        assert detail['snapshot_id'] == args.snapshot_id and detail['sources']
        assert all(s['records'] for s in detail['sources'])
        lineage.screenshot(path=str(lineage_image), full_page=True)
        page.set_viewport_size({'width': 390, 'height': 844})
        assert page.locator('#timing-chart .chart-row').count() == 3
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        page.screenshot(path=str(mobile), full_page=True)
        assert not errors, errors
        report = dict(checked_at=datetime.now(timezone.utc).isoformat(), passed=True,
            snapshot_id=args.snapshot_id, dataset_kind=args.dataset_kind,
            source_manifest_sha256=reference['source_manifest_sha256'], browser=browser.version,
            cases=checks, browser_errors=errors, lineage_sources=len(detail['sources']),
            limit=args.limit, answer_sha256=reference['answer_sha256'],
            screenshots=[p.name for p in (desktop, mobile, lineage_image, series)],
            notes=['Real HTTP queries, three engine tabs, timing cards and three chart bars.',
                   'Empty results, default score reset, lineage raw locators and snapshot rejection checked.',
                   'Browser queries are independent of the repeated benchmark. Truncated results cover the returned prefix.'])
        browser.close()
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(dict(passed=True, cases=len(checks), output=str(args.output))))


if __name__ == '__main__':
    main()
