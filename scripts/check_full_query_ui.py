"""Real frozen-snapshot browser acceptance; no intercepted responses or mock engines."""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmarks.results import assess


def main():
    from playwright.sync_api import sync_playwright
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='http://127.0.0.1:8000')
    parser.add_argument('--channel', default='msedge')
    parser.add_argument('--cases', type=Path, default=Path('data/reports/full-query-cases.json'))
    parser.add_argument('--output', type=Path, default=Path('docs/evidence/a06-full-browser.json'))
    args = parser.parse_args()
    cases = {c['query_id']: c for c in json.loads(args.cases.read_text(encoding='utf-8'))}
    errors, checks = [], []
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel=args.channel, headless=True)
        version = browser.version
        context = browser.new_context(viewport=dict(width=1440, height=1080), accept_downloads=True)
        page = context.new_page()
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.on('console', lambda message: errors.append(message.text) if message.type == 'error' else None)
        page.goto(args.url)
        page.wait_for_selector('.nav-item')
        assert page.locator('#dataset-badge').inner_text() == '正式快照'
        assert page.locator('#snapshot-id').input_value() == 'snap-full-v4'
        assert not page.locator('#fill-example').is_visible()
        checks.append('real snapshot identity and no artificial example button')

        def choose(qid):
            page.locator('.nav-item').filter(has=page.locator('.nav-id', has_text=qid)).click()
            for key, value in cases[qid]['params'].items():
                page.locator(f'#param-{key}').fill(str(value))

        def submit(case):
            with page.expect_response('**/api/query', timeout=180000) as pending:
                page.locator('#run-query').click()
            response = pending.value.json()
            page.wait_for_function("!document.getElementById('run-query').disabled")
            result = response['results'][0]
            check = assess(result, case, 'snap-full-v4', 'relational', 'v1.1', 100)
            assert check['status'] == 'ok', (case['query_id'], check)
            assert response['comparison']['status'] == 'insufficient'
            assert all(r['error']['code'] == 'ENGINE_NOT_CONFIGURED' and r['execution_ms'] is None for r in response['results'][1:])
            checks.append(f"{case['query_id']}: real HTTP answer, coverage, truncation and unavailable engines")
            return response

        choose('Q07')
        page.locator('#param-actor_id').fill('')
        page.locator('.person-picker summary').click()
        page.get_by_role('searchbox', name='搜索演员姓名').fill('Daniel Radcliffe')
        page.locator('.person-picker').get_by_role('button', name='查找', exact=True).click()
        page.locator('.person-candidate').filter(has_text='nm0705356').click()
        assert page.locator('#param-actor_id').input_value() == 'nm0705356'
        submit(cases['Q07'])
        assert '主演状态未知' in page.locator('#result-content').inner_text()
        checks.append('real name candidate selection fills stable actor ID')
        for qid in ('Q02', 'Q05', 'Q16', 'Q17', 'Q18', 'Q19', 'Q09'):
            choose(qid)
            submit(cases[qid])
        assert page.locator('#result-content tbody tr').count() == 25
        page.get_by_role('button', name='下一页', exact=True).click()
        assert cases['Q09']['rows'][25][0] in page.locator('#result-content tbody tr').first.inner_text()
        checks.append('pagination over real 100-row truncated result')
        page.locator('#param-min_score').fill('5')
        submit(dict(cases['Q09'], params=dict(min_score=5), rows=[]))
        assert '没有符合条件' in page.locator('#result-content').inner_text()
        checks.append('strict score threshold empty success on real data')
        choose('Q20')
        response = submit(cases['Q20'])
        assert page.locator('#result-content tbody tr').count() == 2
        assert '2 个不同来源页' in page.locator('.lineage-note').inner_text()
        assert 'B00003CXI0' in page.locator('#result-content').inner_text()
        page.evaluate('window.scrollTo(0,0)')
        page.screenshot(path=str(args.output.parent / 'a06-full-desktop.png'), full_page=True)
        with page.expect_download() as downloading:
            page.locator('#download-results').click()
        download = downloading.value
        assert download.suggested_filename == 'Q20-snap-full-v4.json'
        assert json.loads(Path(download.path()).read_text(encoding='utf-8')) == response
        checks.append('Harry Potter first-film provenance and actual JSON export')
        page.set_viewport_size(dict(width=390, height=844))
        page.evaluate('window.scrollTo(0,0)')
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        page.screenshot(path=str(args.output.parent / 'a06-full-mobile.png'), full_page=True)
        checks.append('real-data 390px mobile layout has no document-level overflow')
        assert not errors, errors
        context.close()
        browser.close()
    report = dict(checked_at=datetime.now(timezone.utc).isoformat(), passed=True, browser=args.channel, browser_version=version,
                  real_engine='openGauss frozen snap-full-v4', checks=checks, browser_errors=errors,
                  notes=['All application responses use the real database. No HTTP interception.'])
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(dict(passed=True, checks=len(checks), output=str(args.output))))


if __name__ == '__main__':
    main()
