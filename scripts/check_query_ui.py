"""Browser checks against a running artificial-fixture app; optional Playwright/Edge dependency."""
import argparse
import json
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import sync_playwright


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='http://127.0.0.1:8000')
    parser.add_argument('--channel', default='msedge')
    parser.add_argument('--output', type=Path, default=Path('docs/evidence/a06-browser.json'))
    args = parser.parse_args()
    checks, errors = [], []
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(channel=args.channel, headless=True)
        browser_version = browser.version
        context = browser.new_context(viewport=dict(width=1440, height=1080), locale='zh-CN')
        page = context.new_page()
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.on('console', lambda message: errors.append(message.text) if message.type == 'error' else None)
        page.goto(args.url, wait_until='networkidle')
        page.locator('.nav-item').first.wait_for()
        assert page.locator('.nav-item').count() == 20
        assert '人工样本' in page.locator('#dataset-badge').inner_text(), 'Use only the artificial fixture server for this check'
        checks.append('20 categorized queries and explicit artificial dataset label')

        def choose(qid):
            page.locator('.nav-item').filter(has_text=qid).click()

        def submit():
            with page.expect_response(lambda response: response.url.endswith('/api/query') and response.request.method == 'POST') as pending:
                page.locator('#run-query').click()
            response = pending.value.json()
            page.wait_for_function("!document.getElementById('run-query').disabled")
            return response

        choose('Q09')
        response = submit()
        assert response['results'][0]['status'] == 'ok', response
        assert page.locator('#result-content tbody tr').count() == 2
        assert '—' in page.locator('.engine-card.spark .engine-time').inner_text()
        assert '—' in page.locator('.engine-card.graph .engine-time').inner_text()
        assert '不足两个' in page.locator('#comparison').inner_text()
        assert page.locator('#timing-chart progress').count() == 1
        checks.append('real openGauss Q09; absent engines have no zero timing or fake rows')
        page.locator('#tab-graph').click()
        assert '尚未配置' in page.locator('#result-content').inner_text()
        page.locator('#tab-relational').click()
        page.locator('#param-min_score').fill('4')
        submit()
        assert '没有符合条件' in page.locator('#result-content').inner_text()
        checks.append('strict score threshold and distinct empty-success state')
        choose('Q16'); page.locator('#fill-example').click(); submit()
        assert page.locator('#result-content tbody tr').count() == 1
        assert 'm1' in page.locator('#result-content tbody').inner_text()
        checks.append('combined filter form and artificial example')
        choose('Q20'); page.locator('#fill-example').click(); response = submit()
        assert page.locator('#result-content tbody tr').count() == 3
        assert '3 个不同来源页' in page.locator('.lineage-note').inner_text()
        page.screenshot(path=str(args.output.parent / 'a06-query-desktop.png'), full_page=True)
        with page.expect_download() as downloading:
            page.locator('#download-results').click()
        download = downloading.value
        assert download.suggested_filename == 'Q20-fixture-a-v1.json'
        assert json.loads(Path(download.path()).read_text(encoding='utf-8')) == response
        checks.append('real provenance details and JSON export')
        page.set_viewport_size(dict(width=390, height=844))
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
        page.screenshot(path=str(args.output.parent / 'a06-query-mobile.png'), full_page=True)
        checks.append('390px mobile layout has no document-level horizontal overflow')
        page.set_viewport_size(dict(width=1440, height=1080))
        page.locator('#query-search').fill('Q05')
        assert page.locator('.nav-item').count() == 1
        choose('Q05'); page.locator('#query-search').fill('')
        submit()
        checks.append('query directory search')

        # Test-only HTTP interception covers large results and adversarial text;
        # screenshots above and normal app responses use real database execution.
        template = deepcopy(response)
        template.update(query_id='Q05', params={'title': ''})
        result = template['results'][0]
        result.update(query_id='Q05', columns=['movie_id', 'title', 'version_count'],
                      rows=[[f'm{i:02}', '<img src=x onerror=window.__xss=1>', 2] for i in range(60)],
                      row_count=60, truncated=True, coverage={})
        for failed in template['results'][1:]:
            failed['query_id'] = 'Q05'
        def intercepted(route):
            route.fulfill(status=200, content_type='application/json', body=json.dumps(template))
        page.route('**/api/query', intercepted)
        submit()
        assert page.locator('#result-content tbody tr').count() == 25
        assert '<img' in page.locator('#result-content tbody').inner_text()
        assert page.locator('#result-content img').count() == 0
        assert page.evaluate('window.__xss === undefined')
        page.get_by_role('button', name='下一页', exact=True).click()
        assert 'm25' in page.locator('#result-content tbody tr').first.inner_text()
        checks.append('mocked 60-row truncation/pagination and text-only XSS rendering')
        template['comparison'] = dict(status='snapshot_mismatch', message='源 manifest 不同，不能比较', details=[])
        submit()
        assert page.locator('#comparison.danger').count() == 1
        assert page.locator('#timing-chart progress').count() == 0
        checks.append('mocked snapshot mismatch suppresses performance chart')
        page.unroute('**/api/query', intercepted)
        assert not errors, errors
        context.close(); browser.close()
    report = dict(checked_at=datetime.now(timezone.utc).isoformat(), passed=True, browser=args.channel, browser_version=browser_version,
                  real_engine='openGauss artificial fixture', checks=checks, browser_errors=errors,
                  notes=['Large-result and mismatch UI checks use test-only request interception. No production mock engine exists.'])
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(dict(passed=True, checks=len(checks), output=str(args.output))))


if __name__ == '__main__':
    main()
