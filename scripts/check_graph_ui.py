"""Browser acceptance for a running graph-enabled unified app and lineage browser."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, urlencode

from playwright.sync_api import sync_playwright


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='http://127.0.0.1:8000')
    parser.add_argument('--movie-id', default='tt0241527')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    checks, errors = [], []
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(channel='msedge', headless=True)
        page = browser.new_page(viewport={'width':1440,'height':1000})
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.goto(args.url, wait_until='networkidle')
        page.locator('.nav-item').first.wait_for()
        page.locator('.nav-item').filter(has_text='Q20').click()
        page.locator('#param-movie_id').fill(args.movie_id)
        with page.expect_response(lambda r:r.url.endswith('/api/query') and r.request.method=='POST', timeout=180000) as pending:
            page.locator('#run-query').click()
        response = pending.value.json()
        result = next(r for r in response['results'] if r['engine']=='graph')
        assert result['status']=='ok', result
        page.locator('#tab-graph').click()
        assert page.locator('#result-content tbody tr').count()==result['row_count']
        assert result['source_manifest_sha256'] in page.locator('#result-content').inner_text()
        assert page.locator('.engine-card.graph .engine-time').inner_text() != '—'
        checks.append('Unified page executes real graph Q20 and displays rows, hash and timing')
        page.screenshot(path=str(args.output.with_name('member-c-app-desktop.png')), full_page=True)
        with page.expect_popup() as popup:
            page.locator('#graph-browser-link').click()
        lineage = popup.value
        lineage.wait_for_load_state('networkidle')
        sid = response['snapshot_id']
        assert sid in lineage.locator('body').inner_text()
        origin = urlsplit(lineage.url)
        base = urlunsplit((origin.scheme,origin.netloc,'','',''))
        bad = lineage.request.get(base+'/?snapshot_id=wrong-snapshot')
        assert bad.status == 409
        lineage.goto(base+'/movie/'+args.movie_id, wait_until='networkidle')
        assert args.movie_id in lineage.locator('body').inner_text()
        detail = lineage.request.get(base+'/api/movie/'+args.movie_id).json()
        assert detail['snapshot_id']==sid and len(detail['sources'])>0
        assert all(s['records'] for s in detail['sources'])
        lineage.screenshot(path=str(args.output.with_name('member-c-lineage-desktop.png')), full_page=True)
        checks.append('Lineage entry validates snapshot; movie details expose sources, rules and raw locators')
        page.set_viewport_size({'width':390,'height':844})
        page.screenshot(path=str(args.output.with_name('member-c-app-mobile.png')), full_page=True)
        assert not errors, errors
        report = dict(checked_at=datetime.now(timezone.utc).isoformat(), snapshot_id=sid,
            source_manifest_sha256=result['source_manifest_sha256'], browser=browser.version,
            checks=checks, errors=errors, query_result=result,
            source_count=len(detail['sources']),
            note='Local real graph integration; not A/B human sign-off or three-engine acceptance.')
        args.output.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
        browser.close()


if __name__=='__main__':
    main()
