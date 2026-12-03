"""Complete the immutable SNAP archive using checked HTTP byte ranges."""
import concurrent.futures
import json
import shutil
import urllib.request
from pathlib import Path
from etl.pipeline import file_hash, now


def finish(url, destination):
    destination = Path(destination)
    partial = destination.with_suffix(destination.suffix + '.part')
    with urllib.request.urlopen(urllib.request.Request(url, method='HEAD'), timeout=30) as response:
        total = int(response.headers['Content-Length'])
        etag = response.headers['ETag']
    offset = partial.stat().st_size if partial.exists() else 0
    if offset > total or destination.exists():
        raise ValueError('Invalid destination state')
    parts = destination.parent / (destination.name + '.ranges')
    parts.mkdir(exist_ok=True)
    def fetch(bounds):
        start, end = bounds
        path = parts / f'{start}-{end}'
        for attempt in range(5):
            try:
                request = urllib.request.Request(url, headers={'Range': f'bytes={start}-{end}', 'If-Range': etag})
                with urllib.request.urlopen(request, timeout=60) as response, path.open('wb') as stream:
                    if response.status != 206 or response.headers.get('Content-Range') != f'bytes {start}-{end}/{total}':
                        raise ValueError('Range or source version mismatch')
                    shutil.copyfileobj(response, stream, 1024 * 1024)
                if path.stat().st_size != end-start+1:
                    raise OSError('Incomplete range')
                print(f'Completed range {start}-{end}', flush=True)
                return path
            except OSError:
                if attempt == 4:
                    raise
    bounds = [(start, min(start+64*1024*1024, total)-1) for start in range(offset, total, 64*1024*1024)]
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        paths = list(pool.map(fetch, bounds))
    assembled = destination.with_suffix(destination.suffix + '.assembled')
    with assembled.open('wb') as stream:
        if partial.exists():
            with partial.open('rb') as old:
                shutil.copyfileobj(old, stream, 1024*1024)
        for path in paths:
            with path.open('rb') as chunk:
                shutil.copyfileobj(chunk, stream, 1024*1024)
    if assembled.stat().st_size != total:
        raise ValueError('Assembled size mismatch')
    receipt = {'url': url, 'retrieved_at': now(), 'bytes': total, 'etag': etag, 'sha256': file_hash(assembled)}
    assembled.rename(destination)
    destination.with_suffix(destination.suffix + '.receipt.json').write_text(json.dumps(receipt, indent=2))
    print(json.dumps(receipt), flush=True)


if __name__ == '__main__':
    finish('https://snap.stanford.edu/data/movies.txt.gz', 'data/raw/movies.txt.gz')
