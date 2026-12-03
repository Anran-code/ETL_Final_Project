"""Resumable source download with a provenance receipt; no third-party packages."""
import argparse
import json
import time
import urllib.request
from pathlib import Path
from etl.pipeline import file_hash, now


def download(url, destination):
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    receipt = destination.with_suffix(destination.suffix + '.receipt.json')
    if destination.exists():
        if not receipt.exists():
            raise ValueError('Existing file has no receipt')
        data = json.loads(receipt.read_text())
        if data['url'] != url or data['sha256'] != file_hash(destination):
            raise ValueError('Existing source does not match receipt')
        return data
    partial = destination.with_suffix(destination.suffix + '.part')
    for attempt in range(5):
        offset = partial.stat().st_size if partial.exists() else 0
        request = urllib.request.Request(url, headers={'Range': f'bytes={offset}-'} if offset else {})
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                if offset and (response.status != 206 or not response.headers.get('Content-Range', '').startswith(f'bytes {offset}-')):
                    raise ValueError('Server did not honor resume range')
                expected = int(response.headers['Content-Length']) + offset
                with partial.open('ab' if offset else 'wb') as stream:
                    last = time.monotonic()
                    while chunk := response.read(1024 * 1024):
                        stream.write(chunk)
                        if time.monotonic() - last > 15:
                            print(f'{destination.name}: {stream.tell()}/{expected} bytes', flush=True)
                            last = time.monotonic()
                if partial.stat().st_size != expected:
                    raise OSError('Incomplete download')
                data = {'url': url, 'retrieved_at': now(), 'bytes': expected,
                        'etag': response.headers.get('ETag'), 'sha256': file_hash(partial)}
                partial.rename(destination)
                receipt.write_text(json.dumps(data, indent=2), encoding='utf-8')
                return data
        except (OSError, TimeoutError):
            if attempt == 4:
                raise
            time.sleep(2)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('url')
    parser.add_argument('destination')
    args = parser.parse_args()
    print(json.dumps(download(args.url, args.destination), indent=2))
