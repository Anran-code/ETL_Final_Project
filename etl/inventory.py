"""Count and validate the entire source before selecting any films."""
import argparse
import json
from collections import Counter
from pathlib import Path
from etl.pipeline import read_records, file_hash, now, checked_review


def inventory(path):
    path = Path(path)
    counts, invalid, encodings = Counter(), Counter(), Counter()
    total = replacement = 0
    for _, fields, raw in read_records(path):
        total += 1
        counts[fields.get('product/productId', '')] += 1
        encodings[fields['_encoding']] += 1
        replacement += '\ufffd' in raw
        _, reason = checked_review(fields)
        if reason:
            invalid[reason] += 1
        if total % 500000 == 0:
            print(f'Inventory: {total} records, {len(counts)} product IDs', flush=True)
    result = {'sha256': file_hash(path), 'created_at': now(), 'record_count': total,
              'product_counts': dict(counts), 'invalid_counts': dict(invalid),
              'records_with_decode_replacement': replacement, 'encoding_counts': dict(encodings),
              'parser_version': 'product-boundary-v2', 'gzip_fully_read': True}
    output = path.with_suffix(path.suffix + '.inventory.json')
    output.write_text(json.dumps(result), encoding='utf-8')
    print(json.dumps({k: v for k, v in result.items() if k != 'product_counts'}), flush=True)
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('input')
    args = parser.parse_args()
    inventory(args.input)
