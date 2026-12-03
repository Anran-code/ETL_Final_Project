"""Check the handoff dataset against independent cross-engine query answers."""
import itertools
import json
import tempfile
import unittest
from collections import Counter, defaultdict
from pathlib import Path

from etl.pipeline import build_snapshot


class HandoffTests(unittest.TestCase):
    def test_expected_queries(self):
        fixture = Path(__file__).parent / 'fixtures' / 'integration'
        expected = json.loads((fixture / 'expected.json').read_text())
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory) / 'snapshot'
            manifest = build_snapshot(fixture / 'snap.txt', fixture / 'catalog.json', out, 'handoff')
            def rows(entity):
                return [json.loads(line) for line in (out / f'{entity}.jsonl').read_text(encoding='utf-8').splitlines()]
            for entity, key in [('source_record', 'records'), ('movie', 'movies'), ('version', 'versions'),
                                ('source_item', 'sources'), ('review', 'reviews')]:
                self.assertEqual(manifest['counts'][entity], expected[key])
            self.assertEqual(manifest['final_status_counts'], expected['statuses'])
            versions = {r['version_id']: r['movie_id'] for r in rows('version')}
            sources = {r['source_item_id']: versions.get(r['version_id']) for r in rows('source_item')}
            scores = defaultdict(list)
            for r in rows('review'):
                scores[sources[r['source_item_id']]].append(r['score'])
            self.assertEqual({m: sum(v) / len(v) for m, v in scores.items()}, expected['movie_average_score'])
            actors = defaultdict(set)
            for r in rows('credit'):
                if r['role'] == 'actor':
                    actors[r['movie_id']].add(r['person_id'])
            action = {r['movie_id'] for r in rows('movie_genre') if r['genre_id'] == 'action'}
            pairs, action_pairs, triples = Counter(), Counter(), Counter()
            for movie, people in actors.items():
                for combo in itertools.combinations(sorted(people), 2):
                    key = ','.join(combo)
                    pairs[key] += 1
                    if movie in action:
                        action_pairs[key] += len(scores[movie])
                if movie in action:
                    for combo in itertools.combinations(sorted(people), 3):
                        triples[','.join(combo)] += len(scores[movie])
            self.assertEqual(dict(pairs), expected['actor_pair_movie_counts'])
            self.assertEqual(dict(action_pairs), expected['action_pair_review_counts'])
            self.assertEqual(dict(triples), expected['action_triple_review_counts'])


if __name__ == '__main__':
    unittest.main()
