"""Fixed Cypher query catalog. All business aggregates execute in Neo4j."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Query:
    columns: tuple[str, ...]
    cypher: str
    required: tuple[str, ...] = ()
    optional: tuple[str, ...] = ()


QUERIES = {
    'Q01': Query(('release_year', 'movie_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id})
WHERE m.release_year IS NOT NULL AND ($year_start IS NULL OR m.release_year >= $year_start) AND ($year_end IS NULL OR m.release_year < $year_end)
RETURN m.release_year AS release_year, count(DISTINCT m) AS movie_count
ORDER BY release_year''', ('year_start', 'year_end')),
    'Q02': Query(('release_year', 'release_month', 'movie_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id})
WHERE ($year IS NULL OR m.release_year = $year) AND m.release_date IS NOT NULL
  AND m.release_precision IN ['month','day']
RETURN m.release_year AS release_year, date(m.release_date).month AS release_month,
       count(DISTINCT m) AS movie_count ORDER BY release_year, release_month''', ('year',)),
    'Q03': Query(('release_year', 'quarter', 'movie_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id})
WHERE ($year IS NULL OR m.release_year = $year) AND m.release_date IS NOT NULL
  AND m.release_precision IN ['month','day']
RETURN m.release_year AS release_year,
       toInteger(ceil(date(m.release_date).month / 3.0)) AS quarter,
       count(DISTINCT m) AS movie_count ORDER BY release_year, quarter''', ('year',)),
    'Q04': Query(('weekday', 'movie_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id})
WHERE ($start IS NULL OR datetime(m.first_seen_at) >= datetime($start))
  AND ($end IS NULL OR datetime(m.first_seen_at) < datetime($end))
  AND ($weekday IS NULL OR datetime(m.first_seen_at).dayOfWeek = $weekday)
RETURN datetime(m.first_seen_at).dayOfWeek AS weekday, count(DISTINCT m) AS movie_count ORDER BY weekday''', ('start', 'end', 'weekday')),
    'Q05': Query(('movie_id', 'title', 'version_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id})
WHERE toLower(m.canonical_title) CONTAINS toLower($title)
OPTIONAL MATCH (v:Version)-[:VERSION_OF]->(m)
RETURN m.movie_id AS movie_id, m.canonical_title AS title,
       count(DISTINCT v) AS version_count ORDER BY movie_id''', ('title',)),
    'Q06': Query(('person_id', 'movie_count'), '''
OPTIONAL MATCH (p:Person {snapshot_id:$snapshot_id, person_id:$director_id})-[:DIRECTED]->(m:Movie)
RETURN $director_id AS person_id, count(DISTINCT m) AS movie_count''', ('director_id',)),
    'Q07': Query(('person_id', 'lead_movie_count'), '''
OPTIONAL MATCH (p:Person {snapshot_id:$snapshot_id, person_id:$actor_id})-[c:ACTED_IN]->(m:Movie)
WHERE c.is_lead = true
RETURN $actor_id AS person_id, count(DISTINCT m) AS lead_movie_count''', ('actor_id',)),
    'Q08': Query(('person_id', 'movie_count'), '''
OPTIONAL MATCH (p:Person {snapshot_id:$snapshot_id, person_id:$actor_id})-[:ACTED_IN]->(m:Movie)
RETURN $actor_id AS person_id, count(DISTINCT m) AS movie_count''', ('actor_id',)),
    'Q09': Query(('movie_id', 'average_score', 'review_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id})<-[:VERSION_OF]-(:Version)<-[:SOURCE_OF]-(:SourceItem)<-[:REVIEWS_SOURCE]-(r:Review)
WITH DISTINCT m, r
// Canonical scores are integers 1..5. Sum exactly before one division;
// incremental floating-point avg can move an equal score above the threshold.
WITH m, sum(toInteger(r.score)) AS score_sum, count(r) AS review_count
WITH m, toFloat(score_sum) / review_count AS average_score, review_count
WHERE average_score > $min_score
RETURN m.movie_id AS movie_id, average_score, review_count
ORDER BY movie_id''', (), ('min_score',)),
    'Q10': Query(('movie_id', 'positive_review_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id})<-[:VERSION_OF]-(:Version)<-[:SOURCE_OF]-(:SourceItem)<-[:REVIEWS_SOURCE]-(r:Review)
WHERE r.score >= 4
WITH DISTINCT m, r
WITH m, count(r) AS positive_review_count
WHERE positive_review_count >= $min_positive_count
RETURN m.movie_id AS movie_id, positive_review_count ORDER BY movie_id''', (), ('min_positive_count',)),
    'Q11': Query(('actor_a', 'actor_b', 'movie_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id})<-[:ACTED_IN]-(a:Person)
MATCH (m)<-[:ACTED_IN]-(b:Person)
WHERE a.person_id < b.person_id
WITH a, b, count(DISTINCT m) AS movie_count
WHERE movie_count >= $min_movies
RETURN a.person_id AS actor_a, b.person_id AS actor_b, movie_count
ORDER BY movie_count DESC, actor_a, actor_b''', (), ('min_movies', 'top_k')),
    'Q12': Query(('director_id', 'actor_id', 'movie_count'), '''
MATCH (d:Person {snapshot_id:$snapshot_id})-[:DIRECTED]->(m:Movie)<-[:ACTED_IN]-(a:Person)
WHERE d.person_id <> a.person_id
WITH d, a, count(DISTINCT m) AS movie_count
WHERE movie_count >= $min_movies
RETURN d.person_id AS director_id, a.person_id AS actor_id, movie_count
ORDER BY movie_count DESC, director_id, actor_id''', (), ('min_movies', 'top_k')),
    'Q13': Query(('genre_id', 'movie_count'), '''
MATCH (g:Genre {snapshot_id:$snapshot_id})<-[:HAS_GENRE]-(m:Movie)
WHERE $genre_id IS NULL OR g.genre_id = $genre_id
RETURN g.genre_id AS genre_id, count(DISTINCT m) AS movie_count
ORDER BY genre_id''', (), ('genre_id',)),
    'Q14': Query(('actor_a', 'actor_b', 'review_count'), '''
MATCH (g:Genre {snapshot_id:$snapshot_id, genre_id:$genre_id})<-[:HAS_GENRE]-(m:Movie)
// Each review has one source, version and movie. Count once before expanding cast pairs.
OPTIONAL MATCH (m)<-[:VERSION_OF]-(:Version)<-[:SOURCE_OF]-(:SourceItem)<-[:REVIEWS_SOURCE]-(r:Review)
WITH m, count(DISTINCT r) AS reviews
MATCH (a:Person)-[:ACTED_IN]->(m)<-[:ACTED_IN]-(b:Person)
WHERE a.person_id < b.person_id
WITH DISTINCT m, a, b, reviews
WITH a, b, sum(reviews) AS review_count
RETURN a.person_id AS actor_a, b.person_id AS actor_b, review_count
ORDER BY review_count DESC, actor_a, actor_b''', ('genre_id',), ('top_k',)),
    'Q15': Query(('actor_a', 'actor_b', 'actor_c', 'review_count'), '''
MATCH (g:Genre {snapshot_id:$snapshot_id, genre_id:$genre_id})<-[:HAS_GENRE]-(m:Movie)
OPTIONAL MATCH (m)<-[:VERSION_OF]-(:Version)<-[:SOURCE_OF]-(:SourceItem)<-[:REVIEWS_SOURCE]-(r:Review)
WITH m, count(DISTINCT r) AS reviews
MATCH (a:Person)-[:ACTED_IN]->(m)<-[:ACTED_IN]-(b:Person)
MATCH (c:Person)-[:ACTED_IN]->(m)
WHERE a.person_id < b.person_id AND b.person_id < c.person_id
WITH DISTINCT m, a, b, c, reviews
WITH a, b, c, sum(reviews) AS review_count
RETURN a.person_id AS actor_a, b.person_id AS actor_b,
       c.person_id AS actor_c, review_count
ORDER BY review_count DESC, actor_a, actor_b, actor_c''', ('genre_id',), ('top_k',)),
    'Q16': Query(('movie_id', 'title', 'average_score', 'review_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id})
WHERE ($year_start IS NULL OR m.release_year >= $year_start)
  AND ($year_end IS NULL OR m.release_year < $year_end)
  AND ($genre_id IS NULL OR EXISTS { MATCH (m)-[:HAS_GENRE]->(:Genre {genre_id:$genre_id}) })
  AND ($director_id IS NULL OR EXISTS { MATCH (:Person {person_id:$director_id})-[:DIRECTED]->(m) })
  AND ($actor_id IS NULL OR EXISTS { MATCH (:Person {person_id:$actor_id})-[:ACTED_IN]->(m) })
OPTIONAL MATCH (m)<-[:VERSION_OF]-(:Version)<-[:SOURCE_OF]-(:SourceItem)<-[:REVIEWS_SOURCE]-(r:Review)
WITH DISTINCT m, r
WITH m, sum(toInteger(r.score)) AS score_sum, count(r) AS review_count
WITH m, CASE WHEN review_count = 0 THEN null
            ELSE toFloat(score_sum) / review_count END AS average_score, review_count
WHERE $min_score IS NULL OR average_score > $min_score
RETURN m.movie_id AS movie_id, m.canonical_title AS title,
       average_score, review_count ORDER BY movie_id''', (),
                ('year_start', 'year_end', 'genre_id', 'director_id', 'actor_id', 'min_score')),
    'Q17': Query(('non_movie_source_count', 'non_movie_record_count',
                  'unknown_source_count', 'unknown_record_count'), '''
MATCH (s:SourceItem {snapshot_id:$snapshot_id})
WHERE s.classification IN ['non_movie','unknown']
// A record belongs to one source. Bound the distinct set to one source at a time.
WITH s.classification AS kind, COUNT { MATCH (r:SourceRecord)-[:RECORD_OF]->(s) RETURN DISTINCT r } AS n
RETURN count(CASE WHEN kind='non_movie' THEN 1 END) AS non_movie_source_count,
       sum(CASE WHEN kind='non_movie' THEN n ELSE 0 END) AS non_movie_record_count,
       count(CASE WHEN kind='unknown' THEN 1 END) AS unknown_source_count,
       sum(CASE WHEN kind='unknown' THEN n ELSE 0 END) AS unknown_record_count'''),
    'Q18': Query(('movie_id', 'title', 'evidence_ref'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id, series_id:$series_id})
RETURN m.movie_id AS movie_id, m.canonical_title AS title,
       m.evidence_ref AS evidence_ref ORDER BY m.release_year, movie_id''', ('series_id',)),
    'Q19': Query(('movie_id', 'version_count', 'source_page_count',
                  'fetched_page_count'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id, series_id:$series_id})
OPTIONAL MATCH (v:Version)-[:VERSION_OF]->(m)
OPTIONAL MATCH (s:SourceItem)-[:SOURCE_OF]->(v)
RETURN m.movie_id AS movie_id, count(DISTINCT v) AS version_count,
       count(DISTINCT s) AS source_page_count,
       count(DISTINCT CASE WHEN s.fetched_at IS NOT NULL THEN s END) AS fetched_page_count
ORDER BY movie_id''', ('series_id',)),
    'Q20': Query(('movie_id', 'version_id', 'source_item_id', 'source_url',
                  'event_id', 'rule_version', 'reason'), '''
MATCH (m:Movie {snapshot_id:$snapshot_id, movie_id:$movie_id})<-[:VERSION_OF]-(v:Version)<-[:SOURCE_OF]-(s:SourceItem)
OPTIONAL MATCH (e:LineageEvent)-[:LINEAGE_INPUT]->(s)
WHERE e.operation = 'source_to_version' AND (e)-[:LINEAGE_OUTPUT]->(v)
RETURN m.movie_id AS movie_id, v.version_id AS version_id,
       s.source_item_id AS source_item_id, s.source_url AS source_url,
       e.event_id AS event_id, e.rule_version AS rule_version, e.reason AS reason
ORDER BY version_id, source_item_id, event_id''', ('movie_id',)),
}
