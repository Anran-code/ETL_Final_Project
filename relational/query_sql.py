"""openGauss SQL; business logic follows spark/query_sql.py and the shared fixture."""

# review, source_item and version keys were verified during publication.
MOVIE_REVIEWS = """
    SELECT v.movie_id, sum(r.score) AS score_sum, count(*) AS review_count,
           count(CASE WHEN r.score >= 4 THEN 1 END) AS positive_review_count
    FROM review r
    JOIN source_item s ON s.source_item_id = r.source_item_id
    JOIN version v ON v.version_id = s.version_id
    GROUP BY v.movie_id
"""

YEAR_FILTER = """
    (:year_start IS NULL OR release_year >= :year_start)
    AND (:year_end IS NULL OR release_year < :year_end)
"""


def calendar_groups(period, column):
    return f"""
        SELECT release_year, CAST(EXTRACT({period} FROM release_date) AS INTEGER) AS {column}, count(*) AS movie_count
        FROM movie
        WHERE (:year IS NULL OR release_year = :year)
          AND release_date IS NOT NULL AND release_precision IN ('day', 'month')
        GROUP BY release_year, CAST(EXTRACT({period} FROM release_date) AS INTEGER) ORDER BY release_year, {column}
    """


def popular_actors(trio):
    third_column = ", c.person_id AS actor_c" if trio else ""
    third_join = "JOIN actors c ON c.movie_id = a.movie_id AND b.person_id < c.person_id" if trio else ""
    third_key = ", c.person_id" if trio else ""
    return f"""
        WITH actors AS (
          SELECT c.movie_id, c.person_id FROM credit c
          JOIN movie_genre g ON g.movie_id = c.movie_id
          WHERE c.role = 'actor' AND g.genre_id = :genre_id
        )
        SELECT a.person_id AS actor_a, b.person_id AS actor_b{third_column},
               CAST(sum(coalesce(r.review_count, 0)) AS BIGINT) AS review_count
        FROM actors a JOIN actors b ON a.movie_id = b.movie_id AND a.person_id < b.person_id
        {third_join}
        LEFT JOIN movie_reviews r ON r.movie_id = a.movie_id
        GROUP BY a.person_id, b.person_id{third_key}
        ORDER BY review_count DESC, a.person_id, b.person_id{third_key} LIMIT :top_k
    """


QUERIES = {
    "Q01": f"""SELECT release_year, count(*) AS movie_count FROM movie
               WHERE release_year IS NOT NULL AND {YEAR_FILTER}
               GROUP BY release_year ORDER BY release_year""",
    "Q02": calendar_groups("month", "release_month"),
    "Q03": calendar_groups("quarter", "quarter"),
    "Q04": """WITH observed AS (
                SELECT CAST(EXTRACT(ISODOW FROM first_seen_at) AS INTEGER) AS weekday FROM movie
                WHERE (:start IS NULL OR first_seen_at >= CAST(:start AS TIMESTAMP WITH TIME ZONE))
                  AND (:end IS NULL OR first_seen_at < CAST(:end AS TIMESTAMP WITH TIME ZONE)))
              SELECT weekday, count(*) AS movie_count FROM observed
              WHERE :weekday IS NULL OR weekday = :weekday GROUP BY weekday ORDER BY weekday""",
    "Q05": """SELECT m.movie_id, m.canonical_title AS title, count(v.version_id) AS version_count
              FROM movie m LEFT JOIN version v ON m.movie_id = v.movie_id
              WHERE CAST(:title_movie_ids AS TEXT[]) IS NULL
                 OR m.movie_id = ANY(CAST(:title_movie_ids AS TEXT[]))
              GROUP BY m.movie_id, m.canonical_title ORDER BY m.movie_id""",
    "Q06": """SELECT :director_id AS person_id, count(*) AS movie_count FROM credit
              WHERE role = 'director' AND person_id = :director_id""",
    "Q07": """SELECT :actor_id AS person_id, count(*) AS lead_movie_count FROM credit
              WHERE role = 'actor' AND is_lead = true AND person_id = :actor_id""",
    "Q08": """SELECT :actor_id AS person_id, count(*) AS movie_count FROM credit
              WHERE role = 'actor' AND person_id = :actor_id""",
    "Q09": """SELECT movie_id, score_sum * 1.0 / review_count AS average_score, review_count
              FROM movie_reviews WHERE score_sum * 1.0 / review_count > :min_score ORDER BY movie_id""",
    "Q10": """SELECT movie_id, positive_review_count FROM movie_reviews
              WHERE positive_review_count >= :min_positive_count ORDER BY movie_id""",
    "Q11": """SELECT a.person_id AS actor_a, b.person_id AS actor_b, count(*) AS movie_count
              FROM credit a JOIN credit b ON a.movie_id = b.movie_id AND a.person_id < b.person_id
              WHERE a.role = 'actor' AND b.role = 'actor'
              GROUP BY a.person_id, b.person_id HAVING count(*) >= :min_movies
              ORDER BY movie_count DESC, actor_a, actor_b LIMIT :top_k""",
    "Q12": """SELECT d.person_id AS director_id, a.person_id AS actor_id, count(*) AS movie_count
              FROM credit d JOIN credit a ON d.movie_id = a.movie_id AND d.person_id <> a.person_id
              WHERE d.role = 'director' AND a.role = 'actor'
              GROUP BY d.person_id, a.person_id HAVING count(*) >= :min_movies
              ORDER BY movie_count DESC, director_id, actor_id LIMIT :top_k""",
    "Q13": """SELECT genre_id, count(*) AS movie_count FROM movie_genre
              WHERE :genre_id IS NULL OR genre_id = :genre_id GROUP BY genre_id ORDER BY genre_id""",
    "Q14": popular_actors(False),
    "Q15": popular_actors(True),
    "Q16": f"""SELECT m.movie_id, m.canonical_title AS title, r.score_sum * 1.0 / r.review_count AS average_score,
                      coalesce(r.review_count, 0) AS review_count
               FROM movie m LEFT JOIN movie_reviews r ON r.movie_id = m.movie_id
               WHERE {YEAR_FILTER} AND (:min_score IS NULL OR r.score_sum * 1.0 / r.review_count > :min_score)
                 AND (:genre_id IS NULL OR EXISTS (
                   SELECT 1 FROM movie_genre g WHERE g.movie_id = m.movie_id AND g.genre_id = :genre_id))
                 AND (:director_id IS NULL OR EXISTS (
                   SELECT 1 FROM credit d WHERE d.movie_id = m.movie_id AND d.role = 'director'
                                                          AND d.person_id = :director_id))
                 AND (:actor_id IS NULL OR EXISTS (
                   SELECT 1 FROM credit a WHERE a.movie_id = m.movie_id AND a.role = 'actor'
                                                          AND a.person_id = :actor_id))
               ORDER BY m.movie_id""",
    # Aggregate records first. Each source appears once even when it has no records.
    "Q17": """WITH record_counts AS (
                 SELECT source_item_id, count(*) AS n FROM source_record
                 WHERE source_item_id IS NOT NULL GROUP BY source_item_id
              )
              SELECT count(CASE WHEN s.classification='non_movie' THEN 1 END) AS non_movie_source_count,
                     CAST(coalesce(sum(CASE WHEN s.classification='non_movie' THEN r.n END), 0)
                          AS BIGINT) AS non_movie_record_count,
                     count(CASE WHEN s.classification='unknown' THEN 1 END) AS unknown_source_count,
                     CAST(coalesce(sum(CASE WHEN s.classification='unknown' THEN r.n END), 0)
                          AS BIGINT) AS unknown_record_count
              FROM source_item s LEFT JOIN record_counts r ON s.source_item_id = r.source_item_id
              WHERE s.classification IN ('non_movie','unknown')""",
    "Q18": """SELECT movie_id, canonical_title AS title, evidence_ref FROM movie
              WHERE series_id = :series_id ORDER BY movie_id""",
    "Q19": """SELECT m.movie_id, count(DISTINCT v.version_id) AS version_count,
                     count(s.source_item_id) AS source_page_count, count(s.fetched_at) AS fetched_page_count
              FROM movie m LEFT JOIN version v ON v.movie_id = m.movie_id
              LEFT JOIN source_item s ON s.version_id = v.version_id
              WHERE m.series_id = :series_id GROUP BY m.movie_id ORDER BY m.movie_id""",
    "Q20": """SELECT v.movie_id, v.version_id, s.source_item_id, s.source_url,
                     e.event_id, e.rule_version, e.reason
              FROM version v JOIN lineage_link o ON o.entity_id = v.version_id
                  AND o.entity_type = 'version' AND o.direction = 'output'
              JOIN lineage_event e ON e.event_id = o.event_id AND e.operation = 'source_to_version'
              JOIN lineage_link i ON i.event_id = e.event_id AND i.entity_type = 'source_item'
                  AND i.direction = 'input'
              JOIN source_item s ON s.source_item_id = i.entity_id AND s.version_id = v.version_id
              WHERE v.movie_id = :movie_id ORDER BY v.version_id, s.source_item_id, e.event_id""",
}

# Coverage is computed on the same snapshot and inside the same timed query call.
COVERAGE = {
    "Q01": """SELECT count(CASE WHEN release_year IS NULL THEN 1 END) AS excluded_unknown_year FROM movie""",
    "Q02": """SELECT count(CASE WHEN release_date IS NULL OR coalesce(release_precision, '') NOT IN ('month', 'day') THEN 1 END)
                     AS excluded_insufficient_date_precision
              FROM movie WHERE :year IS NULL OR release_year = :year""",
    "Q07": """SELECT count(CASE WHEN is_lead IS NULL THEN 1 END) AS unknown_lead_status FROM credit
              WHERE role = 'actor' AND person_id = :actor_id""",
    "Q09": """SELECT count(*) AS excluded_movies_without_reviews FROM movie m WHERE NOT EXISTS (SELECT 1 FROM movie_reviews r WHERE m.movie_id = r.movie_id)""",
}
COVERAGE["Q03"] = COVERAGE["Q02"]
