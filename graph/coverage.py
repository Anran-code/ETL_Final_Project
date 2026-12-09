"""Coverage fields follow the shared contract and existing Spark names."""
COVERAGE = {
    'Q01': '''MATCH (m:Movie {snapshot_id:$snapshot_id}) WHERE m.release_year IS NULL
RETURN count(m) AS excluded_unknown_year''',
    'Q02': '''MATCH (m:Movie {snapshot_id:$snapshot_id}) WHERE ($year IS NULL OR m.release_year=$year)
AND (m.release_date IS NULL OR NOT coalesce(m.release_precision,'') IN ['month','day'])
RETURN count(m) AS excluded_insufficient_date_precision''',
    'Q07': '''MATCH (:Person {snapshot_id:$snapshot_id, person_id:$actor_id})-[r:ACTED_IN]->(:Movie)
WHERE r.is_lead IS NULL RETURN count(r) AS unknown_lead_status''',
    'Q09': '''MATCH (m:Movie {snapshot_id:$snapshot_id})
WHERE NOT EXISTS { MATCH (m)<-[:VERSION_OF]-(:Version)<-[:SOURCE_OF]-(:SourceItem)<-[:REVIEWS_SOURCE]-(:Review) }
RETURN count(m) AS excluded_movies_without_reviews''',
}
COVERAGE['Q03'] = COVERAGE['Q02']
