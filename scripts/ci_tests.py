"""CI fails on missing required engine cases, skipped tests, or any test failure."""
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
REQUIRED = {
    'test_three_engine_acceptance.ThreeEngineAcceptanceTests.test_incomplete_workloads_and_mismatched_receipts_are_rejected',
    'test_three_engine_acceptance.ThreeEngineAcceptanceTests.test_three_engine_gate_checks_answers_order_and_provenance',
    'test_acceptance.AcceptanceTests.test_incomplete_or_empty_answers_cannot_pass_full_acceptance',
    'test_manifest.ManifestTests.test_missing_or_invalid_checksum_produces_rejected_receipt',
    'test_reference.ReferenceTests.test_calendar_answers_accept_basic_and_extended_iso_dates',
    'test_relational.RelationalTests.test_unicode_title_search_and_basic_date_match_independent_answers',
    'test_app.AppTests.test_nullable_snapshot_and_numeric_score_follow_shared_contract',
    'test_app.AppTests.test_api_docs_are_local_and_keep_strict_csp',
    'test_app.AppTests.test_historical_benchmarks_keep_parameter_cases_separate',
    'test_app.AppTests.test_invalid_requests_rejected_before_dispatch',
    'test_app.AppTests.test_different_snapshots_results_and_float_tolerance',
    'test_app.AppTests.test_timeout_remains_bounded_and_late_result_does_not_replace_failure',
    'test_app_relational.AppRelationalTests.test_all_twenty_http_queries_against_independent_answers',
    'test_spark_load.ParquetLoadTests.test_publish_empty_entities_replay_and_isolate_failure',
    'test_spark_queries.SparkQueryTests.test_query_contract',
    'test_spark_queries.SparkQueryTests.test_limits_threshold_and_failures',
    'test_spark_schema.SparkInputTests.test_field_types_and_empty_entity',
    'test_spark_summary.SummaryPublicationTests.test_incomplete_stale_and_damaged_summary_are_rejected',
    'test_relational.RelationalTests.test_all_twenty_queries',
    'test_relational.RelationalTests.test_bad_packages_rollback_and_leave_existing_snapshot_usable',
    'test_relational.RelationalTests.test_empty_entities_and_self_collaboration',
    'test_relational.RelationalTests.test_classification_counts_and_multiple_provenance_events',
    'test_relational.RelationalTests.test_missing_precision_no_reviews_threshold_utc_and_exclusive_end',
    'test_relational.RelationalTests.test_params_literal_search_limits_timeout_and_offline',
    'test_relational.RelationalTests.test_replay_and_tampered_source',
    'test_relational.RelationalTests.test_copy_and_insert_preserve_text_and_nulls',
    'test_relational.RelationalTests.test_optimization_roundtrip_matches_all_twenty_answers',
    'test_reference.ReferenceTests.test_independent_answers_match_twenty_hand_authored_cases',
}


def test_ids(suite):
    for test in suite:
        if isinstance(test, unittest.TestSuite):
            yield from test_ids(test)
        else:
            yield test.id()


def accepted(result, discovered):
    return (result.wasSuccessful() and not result.skipped and result.testsRun > 0
            and REQUIRED.issubset(discovered))


def main():
    suite = unittest.defaultTestLoader.discover(str(ROOT / 'tests'))
    discovered = set(test_ids(suite))
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    passed = accepted(result, discovered)
    evidence = {
        'passed': passed, 'tests_run': result.testsRun,
        'discovered': sorted(discovered), 'missing_required': sorted(REQUIRED - discovered),
        'skipped': [(t.id(), reason) for t, reason in result.skipped],
        'failures': len(result.failures), 'errors': len(result.errors),
    }
    destination = ROOT / 'data/ci/tests.json'
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(evidence, indent=2) + '\n', encoding='utf-8')
    if not passed:
        print('CI failed: tests must pass, required engine cases must exist, and no tests may be skipped.', file=sys.stderr)
    return 0 if passed else 1


if __name__ == '__main__':
    raise SystemExit(main())
