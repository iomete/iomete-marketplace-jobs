import unittest
from datetime import datetime, timezone

import polars as pl

from history import (
    FindingStatus,
    compare_findings,
    count_by_status,
    finding_fingerprint,
)
from models import Finding, Severity, UnevaluatedScope
from persistence import build_finding_records, current_findings_from_records
from rules import evaluate_access_key_variation, run_rules


def finding(
    *,
    rule_id="MC001",
    catalog="finance",
    storage=None,
    managers=(),
    consumers=(),
    details="details",
    evidence=(),
):
    return Finding(
        rule_id=rule_id,
        severity=Severity.HIGH,
        title="Test finding",
        catalog=catalog,
        storage=storage,
        managers=managers,
        consumers=consumers,
        evidence=evidence,
        details=details,
        impact="impact",
        recommendation="recommendation",
    )


class TestFindingFingerprint(unittest.TestCase):
    def test_same_finding_has_same_fingerprint(self):
        first = finding(
            rule_id="MC001",
            catalog="finance",
        )

        second = finding(
            rule_id="MC001",
            catalog="finance",
        )

        self.assertEqual(
            finding_fingerprint(first),
            finding_fingerprint(second),
        )

    def test_reporting_text_does_not_change_fingerprint(self):
        first = finding(
            details="old wording",
            evidence=("old evidence",),
        )

        second = finding(
            details="new improved wording",
            evidence=("different evidence",),
        )

        self.assertEqual(
            finding_fingerprint(first),
            finding_fingerprint(second),
        )

    def test_different_rule_has_different_fingerprint(self):
        first = finding(
            rule_id="MC001",
        )

        second = finding(
            rule_id="MC002",
            managers=("a2",),
        )

        self.assertNotEqual(
            finding_fingerprint(first),
            finding_fingerprint(second),
        )

    def test_mc001_manager_set_change_remains_same_issue(self):
        first = finding(
            rule_id="MC001",
            catalog="shared_ref",
            managers=("east", "west"),
        )

        second = finding(
            rule_id="MC001",
            catalog="shared_ref",
            managers=("east", "north", "west"),
        )

        self.assertEqual(
            finding_fingerprint(first),
            finding_fingerprint(second),
        )

    def test_mc002_environment_is_part_of_identity(self):
        first = finding(
            rule_id="MC002",
            catalog="finance",
            managers=("a2",),
        )

        second = finding(
            rule_id="MC002",
            catalog="finance",
            managers=("a3",),
        )

        self.assertNotEqual(
            finding_fingerprint(first),
            finding_fingerprint(second),
        )

    def test_mc003_trailing_storage_slash_is_normalized(self):
        first = finding(
            rule_id="MC003",
            catalog="finance",
            storage="s3://finance-bucket",
        )

        second = finding(
            rule_id="MC003",
            catalog="finance",
            storage="s3://finance-bucket/",
        )

        self.assertEqual(
            finding_fingerprint(first),
            finding_fingerprint(second),
        )

    def test_mc003_consumer_changes_do_not_create_new_issue(self):
        first = finding(
            rule_id="MC003",
            catalog="finance",
            storage="s3://finance",
            consumers=("a2", "a3"),
        )

        second = finding(
            rule_id="MC003",
            catalog="finance",
            storage="s3://finance",
            consumers=("a2", "a3", "a4"),
        )

        self.assertEqual(
            finding_fingerprint(first),
            finding_fingerprint(second),
        )

    def test_mc004_consumer_is_part_of_identity(self):
        first = finding(
            rule_id="MC004",
            catalog="finance_external",
            storage="s3://finance",
            consumers=("a2",),
        )

        second = finding(
            rule_id="MC004",
            catalog="finance_external",
            storage="s3://finance",
            consumers=("a3",),
        )

        self.assertNotEqual(
            finding_fingerprint(first),
            finding_fingerprint(second),
        )

    def test_mc004_storage_trailing_slash_is_normalized(self):
        first = finding(
            rule_id="MC004",
            catalog="finance_external",
            storage="s3://finance",
            consumers=("a2",),
        )

        second = finding(
            rule_id="MC004",
            catalog="finance_external",
            storage="s3://finance/",
            consumers=("a2",),
        )

        self.assertEqual(
            finding_fingerprint(first),
            finding_fingerprint(second),
        )


class TestFindingComparison(unittest.TestCase):
    def test_first_run_marks_everything_new(self):
        current = [
            finding(
                catalog="finance",
            ),
            finding(
                catalog="sales",
            ),
        ]

        deltas = compare_findings(
            current_findings=current,
            previous_findings=[],
        )

        self.assertEqual(
            len(deltas),
            2,
        )

        self.assertTrue(all(delta.status == FindingStatus.NEW for delta in deltas))

    def test_existing_finding_is_ongoing(self):
        previous = [
            finding(
                catalog="finance",
                details="old details",
            )
        ]

        current = [
            finding(
                catalog="finance",
                details="new details",
            )
        ]

        deltas = compare_findings(
            current_findings=current,
            previous_findings=previous,
        )

        self.assertEqual(
            len(deltas),
            1,
        )

        self.assertEqual(
            deltas[0].status,
            FindingStatus.ONGOING,
        )

    def test_missing_current_finding_is_resolved_when_its_scope_was_rescanned(self):
        previous = [
            finding(
                catalog="finance",
                managers=("a2", "a3"),
            )
        ]

        deltas = compare_findings(
            current_findings=[],
            previous_findings=previous,
            successful_environments={"a2", "a3"},
        )

        self.assertEqual(
            len(deltas),
            1,
        )

        self.assertEqual(
            deltas[0].status,
            FindingStatus.RESOLVED,
        )

    def test_mixed_weekly_changes(self):
        previous = [
            finding(
                catalog="finance",
            ),
            finding(
                catalog="sales",
                managers=("a2",),
            ),
        ]

        current = [
            finding(
                catalog="finance",
            ),
            finding(
                catalog="supply_chain",
            ),
        ]

        deltas = compare_findings(
            current_findings=current,
            previous_findings=previous,
            successful_environments={"a2"},
        )

        statuses = {delta.finding.catalog: delta.status for delta in deltas}

        self.assertEqual(
            statuses["finance"],
            FindingStatus.ONGOING,
        )

        self.assertEqual(
            statuses["supply_chain"],
            FindingStatus.NEW,
        )

        self.assertEqual(
            statuses["sales"],
            FindingStatus.RESOLVED,
        )

    def test_duplicate_current_identity_fails_loudly(self):
        current = [
            finding(
                catalog="finance",
            ),
            finding(
                catalog="finance",
            ),
        ]

        with self.assertRaises(ValueError):
            compare_findings(
                current_findings=current,
                previous_findings=[],
            )

    def test_status_counts(self):
        previous = [
            finding(
                catalog="finance",
            ),
            finding(
                catalog="sales",
                managers=("a2",),
            ),
        ]

        current = [
            finding(
                catalog="finance",
            ),
            finding(
                catalog="supply_chain",
            ),
        ]

        deltas = compare_findings(
            current_findings=current,
            previous_findings=previous,
            successful_environments={"a2"},
        )

        counts = count_by_status(deltas)

        self.assertEqual(
            counts[FindingStatus.NEW],
            1,
        )

        self.assertEqual(
            counts[FindingStatus.ONGOING],
            1,
        )

        self.assertEqual(
            counts[FindingStatus.RESOLVED],
            1,
        )

    def test_missing_finding_is_unverified_when_its_scope_was_not_fully_rescanned(self):
        # A failed environment and a removed one look the same here.
        previous = [
            finding(
                catalog="finance",
                managers=("a2", "a3"),
            )
        ]

        deltas = compare_findings(
            current_findings=[],
            previous_findings=previous,
            successful_environments={"a2"},
        )

        self.assertEqual(
            len(deltas),
            1,
        )

        self.assertEqual(
            deltas[0].status,
            FindingStatus.UNVERIFIED,
        )

    def test_absent_finding_with_partially_scanned_scope_is_unverified_not_dropped(self):
        previous = [
            finding(
                catalog="finance",
                managers=("a2",),
            ),
            finding(
                catalog="sales",
                managers=("a2", "a3"),
            ),
        ]

        current = [
            finding(
                catalog="finance",
                managers=("a2",),
            ),
            finding(
                catalog="supply_chain",
            ),
        ]

        deltas = compare_findings(
            current_findings=current,
            previous_findings=previous,
            successful_environments={"a2"},
        )

        statuses = {delta.finding.catalog: delta.status for delta in deltas}

        self.assertEqual(
            statuses,
            {
                "finance": FindingStatus.ONGOING,
                "supply_chain": FindingStatus.NEW,
                "sales": FindingStatus.UNVERIFIED,
            },
        )

    def test_finding_survives_multiple_unverified_runs_then_becomes_ongoing(self):
        original = finding(
            catalog="finance",
            managers=("a2", "a3"),
        )

        run_two = compare_findings(
            current_findings=[],
            previous_findings=[original],
            successful_environments={"a2"},
        )

        self.assertEqual(run_two[0].status, FindingStatus.UNVERIFIED)

        run_three = compare_findings(
            current_findings=[],
            previous_findings=[run_two[0].finding],
            successful_environments={"a2"},
        )

        self.assertEqual(run_three[0].status, FindingStatus.UNVERIFIED)

        run_four = compare_findings(
            current_findings=[original],
            previous_findings=[run_three[0].finding],
            successful_environments={"a2", "a3"},
        )

        self.assertEqual(run_four[0].status, FindingStatus.ONGOING)

    def test_finding_survives_multiple_unverified_runs_then_resolves(self):
        original = finding(
            catalog="finance",
            managers=("a2", "a3"),
        )

        run_two = compare_findings(
            current_findings=[],
            previous_findings=[original],
            successful_environments={"a2"},
        )

        self.assertEqual(run_two[0].status, FindingStatus.UNVERIFIED)

        run_three = compare_findings(
            current_findings=[],
            previous_findings=[run_two[0].finding],
            successful_environments={"a2"},
        )

        self.assertEqual(run_three[0].status, FindingStatus.UNVERIFIED)

        run_four = compare_findings(
            current_findings=[],
            previous_findings=[run_three[0].finding],
            successful_environments={"a2", "a3"},
        )

        self.assertEqual(run_four[0].status, FindingStatus.RESOLVED)


INTERNAL_SALES = "http://s/internal/catalogs/sales"


class TestRepeatedRunThroughPersistence(unittest.TestCase):
    def test_second_identical_run_marks_every_finding_ongoing(self):
        rows = [
            {
                "env_name": env,
                "name": name,
                "catalogType_classification": classification,
                "catalogType_type": "iceberg",
                "catalogType_subtype": "rest",
                "properties_uri": uri,
                "lakehouseDir": storage,
                "credentials_endpoint": "https://objects",
                "credentials_accessKey": key,
            }
            for env, name, classification, uri, storage, key in [
                ("a1", "sales", "internal", INTERNAL_SALES, "s3a://l/sales/", "K1"),
                ("a2", "sales", "internal", INTERNAL_SALES, "s3a://l/sales", "K2"),
                ("a2", "ext", "external", "https://cp/catalogs/x", "s3a://l/x", "K2"),
            ]
        ]
        environments = {"a1", "a2"}

        def run(previous_findings):
            findings = [
                finding
                for result in run_rules(pl.DataFrame(rows))
                for finding in result.findings
            ]
            return compare_findings(findings, previous_findings, environments)

        first = run([])
        records = build_finding_records(
            run_id="run-1",
            deltas=first,
            observed_at=datetime(2026, 10, 7, tzinfo=timezone.utc),
        )
        second = run(current_findings_from_records(records))

        self.assertEqual({delta.status for delta in first}, {FindingStatus.NEW})
        self.assertEqual(len(second), len(first))
        self.assertEqual({delta.status for delta in second}, {FindingStatus.ONGOING})
        self.assertEqual(
            sorted(delta.fingerprint for delta in first),
            sorted(delta.fingerprint for delta in second),
        )


class TestMC003Evaluability(unittest.TestCase):
    def _run(self, keys, previous_deltas=(), endpoints=None):
        endpoints = endpoints or {}
        rows = [
            {
                "env_name": env,
                "name": "sales",
                "lakehouseDir": "s3a://l/sales",
                "credentials_endpoint": endpoints.get(env, "https://objects"),
                "credentials_accessKey": key,
            }
            for env, key in keys.items()
        ]
        result = evaluate_access_key_variation(pl.DataFrame(rows))
        records = build_finding_records(
            run_id="previous",
            deltas=list(previous_deltas),
            observed_at=datetime(2026, 10, 8, tzinfo=timezone.utc),
        )

        return compare_findings(
            list(result.findings),
            current_findings_from_records(records),
            successful_environments=set(keys),
            unevaluated=result.unevaluated,
        )

    def test_masked_environment_keeps_previous_finding_unverified(self):
        first = self._run({"a1": "K1", "a2": "K2"})
        second = self._run({"a1": "K1", "a2": "********"}, first)

        self.assertEqual([delta.status for delta in first], [FindingStatus.NEW])
        self.assertEqual([delta.status for delta in second], [FindingStatus.UNVERIFIED])
        self.assertEqual(second[0].fingerprint, first[0].fingerprint)

    def test_mismatch_observable_again_after_unverified_is_ongoing(self):
        new = self._run({"a1": "K1", "a2": "K2"})
        masked = self._run({"a1": "K1", "a2": "********"}, new)
        still_masked = self._run({"a1": "K1", "a2": "********"}, masked)
        ongoing = self._run({"a1": "K1", "a2": "K2"}, still_masked)

        self.assertEqual(
            [run[0].status for run in (new, masked, still_masked, ongoing)],
            [
                FindingStatus.NEW,
                FindingStatus.UNVERIFIED,
                FindingStatus.UNVERIFIED,
                FindingStatus.ONGOING,
            ],
        )
        self.assertEqual(
            {run[0].fingerprint for run in (new, masked, still_masked, ongoing)},
            {new[0].fingerprint},
        )

    def test_equal_values_after_unverified_resolve_only_once_comparable(self):
        new = self._run({"a1": "K1", "a2": "K2", "a3": "K1"})
        # The comparable environments already agree, but a2 is unknown.
        masked = self._run({"a1": "K1", "a2": "********", "a3": "K1"}, new)
        # a2's key now matches, but without an endpoint it is still not comparable.
        no_endpoint = self._run(
            {"a1": "K1", "a2": "K1", "a3": "K1"}, masked, endpoints={"a2": None}
        )
        resolved = self._run({"a1": "K1", "a2": "K1", "a3": "K1"}, no_endpoint)

        self.assertEqual(
            [run[0].status for run in (new, masked, no_endpoint, resolved)],
            [
                FindingStatus.NEW,
                FindingStatus.UNVERIFIED,
                FindingStatus.UNVERIFIED,
                FindingStatus.RESOLVED,
            ],
        )
        self.assertEqual(
            {run[0].fingerprint for run in (new, masked, no_endpoint, resolved)},
            {new[0].fingerprint},
        )

    def test_finding_resolves_when_every_environment_is_comparable(self):
        first = self._run({"a1": "K1", "a2": "K2"})
        second = self._run({"a1": "K1", "a2": "K1"}, first)

        self.assertEqual([delta.status for delta in second], [FindingStatus.RESOLVED])

    def test_gap_at_another_location_does_not_block_resolution(self):
        previous = finding(
            rule_id="MC003",
            catalog="sales",
            storage="s3a://l/sales",
            consumers=("a1", "a2"),
        )
        elsewhere = UnevaluatedScope("MC003", "hr", "s3a://l/hr", "a2", "masked")
        here = UnevaluatedScope("MC003", "sales", "s3a://l/sales/", "a2", "masked")

        resolved = compare_findings([], [previous], {"a1", "a2"}, [elsewhere])
        unverified = compare_findings([], [previous], {"a1", "a2"}, [here])

        self.assertEqual(resolved[0].status, FindingStatus.RESOLVED)
        self.assertEqual(unverified[0].status, FindingStatus.UNVERIFIED)


if __name__ == "__main__":
    unittest.main()
