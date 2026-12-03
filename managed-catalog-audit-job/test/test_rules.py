import unittest

import polars as pl

from history import compare_findings, finding_fingerprint
from models import Finding, Severity
from rules import (
    evaluate_access_key_variation,
    find_access_key_variation,
    find_internal_uri_inconsistency,
    find_multiple_managers,
    find_unresolved_external_catalogs,
    run_rules,
)

def inventory(rows):
    return pl.DataFrame(rows)


class TestMC001CatalogOwnership(unittest.TestCase):
    def test_detects_same_internal_catalog_in_multiple_environments(self):
        df = inventory(
            [
                {
                    "name": "finance",
                    "catalogType_classification": "internal",
                    "env_name": "a2",
                },
                {
                    "name": "finance",
                    "catalogType_classification": "internal",
                    "env_name": "a3",
                },
            ]
        )

        findings = find_multiple_managers(df)

        self.assertEqual(len(findings), 1)

        finding = findings[0]

        self.assertEqual(finding.rule_id, "MC001")
        self.assertEqual(finding.severity, Severity.HIGH)
        self.assertEqual(finding.catalog, "finance")
        self.assertEqual(
            finding.managers,
            ("a2", "a3"),
        )

    def test_does_not_flag_single_internal_manager(self):
        df = inventory(
            [
                {
                    "name": "finance",
                    "catalogType_classification": "internal",
                    "env_name": "a2",
                }
            ]
        )

        findings = find_multiple_managers(df)

        self.assertEqual(findings, [])

    def test_external_catalog_does_not_create_conflict(self):
        df = inventory(
            [
                {
                    "name": "finance",
                    "catalogType_classification": "internal",
                    "env_name": "a2",
                },
                {
                    "name": "finance",
                    "catalogType_classification": "external",
                    "env_name": "a3",
                },
            ]
        )

        findings = find_multiple_managers(df)

        self.assertEqual(findings, [])

    def test_duplicate_rows_in_same_environment_do_not_create_conflict(self):
        df = inventory(
            [
                {
                    "name": "finance",
                    "catalogType_classification": "internal",
                    "env_name": "a2",
                },
                {
                    "name": "finance",
                    "catalogType_classification": "internal",
                    "env_name": "a2",
                },
            ]
        )

        findings = find_multiple_managers(df)

        self.assertEqual(findings, [])

    def test_system_catalog_is_excluded(self):
        df = inventory(
            [
                {
                    "name": "spark_catalog",
                    "catalogType_classification": "internal",
                    "env_name": "a2",
                },
                {
                    "name": "spark_catalog",
                    "catalogType_classification": "internal",
                    "env_name": "a3",
                },
            ]
        )

        findings = find_multiple_managers(df)

        self.assertEqual(findings, [])

    def test_null_catalog_name_is_ignored(self):
        df = inventory(
            [
                {
                    "name": None,
                    "catalogType_classification": "internal",
                    "env_name": "a2",
                },
                {
                    "name": None,
                    "catalogType_classification": "internal",
                    "env_name": "a3",
                },
            ]
        )

        findings = find_multiple_managers(df)

        self.assertEqual(findings, [])

    def test_missing_required_column_fails_loudly(self):
        df = inventory(
            [
                {
                    "name": "finance",
                    "env_name": "a2",
                }
            ]
        )

        with self.assertRaises(ValueError):
            find_multiple_managers(df)


class TestMC002InternalUriConsistency(unittest.TestCase):
    def _row(
        self,
        *,
        name: str = "finance",
        uri: str | None = "http://catalog-service/internal/catalogs/finance",
        classification: str = "internal",
        catalog_type: str = "iceberg",
        subtype: str = "rest",
        env: str = "a2",
    ):
        return {
            "name": name,
            "catalogType_type": catalog_type,
            "catalogType_subtype": subtype,
            "catalogType_classification": classification,
            "properties_uri": uri,
            "env_name": env,
        }

    def test_valid_internal_rest_catalog_uri_is_not_reported(self):
        df = inventory([self._row()])

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(findings, [])

    def test_catalog_name_mismatch_is_reported(self):
        df = inventory(
            [
                self._row(
                    name="finance",
                    uri=("http://catalog-service/" "internal/catalogs/hr"),
                )
            ]
        )

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(len(findings), 1)

        finding = findings[0]

        self.assertEqual(finding.rule_id, "MC002")
        self.assertEqual(finding.severity, Severity.HIGH)
        self.assertEqual(finding.catalog, "finance")
        self.assertIn(
            "Catalog name mismatch",
            finding.details,
        )

    def test_external_path_for_internal_catalog_is_reported(self):
        df = inventory(
            [self._row(uri=("http://catalog-service/" "external/catalogs/finance"))]
        )

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(len(findings), 1)
        self.assertEqual(
            findings[0].rule_id,
            "MC002",
        )

    def test_missing_uri_is_reported(self):
        df = inventory([self._row(uri=None)])

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(len(findings), 1)
        self.assertIn(
            "no properties_uri",
            findings[0].details,
        )

    def test_empty_uri_is_reported(self):
        df = inventory([self._row(uri="")])

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(len(findings), 1)

    def test_malformed_uri_is_reported(self):
        df = inventory([self._row(uri="not-a-valid-uri")])

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(len(findings), 1)
        self.assertIn(
            "malformed properties_uri",
            findings[0].details,
        )

    def test_trailing_slash_is_accepted(self):
        df = inventory(
            [self._row(uri=("http://catalog-service/" "internal/catalogs/finance/"))]
        )

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(findings, [])

    def test_https_uri_is_accepted(self):
        df = inventory(
            [self._row(uri=("https://catalog-service/" "internal/catalogs/finance"))]
        )

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(findings, [])

    def test_external_catalog_is_not_evaluated_by_mc002(self):
        df = inventory(
            [
                self._row(
                    classification="external",
                    uri=("https://a3.example.com/" "catalogs/finance"),
                )
            ]
        )

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(findings, [])

    def test_non_rest_catalog_is_not_evaluated_by_mc002(self):
        df = inventory(
            [
                self._row(
                    subtype="something_else",
                )
            ]
        )

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(findings, [])

    def test_non_iceberg_catalog_is_not_evaluated_by_mc002(self):
        df = inventory(
            [
                self._row(
                    catalog_type="other",
                )
            ]
        )

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(findings, [])

    def test_system_catalog_is_not_evaluated_by_mc002(self):
        df = inventory(
            [
                self._row(
                    name="spark_catalog",
                    uri=("http://catalog-service/" "internal/catalogs/wrong-name"),
                )
            ]
        )

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(findings, [])

    def test_shared_lakehouse_directory_is_not_an_mc002_finding(self):
        df = inventory(
            [
                {
                    **self._row(
                        name="finance",
                        uri=("http://service-a/" "internal/catalogs/finance"),
                        env="a2",
                    ),
                    "lakehouseDir": "s3://shared-bucket",
                },
                {
                    **self._row(
                        name="hr",
                        uri=("http://service-b/" "internal/catalogs/hr"),
                        env="a3",
                    ),
                    "lakehouseDir": "s3://shared-bucket",
                },
            ]
        )

        findings = find_internal_uri_inconsistency(df)

        self.assertEqual(findings, [])

    def test_missing_required_schema_fails_loudly(self):
        df = inventory(
            [
                {
                    "name": "finance",
                    "env_name": "a2",
                }
            ]
        )

        with self.assertRaises(ValueError):
            find_internal_uri_inconsistency(df)


class TestMC003CredentialConsistency(unittest.TestCase):
    def _row(
        self,
        env,
        key,
        *,
        name="finance",
        storage="s3://finance",
        endpoint="https://storage",
    ):
        return {
            "name": name,
            "lakehouseDir": storage,
            "credentials_endpoint": endpoint,
            "credentials_accessKey": key,
            "env_name": env,
        }

    def test_detects_different_keys_across_environments(self):
        df = inventory(
            [
                self._row("a2", "KEY_A"),
                self._row("a3", "KEY_B"),
            ]
        )

        findings = find_access_key_variation(df)

        self.assertEqual(len(findings), 1)

        finding = findings[0]

        self.assertEqual(finding.rule_id, "MC003")
        self.assertEqual(
            finding.severity,
            Severity.RECOMMENDATION,
        )
        self.assertEqual(
            finding.consumers,
            ("a2", "a3"),
        )

    def test_same_key_is_not_reported(self):
        df = inventory(
            [
                self._row("a2", "KEY_A"),
                self._row("a3", "KEY_A"),
            ]
        )

        findings = find_access_key_variation(df)

        self.assertEqual(findings, [])

    def test_different_catalog_is_not_grouped_together(self):
        df = inventory(
            [
                self._row(
                    "a2",
                    "KEY_A",
                    name="finance",
                ),
                self._row(
                    "a3",
                    "KEY_B",
                    name="hr",
                ),
            ]
        )

        findings = find_access_key_variation(df)

        self.assertEqual(findings, [])

    def test_different_storage_is_not_grouped_together(self):
        df = inventory(
            [
                self._row(
                    "a2",
                    "KEY_A",
                    storage="s3://finance-a",
                ),
                self._row(
                    "a3",
                    "KEY_B",
                    storage="s3://finance-b",
                ),
            ]
        )

        findings = find_access_key_variation(df)

        self.assertEqual(findings, [])

    def test_different_endpoint_is_not_grouped_together(self):
        df = inventory(
            [
                self._row(
                    "a2",
                    "KEY_A",
                    endpoint="https://storage-a",
                ),
                self._row(
                    "a3",
                    "KEY_B",
                    endpoint="https://storage-b",
                ),
            ]
        )

        findings = find_access_key_variation(df)

        self.assertEqual(findings, [])

    def test_single_environment_is_not_reported(self):
        df = inventory(
            [
                self._row("a2", "KEY_A"),
                self._row("a2", "KEY_B"),
            ]
        )

        findings = find_access_key_variation(df)

        self.assertEqual(findings, [])

    def test_null_access_key_is_ignored(self):
        df = inventory(
            [
                self._row("a2", "KEY_A"),
                self._row("a3", None),
            ]
        )

        findings = find_access_key_variation(df)

        self.assertEqual(findings, [])

    def test_system_catalog_is_excluded(self):
        df = inventory(
            [
                self._row(
                    "a2",
                    "KEY_A",
                    name="spark_catalog",
                ),
                self._row(
                    "a3",
                    "KEY_B",
                    name="spark_catalog",
                ),
            ]
        )

        findings = find_access_key_variation(df)

        self.assertEqual(findings, [])

    def test_evidence_groups_environments_without_exposing_key_value(self):
        df = inventory(
            [
                self._row(
                    "a2",
                    "VERY_SECRET_KEY_A",
                ),
                self._row(
                    "a3",
                    "VERY_SECRET_KEY_A",
                ),
                self._row(
                    "a6",
                    "VERY_SECRET_KEY_B",
                ),
            ]
        )

        findings = find_access_key_variation(df)

        self.assertEqual(len(findings), 1)

        evidence = " ".join(findings[0].evidence)

        self.assertIn(
            "Key A: a2, a3",
            evidence,
        )
        self.assertIn(
            "Key B: a6",
            evidence,
        )

        self.assertIn("a2", evidence)
        self.assertIn("a3", evidence)
        self.assertIn("a6", evidence)

        self.assertNotIn(
            "VERY_SECRET_KEY_A",
            evidence,
        )
        self.assertNotIn(
            "VERY_SECRET_KEY_B",
            evidence,
        )

    def test_missing_required_columns_fails_loudly(self):
        df = inventory(
            [
                {
                    "name": "finance",
                    "env_name": "a2",
                }
            ]
        )

        with self.assertRaises(ValueError):
            find_access_key_variation(df)


class TestMC004ExternalCatalogResolution(unittest.TestCase):

    def _row(
        self,
        *,
        env: str = "a2",
        name: str = "finance",
        classification: str = "external",
        catalog_type: str = "iceberg",
        subtype: str = "rest",
        uri: str | None = "https://catalog.example.com/catalogs/finance",
        storage: str | None = "s3://finance-bucket",
    ):
        return {
            "env_name": env,
            "name": name,
            "catalogType_classification": classification,
            "catalogType_type": catalog_type,
            "catalogType_subtype": subtype,
            "properties_uri": uri,
            "lakehouseDir": storage,
        }

    def test_external_resolves_to_matching_internal(self):
        df = inventory(
            [
                self._row(),
                self._row(
                    env="a3",
                    classification="internal",
                    uri="http://catalog-service/internal/catalogs/finance",
                ),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

    def test_external_alias_can_resolve_to_different_target_name(self):
        df = inventory(
            [
                self._row(
                    name="finance_alias",
                    uri="https://catalog.example.com/catalogs/finance",
                ),
                self._row(
                    env="a3",
                    name="finance",
                    classification="internal",
                    uri="http://catalog-service/internal/catalogs/finance",
                ),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

    def test_missing_internal_target_is_reported(self):
        df = inventory([self._row()])

        findings = find_unresolved_external_catalogs(df)

        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].rule_id, "MC004")
        self.assertEqual(
            findings[0].severity,
            Severity.HIGH,
        )
        self.assertIn(
            "no internal Iceberg REST catalog",
            findings[0].details,
        )

    def test_target_exists_but_storage_differs_is_reported(self):
        df = inventory(
            [
                self._row(
                    storage="s3://consumer-storage",
                ),
                self._row(
                    env="a3",
                    classification="internal",
                    uri="http://catalog-service/internal/catalogs/finance",
                    storage="s3://manager-storage",
                ),
            ]
        )

        findings = find_unresolved_external_catalogs(df)

        self.assertEqual(len(findings), 1)
        self.assertIn(
            "none use the external catalog's configured storage",
            findings[0].details,
        )

    def test_one_matching_storage_candidate_is_enough(self):
        df = inventory(
            [
                self._row(
                    storage="s3://correct",
                ),
                self._row(
                    env="a3",
                    classification="internal",
                    uri="http://catalog-a/internal/catalogs/finance",
                    storage="s3://wrong",
                ),
                self._row(
                    env="west",
                    classification="internal",
                    uri="http://catalog-b/internal/catalogs/finance",
                    storage="s3://correct",
                ),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

    def test_multiple_matching_managers_are_left_to_mc001(self):
        df = inventory(
            [
                self._row(),
                self._row(
                    env="a3",
                    classification="internal",
                    uri="http://catalog-a/internal/catalogs/finance",
                ),
                self._row(
                    env="west",
                    classification="internal",
                    uri="http://catalog-b/internal/catalogs/finance",
                ),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

        mc001 = find_multiple_managers(df)

        self.assertEqual(len(mc001), 1)

    def test_missing_uri_is_reported(self):
        df = inventory(
            [
                self._row(uri=None),
            ]
        )

        findings = find_unresolved_external_catalogs(df)

        self.assertEqual(len(findings), 1)
        self.assertIn(
            "no properties_uri",
            findings[0].details,
        )

    def test_empty_uri_is_reported(self):
        df = inventory(
            [
                self._row(uri=""),
            ]
        )

        findings = find_unresolved_external_catalogs(df)

        self.assertEqual(len(findings), 1)

    def test_malformed_uri_is_reported(self):
        df = inventory(
            [
                self._row(uri="not-a-uri"),
            ]
        )

        findings = find_unresolved_external_catalogs(df)

        self.assertEqual(len(findings), 1)
        self.assertIn(
            "malformed properties_uri",
            findings[0].details,
        )

    def test_uri_without_catalogs_path_is_reported(self):
        df = inventory(
            [
                self._row(
                    uri="https://catalog.example.com/finance",
                ),
            ]
        )

        findings = find_unresolved_external_catalogs(df)

        self.assertEqual(len(findings), 1)
        self.assertIn(
            "/catalogs/<catalog-name>",
            findings[0].details,
        )

    def test_trailing_slash_is_accepted(self):
        df = inventory(
            [
                self._row(
                    uri="https://catalog.example.com/catalogs/finance/",
                ),
                self._row(
                    env="a3",
                    classification="internal",
                    uri="http://catalog-service/internal/catalogs/finance",
                ),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

    def test_url_encoded_target_name_is_decoded(self):
        df = inventory(
            [
                self._row(
                    name="local_alias",
                    uri=("https://catalog.example.com/" "catalogs/finance%20data"),
                ),
                self._row(
                    env="a3",
                    name="finance data",
                    classification="internal",
                    uri=("http://catalog-service/" "internal/catalogs/finance%20data"),
                ),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

    def test_jdbc_external_catalog_is_ignored(self):
        df = inventory(
            [
                self._row(
                    catalog_type="jdbc",
                    subtype="postgres",
                ),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

    def test_non_rest_external_catalog_is_ignored(self):
        df = inventory(
            [
                self._row(subtype="hadoop"),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

    def test_internal_catalog_is_not_evaluated_as_external(self):
        df = inventory(
            [
                self._row(
                    classification="internal",
                    uri=("http://catalog-service/" "internal/catalogs/finance"),
                ),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

    def test_system_catalog_is_ignored(self):
        df = inventory(
            [
                self._row(name="spark_catalog"),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )

    def test_missing_storage_is_reported_when_target_exists(self):
        df = inventory(
            [
                self._row(storage=None),
                self._row(
                    env="a3",
                    classification="internal",
                    uri="http://catalog-service/internal/catalogs/finance",
                ),
            ]
        )

        findings = find_unresolved_external_catalogs(df)

        self.assertEqual(len(findings), 1)

    def test_missing_required_schema_fails_loudly(self):
        df = inventory(
            [
                {
                    "name": "finance",
                    "env_name": "a2",
                }
            ]
        )

        with self.assertRaises(ValueError):
            find_unresolved_external_catalogs(df)

    def test_storage_trailing_slash_difference_is_accepted(self):
        df = inventory(
            [
                self._row(
                    storage="s3://finance-bucket/",
                ),
                self._row(
                    env="a3",
                    classification="internal",
                    uri="http://catalog-service/internal/catalogs/finance",
                    storage="s3://finance-bucket",
                ),
            ]
        )

        self.assertEqual(
            find_unresolved_external_catalogs(df),
            [],
        )


    def test_genuinely_different_storage_is_still_reported(self):
        df = inventory(
            [
                self._row(
                    storage="s3://finance-consumer",
                ),
                self._row(
                    env="a3",
                    classification="internal",
                    uri="http://catalog-service/internal/catalogs/finance",
                    storage="s3://finance-manager",
                ),
            ]
        )

        findings = find_unresolved_external_catalogs(df)

        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].rule_id, "MC004")

    def test_target_host_is_matched_to_configured_environment(self):
        df = inventory(
            [
                self._row(
                    uri="https://CP-A3.example.com/catalogs/finance",
                ),
            ]
        )

        findings = find_unresolved_external_catalogs(
            df,
            {"cp-a3.example.com": "a3"},
        )

        self.assertIn(
            "Target host: cp-a3.example.com (configured environment a3)",
            findings[0].evidence,
        )

    def test_target_host_outside_configured_environments_is_labelled(self):
        df = inventory([self._row()])

        findings = find_unresolved_external_catalogs(
            df,
            {"cp-a3.example.com": "a3"},
        )

        self.assertIn(
            "Target host: catalog.example.com "
            "(not the host of any configured environment)",
            findings[0].evidence,
        )

    def test_uri_userinfo_and_query_are_not_in_evidence(self):
        df = inventory(
            [
                self._row(
                    uri=(
                        "https://user:pa55@catalog.example.com"
                        "/catalogs/finance?token=abc"
                    ),
                ),
            ]
        )

        finding = find_unresolved_external_catalogs(df)[0]
        text = " ".join(finding.evidence) + finding.details

        self.assertNotIn("pa55", text)
        self.assertNotIn("token=abc", text)
        self.assertIn("https://catalog.example.com/catalogs/finance", text)


class TestMC001Evidence(unittest.TestCase):
    def _row(self, env, storage):
        return {
            "name": "finance",
            "catalogType_classification": "internal",
            "env_name": env,
            "lakehouseDir": storage,
        }

    def test_same_storage_is_explained(self):
        finding = find_multiple_managers(
            inventory(
                [
                    self._row("a2", "s3://lake/finance"),
                    self._row("a3", "s3://lake/finance/"),
                ]
            )
        )[0]

        self.assertEqual(
            finding.evidence,
            ("a2: s3://lake/finance", "a3: s3://lake/finance/"),
        )
        self.assertIn("same storage location", finding.details)

    def test_different_storage_is_explained(self):
        finding = find_multiple_managers(
            inventory(
                [
                    self._row("a2", "s3://lake-a/finance"),
                    self._row("a3", "s3://lake-b/finance"),
                ]
            )
        )[0]

        self.assertIn("different storage locations", finding.details)


class TestMC003Grouping(unittest.TestCase):
    def _row(self, env, key, storage="s3a://lake/finance", endpoint="https://objects"):
        return {
            "name": "finance",
            "lakehouseDir": storage,
            "credentials_endpoint": endpoint,
            "credentials_accessKey": key,
            "env_name": env,
        }

    def _assert_single_stable_finding(self, rows):
        findings = find_access_key_variation(inventory(rows))

        self.assertEqual(len(findings), 1)

        compare_findings(
            current_findings=findings,
            previous_findings=[],
            successful_environments={"e1", "e2", "e3", "e4"},
        )

        self.assertEqual(
            finding_fingerprint(findings[0]),
            finding_fingerprint(
                Finding(
                    rule_id="MC003",
                    severity=Severity.RECOMMENDATION,
                    title="",
                    catalog="finance",
                    storage="s3a://lake/finance",
                )
            ),
        )

        return findings[0]

    def test_trailing_slash_variants_form_one_finding(self):
        finding = self._assert_single_stable_finding(
            [
                self._row("e1", "K1"),
                self._row("e2", "K2"),
                self._row("e3", "K1", storage="s3a://lake/finance/"),
                self._row("e4", "K3", storage="s3a://lake/finance/"),
            ]
        )

        self.assertEqual(finding.consumers, ("e1", "e2", "e3", "e4"))

    def test_endpoint_variants_form_one_finding(self):
        finding = self._assert_single_stable_finding(
            [
                self._row("e1", "K1"),
                self._row("e2", "K2"),
                self._row("e3", "K1", endpoint="https://objects-2"),
                self._row("e4", "K3", endpoint="https://objects-2"),
            ]
        )

        self.assertIn("Endpoint: https://objects", finding.evidence)
        self.assertIn("Endpoint: https://objects-2", finding.evidence)

    def test_masked_keys_are_not_compared(self):
        result = evaluate_access_key_variation(
            inventory(
                [
                    self._row("e1", "K1"),
                    self._row("e2", "K1"),
                    self._row("e3", "********"),
                ]
            )
        )

        self.assertEqual(result.findings, ())
        self.assertTrue(result.evaluated)
        self.assertTrue(result.partial)
        self.assertIn("Not compared (masked by the catalog API): e3.", result.notes)

    def test_all_masked_keys_mean_not_evaluated(self):
        result = evaluate_access_key_variation(
            inventory(
                [
                    self._row("e1", "********"),
                    self._row("e2", "********"),
                ]
            )
        )

        self.assertFalse(result.evaluated)
        self.assertEqual(result.findings, ())

    def test_empty_key_is_labelled_without_a_letter(self):
        finding = find_access_key_variation(
            inventory(
                [
                    self._row("e1", ""),
                    self._row("e2", "K1"),
                ]
            )
        )[0]

        self.assertIn("No access key: e1", finding.evidence)
        self.assertIn("Key A: e2", finding.evidence)


MASKED = "********"


class TestMC003Evaluability(unittest.TestCase):
    def _row(self, env, key, name="finance", endpoint="https://objects", **extra):
        return {
            "name": name,
            "lakehouseDir": f"s3a://lake/{name}",
            "credentials_endpoint": endpoint,
            "credentials_accessKey": key,
            "env_name": env,
            **extra,
        }

    def _uncompared(self, result):
        return {
            (scope.catalog, scope.environment, scope.reason)
            for scope in result.unevaluated
        }

    def test_fully_comparable_result_is_unchanged(self):
        result = evaluate_access_key_variation(
            inventory([self._row("e1", "K1"), self._row("e2", "K2")])
        )

        self.assertTrue(result.evaluated)
        self.assertFalse(result.partial)
        self.assertEqual(result.unevaluated, ())
        self.assertEqual(result.notes, ())
        self.assertEqual(result.checked, 1)
        self.assertEqual(
            result.findings[0].evidence,
            ("Endpoint: https://objects", "Key A: e1", "Key B: e2"),
        )
        self.assertEqual(
            finding_fingerprint(result.findings[0]),
            finding_fingerprint(
                Finding(
                    rule_id="MC003",
                    severity=Severity.RECOMMENDATION,
                    title="",
                    catalog="finance",
                    storage="s3a://lake/finance",
                )
            ),
        )

    def test_comparable_subset_is_evaluated_and_gap_is_reported(self):
        result = evaluate_access_key_variation(
            inventory(
                [
                    self._row("e1", "K1"),
                    self._row("e2", "K2"),
                    self._row("e3", MASKED),
                    self._row("e1", MASKED, name="hr"),
                    self._row("e2", MASKED, name="hr"),
                ]
            )
        )

        self.assertTrue(result.evaluated)
        self.assertTrue(result.partial)
        self.assertEqual(len(result.findings), 1)
        self.assertEqual(result.findings[0].consumers, ("e1", "e2"))
        self.assertIn(
            "Not compared: e3 (masked by the catalog API)", result.findings[0].evidence
        )
        self.assertEqual(
            self._uncompared(result),
            {
                ("finance", "e3", "masked by the catalog API"),
                ("hr", "e1", "masked by the catalog API"),
                ("hr", "e2", "masked by the catalog API"),
            },
        )
        self.assertEqual(
            result.notes[0],
            "Partially evaluated: the effective credential identity was "
            "unavailable for some environments, which count as neither matching "
            "nor different. Shared storage locations: 2; not fully compared: 2. "
            "Environments not compared at one or more of them: 3.",
        )
        self.assertIn(
            "Not compared (masked by the catalog API): e1, e2, e3.", result.notes
        )

    def test_all_masked_is_not_evaluated_rather_than_clean(self):
        result = evaluate_access_key_variation(
            inventory(
                [
                    self._row("e1", MASKED),
                    self._row("e2", MASKED),
                    self._row("e1", MASKED, name="hr"),
                    self._row("e3", MASKED, name="hr"),
                ]
            )
        )

        self.assertFalse(result.evaluated)
        self.assertEqual(result.findings, ())
        self.assertTrue(
            result.notes[0].startswith(
                "Not evaluated: insufficient credential identity."
            )
        )
        self.assertEqual(len(result.unevaluated), 4)

    def test_masked_values_are_never_treated_as_equal(self):
        result = evaluate_access_key_variation(
            inventory(
                [
                    self._row("e1", MASKED),
                    self._row("e2", MASKED),
                    self._row("e3", "K1"),
                ]
            )
        )

        self.assertEqual(result.findings, ())
        self.assertFalse(result.evaluated)
        self.assertEqual(
            {scope.environment for scope in result.unevaluated}, {"e1", "e2"}
        )

    def test_masked_values_are_never_counted_as_another_key(self):
        finding = find_access_key_variation(
            inventory(
                [
                    self._row("e1", "K1"),
                    self._row("e2", "K2"),
                    self._row("e3", MASKED),
                    self._row("e4", MASKED),
                ]
            )
        )[0]

        self.assertEqual(finding.consumers, ("e1", "e2"))
        self.assertIn("uses 2 different storage access keys", finding.details)
        self.assertNotIn(MASKED, " ".join(finding.evidence))

    def test_masked_endpoint_is_not_compared(self):
        result = evaluate_access_key_variation(
            inventory([self._row("e1", "K1"), self._row("e2", "K2", endpoint=MASKED)])
        )

        self.assertEqual(result.findings, ())
        self.assertEqual(
            self._uncompared(result), {("finance", "e2", "masked by the catalog API")}
        )

    def test_catalog_without_access_key_is_not_compared(self):
        result = evaluate_access_key_variation(
            inventory([self._row("e1", "K1"), self._row("e2", None, endpoint=None)])
        )

        self.assertEqual(result.findings, ())
        self.assertFalse(result.evaluated)
        self.assertEqual(
            self._uncompared(result),
            {("finance", "e2", "no access key on the catalog")},
        )

    def test_credential_related_catalog_properties_are_not_compared(self):
        reason = "a catalog property may change the effective credential"
        result = evaluate_access_key_variation(
            inventory(
                [
                    self._row("e1", "K1"),
                    self._row("e2", "K2", **{"properties_s3.access-key-id": MASKED}),
                    self._row("e3", "K1"),
                    self._row(
                        "e4",
                        "K2",
                        **{"properties_client.credentials-provider": "Provider"},
                    ),
                    self._row(
                        "e5",
                        "K3",
                        **{"properties_header.x-iceberg-access-delegation": "x"},
                    ),
                ]
            )
        )

        self.assertEqual(result.findings, ())
        self.assertTrue(result.partial)
        self.assertEqual(
            self._uncompared(result),
            {("finance", env, reason) for env in ("e2", "e4", "e5")},
        )

    def test_inventory_without_any_credentials_is_not_evaluated(self):
        result = evaluate_access_key_variation(
            inventory(
                [
                    {"name": "finance", "lakehouseDir": "s3a://f", "env_name": "e1"},
                    {"name": "finance", "lakehouseDir": "s3a://f", "env_name": "e2"},
                ]
            )
        )

        self.assertFalse(result.evaluated)
        self.assertEqual(len(result.unevaluated), 2)

    def test_unavailable_identity_at_unshared_location_is_not_a_gap(self):
        result = evaluate_access_key_variation(
            inventory(
                [
                    self._row("e1", MASKED),
                    self._row("e2", "K1", name="hr"),
                    {"name": "jdbc", "lakehouseDir": "", "env_name": "e1"},
                    {"name": "jdbc", "lakehouseDir": "", "env_name": "e2"},
                ]
            )
        )

        self.assertTrue(result.evaluated)
        self.assertEqual(result.unevaluated, ())
        self.assertEqual(result.notes, ())

    def test_missing_endpoints_are_not_grouped_together(self):
        result = evaluate_access_key_variation(
            inventory(
                [
                    self._row("e1", "K1", endpoint=None),
                    self._row("e2", "K2", endpoint=None),
                    self._row("e3", "K3", endpoint="  "),
                ]
            )
        )

        self.assertEqual(result.findings, ())
        self.assertFalse(result.evaluated)
        self.assertEqual(
            self._uncompared(result),
            {
                ("finance", env, "no endpoint on the catalog")
                for env in ("e1", "e2", "e3")
            },
        )


class TestRunRules(unittest.TestCase):
    def test_every_rule_reports_a_result(self):
        results = run_rules(
            inventory(
                [
                    {
                        "name": "finance",
                        "catalogType_classification": "internal",
                        "catalogType_type": "iceberg",
                        "catalogType_subtype": "rest",
                        "properties_uri": "http://svc/internal/catalogs/finance",
                        "lakehouseDir": "s3://lake/finance",
                        "credentials_endpoint": "https://objects",
                        "credentials_accessKey": "K1",
                        "env_name": "a2",
                    }
                ]
            )
        )

        self.assertEqual(
            [result.rule_id for result in results],
            ["MC001", "MC002", "MC003", "MC004"],
        )
        self.assertEqual([result.checked for result in results], [1, 1, 0, 0])
        self.assertTrue(all(result.evaluated for result in results))

    def test_empty_inventory_is_not_evaluated(self):
        results = run_rules(pl.DataFrame())

        self.assertEqual(len(results), 4)
        self.assertTrue(all(not result.evaluated for result in results))


if __name__ == "__main__":
    unittest.main()
