import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import polars as pl

from config import Environment
from inventory import (
    catalogs_to_dataframe,
    fetch_catalog_inventory,
    fetch_current_inventory,
)


class TestCatalogFlattening(unittest.TestCase):
    def test_flattens_nested_dictionary(self):
        data = {
            "items": [
                {
                    "name": "finance",
                    "credentials": {
                        "endpoint": "https://storage",
                        "accessKey": "KEY",
                    },
                }
            ]
        }

        df = catalogs_to_dataframe(data)

        self.assertEqual(
            df["name"][0],
            "finance",
        )

        self.assertEqual(
            df["credentials_endpoint"][0],
            "https://storage",
        )

        self.assertEqual(
            df["credentials_accessKey"][0],
            "KEY",
        )

    def test_flattens_key_value_property_list(self):
        data = {
            "items": [
                {
                    "name": "finance",
                    "properties": [
                        {
                            "key": "uri",
                            "value": "http://catalog",
                        },
                        {
                            "key": "token",
                            "value": "********",
                        },
                    ],
                }
            ]
        }

        df = catalogs_to_dataframe(data)

        self.assertEqual(
            df["properties_uri"][0],
            "http://catalog",
        )

        self.assertEqual(
            df["properties_token"][0],
            "********",
        )

    def test_accepts_json_string(self):
        data = """
        {
            "items": [
                {
                    "name": "finance"
                }
            ]
        }
        """

        df = catalogs_to_dataframe(data)

        self.assertEqual(
            df["name"][0],
            "finance",
        )

    def test_empty_items_returns_empty_dataframe(self):
        df = catalogs_to_dataframe({"items": []})

        self.assertTrue(df.is_empty())


class TestInventoryCollection(unittest.TestCase):
    def setUp(self):
        self.environments = [
            Environment(
                name="a2",
                uri="https://a2",
                token="token-a2",
                token_env_var="TOKEN_A2",
            ),
            Environment(
                name="a3",
                uri="https://a3",
                token="token-a3",
                token_env_var="TOKEN_A3",
            ),
        ]

    @patch("inventory.get_json")
    def test_complete_scan(self, get_json):
        get_json.side_effect = [
            {"items": [{"name": "catalog-a"}]},
            {"items": [{"name": "catalog-b"}]},
        ]

        result = fetch_catalog_inventory(self.environments)

        self.assertEqual(
            result.status,
            "COMPLETE",
        )

        self.assertEqual(
            result.configured_count,
            2,
        )

        self.assertEqual(
            len(result.successful_environments),
            2,
        )

        self.assertEqual(
            len(result.failures),
            0,
        )

        self.assertEqual(
            len(result.inventory),
            2,
        )

    @patch("inventory.get_json")
    def test_environment_hosts_are_mapped_to_names(self, get_json):
        get_json.side_effect = [{"items": []}, {"items": []}]
        environments = [
            Environment("a2", "https://CP-A2.example.com/", "t", "T2"),
            Environment("a3", "https://cp-a3.example.com:8443", "t", "T3"),
        ]

        result = fetch_catalog_inventory(environments)

        self.assertEqual(
            result.environment_hosts,
            {"cp-a2.example.com": "a2", "cp-a3.example.com": "a3"},
        )

    @patch("inventory.get_json")
    def test_one_failure_makes_scan_partial(self, get_json):
        get_json.side_effect = [
            {"items": [{"name": "catalog-a"}]},
            RuntimeError("boom"),
        ]

        result = fetch_catalog_inventory(self.environments)

        self.assertEqual(
            result.status,
            "PARTIAL",
        )

        self.assertEqual(
            len(result.successful_environments),
            1,
        )

        self.assertEqual(
            len(result.failures),
            1,
        )

        self.assertEqual(
            result.failures[0].environment,
            "a3",
        )

    @patch("inventory.get_json")
    def test_zero_catalog_environment_is_still_successful(
        self,
        get_json,
    ):
        get_json.side_effect = [
            {"items": []},
            {"items": [{"name": "catalog-b"}]},
        ]

        result = fetch_catalog_inventory(self.environments)

        self.assertEqual(
            result.status,
            "COMPLETE",
        )

        self.assertEqual(
            set(result.successful_environments),
            {"a2", "a3"},
        )

        self.assertEqual(
            len(result.inventory),
            1,
        )

    @patch("inventory.get_json")
    def test_all_failures_return_empty_inventory(
        self,
        get_json,
    ):
        get_json.side_effect = [
            RuntimeError("a2 failed"),
            RuntimeError("a3 failed"),
        ]

        result = fetch_catalog_inventory(self.environments)

        self.assertTrue(result.inventory.is_empty())

        self.assertEqual(
            result.status,
            "PARTIAL",
        )

        self.assertEqual(
            len(result.failures),
            2,
        )

    @patch("inventory.get_json")
    def test_environment_name_is_added_to_inventory(
        self,
        get_json,
    ):
        get_json.side_effect = [
            {"items": [{"name": "finance"}]},
            {"items": []},
        ]

        result = fetch_catalog_inventory(self.environments)

        self.assertIn(
            "env_name",
            result.inventory.columns,
        )

        self.assertEqual(
            result.inventory["env_name"][0],
            "a2",
        )

    @patch("inventory.get_json")
    def test_fetch_timestamp_is_added(
        self,
        get_json,
    ):
        get_json.side_effect = [
            {"items": [{"name": "finance"}]},
            {"items": []},
        ]

        result = fetch_catalog_inventory(self.environments)

        self.assertIn(
            "fetch_time",
            result.inventory.columns,
        )

    @patch("inventory.get_json")
    def test_401_is_reported_as_auth_failure_with_credential_reference(
        self,
        get_json,
    ):
        get_json.side_effect = [
            HTTPError(
                "https://a2",
                401,
                "Unauthorized",
                None,
                None,
            ),
            {"items": []},
        ]

        result = fetch_catalog_inventory(self.environments)

        failure = result.failures[0]

        self.assertTrue(failure.is_auth_failure)
        self.assertEqual(failure.credential_reference, "TOKEN_A2")

    @patch("inventory.get_json")
    def test_non_401_http_error_is_not_an_auth_failure(
        self,
        get_json,
    ):
        get_json.side_effect = [
            HTTPError(
                "https://a2",
                503,
                "Service Unavailable",
                None,
                None,
            ),
            {"items": []},
        ]

        result = fetch_catalog_inventory(self.environments)

        failure = result.failures[0]

        self.assertFalse(failure.is_auth_failure)
        self.assertIsNone(failure.credential_reference)
        self.assertEqual(failure.error_type, "HTTPError")


class TestFetchCurrentInventory(unittest.TestCase):
    @patch("inventory.get_json")
    @patch("inventory.load_environments")
    def test_loads_environments_then_fetches_inventory(
        self,
        load_environments,
        get_json,
    ):
        load_environments.return_value = [
            Environment(
                name="a2",
                uri="https://a2",
                token="token-a2",
                token_env_var="TOKEN_A2",
            ),
        ]
        get_json.return_value = {"items": [{"name": "finance"}]}

        result = fetch_current_inventory()

        load_environments.assert_called_once_with()

        self.assertEqual(
            result.configured_count,
            1,
        )

        self.assertEqual(
            result.status,
            "COMPLETE",
        )


if __name__ == "__main__":
    unittest.main()
