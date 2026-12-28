#!/usr/bin/env python

"""Tests for `data_compaction_job.sql_compaction.SqlClient`."""

from unittest.mock import patch

from data_compaction_job.sql_compaction import SqlClient


@patch.dict("os.environ", {}, clear=True)
def test_falls_back_to_in_cluster_address_when_nothing_is_set():
    assert SqlClient().base_url == "http://iom-core.iomete-system.svc.cluster.local"


@patch.dict("os.environ", {"IOMETE_WORKLOAD_CONTROL_PLANE_URL": "http://iom-control-plane-egress:8082"}, clear=True)
def test_prefers_the_workload_control_plane_url_over_the_in_cluster_address():
    assert SqlClient().base_url == "http://iom-control-plane-egress:8082"


@patch.dict(
    "os.environ",
    {
        "SQL_API_ENDPOINT": "http://explicit-override:9000",
        "IOMETE_WORKLOAD_CONTROL_PLANE_URL": "http://iom-control-plane-egress:8082",
    },
    clear=True,
)
def test_an_explicit_sql_api_endpoint_still_wins():
    assert SqlClient().base_url == "http://explicit-override:9000"


@patch("data_compaction_job.sql_compaction.requests.get")
def test_the_catalog_lookup_sends_the_domain_token_and_follows_no_redirect(get):
    get.return_value.status_code = 200
    get.return_value.json.return_value = ["lake"]

    assert SqlClient("domain-token").catalogs() == {"lake"}
    assert get.call_args.kwargs["headers"] == {"X-Iomete-Workload-Token": "domain-token"}
    assert get.call_args.kwargs["allow_redirects"] is False


@patch("data_compaction_job.sql_compaction.requests.get")
def test_the_catalog_lookup_sends_no_token_header_without_a_token(get):
    get.return_value.status_code = 200
    get.return_value.json.return_value = ["lake"]

    assert SqlClient().catalogs() == {"lake"}
    assert get.call_args.kwargs["headers"] == {}
    assert get.call_args.kwargs["allow_redirects"] is True
