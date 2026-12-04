import logging
from unittest.mock import MagicMock, patch

import pytest

from hunt.s3_discovery import Partition, _parse_s3_uri, list_partitions


def test_parse_s3_uri():
    assert _parse_s3_uri("s3://bucket/prefix/path") == ("bucket", "prefix/path")
    assert _parse_s3_uri("s3://bucket") == ("bucket", "")
    assert _parse_s3_uri("s3://bucket/a/b/c/") == ("bucket", "a/b/c")
    with pytest.raises(ValueError):
        _parse_s3_uri("/local/path")


def _make_s3_listing(keys_with_sizes):
    """Build paginator pages from a list of (key, size) tuples."""
    return [{"Contents": [{"Key": k, "Size": s} for k, s in keys_with_sizes]}]


@patch("hunt.s3_discovery.boto3")
def test_list_partitions_groups_by_metric_cluster(mock_boto3):
    prefix = "sysdig/monitor/prometheusV2_0_0/combinedDev"
    keys = [
        (f"{prefix}/conformed_daily/metric=net_in/cluster=west-2/dt=20261201/part-0001.snappy.parquet", 1000),
        (f"{prefix}/conformed_daily/metric=net_in/cluster=west-2/dt=20261201/part-0002.snappy.parquet", 2000),
        (f"{prefix}/conformed_daily/metric=net_in/cluster=east-1/dt=20261201/part-0001.snappy.parquet", 1500),
        (f"{prefix}/conformed_daily/metric=net_out/cluster=west-2/dt=20261201/part-0001.snappy.parquet", 800),
        # Different date — should be excluded
        (f"{prefix}/conformed_daily/metric=net_in/cluster=west-2/dt=20261130/part-0001.snappy.parquet", 500),
        # Non-parquet file — should be excluded
        (f"{prefix}/conformed_daily/metric=net_in/cluster=west-2/dt=20261201/_SUCCESS", 0),
    ]

    mock_client = MagicMock()
    mock_paginator = MagicMock()
    mock_paginator.paginate.return_value = _make_s3_listing(keys)
    mock_client.get_paginator.return_value = mock_paginator
    mock_boto3.client.return_value = mock_client

    logger = logging.getLogger("test.discovery")
    result = list_partitions("s3://hunt-data-store/" + prefix, "20261201", logger)

    assert len(result) == 3
    by_key = {(p.metric, p.cluster): p for p in result}

    p = by_key[("net_in", "west-2")]
    assert p.file_count == 2
    assert p.total_bytes == 3000
    assert p.dt == "20261201"
    assert "metric=net_in/cluster=west-2/dt=20261201/" in p.prefix

    assert by_key[("net_in", "east-1")].file_count == 1
    assert by_key[("net_out", "west-2")].file_count == 1


@patch("hunt.s3_discovery.boto3")
def test_list_partitions_filters_by_metric(mock_boto3):
    prefix = "combinedDev"
    keys = [
        (f"{prefix}/conformed_daily/metric=net_in/cluster=c1/dt=20261201/part.parquet", 100),
        (f"{prefix}/conformed_daily/metric=net_out/cluster=c1/dt=20261201/part.parquet", 100),
        (f"{prefix}/conformed_daily/metric=conn_count/cluster=c1/dt=20261201/part.parquet", 100),
    ]

    mock_client = MagicMock()
    mock_paginator = MagicMock()
    mock_paginator.paginate.return_value = _make_s3_listing(keys)
    mock_client.get_paginator.return_value = mock_paginator
    mock_boto3.client.return_value = mock_client

    logger = logging.getLogger("test.discovery.filter")
    result = list_partitions("s3://bucket/" + prefix, "20261201", logger, metrics=["net_in", "conn_count"])

    assert len(result) == 2
    assert {p.metric for p in result} == {"net_in", "conn_count"}


@patch("hunt.s3_discovery.boto3")
def test_list_partitions_empty(mock_boto3):
    mock_client = MagicMock()
    mock_paginator = MagicMock()
    mock_paginator.paginate.return_value = [{"Contents": []}]
    mock_client.get_paginator.return_value = mock_paginator
    mock_boto3.client.return_value = mock_client

    logger = logging.getLogger("test.discovery.empty")
    result = list_partitions("s3://bucket/prefix", "20261201", logger)
    assert result == []
