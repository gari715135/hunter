# ./src/hunt/s3_discovery.py
"""List conformed_daily partitions in S3 for a given date.

The Glue combine job writes deduplicated daily parquet to:
  <output_base>/conformed_daily/metric=<m>/cluster=<c>/dt=<YYYYMMDD>/<part files>

This module lists those partitions and yields one entry per (metric, cluster, dt)
so the beacon detector can be run on each without manual BEACON_INPUT wiring.
"""

import re
from dataclasses import dataclass
from logging import Logger
from typing import List, Optional

import boto3
from botocore.exceptions import BotoCoreError, ClientError


@dataclass
class Partition:
    """One (metric, cluster, dt) partition with its S3 prefix and file count."""

    metric: str
    cluster: str
    dt: str
    prefix: str
    file_count: int
    total_bytes: int


_PARTITION_RE = re.compile(
    r"conformed_daily/metric=(?P<metric>[^/]+)/cluster=(?P<cluster>[^/]+)/dt=(?P<dt>\d{8})/"
)


def _parse_s3_uri(uri: str) -> tuple:
    if not uri.startswith("s3://"):
        raise ValueError(f"Expected s3:// URI, got: {uri}")
    parts = uri[5:].split("/", 1)
    bucket = parts[0]
    prefix = parts[1].rstrip("/") if len(parts) > 1 else ""
    return bucket, prefix


def list_partitions(
    output_base: str,
    dt: str,
    logger: Logger,
    metrics: Optional[List[str]] = None,
) -> List[Partition]:
    """List conformed_daily partitions for a given date.

    Args:
        output_base: S3 URI of the Glue output base, e.g.
            s3://hunt-data-store/sysdig/monitor/prometheusV2_0_0/combinedDev
        dt: Date string in YYYYMMDD format.
        logger: Logger instance.
        metrics: Optional list of metric names to filter to. If None, all metrics are returned.

    Returns:
        List of Partition objects, one per (metric, cluster) combination found.
    """
    bucket, base_prefix = _parse_s3_uri(output_base)
    scan_prefix = f"{base_prefix}/conformed_daily/"

    logger.info(
        "Scanning S3 for conformed_daily partitions",
        extra={
            "event": "s3_scan_started",
            "bucket": bucket,
            "prefix": scan_prefix,
            "dt": dt,
            "metric_filter": metrics,
        },
    )

    s3 = boto3.client("s3")
    paginator = s3.get_paginator("list_objects_v2")

    # Collect files grouped by their (metric, cluster) partition
    partition_files: dict[tuple, list] = {}

    try:
        for page in paginator.paginate(Bucket=bucket, Prefix=scan_prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                m = _PARTITION_RE.search(key)
                if not m:
                    continue
                if m.group("dt") != dt:
                    continue
                if metrics and m.group("metric") not in metrics:
                    continue
                if not key.endswith(".parquet"):
                    continue

                part_key = (m.group("metric"), m.group("cluster"))
                partition_files.setdefault(part_key, []).append(obj["Size"])
    except (ClientError, BotoCoreError) as e:
        logger.error(
            "S3 listing failed",
            extra={"event": "s3_scan_failed", "error_type": type(e).__name__, "error": str(e)},
        )
        raise

    partitions = []
    for (metric, cluster), sizes in sorted(partition_files.items()):
        prefix = f"s3://{bucket}/{base_prefix}/conformed_daily/metric={metric}/cluster={cluster}/dt={dt}/"
        partitions.append(
            Partition(
                metric=metric,
                cluster=cluster,
                dt=dt,
                prefix=prefix,
                file_count=len(sizes),
                total_bytes=sum(sizes),
            )
        )

    logger.info(
        "S3 scan complete",
        extra={
            "event": "s3_scan_completed",
            "dt": dt,
            "partitions_found": len(partitions),
            "total_files": sum(p.file_count for p in partitions),
            "total_bytes": sum(p.total_bytes for p in partitions),
        },
    )
    return partitions
