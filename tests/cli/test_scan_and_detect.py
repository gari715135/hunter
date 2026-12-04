import json
import logging

import numpy as np
import pandas as pd
import pytest
import yaml

from hunt.cli import scan_and_detect
from hunt.config_loader import PROJECT_ROOT
from hunt.s3_discovery import Partition


def traffic_frame():
    """One periodic external pair (spike every 60s for an hour) plus one internal pair."""
    times = pd.date_range("2026-07-18T00:00:00Z", periods=360, freq="10s")
    beacon = np.where(np.arange(len(times)) % 6 == 0, 1000.0, 1.0)
    rows = [
        {"time": t, "metric.client_ip": "10.0.0.5", "metric.server_ip": "8.8.8.8", "value": v,
         "metric.kube_pod_name": "pod-a"}
        for t, v in zip(times, beacon)
    ]
    rows += [
        {"time": t, "metric.client_ip": "10.0.0.5", "metric.server_ip": "10.0.0.6", "value": 5.0,
         "metric.kube_pod_name": "pod-a"}
        for t in times
    ]
    return pd.DataFrame(rows)


def test_resolve_output_base_from_combined_key():
    cfg = {"storage": {"s3": {"combined_base_path": "s3://bucket/combined"}}}
    assert scan_and_detect.resolve_output_base(cfg) == "s3://bucket/combined"


def test_resolve_output_base_fallback_to_base_path():
    cfg = {"storage": {"s3": {"base_path": "s3://bucket/prom"}}}
    assert scan_and_detect.resolve_output_base(cfg) == "s3://bucket/prom/combinedDev"


def test_resolve_output_base_raises_when_missing():
    with pytest.raises(ValueError):
        scan_and_detect.resolve_output_base({"storage": {"s3": {}}})


@pytest.fixture
def restore_pipeline_loggers():
    yield
    for name in ("prometheus_pipeline", "prometheus_pipeline.records", "urllib3"):
        logger = logging.getLogger(name)
        for handler in logger.handlers:
            handler.close()
        logger.handlers.clear()


def test_detect_partition_runs_detector(tmp_path, restore_pipeline_loggers):
    data_dir = tmp_path / "metric=net_in" / "cluster=west-2" / "dt=20261201"
    data_dir.mkdir(parents=True)
    traffic_frame().to_parquet(data_dir / "part-0.parquet")

    with open(PROJECT_ROOT / "config" / "config.yaml") as f:
        cfg = yaml.safe_load(f)
    cfg["beacon_logging"]["handlers"]["console"]["enabled"] = False
    cfg["beacon_logging"]["handlers"]["file"]["path"] = str(tmp_path / "app.log")
    cfg["beacon_logging"]["handlers"]["error_file"]["path"] = str(tmp_path / "error.log")
    cfg["beacon_logging"]["handlers"]["records"]["path"] = str(tmp_path / "beacons.log")

    from hunt.logger_config import setup_logging_system
    loggers = setup_logging_system(cfg, section="beacon_logging")

    partition = Partition(
        metric="net_in",
        cluster="west-2",
        dt="20261201",
        prefix=str(data_dir) + "/",
        file_count=1,
        total_bytes=1000,
    )

    detector = scan_and_detect.make_detector(loggers)
    result = scan_and_detect.detect_partition(partition, detector, loggers, suspicious_only=False)

    assert result["status"] == "success"
    assert result["metric"] == "net_in"
    assert result["cluster"] == "west-2"
    assert result["candidates"] >= 1
    assert result["rows"] > 0


def test_parse_args_defaults():
    args = scan_and_detect.parse_args([])
    assert args.dt is None
    assert args.output_base is None
    assert args.metrics is None


def test_parse_args_all_flags():
    args = scan_and_detect.parse_args([
        "--dt", "20261201",
        "--output-base", "s3://bucket/combined",
        "--metrics", "net_in", "net_out",
    ])
    assert args.dt == "20261201"
    assert args.output_base == "s3://bucket/combined"
    assert args.metrics == ["net_in", "net_out"]
