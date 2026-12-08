# ./src/hunt/cli/scan_and_detect.py
"""
Scan S3 for conformed_daily partitions and run beacon detection on each.

Replaces the manual BEACON_INPUT workflow: discovers what the Glue combine job
produced for a given date, then runs the detector on every (metric, cluster)
partition it finds.

Run as:  python -m hunt.cli.scan_and_detect [options]

Environment variables (same as detect_beacons, minus BEACON_INPUT):
  BEACON_CONFIG, BEACON_LOG_DIR, BEACON_LOG_FILE, BEACON_SUSPICIOUS_ONLY,
  BEACON_STEP_SECONDS, BEACON_MIN_SAMPLES, BEACON_AGG,
  BEACON_CLIENT_COL, BEACON_SERVER_COL, BEACON_TIME_COL, BEACON_VALUE_COL
"""

import argparse
import gc
import os
import sys
import time
from datetime import datetime, timedelta, timezone

import pandas as pd

from hunt.config_loader import default_config_path, load_yaml_config
from hunt.logger_config import generate_correlation_id, log_context, setup_logging_system
from hunt.s3_discovery import Partition, list_partitions
from hunt.signal_analysis.beacon_detector import BeaconDetector, is_external_ip

LOGGING_SECTION = "beacon_logging"
THRESHOLD_FACTOR = 8


def _env_bool(name: str, default: bool = False) -> bool:
    return os.environ.get(name, str(default)).strip().lower() in {"1", "true", "yes"}


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Scan S3 for conformed_daily partitions and run beacon detection."
    )
    parser.add_argument(
        "--dt",
        default=None,
        help="Date to process (YYYYMMDD). Default: yesterday UTC.",
    )
    parser.add_argument(
        "--output-base",
        default=None,
        help=(
            "S3 URI of the Glue output base "
            "(default: from config storage.s3.combined_base_path, "
            "else storage.s3.base_path with /combinedDev appended)."
        ),
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Path to config YAML (default: $BEACON_CONFIG, $HUNT_CONFIG, else config/config.yaml).",
    )
    parser.add_argument(
        "--metrics",
        nargs="*",
        default=None,
        help="Metric names to process. Default: beacon_detection.metrics from config.",
    )
    return parser.parse_args(argv)


def apply_log_dir_overrides(cfg: dict, log_dir: str = None, log_file: str = None) -> None:
    handlers = cfg.setdefault(LOGGING_SECTION, {}).setdefault("handlers", {})
    if log_dir:
        for name in ("file", "error_file", "records"):
            if name in handlers:
                handlers[name]["path"] = os.path.join(
                    log_dir, os.path.basename(handlers[name]["path"])
                )
    if log_file and "records" in handlers:
        handlers["records"]["path"] = os.path.join(
            os.path.dirname(handlers["records"]["path"]), log_file
        )


def resolve_output_base(cfg: dict) -> str:
    """Get the Glue output base path from config or convention."""
    s3_cfg = cfg.get("storage", {}).get("s3", {})
    combined = s3_cfg.get("combined_base_path")
    if combined:
        return combined
    base = s3_cfg.get("base_path", "")
    if base:
        return base.rstrip("/") + "/combinedDev"
    raise ValueError(
        "Cannot determine S3 output base. Set storage.s3.combined_base_path in config "
        "or pass --output-base."
    )


def make_detector(loggers: dict) -> BeaconDetector:
    return BeaconDetector(
        logger=loggers["detector"],
        client_col=os.environ.get("BEACON_CLIENT_COL", "metric.client_ip"),
        server_col=os.environ.get("BEACON_SERVER_COL", "metric.server_ip"),
        time_col=os.environ.get("BEACON_TIME_COL", "time"),
        value_col=os.environ.get("BEACON_VALUE_COL", "value"),
        step_seconds=int(os.environ.get("BEACON_STEP_SECONDS", "10")),
        min_samples=int(os.environ.get("BEACON_MIN_SAMPLES", "32")),
        agg=os.environ.get("BEACON_AGG", "sum"),
        threshold_factor=THRESHOLD_FACTOR,
    )


def _read_external_only(prefix, detector, logger, **log_extra):
    """Read parquet via PyArrow and filter to external server IPs before
    converting to pandas.  Arrow tables use dictionary encoding for strings,
    keeping the 3M-row read at ~1-2 GB instead of the ~7 GB pandas needs.
    Only the filtered rows (~3-5 % of total) are converted to pandas.

    Returns (filtered_df, total_row_count).
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    cols = detector.required_columns
    try:
        table = pq.read_table(prefix, columns=cols)
    except (KeyError, ValueError):
        available = set(pq.ParquetDataset(prefix).schema.names)
        cols = [c for c in cols if c in available]
        table = pq.read_table(prefix, columns=cols if cols else None)

    n_rows = table.num_rows
    server_col = detector.server_col

    if server_col in table.column_names:
        server_arr = table.column(server_col)
        unique_ips = [
            str(ip) for ip in server_arr.unique().to_pylist() if ip is not None
        ]
        external_ips = [ip for ip in unique_ips if is_external_ip(ip)]

        if not external_ips:
            logger.info(
                "Filtered to external destinations",
                extra={
                    "event": "external_filter_completed",
                    "rows_in": n_rows,
                    "rows_external": 0,
                    "servers_total": len(unique_ips),
                    "servers_external": 0,
                    **log_extra,
                },
            )
            del table
            return pd.DataFrame(), n_rows

        mask = pc.is_in(
            server_arr.cast(pa.string()),
            value_set=pa.array(external_ips, type=pa.string()),
        )
        table = table.filter(mask)
        del server_arr, mask

        logger.info(
            "Filtered to external destinations",
            extra={
                "event": "external_filter_completed",
                "rows_in": n_rows,
                "rows_external": table.num_rows,
                "servers_total": len(unique_ips),
                "servers_external": len(external_ips),
                **log_extra,
            },
        )

    df = table.to_pandas()
    del table
    gc.collect()
    return df, n_rows


def detect_partition(
    partition: Partition,
    detector: BeaconDetector,
    loggers: dict,
    suspicious_only: bool,
) -> dict:
    """Run beacon detection on one partition. Returns a summary dict."""
    main_logger = loggers["config"]
    start = time.monotonic()

    main_logger.info(
        "Reading partition",
        extra={
            "event": "partition_read_started",
            "prefix": partition.prefix,
            "file_count": partition.file_count,
            "total_bytes": partition.total_bytes,
        },
    )

    try:
        df, n_rows = _read_external_only(
            partition.prefix, detector, main_logger,
            metric=partition.metric, cluster=partition.cluster,
        )
    except Exception as e:
        main_logger.error(
            "Failed to read partition",
            extra={
                "event": "partition_read_failed",
                "prefix": partition.prefix,
                "error_type": type(e).__name__,
                "error": str(e),
            },
        )
        return {
            "metric": partition.metric,
            "cluster": partition.cluster,
            "status": "read_failed",
            "error": str(e),
            "duration_ms": int((time.monotonic() - start) * 1000),
        }

    main_logger.info(
        "Partition read",
        extra={
            "event": "partition_read_completed",
            "rows": n_rows,
            "rows_external": len(df),
            "columns": len(df.columns),
            "read_ms": int((time.monotonic() - start) * 1000),
        },
    )

    if df.empty:
        return {
            "metric": partition.metric,
            "cluster": partition.cluster,
            "status": "success",
            "rows": n_rows,
            "candidates": 0,
            "suspicious": 0,
            "records_written": 0,
            "duration_ms": int((time.monotonic() - start) * 1000),
        }

    candidates = detector.detect(df, pre_filtered=True)
    del df
    gc.collect()
    written = detector.log_results(
        candidates, record_logger=loggers["records"], suspicious_only=suspicious_only
    )

    duration_ms = int((time.monotonic() - start) * 1000)
    return {
        "metric": partition.metric,
        "cluster": partition.cluster,
        "status": "success",
        "rows": n_rows,
        "candidates": len(candidates),
        "suspicious": sum(c.is_suspicious for c in candidates),
        "records_written": written,
        "duration_ms": duration_ms,
    }


def main(argv=None) -> int:
    run_id = generate_correlation_id()
    args = parse_args(argv)

    config_path = args.config or os.environ.get("BEACON_CONFIG") or default_config_path()
    cfg = load_yaml_config(config_path)
    apply_log_dir_overrides(
        cfg, os.environ.get("BEACON_LOG_DIR"), os.environ.get("BEACON_LOG_FILE")
    )

    loggers = setup_logging_system(cfg, section=LOGGING_SECTION)
    main_logger = loggers["config"]

    dt = args.dt or (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y%m%d")

    output_base = args.output_base
    if not output_base:
        try:
            output_base = resolve_output_base(cfg)
        except ValueError as e:
            main_logger.error(str(e), extra={"event": "config_missing"})
            return 2

    metrics = args.metrics or cfg.get("beacon_detection", {}).get("metrics", [])
    suspicious_only = _env_bool("BEACON_SUSPICIOUS_ONLY")

    with log_context(run_id=run_id):
        return run(loggers, dt, output_base, metrics, suspicious_only)


def run(
    loggers: dict,
    dt: str,
    output_base: str,
    metrics: list,
    suspicious_only: bool,
) -> int:
    main_logger = loggers["config"]
    run_start = time.monotonic()

    main_logger.info(
        "Scan-and-detect run started",
        extra={
            "event": "scan_detect_started",
            "dt": dt,
            "output_base": output_base,
            "metrics": metrics,
            "suspicious_only": suspicious_only,
        },
    )

    # Discover partitions
    try:
        partitions = list_partitions(output_base, dt, main_logger, metrics=metrics or None)
    except Exception as e:
        main_logger.critical(
            "S3 discovery failed",
            extra={
                "event": "scan_detect_completed",
                "status": "discovery_failed",
                "exit_code": 1,
                "error_type": type(e).__name__,
                "error": str(e),
                "duration_ms": int((time.monotonic() - run_start) * 1000),
            },
        )
        return 1

    if not partitions:
        main_logger.warning(
            "No partitions found for this date",
            extra={
                "event": "scan_detect_completed",
                "status": "no_partitions",
                "exit_code": 0,
                "dt": dt,
                "duration_ms": int((time.monotonic() - run_start) * 1000),
            },
        )
        return 0

    main_logger.info(
        f"Found {len(partitions)} partitions to process",
        extra={
            "event": "partitions_discovered",
            "count": len(partitions),
            "metrics": sorted({p.metric for p in partitions}),
            "clusters": sorted({p.cluster for p in partitions}),
        },
    )

    # Run detection on each partition
    detector = make_detector(loggers)
    results = []
    failed = 0
    total_suspicious = 0

    for i, partition in enumerate(partitions, 1):
        with log_context(metric=partition.metric, cluster=partition.cluster):
            main_logger.info(
                f"Processing partition {i}/{len(partitions)}",
                extra={
                    "event": "partition_processing",
                    "index": i,
                    "total": len(partitions),
                    "metric": partition.metric,
                    "cluster": partition.cluster,
                },
            )
            try:
                summary = detect_partition(partition, detector, loggers, suspicious_only)
            except Exception:
                main_logger.exception(
                    "Partition detection crashed",
                    extra={"event": "partition_detect_crashed"},
                )
                summary = {
                    "metric": partition.metric,
                    "cluster": partition.cluster,
                    "status": "crashed",
                }

            results.append(summary)
            if summary["status"] != "success":
                failed += 1
            else:
                total_suspicious += summary.get("suspicious", 0)

    duration_ms = int((time.monotonic() - run_start) * 1000)
    status = "failed" if failed == len(results) else ("partial" if failed else "success")
    exit_code = 1 if status == "failed" else 0

    main_logger.info(
        f"Scan-and-detect run {status}",
        extra={
            "event": "scan_detect_completed",
            "status": status,
            "exit_code": exit_code,
            "dt": dt,
            "partitions_total": len(partitions),
            "partitions_succeeded": len(results) - failed,
            "partitions_failed": failed,
            "total_suspicious": total_suspicious,
            "duration_ms": duration_ms,
        },
    )
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
