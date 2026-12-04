# ./Makefile
# Shortcuts for the scripts in scripts/. Run from the repo root.
PYTHON ?= python

.PHONY: test fetch-local build-fetch build-beacon run-fetch run-fetch-host run-beacon s3-push s3-pull

test:
	$(PYTHON) -m pytest

# Fetch from a dev machine: token from $$SYSDIG_MONITOR_API_TOKEN or .env, config from config/config.yaml
fetch-local:
	PYTHONPATH=src $(PYTHON) -m hunt.cli.fetch --local

build-fetch:
	scripts/docker.sh fetch build

build-beacon:
	scripts/docker.sh beacon build

run-fetch:
	scripts/run_fetch.sh

run-fetch-host:
	scripts/run_fetch.sh --no-docker

# BEACON_INPUT=s3://... make run-beacon (other BEACON_* variables are passed through too)
run-beacon:
	scripts/docker.sh beacon run

# Scan S3 for yesterday's conformed_daily partitions and run detection on each
detect-daily:
	scripts/docker.sh beacon run-scan

# Same, without Docker (dev machine / EC2 --no-docker style)
detect-daily-local:
	PYTHONPATH=src $(PYTHON) -m hunt.cli.scan_and_detect

s3-push:
	scripts/s3_sync.sh push

s3-pull:
	scripts/s3_sync.sh pull
