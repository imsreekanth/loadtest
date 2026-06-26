# HDS CC gRPC Load Test Suite

## Overview
This project executes automated load testing for Cisco Contact Center gRPC media forking streams using Locust in headless mode. It runs predefined scenarios and generates a combined Excel report for client-facing results.

## What This Project Includes
- gRPC load test implementation in [locustfile.py](locustfile.py)
- Scenario runner script in [run_all_tests.ps1](run_all_tests.ps1)
- Generated protobuf gRPC stubs under [pb/com/cisco/wcc/ccai/media/v1](pb/com/cisco/wcc/ccai/media/v1)
- Source proto under [proto/com/cisco/wcc/ccai/media/v1/conversationaudioforking.proto](proto/com/cisco/wcc/ccai/media/v1/conversationaudioforking.proto)
- Runtime logs in [logs](logs)
- Timestamped combined Excel output in [reports](reports)

## Prerequisites
- Windows PowerShell 5.1+
- Python 3.11+ (recommended 3.11 to 3.14)
- Network access to target gRPC endpoint

## Installation
From the project root:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

## How To Run
### Option 1: Run all scenarios (recommended)

```powershell
.\run_all_tests.ps1
```

### Option 2: Run all scenarios with custom stream/jitter/timeout tuning

```powershell
.\run_all_tests.ps1 -StreamDurationSec 60 -JitterMinSec 0.05 -JitterMaxSec 0.30 -ScenarioCooldownSec 60 -LocustStopTimeoutSec 7200
```

### Option 3: Run a quick single Locust smoke test

```powershell
python -m locust -f locustfile.py --headless -u 1 -r 1 -t 20s
```

## Default Scenario Matrix
The current runner executes 4 scenarios sequentially:
1. SCN-01-1M15S: 100 users for 1 minute 15 seconds
2. SCN-02-2M00S: 100 users for 2 minutes
3. SCN-03-3M00S: 100 users for 3 minutes
4. SCN-04-5M00S: 100 users for 5 minutes

## Outputs
- Combined report (per run): [reports/combined_grpc_suite_report_YYYYMMDD_HHMMSS.xlsx](reports)
- Traffic log: [logs/traffic.log](logs/traffic.log)
- Error log: [logs/errors.log](logs/errors.log)

The Excel report contains:
- Executive summary sheet with scenario-level metrics
- One sheet per scenario
- Detailed call lifecycle metrics per call
- Error details plus probable cause fields for failures
- Failure source and backend error code/detail columns for clearer root-cause analysis

## Environment Variables Used
These are set by [run_all_tests.ps1](run_all_tests.ps1):
- `GRPC_STREAM_JITTER_MIN_SEC`
- `GRPC_STREAM_JITTER_MAX_SEC`
- `GRPC_STREAM_DURATION_SEC`
- `GRPC_TEST_CASE_ID`
- `GRPC_TEST_CASE_NAME`
- `GRPC_SUITE_TIMESTAMP`

## Current Runtime Behavior
- Retry logic is removed (single-attempt stream per call).
- Calls are considered ended when the configured stream window ends.
- The runner treats Locust exit code `1` as a valid test-result state (failures captured in report), and only aborts on unexpected exit codes.
- `--stop-timeout` is used to allow in-flight streams to drain before forced stop.

## Project Structure
```text
HDS CC Load Test/
|-- locustfile.py
|-- run_all_tests.ps1
|-- requirements.txt
|-- README.md
|-- logs/
|-- reports/
|-- pb/
|   \-- com/cisco/wcc/ccai/media/v1/
|-- proto/
    \-- com/cisco/wcc/ccai/media/v1/
```

## Client Share Notes
- If distributing externally, review and rotate any environment-specific endpoint details or tokens.
- Keep [pb](pb) stubs and [proto](proto) files together so the project remains reproducible.
- Include [requirements.txt](requirements.txt) and this README in the delivery package.
