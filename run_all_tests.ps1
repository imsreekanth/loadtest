param(
	[double]$JitterMinSec = 0.05,
	[double]$JitterMaxSec = 0.30,
	[int]$ScenarioCooldownSec = 60,
	[int]$LocustStopTimeoutSec = 7200,
	[double]$StreamDurationSec = 60.0
)

Clear-Host

$env:GRPC_STREAM_JITTER_MIN_SEC = $JitterMinSec
$env:GRPC_STREAM_JITTER_MAX_SEC = $JitterMaxSec
$env:GRPC_STREAM_DURATION_SEC = $StreamDurationSec
$SuiteTimestamp = Get-Date -Format 'yyyyMMdd_HHmmss'
$env:GRPC_SUITE_TIMESTAMP = $SuiteTimestamp

function Invoke-Scenario {
	param(
		[string]$ScenarioId,
		[string]$ScenarioName,
		[int]$Users,
		[int]$SpawnRate,
		[string]$RunTime
	)

	$env:GRPC_TEST_CASE_ID = $ScenarioId
	$env:GRPC_TEST_CASE_NAME = $ScenarioName
	python -m locust -f locustfile.py --headless -u $Users -r $SpawnRate -t $RunTime --stop-timeout $LocustStopTimeoutSec
	# Locust exits with code 1 when any request fails (Cisco-side errors).
	# We treat that as a recorded test result, not a runner abort — failures are captured in the report.
	if ($LASTEXITCODE -notin @(0, 1)) {
		throw "Scenario $ScenarioId crashed with unexpected exit code $LASTEXITCODE"
	}
}

function Wait-Between-Scenarios {
	param(
		[int]$Seconds,
		[string]$NextScenarioId
	)

	if ($Seconds -gt 0) {
		Write-Host "Cooling down for $Seconds seconds before $NextScenarioId to reduce throttling risk..." -ForegroundColor DarkYellow
		Start-Sleep -Seconds $Seconds
		Write-Host "Cooldown complete. Proceeding with $NextScenarioId.`n" -ForegroundColor DarkCyan
	}
}

Write-Host "=====================================================================" -ForegroundColor Cyan
Write-Host "   INITIALIZING CISCO gRPC AUTOMATED COMBINED EXCEL RUNNER           " -ForegroundColor Cyan
Write-Host "=====================================================================" -ForegroundColor Cyan
Write-Host "All tests run sequentially in the background (Headless Mode)." -ForegroundColor Gray
Write-Host "Wiping old combined tracking datasets to guarantee freshness...`n" -ForegroundColor Gray
Write-Host "Tuning Config => StreamDuration=${StreamDurationSec}s | Jitter=${JitterMinSec}s-${JitterMaxSec}s | Cooldown=${ScenarioCooldownSec}s | StopTimeout=${LocustStopTimeoutSec}s`n" -ForegroundColor DarkCyan
Write-Host "Suite Report Timestamp: $SuiteTimestamp`n" -ForegroundColor DarkCyan

# Each run produces a uniquely timestamped workbook - no deletion needed.

# ---------------------------------------------------------------------
# SCENARIO 1: 100 Calls in 1 Min 15 Secs
# ---------------------------------------------------------------------
Write-Host "[1/4] Launching SCN-01-1M15S: 100 Target Calls..." -ForegroundColor Yellow
Invoke-Scenario -ScenarioId "SCN-01-1M15S" -ScenarioName "100 Calls in 1 Min 15 Secs" -Users 100 -SpawnRate 100 -RunTime "1m15s"
Write-Host " SCN-01-1M15S Completed and dashboard appended.`n" -ForegroundColor Green
Wait-Between-Scenarios -Seconds $ScenarioCooldownSec -NextScenarioId "SCN-02-2M00S"

# ---------------------------------------------------------------------
# SCENARIO 2: 100 Calls in 2 Mins
# ---------------------------------------------------------------------
Write-Host "[2/4] Launching SCN-02-2M00S: 100 Target Calls..." -ForegroundColor Yellow
Invoke-Scenario -ScenarioId "SCN-02-2M00S" -ScenarioName "100 Calls in 2 Mins" -Users 100 -SpawnRate 100 -RunTime "2m"
Write-Host " SCN-02-2M00S Completed and dashboard appended.`n" -ForegroundColor Green
Wait-Between-Scenarios -Seconds $ScenarioCooldownSec -NextScenarioId "SCN-03-3M00S"

# ---------------------------------------------------------------------
# SCENARIO 3: 100 Calls in 3 Mins
# ---------------------------------------------------------------------
Write-Host "[3/4] Launching SCN-03-3M00S: 100 Target Calls..." -ForegroundColor Yellow
Invoke-Scenario -ScenarioId "SCN-03-3M00S" -ScenarioName "100 Calls in 3 Mins" -Users 100 -SpawnRate 100 -RunTime "3m"
Write-Host " SCN-03-3M00S Completed and dashboard appended.`n" -ForegroundColor Green
Wait-Between-Scenarios -Seconds $ScenarioCooldownSec -NextScenarioId "SCN-04-5M00S"

# ---------------------------------------------------------------------
# SCENARIO 4: 100 Calls in 5 Mins
# ---------------------------------------------------------------------
Write-Host "[4/4] Launching SCN-04-5M00S: 100 Target Calls..." -ForegroundColor Yellow
Invoke-Scenario -ScenarioId "SCN-04-5M00S" -ScenarioName "100 Calls in 5 Mins" -Users 100 -SpawnRate 100 -RunTime "5m"
Write-Host " SCN-04-5M00S Completed and dashboard appended.`n" -ForegroundColor Green

Write-Host "=====================================================================" -ForegroundColor Green
Write-Host "   SUCCESS: ALL SCENARIOS COMPILED INTO ONE COMBINED SHEET           " -ForegroundColor Green
Write-Host "=====================================================================" -ForegroundColor Green
Write-Host "Target Master Workbook Location: reports/combined_grpc_suite_report_${SuiteTimestamp}.xlsx" -ForegroundColor Gray