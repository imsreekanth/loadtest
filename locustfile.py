import time
import os
import sys
import uuid
import random
import re
from datetime import datetime
import gevent
import logging
from collections import Counter
import grpc
import grpc.experimental.gevent as grpc_gevent
from locust import User, task, between, events

# 1. Initialize Asynchronous gRPC Core Engine
grpc_gevent.init_gevent()

# 2. Setup Operational File Output Directories
os.makedirs("logs", exist_ok=True)
os.makedirs("reports", exist_ok=True)

logger = logging.getLogger("CiscoStressTest")
logger.setLevel(logging.DEBUG)
log_formatter = logging.Formatter('%(asctime)s [%(levelname)s] %(message)s')

traffic_handler = logging.FileHandler("logs/traffic.log", mode="a", encoding="utf-8")
traffic_handler.setLevel(logging.INFO)
traffic_handler.setFormatter(log_formatter)
logger.addHandler(traffic_handler)

error_handler = logging.FileHandler("logs/errors.log", mode="a", encoding="utf-8")
error_handler.setLevel(logging.WARNING)
error_handler.setFormatter(log_formatter)
logger.addHandler(error_handler)


def _env_int(name, default, minimum=None, maximum=None):
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = int(raw)
        except ValueError:
            logger.warning(f"Invalid integer for {name}={raw!r}. Using default {default}.")
            value = default
    if minimum is not None:
        value = max(minimum, value)
    if maximum is not None:
        value = min(maximum, value)
    return value


def _env_float(name, default, minimum=None, maximum=None):
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = float(raw)
        except ValueError:
            logger.warning(f"Invalid float for {name}={raw!r}. Using default {default}.")
            value = default
    if minimum is not None:
        value = max(minimum, value)
    if maximum is not None:
        value = min(maximum, value)
    return value


STREAM_DURATION_SEC = _env_float("GRPC_STREAM_DURATION_SEC", 60.0, minimum=5.0, maximum=600.0)
JITTER_MIN_SEC = _env_float("GRPC_STREAM_JITTER_MIN_SEC", 0.05, minimum=0.0, maximum=10.0)
JITTER_MAX_SEC = _env_float("GRPC_STREAM_JITTER_MAX_SEC", 0.30, minimum=0.0, maximum=10.0)
if JITTER_MAX_SEC < JITTER_MIN_SEC:
    logger.warning(
        f"GRPC_STREAM_JITTER_MAX_SEC ({JITTER_MAX_SEC}) was lower than GRPC_STREAM_JITTER_MIN_SEC ({JITTER_MIN_SEC}). "
        f"Using {JITTER_MIN_SEC} for both bounds."
    )
    JITTER_MAX_SEC = JITTER_MIN_SEC


def _now_ts():
    return datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

def _diagnose_failure(error_message, connect_status, stream_status):
    msg = (error_message or "").lower()

    if "unauthenticated" in msg or "permission_denied" in msg or "401" in msg or "403" in msg:
        return (
            "Authentication/Authorization",
            "Token may be invalid, expired, or lacking required permissions for the target service.",
        )
    if "unavailable" in msg or "http2 header with status: 502" in msg or "rst_stream" in msg:
        return (
            "Gateway/Upstream Availability",
            "Gateway or upstream media service likely rejected or reset the stream under load.",
        )
    if "deadline_exceeded" in msg or "timeout" in msg:
        return (
            "Timeout",
            "The call exceeded a timeout window before stream completion.",
        )
    if "resource_exhausted" in msg:
        return (
            "Capacity/Quota",
            "Service quota or capacity limit was likely hit during stream execution.",
        )
    if connect_status == "FAILED":
        return (
            "Connection Handshake",
            "TLS/channel handshake failure; possible DNS, network route, certificate, or endpoint issue.",
        )
    if stream_status == "EARLY_TERMINATION":
        return (
            "Early Stream Termination",
            "Server or gateway ended stream before all frames were accepted; likely load-shedding or policy cutoff.",
        )
    return (
        "Unhandled Runtime",
        "Unexpected runtime exception; inspect Error Details Stack for precise cause.",
    )


def _extract_backend_error(error_message):
    msg = str(error_message or "")
    lowered = msg.lower()

    grpc_match = re.search(r"gRPC Stream Exception:\s*([A-Z_]+):\s*(.*)", msg)
    if grpc_match:
        return grpc_match.group(1), grpc_match.group(2).strip()

    if "received http2 header with status: 502" in lowered:
        return "UNAVAILABLE", "Received http2 header with status: 502"
    if "rst_stream" in lowered or "stream removed" in lowered:
        return "INTERNAL", "Stream removed (RST_STREAM from upstream/gateway)"
    if "unauthenticated" in lowered:
        return "UNAUTHENTICATED", msg
    if "permission_denied" in lowered:
        return "PERMISSION_DENIED", msg

    return "N/A", "N/A"


def _failure_source(stream_status, error_message):
    msg = str(error_message or "").lower()
    if stream_status == "ABORTED_AT_TEST_END" or "test stop" in msg:
        return "Locust Cutoff"
    if any(token in msg for token in ["unavailable", "http2 header with status: 502", "rst_stream", "stream removed"]):
        return "Cisco/Upstream"
    if any(token in msg for token in ["unauthenticated", "permission_denied", "401", "403"]):
        return "Auth/Config"
    if "connect handshake failed" in msg:
        return "Network/Handshake"
    if stream_status == "SUCCESS":
        return "None"
    return "Client/Runtime"

# 3. Global Memory Matrix for the Active Run
current_run_records = []

@events.test_start.add_listener
def on_test_start(environment, **kwargs):
    global current_run_records
    current_run_records = []
    logger.info(">>> Fresh Test Run Initialized. Memory Call Registry Cleared.")
    logger.info(
        "Tuning config | stream_duration=%.1fs | jitter=%.2fs-%.2fs",
        STREAM_DURATION_SEC,
        JITTER_MIN_SEC,
        JITTER_MAX_SEC,
    )

@events.test_stop.add_listener
def on_test_stop(environment, **kwargs):
    global current_run_records
    suite_ts = os.getenv("GRPC_SUITE_TIMESTAMP", time.strftime('%Y%m%d_%H%M%S'))
    combined_filename = f"reports/combined_grpc_suite_report_{suite_ts}.xlsx"
    scenario_id = os.getenv("GRPC_TEST_CASE_ID", "UNSPECIFIED")
    scenario_name = os.getenv("GRPC_TEST_CASE_NAME", scenario_id)
    executed_at = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime())

    # Finalize in-flight rows when test window ends before stream completion.
    cutoff_count = 0
    for record in current_run_records:
        if record.get("Stream_Status") == "IN_PROGRESS":
            cutoff_count += 1
            record["Row_Verdict"] = "FAILED"
            record["Stream_Status"] = "ABORTED_AT_TEST_END"
            record["Error_Message"] = (
                "Stream did not reach terminal state before Locust run-time ended (test stop cutoff)."
            )
            record["Stream_End_Timestamp"] = record.get("Stream_End_Timestamp") or _now_ts()
            record["Call_End_Timestamp"] = record.get("Call_End_Timestamp") or record["Stream_End_Timestamp"]
            if record.get("Total_Call_Duration_Ms") is None:
                record["Total_Call_Duration_Ms"] = "N/A"
            category, cause = _diagnose_failure(
                record["Error_Message"],
                record.get("Connect_Status", "UNKNOWN"),
                record["Stream_Status"],
            )
            record["Failure_Category"] = category
            record["Probable_Cause"] = cause
    
    total_calls_hit = len(current_run_records)
    if total_calls_hit == 0:
        logger.warning("⚠️ No calls were registered during this run. Excel file will not be written.")
        return

    total_failures = sum(1 for r in current_run_records if r["Row_Verdict"] == "FAILED")
    connect_times = [r["Connect_Latency_Ms"] for r in current_run_records if isinstance(r["Connect_Latency_Ms"], (int, float))]
    stream_times = [r["Stream_Duration_Ms"] for r in current_run_records if isinstance(r["Stream_Duration_Ms"], (int, float))]
    call_durations = [r.get("Total_Call_Duration_Ms") for r in current_run_records if isinstance(r.get("Total_Call_Duration_Ms"), (int, float))]
    
    avg_connect = (sum(connect_times) / len(connect_times)) if connect_times else 0.0
    avg_stream = (sum(stream_times) / len(stream_times)) if stream_times else 0.0
    avg_call_duration = (sum(call_durations) / len(call_durations)) if call_durations else 0.0
    failed_causes = [r.get("Probable_Cause", "Unclassified") for r in current_run_records if r["Row_Verdict"] == "FAILED"]
    retries_used_total = 0  # Retry logic removed
    failed_cause_counts = Counter(failed_causes)
    top_failure_cause = failed_cause_counts.most_common(1)[0][0] if failed_causes else "N/A"
    failure_reason_summary = "No failures observed."
    if failed_cause_counts:
        failure_reason_summary = " | ".join(
            [f"{cause} ({count})" for cause, count in failed_cause_counts.most_common(5)]
        )
    error_rate = (total_failures / total_calls_hit * 100) if total_calls_hit > 0 else 0.0

    import openpyxl
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    pass_fail_overall = (
        total_failures == 0
        and error_rate <= 0.5
        and avg_connect <= 100.0
        and avg_stream >= 58000.0
    )
    overall_status = "PASS" if pass_fail_overall else "FAIL"

    navy_fill = PatternFill(start_color="1F497D", end_color="1F497D", fill_type="solid")
    white_bold = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
    thin_border = Border(
        left=Side(style='thin', color='D9D9D9'), right=Side(style='thin', color='D9D9D9'),
        top=Side(style='thin', color='D9D9D9'), bottom=Side(style='thin', color='D9D9D9')
    )

    def sanitize_sheet_name(name):
        clean = str(name)
        for ch in ['\\', '/', '*', '?', ':', '[', ']']:
            clean = clean.replace(ch, '-')
        clean = clean.strip() or "Scenario"
        return clean[:31]

    try:
        if os.path.exists(combined_filename):
            try:
                cwb = openpyxl.load_workbook(combined_filename)
            except Exception as load_err:
                logger.warning(
                    f"⚠️ Existing combined workbook is unreadable ({load_err}). Recreating workbook."
                )
                cwb = openpyxl.Workbook()
        else:
            cwb = openpyxl.Workbook()

        # Executive summary sheet for all scenarios
        if "Executive Summary" not in cwb.sheetnames:
            ws_exec = cwb.create_sheet("Executive Summary", 0)
            ws_exec.append([
                "Scenario ID",
                "Scenario Name",
                "Execution Timestamp",
                "Total Calls",
                "Total Failures",
                "Error Rate %",
                "Avg Connect Latency (ms)",
                "Avg Stream Duration (ms)",
                "Avg Total Call Duration (ms)",
                "Retry Mode",
                "Overall Result",
            ])
            for col_idx in range(1, 12):
                h = ws_exec.cell(row=1, column=col_idx)
                h.font = white_bold
                h.fill = navy_fill
                h.alignment = Alignment(horizontal="center")
                ws_exec.column_dimensions[openpyxl.utils.get_column_letter(col_idx)].width = 24
        ws_exec = cwb["Executive Summary"]

        # Upsert scenario row in executive summary
        scenario_row = None
        for r in range(2, ws_exec.max_row + 1):
            if str(ws_exec.cell(row=r, column=1).value or "") == scenario_id:
                scenario_row = r
                break
        if scenario_row is None:
            scenario_row = ws_exec.max_row + 1

        ws_exec.cell(row=scenario_row, column=1, value=scenario_id)
        ws_exec.cell(row=scenario_row, column=2, value=scenario_name)
        ws_exec.cell(row=scenario_row, column=3, value=executed_at)
        ws_exec.cell(row=scenario_row, column=4, value=total_calls_hit)
        ws_exec.cell(row=scenario_row, column=5, value=total_failures)
        ws_exec.cell(row=scenario_row, column=6, value=round(error_rate, 2))
        ws_exec.cell(row=scenario_row, column=7, value=round(avg_connect, 2))
        ws_exec.cell(row=scenario_row, column=8, value=round(avg_stream, 2))
        ws_exec.cell(row=scenario_row, column=9, value=round(avg_call_duration, 2))
        ws_exec.cell(row=scenario_row, column=10, value="Disabled")
        ws_exec.cell(row=scenario_row, column=11, value=overall_status)

        status_cell = ws_exec.cell(row=scenario_row, column=11)
        if overall_status == "PASS":
            status_cell.fill = PatternFill(start_color="E2EFDA", end_color="E2EFDA", fill_type="solid")
            status_cell.font = Font(color="375623", bold=True)
        else:
            status_cell.fill = PatternFill(start_color="FCE4D6", end_color="FCE4D6", fill_type="solid")
            status_cell.font = Font(color="C00000", bold=True)

        for col_idx in range(1, 12):
            ws_exec.cell(row=scenario_row, column=col_idx).border = thin_border
            ws_exec.cell(row=scenario_row, column=col_idx).alignment = Alignment(horizontal="center")

        # Per-scenario sheet with summary metrics + detailed call logs
        scenario_sheet_name = sanitize_sheet_name(scenario_id)
        if scenario_sheet_name in cwb.sheetnames:
            ws_case = cwb[scenario_sheet_name]
            ws_case.delete_rows(1, ws_case.max_row)
        else:
            ws_case = cwb.create_sheet(title=scenario_sheet_name)

        ws_case.merge_cells("A1:D1")
        title_cell = ws_case["A1"]
        title_cell.value = f"Cisco gRPC 1-Min Stream Report - {scenario_id}"
        title_cell.font = Font(name="Calibri", size=14, bold=True, color="FFFFFF")
        title_cell.fill = navy_fill
        title_cell.alignment = Alignment(horizontal="center", vertical="center")
        ws_case.row_dimensions[1].height = 30

        ws_case["A3"] = "Scenario ID:"
        ws_case["B3"] = scenario_id
        ws_case["A4"] = "Scenario Name:"
        ws_case["B4"] = scenario_name
        ws_case["A5"] = "Execution Timestamp:"
        ws_case["B5"] = executed_at
        ws_case["A6"] = "Test Window:"
        ws_case["B6"] = f"Stream Duration: {STREAM_DURATION_SEC:.0f}s per call"
        for r in range(3, 7):
            ws_case.cell(row=r, column=1).font = Font(bold=True)

        summary_headers = ["Performance Indicator Metric", "Measured Value", "Target SLA Threshold", "Status Result"]
        ws_case.append([])
        ws_case.append([])
        ws_case.append(summary_headers)
        h_row = ws_case.max_row
        for col_idx in range(1, 5):
            h = ws_case.cell(row=h_row, column=col_idx)
            h.font = white_bold
            h.fill = navy_fill
            h.alignment = Alignment(horizontal="center")

        metrics_rows = [
            ["Total Simulated Calls Connected", total_calls_hit, "Informational Target", "MET"],
            ["Total Evaluated Call Failures", total_failures, "0 Critical Faults Preferred", "MET" if total_failures == 0 else "FAIL"],
            ["Cutoff-Aborted In-Flight Calls", cutoff_count, "Prefer 0 (use stop-timeout)", "MET" if cutoff_count == 0 else "WARN"],
            ["Calculated Session Error Rate", f"{error_rate:.2f}%", "<= 0.50%", "PASS" if error_rate <= 0.5 else "FAIL"],
            ["Average Channel Connection Speed", f"{avg_connect:.2f} ms", "<= 100.00 ms", "PASS" if avg_connect <= 100.0 else "FAIL"],
            ["Average Audio Streaming Duration", f"{avg_stream:.2f} ms", "Target >= 58000 ms", "PASS" if avg_stream >= 58000.0 else "FAIL"],
            ["Average End-to-End Call Duration", f"{avg_call_duration:.2f} ms", "Informational", "MET"],
            ["Retry Mode", "Disabled", "Single Attempt", "MET"],
            ["Top Probable Failure Cause", top_failure_cause, "Informational", "MET"],
            ["Failure Reason Summary", failure_reason_summary, "Informational", "MET"],
            ["Overall Scenario Result", overall_status, "All SLA Rules", overall_status],
        ]

        for row in metrics_rows:
            ws_case.append(row)
            curr_r = ws_case.max_row
            status_col = ws_case.cell(row=curr_r, column=4)
            if "FAIL" in str(status_col.value):
                status_col.fill = PatternFill(start_color="FCE4D6", end_color="FCE4D6", fill_type="solid")
                status_col.font = Font(color="C00000", bold=True)
            else:
                status_col.fill = PatternFill(start_color="E2EFDA", end_color="E2EFDA", fill_type="solid")
                status_col.font = Font(color="375623", bold=True)
            for c in range(1, 5):
                ws_case.cell(row=curr_r, column=c).border = thin_border

        ws_case.append([])
        ws_case.append(["Failure Reason Breakdown", "Count", "Failure %", "Notes"])
        breakdown_header_row = ws_case.max_row
        for col_idx in range(1, 5):
            h = ws_case.cell(row=breakdown_header_row, column=col_idx)
            h.font = white_bold
            h.fill = navy_fill
            h.alignment = Alignment(horizontal="center")
            h.border = thin_border

        if failed_cause_counts:
            for cause, count in failed_cause_counts.most_common():
                pct = (count / total_failures * 100.0) if total_failures > 0 else 0.0
                ws_case.append([
                    cause,
                    count,
                    f"{pct:.2f}%",
                    "Derived from Probable Cause diagnostics",
                ])
                br = ws_case.max_row
                for c in range(1, 5):
                    ws_case.cell(row=br, column=c).border = thin_border
                ws_case.cell(row=br, column=2).alignment = Alignment(horizontal="center")
                ws_case.cell(row=br, column=3).alignment = Alignment(horizontal="center")
        else:
            ws_case.append(["No failures in this scenario", 0, "0.00%", "No failure diagnostics generated"])
            br = ws_case.max_row
            for c in range(1, 5):
                ws_case.cell(row=br, column=c).border = thin_border
            ws_case.cell(row=br, column=2).alignment = Alignment(horizontal="center")
            ws_case.cell(row=br, column=3).alignment = Alignment(horizontal="center")

        ws_case.append([])
        ws_case.append(["Detailed Call Logs"])
        ws_case.append([
            "Call Tracking ID",
            "Cisco Conversation ID",
            "Scenario ID",
            "Scenario Name",
            "Connection Latency (ms)",
            "Streaming Duration (ms)",
            "Total Call Duration (ms)",
            "Retries Used (Disabled)",
            "Attempts Used",
            "Frames Sent",
            "Target Frames",
            "Connect Status",
            "Stream Status",
            "Call Start",
            "Connect Start",
            "Connect End",
            "Stream Start",
            "Stream End",
            "Call End",
            "Call Status Evaluation",
            "Error Details Stack",
            "Failure Category",
            "Probable Cause",
            "Failure Source",
            "Backend Error Code",
            "Backend Error Detail",
            "Timestamp Profile",
        ])

        details_header_row = ws_case.max_row
        for col_idx in range(1, 28):
            h = ws_case.cell(row=details_header_row, column=col_idx)
            h.font = white_bold
            h.fill = navy_fill
            h.alignment = Alignment(horizontal="center")

        for record in current_run_records:
            c_lat = f"{record['Connect_Latency_Ms']:.2f}" if isinstance(record['Connect_Latency_Ms'], (int, float)) else "FAILED"
            s_dur = f"{record['Stream_Duration_Ms']:.2f}" if isinstance(record['Stream_Duration_Ms'], (int, float)) else "FAILED"
            failure_category = record.get("Failure_Category")
            probable_cause = record.get("Probable_Cause")
            if record.get("Row_Verdict") == "FAILED" and (not failure_category or not probable_cause):
                failure_category, probable_cause = _diagnose_failure(
                    record.get("Error_Message", ""),
                    record.get("Connect_Status", "UNKNOWN"),
                    record.get("Stream_Status", "UNKNOWN"),
                )
            backend_error_code, backend_error_detail = _extract_backend_error(record.get("Error_Message", ""))
            failure_source = _failure_source(record.get("Stream_Status", "UNKNOWN"), record.get("Error_Message", ""))

            ws_case.append([
                record["Call_Sequence"],
                record["Conversation_ID"],
                scenario_id,
                scenario_name,
                c_lat,
                s_dur,
                record.get("Total_Call_Duration_Ms", "N/A"),
                record.get("Retries_Used", 0),
                record.get("Attempts_Used", 1),
                record.get("Frames_Sent", 0),
                record.get("Target_Frames", 3000),
                record.get("Connect_Status", "UNKNOWN"),
                record.get("Stream_Status", "UNKNOWN"),
                record.get("Call_Start_Timestamp", "N/A"),
                record.get("Connect_Start_Timestamp", "N/A"),
                record.get("Connect_End_Timestamp", "N/A"),
                record.get("Stream_Start_Timestamp", "N/A"),
                record.get("Stream_End_Timestamp", "N/A"),
                record.get("Call_End_Timestamp", "N/A"),
                record["Row_Verdict"],
                record["Error_Message"],
                failure_category or "N/A",
                probable_cause or "N/A",
                failure_source,
                backend_error_code,
                backend_error_detail,
                record["Timestamp"],
            ])

            curr_row = ws_case.max_row
            status_cell = ws_case.cell(row=curr_row, column=20)
            if record["Row_Verdict"] == "PASSED":
                status_cell.fill = PatternFill(start_color="E2EFDA", end_color="E2EFDA", fill_type="solid")
                status_cell.font = Font(color="375623", bold=True)
            else:
                status_cell.fill = PatternFill(start_color="FCE4D6", end_color="FCE4D6", fill_type="solid")
                status_cell.font = Font(color="C00000", bold=True)

            for col_idx in range(1, 28):
                cell = ws_case.cell(row=curr_row, column=col_idx)
                cell.border = thin_border
                if col_idx in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 20, 25, 26, 28]:
                    cell.alignment = Alignment(horizontal="center")

        for col_idx in range(1, 28):
            col_letter = openpyxl.utils.get_column_letter(col_idx)
            max_len = 12
            for cell in ws_case[col_letter]:
                max_len = max(max_len, len(str(cell.value or "")))
            ws_case.column_dimensions[col_letter].width = min(max_len + 3, 60)

        # Remove default unnamed sheet if it exists and is empty.
        if "Sheet" in cwb.sheetnames and len(cwb.sheetnames) > 1:
            ws_default = cwb["Sheet"]
            if ws_default.max_row == 1 and ws_default.max_column == 1 and ws_default["A1"].value is None:
                cwb.remove(ws_default)

        combined_saved = False
        for save_attempt in range(1, 7):
            try:
                cwb.save(combined_filename)
                combined_saved = True
                break
            except PermissionError:
                if save_attempt < 6:
                    logger.warning(
                        f"⚠️ Combined workbook locked (attempt {save_attempt}/6). Retrying in 1s..."
                    )
                    gevent.sleep(1)
                else:
                    raise

        if combined_saved:
            logger.info(f"✅ Combined workbook updated successfully: {combined_filename}")
    except Exception as e:
        logger.error(f"❌ Failed to update combined workbook: {str(e)}")

# ---- Include Proto Compiler Stubs Path Rules ----
sys.path.append(os.path.abspath("./pb"))
sys.path.append(os.path.abspath("./pb/com/cisco/wcc/ccai/media/v1"))

import conversationaudioforking_pb2 as pb2
import conversationaudioforking_pb2_grpc as pb2_grpc

class CiscoGrpcAudioUser(User):
    wait_time = between(30, 45) 
    
    host = "np-media-forking.ai.contactcenter.hdsupply.com"
    target_ip = "34.149.20.2" 
    org_id = "278aa0f3-e07b-4af9-af0a-7a94ea9ecd81"
    token = "MTA1OTc1Y2EtZDVmOC00MmMyLTgyOTItNjE0YzQ1NzIzNTA2NTU4ODIxYjMtNjQy_PF84_278aa0f3-e07b-4af9-af0a-7a94ea9ecd81"

    def _build_channel(self):
        clean_sni_host = self.host.replace("https://", "").replace("http://", "").split(":")[0]
        creds = grpc.ssl_channel_credentials()
        target_endpoint = f"{self.target_ip}:443"
        channel_options = (
            ("grpc.ssl_target_name_override", clean_sni_host),
            ("grpc.default_authority", clean_sni_host),
            ("grpc.keepalive_time_ms", 30000),
            ("grpc.keepalive_timeout_ms", 10000),
            ("grpc.keepalive_permit_without_calls", 1),
            ("grpc.http2.max_pings_without_data", 0),
        )
        self.channel = grpc.secure_channel(target_endpoint, creds, options=channel_options)
        self.stub = pb2_grpc.ConversationAudioStub(self.channel)

    def on_start(self):
        self.call_counter = 0
        self._build_channel()

    def on_stop(self):
        self.channel.close()

    @task
    def stream_audio_session(self):
        self.call_counter += 1  
        gevent.sleep(random.uniform(JITTER_MIN_SEC, JITTER_MAX_SEC))

        call_perf_start = time.perf_counter()
        call_start_ts = _now_ts()
        
        cisco_conversation_id = str(uuid.uuid4())
        auth_header = self.token if self.token.lower().startswith("bearer ") else f"Bearer {self.token}"
        metadata = (("authorization", auth_header),)
        
        timestamp = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime())
        
        record = {
            "Call_Sequence": f"Call {self.call_counter}",
            "Conversation_ID": cisco_conversation_id,
            "Connect_Latency_Ms": None,
            "Stream_Duration_Ms": None,
            "Total_Call_Duration_Ms": None,
            "Retries_Used": 0,
            "Attempts_Used": 0,
            "Frames_Sent": 0,
            "Target_Frames": 3000,
            "Connect_Status": "PENDING",
            "Stream_Status": "NOT_STARTED",
            "Call_Start_Timestamp": call_start_ts,
            "Connect_Start_Timestamp": None,
            "Connect_End_Timestamp": None,
            "Stream_Start_Timestamp": None,
            "Stream_End_Timestamp": None,
            "Call_End_Timestamp": None,
            "Row_Verdict": "FAILED",
            "Error_Message": "Call initialized but failed context streaming.",
            "Failure_Category": "Unresolved",
            "Probable_Cause": "Call failed before diagnostics were finalized.",
            "Timestamp": timestamp
        }
        current_run_records.append(record)

        # ---------------------------------------------------------------------
        # STEP 1: TCP/TLS Channel Connection Validation
        # ---------------------------------------------------------------------
        record["Connect_Start_Timestamp"] = _now_ts()
        connect_start = time.perf_counter()
        try:
            grpc.channel_ready_future(self.channel).result(timeout=10)
            connect_latency = (time.perf_counter() - connect_start) * 1000
            record["Connect_Latency_Ms"] = round(connect_latency, 2)
            record["Connect_End_Timestamp"] = _now_ts()
            record["Connect_Status"] = "SUCCESS"
            events.request.fire(request_type="gRPC", name="1_Channel_Connect", response_time=connect_latency, response_length=0, exception=None)
        except Exception as e:
            connect_latency = (time.perf_counter() - connect_start) * 1000
            record["Connect_Latency_Ms"] = round(connect_latency, 2)
            record["Connect_End_Timestamp"] = _now_ts()
            record["Connect_Status"] = "FAILED"
            record["Stream_Status"] = "SKIPPED"
            record["Row_Verdict"] = "FAILED"
            record["Error_Message"] = f"Connect Handshake Failed: {str(e)}"
            record["Attempts_Used"] = 0
            record["Retries_Used"] = 0
            record["Call_End_Timestamp"] = _now_ts()
            record["Total_Call_Duration_Ms"] = round((time.perf_counter() - call_perf_start) * 1000, 2)
            category, cause = _diagnose_failure(record["Error_Message"], record["Connect_Status"], record["Stream_Status"])
            record["Failure_Category"] = category
            record["Probable_Cause"] = cause
            events.request.fire(request_type="gRPC", name="1_Channel_Connect", response_time=connect_latency, response_length=0, exception=e)
            return

        # ---------------------------------------------------------------------
        # STEP 2: Wall-Clock Time-Bounded Audio Payload Generator (single attempt, no retry)
        # ---------------------------------------------------------------------
        target_frames = int(STREAM_DURATION_SEC / 0.02)
        stream_frames_sent = 0
        response_consumer = None
        stream_start = time.perf_counter()
        record["Attempts_Used"] = 1
        record["Target_Frames"] = target_frames

        def packet_generator():
            nonlocal stream_frames_sent
            silent_frame_bytes = b"\xff" * 160
            gen_deadline = time.perf_counter() + STREAM_DURATION_SEC
            while time.perf_counter() < gen_deadline:
                yield pb2.StreamConversationAudioRequest(
                    conversationId=cisco_conversation_id,
                    customerOrgId=self.org_id,
                    audio=pb2.AudioConfig(audioData=silent_frame_bytes, encoding=1, sampleRateHertz=8000, role=1),
                )
                stream_frames_sent += 1
                gevent.sleep(0.02)

        def collect_server_responses(stream_iter):
            messages = []
            for server_msg in stream_iter:
                status_message = getattr(server_msg, "statusMessage", "")
                if status_message:
                    messages.append(status_message)
            return messages

        try:
            record["Stream_Start_Timestamp"] = _now_ts()
            record["Stream_Status"] = "IN_PROGRESS"
            response_stream = self.stub.StreamConversationAudio(packet_generator(), metadata=metadata)
            response_consumer = gevent.spawn(collect_server_responses, response_stream)

            while stream_frames_sent < target_frames and not response_consumer.ready():
                gevent.sleep(0.05)

            response_messages = []
            if response_consumer.ready():
                if response_consumer.exception:
                    raise response_consumer.exception
                response_messages = response_consumer.value or []
            else:
                # Business rule: the call is considered complete when the configured
                # client stream-duration window ends; do not wait for backend close.
                response_consumer.kill(block=False)

            stream_latency = (time.perf_counter() - stream_start) * 1000
            record["Stream_Duration_Ms"] = round(stream_latency, 2)

            # Early termination: stream ended before the configured wall-clock window.
            early_terminated = stream_latency < (STREAM_DURATION_SEC * 1000 * 0.95)
            if early_terminated:
                tail = ""
                if response_messages:
                    tail = f" | Server status: {' | '.join(response_messages[-3:])}"
                early_message = (
                    f"Stream terminated early by server gateway at {stream_latency/1000:.2f}s"
                    f" | Frames sent: {stream_frames_sent}/{target_frames}{tail}"
                )
                record["Row_Verdict"] = "FAILED"
                record["Error_Message"] = early_message
                record["Stream_Status"] = "EARLY_TERMINATION"
                record["Frames_Sent"] = stream_frames_sent
                record["Stream_End_Timestamp"] = _now_ts()
                record["Call_End_Timestamp"] = record["Stream_End_Timestamp"]
                record["Total_Call_Duration_Ms"] = round((time.perf_counter() - call_perf_start) * 1000, 2)
                category, cause = _diagnose_failure(record["Error_Message"], record["Connect_Status"], record["Stream_Status"])
                record["Failure_Category"] = category
                record["Probable_Cause"] = cause
                events.request.fire(
                    request_type="gRPC", name="2_Stream_Audio_Burst",
                    response_time=stream_latency, response_length=0,
                    exception=RuntimeError(early_message),
                )
                logger.error(f"[CiscoID:{cisco_conversation_id}] Call Failed | Error Trace: {early_message}")
                return

            record["Row_Verdict"] = "PASSED"
            record["Error_Message"] = "None"
            record["Stream_Status"] = "SUCCESS"
            record["Frames_Sent"] = stream_frames_sent
            record["Stream_End_Timestamp"] = _now_ts()
            record["Call_End_Timestamp"] = record["Stream_End_Timestamp"]
            record["Total_Call_Duration_Ms"] = round((time.perf_counter() - call_perf_start) * 1000, 2)
            record["Failure_Category"] = "None"
            record["Probable_Cause"] = "No failure observed."
            events.request.fire(
                request_type="gRPC", name="2_Stream_Audio_Burst",
                response_time=stream_latency, response_length=0, exception=None,
            )
            logger.info(f"[CiscoID:{record['Conversation_ID']}] Call {self.call_counter} Finished Successfully.")
            return

        except grpc.RpcError as e:
            stream_latency = (time.perf_counter() - stream_start) * 1000
            record["Stream_Duration_Ms"] = round(stream_latency, 2)
            status_code = e.code()
            details = e.details() or "No details returned"
            clean_error = f"{status_code.name}: {details}".replace('\n', ' ').replace('\t', ' ')
            record["Row_Verdict"] = "FAILED"
            record["Error_Message"] = f"gRPC Stream Exception: {clean_error}"
            record["Stream_Status"] = "FAILED"
            record["Frames_Sent"] = stream_frames_sent
            record["Stream_End_Timestamp"] = _now_ts()
            record["Call_End_Timestamp"] = record["Stream_End_Timestamp"]
            record["Total_Call_Duration_Ms"] = round((time.perf_counter() - call_perf_start) * 1000, 2)
            category, cause = _diagnose_failure(record["Error_Message"], record["Connect_Status"], record["Stream_Status"])
            record["Failure_Category"] = category
            record["Probable_Cause"] = cause
            events.request.fire(
                request_type="gRPC", name="2_Stream_Audio_Burst",
                response_time=stream_latency, response_length=0, exception=e,
            )
            logger.error(f"[CiscoID:{cisco_conversation_id}] Call Failed | Error Trace: {clean_error}")
            return

        except Exception as e:
            stream_latency = (time.perf_counter() - stream_start) * 1000
            record["Stream_Duration_Ms"] = round(stream_latency, 2)
            clean_error = str(e).replace('\n', ' ').replace('\t', ' ')
            record["Row_Verdict"] = "FAILED"
            record["Error_Message"] = f"Unhandled Stream Exception: {clean_error}"
            record["Stream_Status"] = "FAILED"
            record["Frames_Sent"] = stream_frames_sent
            record["Stream_End_Timestamp"] = _now_ts()
            record["Call_End_Timestamp"] = record["Stream_End_Timestamp"]
            record["Total_Call_Duration_Ms"] = round((time.perf_counter() - call_perf_start) * 1000, 2)
            category, cause = _diagnose_failure(record["Error_Message"], record["Connect_Status"], record["Stream_Status"])
            record["Failure_Category"] = category
            record["Probable_Cause"] = cause
            events.request.fire(
                request_type="gRPC", name="2_Stream_Audio_Burst",
                response_time=stream_latency, response_length=0, exception=e,
            )
            logger.error(f"[CiscoID:{cisco_conversation_id}] Call Failed | Error Trace: {clean_error}")
            return

        finally:
            if response_consumer is not None and not response_consumer.ready():
                response_consumer.kill(block=False)