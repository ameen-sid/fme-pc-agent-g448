"""Production PC status agent for Komax G_448 (TopwinLogger).

Tails TopwinLogger\\Logs\\LogOutputYYYYMMDD.txt for real-time machine state
(RUNNING / IDLE / POWER_OFF), checks the TopwinLogger process, and queries
TopwinLogger\\Data\\app.db (read-only) for shift-wise production count and
runtime (no CFM errors), pushing live status to the FME LAN server.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import glob
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time
from typing import Any
import urllib.error
import urllib.request

# Production day runs 06:00 -> 06:00 local time:
#   Shift A: 06:00 - 14:30
#   Shift B: 14:30 - 23:00
#   Shift C: 23:00 - 06:00 (next calendar day)
IST_OFFSET = timezone(timedelta(hours=5, minutes=30))

DEVICE_STATE_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?)\s+([+-]\d{2}:\d{2}).*?HandleEventJobWorkflowStep-currentDeviceState:\s*\"([^\"]+)\""
)
SHUTDOWN_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?)\s+([+-]\d{2}:\d{2}).*?(Application is shutting down|Shut down complete|ShiftManagerService is starting)"
)
JOB_STATE_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?)\s+([+-]\d{2}:\d{2}).*?HandleEventJobState-newJobKey:\s*([^,]+),\s*State:\s*\"([^\"]+)\""
)
JOB_JSON_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?)\s+([+-]\d{2}:\d{2}).*?(?:AddOrUpdateJobPerformanceRecord-jobList|AddJobWorkflowPerformanceRecord-_jobWorkflowStateMachineList|EndCurrentWorkflowStep-_jobStateMachineList|EndUpdateJobPerformanceRecord-endList):\s*(\[.*\])\s*$"
)

DEVICE_STATE_MAP: dict[str, tuple[int, str]] = {
    "Running": (4, "RUNNING"),
    "Producing": (4, "RUNNING"),
    "Productive": (4, "RUNNING"),
    "Sample": (4, "RUNNING"),
    "Verification": (4, "RUNNING"),
    "Positioning": (4, "RUNNING"),
    "InWork": (4, "RUNNING"),
    "Ready": (2, "IDLE"),
    "WaitingForOperator": (2, "IDLE"),
    "Paused": (2, "IDLE"),
    "BatchInterrupt": (2, "IDLE"),
    "ChangeMaterial": (2, "IDLE"),
    "End": (2, "IDLE"),
    "Done": (2, "IDLE"),
    "Rejected": (2, "IDLE"),
    "PowerOff": (1, "POWER_OFF"),
}


def load_config(config_path: Path) -> dict[str, Any]:
    with config_path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def is_process_running(process_name: str) -> bool:
    """Return True if the given Windows process name is currently running."""
    if not process_name:
        return True
    try:
        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        res = subprocess.run(
            ["tasklist", "/FI", f"IMAGENAME eq {process_name}", "/FO", "CSV", "/NH"],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
            creationflags=creationflags,
        )
        target = process_name.lower()
        for line in res.stdout.splitlines():
            if target in line.lower():
                return True
        return False
    except (OSError, subprocess.SubprocessError):
        return True


def format_duration(seconds: float) -> str:
    total = max(0, int(seconds))
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def get_prod_date_and_shift(dt_local: datetime) -> tuple[str, str]:
    """Return (YYYYMMDD prod_date, shift_id) for 06:00->06:00 production day."""
    mins = dt_local.hour * 60 + dt_local.minute
    if mins < 360:
        prod_day = (dt_local - timedelta(days=1)).strftime("%Y%m%d")
        shift_id = "C"
    elif mins < 870:
        prod_day = dt_local.strftime("%Y%m%d")
        shift_id = "A"
    elif mins < 1380:
        prod_day = dt_local.strftime("%Y%m%d")
        shift_id = "B"
    else:
        prod_day = dt_local.strftime("%Y%m%d")
        shift_id = "C"
    return prod_day, shift_id


def parse_utc_timestamp(ts_str: str | None) -> datetime | None:
    """Parse an SQLite UTC timestamp string and convert to local IST (+05:30)."""
    if not ts_str or ts_str.startswith("0001-01-01"):
        return None
    s = ts_str.strip().replace("T", " ").rstrip("Z")
    # Truncate fractional seconds beyond 6 digits (Python fromisoformat limit)
    if "." in s:
        base, frac = s.split(".", 1)
        s = f"{base}.{frac[:6]}"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(IST_OFFSET).replace(tzinfo=None)


def parse_log_timestamp(ts_str: str) -> datetime | None:
    s = ts_str.strip()
    if "." in s:
        base, frac = s.split(".", 1)
        s = f"{base}.{frac[:6]}"
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return None


def find_logs_for_prod_day(log_dir: Path, prod_date_str: str) -> list[Path]:
    """Return LogOutputYYYYMMDD.txt files covering prod_date_str (06:00->06:00)."""
    try:
        prod_dt = datetime.strptime(prod_date_str, "%Y%m%d")
    except ValueError:
        return []
    next_day_str = (prod_dt + timedelta(days=1)).strftime("%Y%m%d")
    files: list[Path] = []
    for d in (prod_date_str, next_day_str):
        p = log_dir / f"LogOutput{d}.txt"
        if p.exists():
            files.append(p)
    if not files:
        candidates = sorted(Path(p) for p in glob.glob(str(log_dir / "LogOutput*.txt")))
        if candidates:
            files.append(candidates[-1])
    return files


class TopwinLogTracker:
    """Tails TopwinLogger daily LogOutputYYYYMMDD.txt for real-time state."""

    def __init__(self) -> None:
        self.current_file: Path | None = None
        self.offset: int = 0
        self.log_status: str = "IDLE"
        self.state_code: int = 2
        self.state_name: str = "Ready"
        self.pcs_per_hr: int = 0
        self.last_event: str | None = None
        self.last_event_dt: datetime | None = None
        self.last_heartbeat_at: str | None = None
        self.running_since_dt: datetime | None = None
        self._job_ticks: dict[str, tuple[int, int]] = {}  # job_key -> (active_ticks, idle_ticks)

    def _process_line(self, line: str) -> bool:
        changed = False
        m = DEVICE_STATE_RE.match(line)
        if m:
            ts_str, _tz, dev_state = m.groups()
            dt = parse_log_timestamp(ts_str)
            code, mapped = DEVICE_STATE_MAP.get(dev_state, (2, "IDLE"))
            if mapped != self.log_status or dev_state != self.state_name:
                changed = True
            if mapped == "RUNNING" and self.running_since_dt is None and dt is not None:
                self.running_since_dt = dt
            elif mapped != "RUNNING":
                self.running_since_dt = None

            self.log_status = mapped
            self.state_code = code
            self.state_name = dev_state
            self.last_event = f"currentDeviceState: {dev_state}"
            if dt is not None:
                self.last_event_dt = dt
                self.last_heartbeat_at = dt.isoformat(timespec="milliseconds")
            return changed

        m_shut = SHUTDOWN_RE.match(line)
        if m_shut:
            ts_str, _tz, msg = m_shut.groups()
            dt = parse_log_timestamp(ts_str)
            if "shutting down" in msg.lower() or "shut down complete" in msg.lower():
                if self.log_status != "POWER_OFF":
                    changed = True
                self.log_status = "POWER_OFF"
                self.state_code = 1
                self.state_name = "PowerOff"
                self.running_since_dt = None
            else:
                if self.log_status == "POWER_OFF":
                    changed = True
                self.log_status = "IDLE"
                self.state_code = 2
                self.state_name = "Ready"
            self.last_event = msg
            if dt is not None:
                self.last_event_dt = dt
                self.last_heartbeat_at = dt.isoformat(timespec="milliseconds")
            return changed

        m_js = JOB_STATE_RE.match(line)
        if m_js:
            ts_str, _tz, job_key, job_state = m_js.groups()
            if job_state in ("InWork", "Done", "Rejected"):
                dt = parse_log_timestamp(ts_str)
                code, mapped = DEVICE_STATE_MAP[job_state]
                if mapped != self.log_status or job_state != self.state_name:
                    changed = True
                if mapped == "RUNNING" and self.running_since_dt is None and dt is not None:
                    self.running_since_dt = dt
                elif mapped != "RUNNING":
                    self.running_since_dt = None
                self.log_status = mapped
                self.state_code = code
                self.state_name = job_state
                self.last_event = f"JobState({job_key.strip()}): {job_state}"
                if dt is not None:
                    self.last_event_dt = dt
                    self.last_heartbeat_at = dt.isoformat(timespec="milliseconds")
            return changed

        m_job = JOB_JSON_RE.match(line)
        if m_job:
            ts_str, _tz, json_str = m_job.groups()
            dt = parse_log_timestamp(ts_str)
            try:
                arr = json.loads(json_str)
                if isinstance(arr, list) and arr:
                    item = arr[-1]
                    avg = item.get("AverageSpeed")
                    if isinstance(avg, (int, float)) and avg > 0:
                        self.pcs_per_hr = int(round(avg))
                    cur_state = item.get("CurrentState")
                    job_key = str(item.get("JobKey") or "")
                    active_ticks = (
                        int(item.get("Productive") or 0)
                        + int(item.get("Sample") or 0)
                        + int(item.get("Verification") or 0)
                        + int(item.get("Positioning") or 0)
                    )
                    idle_ticks = (
                        int(item.get("Ready") or 0)
                        + int(item.get("WaitingForOperator") or 0)
                        + int(item.get("Paused") or 0)
                        + int(item.get("Error") or 0)
                    )
                    prev_ticks = self._job_ticks.get(job_key)
                    self._job_ticks[job_key] = (active_ticks, idle_ticks)

                    resolved_state = cur_state if isinstance(cur_state, str) else ""
                    if resolved_state == "BatchInterrupt":
                        total_h = int(item.get("TotalHarnesses") or 0)
                        done_h = int(item.get("CompletedHarnesses") or 0)
                        cur_job_state = str(item.get("CurrentJobState") or "")
                        if cur_job_state == "InWork" and (total_h == 0 or done_h < total_h):
                            resolved_state = "Producing"
                    elif prev_ticks is not None and resolved_state in (
                        "Producing", "Productive", "Sample", "Verification", "Positioning"
                    ):
                        d_active = active_ticks - prev_ticks[0]
                        d_idle = idle_ticks - prev_ticks[1]
                        if d_idle > d_active and d_idle > 0:
                            resolved_state = "WaitingForOperator"

                    if resolved_state in DEVICE_STATE_MAP:
                        code, mapped = DEVICE_STATE_MAP[resolved_state]
                        if mapped != self.log_status or resolved_state != self.state_name:
                            changed = True
                        if mapped == "RUNNING" and self.running_since_dt is None and dt is not None:
                            self.running_since_dt = dt
                        elif mapped != "RUNNING":
                            self.running_since_dt = None
                        self.log_status = mapped
                        self.state_code = code
                        self.state_name = resolved_state
                        self.last_event = f"CurrentState: {resolved_state}"
                        if dt is not None:
                            self.last_event_dt = dt
                            self.last_heartbeat_at = dt.isoformat(timespec="milliseconds")
            except (ValueError, TypeError):
                pass
        return changed

    def poll_logs(self, log_dir: Path, prod_date_str: str) -> bool:
        files = find_logs_for_prod_day(log_dir, prod_date_str)
        if not files:
            return False

        latest_file = files[-1]
        changed = False
        if self.current_file != latest_file:
            self.current_file = latest_file
            self.offset = 0

        try:
            size = latest_file.stat().st_size
            if size < self.offset:
                self.offset = 0
            if size > self.offset:
                with latest_file.open("r", encoding="utf-8", errors="replace") as fh:
                    fh.seek(self.offset)
                    for line in fh:
                        if self._process_line(line):
                            changed = True
                    self.offset = fh.tell()
        except OSError:
            pass
        return changed


class TopwinDbReader:
    """Reads shift-wise production count & runtime from TopwinLogger app.db (read-only)."""

    def __init__(self, db_path: Path, cache_ttl_sec: float = 2.0) -> None:
        self.db_path = db_path
        self.cache_ttl_sec = cache_ttl_sec
        self._last_read_at: float = 0.0
        self._cached_prod_date: str = ""
        self._cached_shifts: dict[str, dict[str, Any]] | None = None

    @staticmethod
    def empty_shifts() -> dict[str, dict[str, Any]]:
        return {
            "A": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
            "B": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
            "C": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
        }

    def get_shift_metrics(self, prod_date_str: str) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        if (
            self._cached_shifts is not None
            and self._cached_prod_date == prod_date_str
            and (now - self._last_read_at) < self.cache_ttl_sec
        ):
            return self._cached_shifts

        shifts = self.empty_shifts()
        if not self.db_path.exists():
            return shifts

        try:
            prod_dt = datetime.strptime(prod_date_str, "%Y%m%d")
        except ValueError:
            return shifts

        # Production day in local IST: prod_date 06:00 -> next_day 06:00
        # Convert to UTC window with 1h margin for SQLite pre-filtering
        start_ist = prod_dt.replace(hour=6, minute=0, second=0)
        end_ist = start_ist + timedelta(days=1)
        start_utc_str = (start_ist - timedelta(hours=6, minutes=30)).strftime("%Y-%m-%d %H:%M:%S")
        end_utc_str = (end_ist - timedelta(hours=4, minutes=30)).strftime("%Y-%m-%d %H:%M:%S")

        uri = f"file:{self.db_path}?mode=ro"
        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(uri, uri=True, timeout=5.0)
            cur = conn.cursor()

            # 1. Production count from ProductionRecords
            rows = cur.execute(
                """
                SELECT DateTimeInWork, DateTimeEnd, TotalGood
                FROM ProductionRecords
                WHERE DateTimeInWork >= ? AND DateTimeInWork <= ?
                """,
                (start_utc_str, end_utc_str),
            ).fetchall()
            for dt_in_work, dt_end, total_good in rows:
                good = int(total_good or 0)
                if good <= 0:
                    continue
                ref_dt = parse_utc_timestamp(dt_end) or parse_utc_timestamp(dt_in_work)
                if ref_dt is None:
                    continue
                p_date, sid = get_prod_date_and_shift(ref_dt)
                if p_date == prod_date_str and sid in shifts:
                    shifts[sid]["production_count"] += good

            # 2. Runtime from DevicePerformances (Productive is in milliseconds)
            dev_rows = cur.execute(
                """
                SELECT StartTime, Productive
                FROM DevicePerformances
                WHERE StartTime >= ? AND StartTime <= ?
                """,
                (start_utc_str, end_utc_str),
            ).fetchall()
            for start_time, productive_ms in dev_rows:
                prod_ms = float(productive_ms or 0.0)
                if prod_ms <= 0:
                    continue
                ref_dt = parse_utc_timestamp(start_time)
                if ref_dt is None:
                    continue
                p_date, sid = get_prod_date_and_shift(ref_dt)
                if p_date == prod_date_str and sid in shifts:
                    shifts[sid]["runtime_seconds"] += prod_ms / 1000.0

            for sid in ("A", "B", "C"):
                shifts[sid]["runtime_seconds"] = round(shifts[sid]["runtime_seconds"], 1)

            self._cached_prod_date = prod_date_str
            self._cached_shifts = shifts
            self._last_read_at = now
        except sqlite3.Error as exc:
            print(f"[WARN] SQLite read error on {self.db_path}: {exc}", file=sys.stderr)
        finally:
            if conn is not None:
                conn.close()

        return shifts


def post_status(server_url: str, payload: dict[str, Any], timeout: float) -> bool:
    """Send status JSON to the LAN server via HTTP POST."""
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        server_url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return 200 <= resp.status < 300
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        print(f"[WARN] Failed to send status to {server_url}: {exc}", file=sys.stderr)
        return False


def build_payload(
    cfg: dict[str, Any],
    tracker: TopwinLogTracker,
    db_reader: TopwinDbReader,
    proc_running: bool,
    date_str: str,
) -> dict[str, Any]:
    """Assemble the status payload matching the FME machine-status API."""
    require_proc = bool(cfg.get("require_process", False))
    if require_proc and not proc_running:
        effective_status = "POWER_OFF"
        state_code = 1
        state_name = "ProcessNotRunning"
    else:
        effective_status = tracker.log_status
        state_code = tracker.state_code
        state_name = tracker.state_name

    shifts = db_reader.get_shift_metrics(date_str)
    runtime_sec = round(sum(s["runtime_seconds"] for s in shifts.values()), 1)
    prod_day_total = sum(s["production_count"] for s in shifts.values())

    empty_cfm = {"error_count": 0, "wave_records": 0, "last_value": None, "last_time": None}

    return {
        "machine_id": cfg["machine_id"],
        "machine_name": cfg.get("machine_name", cfg["machine_id"]),
        "status": effective_status,
        "state_code": state_code,
        "state_name": state_name,
        "pcs_per_hr": tracker.pcs_per_hr,
        "production_count_today": prod_day_total,
        "runtime_seconds_today": runtime_sec,
        "runtime_formatted_today": format_duration(runtime_sec),
        "prod_date": f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]}",
        "shifts": shifts,
        "cfm_f": dict(empty_cfm),
        "cfm_r": dict(empty_cfm),
        "cfm_error_total_today": 0,
        "process_running": proc_running,
        "cfm_connected": False,
        "last_crimp_at": tracker.last_heartbeat_at,
        "last_heartbeat_at": tracker.last_heartbeat_at,
        "last_event": tracker.last_event,
        "log_file": tracker.current_file.name if tracker.current_file else None,
        "timestamp": datetime.now().isoformat(timespec="milliseconds"),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Production PC TopwinLogger (G_448) status agent")
    parser.add_argument(
        "--config",
        default=str(Path(__file__).with_name("config.json")),
        help="Path to config.json",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Read current logs & app.db, send once, and exit",
    )
    args = parser.parse_args()

    cfg = load_config(Path(args.config))
    log_dir = Path(cfg["log_dir"])
    db_path = Path(cfg["db_path"])
    server_url = cfg["server_url"]
    process_name = cfg.get("process_name", "")
    poll_sec = float(cfg.get("poll_interval_sec", 1.0))
    heartbeat_sec = float(cfg.get("heartbeat_interval_sec", 2.0))
    timeout_sec = float(cfg.get("request_timeout_sec", 3.0))

    tracker = TopwinLogTracker()
    db_reader = TopwinDbReader(db_path, cache_ttl_sec=max(1.0, heartbeat_sec))

    print(
        f"Starting G_448 TopwinLogger agent for {cfg['machine_id']} "
        f"(logs={log_dir}, db={db_path}) -> {server_url}",
        flush=True,
    )

    last_sent_at = 0.0
    last_effective_status: str | None = None

    while True:
        prod_date_str, _ = get_prod_date_and_shift(datetime.now())
        state_changed = tracker.poll_logs(log_dir, prod_date_str)
        proc_running = is_process_running(process_name)
        payload = build_payload(cfg, tracker, db_reader, proc_running, prod_date_str)

        now = time.monotonic()
        status_flipped = payload["status"] != last_effective_status

        if state_changed or status_flipped or (now - last_sent_at >= heartbeat_sec):
            ok = post_status(server_url, payload, timeout_sec)
            last_sent_at = now
            tag = "OK" if ok else "SEND FAILED"
            print(
                f"[{payload['timestamp']}] {payload['machine_id']} -> "
                f"{payload['status']} ({payload['state_name']}) | "
                f"Prod={payload['production_count_today']} "
                f"pcs/hr={payload['pcs_per_hr']} "
                f"Run={payload['runtime_formatted_today']} [{tag}]",
                flush=True,
            )
            if ok:
                last_effective_status = payload["status"]

        if args.once:
            break
        time.sleep(poll_sec)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
