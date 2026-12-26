"""Production PC status agent for Komax G_448 (KomaxHMI + TopwinLogger).

Tails KomaxHMI\\Log\\LogOutputYYYYMMDD.jsonl (primary) and/or
TopwinLogger\\Logs\\LogOutputYYYYMMDD.txt for real-time machine state
(RUNNING / IDLE / POWER_OFF), checks the machine process, and queries
TopwinLogger\\Data\\app.db (read-only) for shift-wise production count,
runtime, and Side 1 / Side 2 CFM errors, pushing live status to the FME server.
Uses only Python standard library modules.
"""

from __future__ import annotations

import argparse
from collections import deque
import ctypes
from datetime import datetime, timedelta, timezone
import getpass
import glob
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import random
import re
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from typing import Any
import urllib.error
import urllib.request

VERSION = "2.0.0"
BASE_DIR = Path(__file__).resolve().parent
LOGS_DIR = BASE_DIR / "logs"
DATA_DIR = BASE_DIR / "data"
LOG_FILE = LOGS_DIR / "agent.log"
HEARTBEAT_FILE = DATA_DIR / "heartbeat.txt"
LAST_EXIT_FILE = DATA_DIR / "last_exit.txt"
LOCK_FILE = DATA_DIR / "agent.lock"

HEARTBEAT_FILE_INTERVAL_SEC = 60.0
DEFAULT_WATCHDOG_MINUTES = 5.0
BACKOFF_MIN_SEC = 2.0
BACKOFF_MAX_SEC = 60.0

stop_event = threading.Event()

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
HMI_RUNNING_STATE_RE = re.compile(r"RunningState=([A-Za-z]+)")
HMI_TXT_LINE_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:[.,]\d+)?)(?:\s+([+-]\d{2}:\d{2})\s+<\d+>)?\s+\[?\w+\]?\s+.*?\s+-\s+(.*)$"
)
HMI_TXT_STATE_RE = re.compile(
    r"ChangeMachineStateQueueItemCommand:\s*ExecuteAsync\s*\(RunningState='([^']*)'\s+PowerState='([^']*)'\s+Reason='([^']*)'"
)
HMI_TXT_DEPOSIT_RE = re.compile(r"DepositBundleCommand:\s*DepositLeadsetAsync\b.*\bgood='(True|False)'")
HMI_TXT_DEPOSIT_TRAY_RE = re.compile(
    r"DepositBundleCommand:\s*DepositLeadsetAsync\s+Deposit LeadSet to\s+'\"?([^'\"]+)\"?'.*?\bType='\"?([^'\"]+)\"?'"
)
HMI_TXT_ERROR_RE = re.compile(r"ErrorQueueItemCommand:\s*ExecuteAsync\s*\(.*?Message='([^']*)'")
HMI_TXT_ERROR_ID_RE = re.compile(r"ErrorId='\"?([^'\"]+)\"?'")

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
    "Interrupted": (2, "IDLE"),
    "Stopped": (2, "IDLE"),
    "ChangeMaterial": (2, "IDLE"),
    "End": (2, "IDLE"),
    "Done": (2, "IDLE"),
    "Rejected": (2, "IDLE"),
    "PowerOff": (1, "POWER_OFF"),
    "Off": (1, "POWER_OFF"),
    "Shutdown": (1, "POWER_OFF"),
}


def now_str() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def has_console() -> bool:
    try:
        return bool(ctypes.windll.kernel32.GetConsoleWindow())
    except Exception:
        return False


def open_shared_read(path: Path):
    """Open a file for binary reading with FILE_SHARE_READ|WRITE|DELETE on Windows.

    Prevents blocking KomaxHMI / TopwinLogger when they rename, rotate, or replace
    active log files on startup or login.
    """
    if os.name == "nt":
        try:
            import msvcrt
            GENERIC_READ = 0x80000000
            FILE_SHARE_ALL = 0x00000001 | 0x00000002 | 0x00000004
            OPEN_EXISTING = 3
            FILE_ATTRIBUTE_NORMAL = 0x00000080
            INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value
            kernel32 = ctypes.windll.kernel32
            kernel32.CreateFileW.restype = ctypes.c_void_p
            handle = kernel32.CreateFileW(
                str(path),
                GENERIC_READ,
                FILE_SHARE_ALL,
                None,
                OPEN_EXISTING,
                FILE_ATTRIBUTE_NORMAL,
                None,
            )
            if handle is not None and handle != INVALID_HANDLE_VALUE:
                fd = msvcrt.open_osfhandle(handle, os.O_RDONLY)
                return os.fdopen(fd, "rb")
        except OSError:
            pass
    return path.open("rb")


def is_pid_alive(pid: int) -> bool:
    """Check whether a Windows process with the given PID is currently running."""
    if pid <= 0 or pid == os.getpid():
        return False
    kernel32 = ctypes.windll.kernel32
    handle = kernel32.OpenProcess(0x1000, False, pid)
    if not handle:
        return ctypes.GetLastError() == 5
    try:
        exit_code = ctypes.c_ulong()
        if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
            return exit_code.value == 259
        return False
    finally:
        kernel32.CloseHandle(handle)


def setup_logging() -> logging.Logger:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("g448_agent")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    handler = RotatingFileHandler(
        LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=5, encoding="utf-8"
    )
    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)

    def handle_exception(exc_type, exc_value, exc_tb):
        if issubclass(exc_type, KeyboardInterrupt):
            sys.__excepthook__(exc_type, exc_value, exc_tb)
            return
        logger.critical("Uncaught exception", exc_info=(exc_type, exc_value, exc_tb))

    def handle_thread_exception(args: threading.ExceptHookArgs):
        if args.exc_type is SystemExit:
            return
        logger.critical(
            "Uncaught thread exception in %s",
            args.thread.name if args.thread else "unknown",
            exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
        )

    sys.excepthook = handle_exception
    threading.excepthook = handle_thread_exception
    return logger


def acquire_lock(logger: logging.Logger) -> bool:
    if LOCK_FILE.exists():
        try:
            old_pid = int(LOCK_FILE.read_text(encoding="utf-8").strip())
        except (ValueError, OSError):
            old_pid = -1
        if is_pid_alive(old_pid):
            logger.error("Another instance is already running (PID %d). Exiting.", old_pid)
            return False
        logger.warning("Taking over stale lock file (old PID %d).", old_pid)
    LOCK_FILE.write_text(str(os.getpid()), encoding="utf-8")
    return True


def check_previous_run(logger: logging.Logger) -> None:
    if HEARTBEAT_FILE.exists():
        try:
            last_hb = HEARTBEAT_FILE.read_text(encoding="utf-8").strip()
            logger.info("Previous run last heartbeat: %s", last_hb)
        except OSError as exc:
            logger.warning("Could not read heartbeat.txt: %s", exc)

    clean = False
    if LAST_EXIT_FILE.exists():
        try:
            content = LAST_EXIT_FILE.read_text(encoding="utf-8").strip()
            clean = content.startswith("clean_shutdown")
        except OSError:
            clean = False
        try:
            LAST_EXIT_FILE.unlink()
        except OSError as exc:
            logger.warning("Could not delete last_exit.txt: %s", exc)

    if not clean:
        logger.warning("Previous run did not shut down cleanly (crash, kill or power loss)")


def register_signals() -> None:
    def on_signal(_signum, _frame):
        stop_event.set()

    for sig_name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            signal.signal(sig, on_signal)


def check_dependencies(logger: logging.Logger) -> bool:
    required = ("json", "sqlite3", "urllib.request", "logging.handlers", "ctypes", "subprocess")
    for mod in required:
        try:
            __import__(mod)
        except ImportError as exc:
            logger.critical("Missing required Python module '%s': %s", mod, exc)
            return False
    return True


def load_config(config_path: Path) -> dict[str, Any]:
    resolved = config_path if config_path.is_absolute() else (BASE_DIR / config_path)
    if not resolved.exists():
        raise FileNotFoundError(f"Config file not found: {resolved}")
    with resolved.open("r", encoding="utf-8") as fh:
        cfg = json.load(fh)
    if not isinstance(cfg, dict):
        raise ValueError(f"Config must be a JSON object: {resolved}")
    missing = [k for k in ("machine_id", "server_url") if not str(cfg.get(k) or "").strip()]
    if missing:
        raise ValueError(f"Missing required config key(s): {', '.join(missing)}")
    if not str(cfg.get("hmi_log_dir") or "").strip() and not str(cfg.get("log_dir") or "").strip():
        raise ValueError("Missing log directory: set 'hmi_log_dir' or 'log_dir' in config.json")
    return cfg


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
    if "+" in s[10:]:
        s = s[: s.rfind("+")].strip()
    elif "-" in s[19:]:
        s = s[: s.rfind("-")].strip()
    s = s.rstrip("Z").replace("T", " ")
    if "." in s:
        base, frac = s.split(".", 1)
        s = f"{base}.{frac[:6]}"
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return None


def _add_runtime_interval(
    shift_totals: dict[str, dict[str, Any]],
    target_prod_date: str,
    start_dt: datetime,
    end_dt: datetime,
) -> None:
    """Split [start_dt, end_dt] across shift boundaries into target_prod_date."""
    if end_dt <= start_dt:
        return
    base = datetime.strptime(target_prod_date, "%Y%m%d")
    windows = [
        ("A", base.replace(hour=6, minute=0, second=0, microsecond=0), base.replace(hour=14, minute=30, second=0, microsecond=0)),
        ("B", base.replace(hour=14, minute=30, second=0, microsecond=0), base.replace(hour=23, minute=0, second=0, microsecond=0)),
        ("C", base.replace(hour=23, minute=0, second=0, microsecond=0), (base + timedelta(days=1)).replace(hour=6, minute=0, second=0, microsecond=0)),
    ]
    for sid, w_start, w_end in windows:
        s = max(start_dt, w_start)
        e = min(end_dt, w_end)
        if e > s:
            shift_totals[sid]["runtime_seconds"] += (e - s).total_seconds()


def find_hmi_logs_for_prod_day(log_dir: Path, prod_date_str: str) -> list[Path]:
    """Return KomaxHMI .jsonl logs if present, else plain-text LogOutput(.YYYY-MM-DD).txt logs."""
    jsonl_files = find_logs_for_prod_day(log_dir, prod_date_str, ext="jsonl")
    if jsonl_files:
        return jsonl_files
    if not log_dir.exists():
        return []
    try:
        prod_dt = datetime.strptime(prod_date_str, "%Y%m%d")
    except ValueError:
        return []
    prev_iso = (prod_dt - timedelta(days=1)).strftime("%Y-%m-%d")
    curr_iso = prod_dt.strftime("%Y-%m-%d")
    next_iso = (prod_dt + timedelta(days=1)).strftime("%Y-%m-%d")

    files: list[Path] = []
    for iso_d in (prev_iso, curr_iso, next_iso):
        matches = sorted(
            (Path(p) for p in glob.glob(str(log_dir / f"LogOutput.{iso_d}*.txt"))),
            key=lambda p: p.stat().st_mtime,
        )
        files.extend(matches)
    active = log_dir / "LogOutput.txt"
    if active.exists():
        files.append(active)
    return files


def find_logs_for_prod_day(log_dir: Path, prod_date_str: str, ext: str = "txt") -> list[Path]:
    """Return LogOutputYYYYMMDD*.<ext> files covering prod_date_str (06:00->06:00)."""
    if not log_dir.exists():
        return []
    try:
        prod_dt = datetime.strptime(prod_date_str, "%Y%m%d")
    except ValueError:
        return []
    next_day_str = (prod_dt + timedelta(days=1)).strftime("%Y%m%d")
    files: list[Path] = []
    for d in (prod_date_str, next_day_str):
        matches = sorted(Path(p) for p in glob.glob(str(log_dir / f"LogOutput{d}*.{ext}")))
        files.extend(matches)
    if not files:
        candidates = sorted(Path(p) for p in glob.glob(str(log_dir / f"LogOutput*.{ext}")))
        if candidates:
            files.append(candidates[-1])
    return files


class KomaxHmiLogTracker:
    """Tails KomaxHMI\\Log\\LogOutputYYYYMMDD*.jsonl for state, rate & fallback shift metrics."""

    def __init__(self) -> None:
        self.current_date: str = ""
        self.current_file: Path | None = None
        self.file_offsets: dict[Path, int] = {}
        self.log_status: str = "IDLE"
        self.state_code: int = 2
        self.state_name: str = "Ready"
        self.pcs_per_hr: int = 0
        self.last_event: str | None = None
        self.last_event_dt: datetime | None = None
        self.last_heartbeat_at: str | None = None
        self.last_crimp_at: str | None = None
        self._crimp_times: deque[datetime] = deque()
        self._seen_cfa_error_ids: set[str] = set()
        self.run_started_at: datetime | None = None
        self.shift_totals: dict[str, dict[str, Any]] = {
            "A": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
            "B": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
            "C": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
        }

    def _prune_crimps(self, now_dt: datetime | None = None) -> None:
        cutoff = (now_dt or datetime.now()) - timedelta(hours=1)
        while self._crimp_times and self._crimp_times[0] < cutoff:
            self._crimp_times.popleft()
        self.pcs_per_hr = len(self._crimp_times)

    def _update_runtime(self, prev_status: str, new_status: str, dt: datetime | None) -> None:
        if prev_status == new_status or dt is None:
            return
        if prev_status == "RUNNING" and self.run_started_at is not None:
            if dt > self.run_started_at and self.current_date:
                _add_runtime_interval(self.shift_totals, self.current_date, self.run_started_at, dt)
            self.run_started_at = None
        if new_status == "RUNNING":
            self.run_started_at = dt

    def get_shift_metrics(self, now: datetime | None = None) -> dict[str, dict[str, Any]]:
        snapshot = {
            sid: {
                "production_count": int(vals["production_count"]),
                "runtime_seconds": float(vals["runtime_seconds"]),
                "cfm_error_f": int(vals["cfm_error_f"]),
                "cfm_error_r": int(vals["cfm_error_r"]),
            }
            for sid, vals in self.shift_totals.items()
        }
        if self.log_status == "RUNNING" and self.run_started_at is not None and self.current_date:
            base = datetime.strptime(self.current_date, "%Y%m%d")
            prod_day_end = (base + timedelta(days=1)).replace(hour=6, minute=0, second=0, microsecond=0)
            ref = min(now or datetime.now(), prod_day_end)
            _add_runtime_interval(snapshot, self.current_date, self.run_started_at, ref)
        for sid in snapshot:
            snapshot[sid]["runtime_seconds"] = round(snapshot[sid]["runtime_seconds"], 1)
        return snapshot

    def _apply_hmi_state(
        self,
        running_state: str,
        power_state: str,
        reason: str | None,
        dt: datetime | None,
        source: str = "HMI State",
    ) -> bool:
        prev_status = self.log_status
        changed = False
        if power_state in ("Off", "PowerOff", "Shutdown"):
            code, mapped = (1, "POWER_OFF")
            s_name = power_state
        else:
            code, mapped = DEVICE_STATE_MAP.get(running_state, (2, "IDLE"))
            s_name = running_state or "Ready"
        if mapped != self.log_status or s_name != self.state_name:
            changed = True
        self.log_status = mapped
        self.state_code = code
        self.state_name = s_name
        self.last_event = f"{source}: {s_name}" + (f" ({reason})" if reason else "")
        if dt is not None:
            self.last_event_dt = dt
            self.last_heartbeat_at = dt.isoformat(timespec="milliseconds")
        self._update_runtime(prev_status, self.log_status, dt)
        return changed

    def _record_cfa_error(self, msg: str, dt: datetime | None, error_id: str | None = None) -> None:
        if "EcatCrimpModuleCFA" not in msg:
            return
        if error_id:
            if error_id in self._seen_cfa_error_ids:
                return
            self._seen_cfa_error_ids.add(error_id)
        if dt is None:
            return
        ev_prod, ev_shift = get_prod_date_and_shift(dt)
        if not self.current_date or ev_prod == self.current_date:
            self.shift_totals[ev_shift]["cfm_error_r"] += 1

    def _record_deposit(self, is_good: bool | None, dt: datetime | None, count_ng: bool = False) -> None:
        if dt is None:
            return
        self.last_crimp_at = dt.isoformat(timespec="milliseconds")
        self.last_heartbeat_at = self.last_crimp_at
        ev_prod, ev_shift = get_prod_date_and_shift(dt)
        if not self.current_date or ev_prod == self.current_date:
            if is_good is True:
                self.shift_totals[ev_shift]["production_count"] += 1
                self._crimp_times.append(dt)
                self._prune_crimps(dt)
            elif is_good is False and count_ng:
                self.shift_totals[ev_shift]["cfm_error_r"] += 1

    def _process_txt_line(self, line: str) -> bool:
        m_line = HMI_TXT_LINE_RE.match(line)
        if not m_line:
            return False
        ts_raw, tz_raw, body = m_line.groups()
        # Lines with +05:30 are already IST local; lines without tz are UTC LogOutput.txt
        if tz_raw:
            dt = parse_log_timestamp(f"{ts_raw.replace(',', '.')} {tz_raw}")
        else:
            dt = parse_utc_timestamp(ts_raw.replace(",", "."))
        if dt is None:
            return False

        m_st = HMI_TXT_STATE_RE.search(body)
        if m_st:
            return self._apply_hmi_state(m_st.group(1), m_st.group(2), m_st.group(3) or None, dt)

        if "MachineStateProvider: UpdateRunningState" in body:
            m_rs = HMI_RUNNING_STATE_RE.search(body)
            if m_rs:
                return self._apply_hmi_state(m_rs.group(1), "", None, dt, source="MachineStateProvider")
            return False

        m_tray = HMI_TXT_DEPOSIT_TRAY_RE.search(body)
        if m_tray:
            dest, item_type = m_tray.group(1), m_tray.group(2)
            if item_type == "Production":
                if dest == "TrashBin":
                    self._record_deposit(False, dt, count_ng=True)
                else:
                    self._record_deposit(True, dt)
            return False

        m_dep = HMI_TXT_DEPOSIT_RE.search(body)
        if m_dep:
            self._record_deposit(m_dep.group(1) == "True", dt)
            return False

        m_err = HMI_TXT_ERROR_RE.search(body)
        if m_err:
            err_msg = m_err.group(1)
            self.last_event = f"Error: {err_msg}"
            self.last_heartbeat_at = dt.isoformat(timespec="milliseconds")
        return False

    def _process_line(self, line: str) -> bool:
        line = line.strip()
        if not line:
            return False
        if not line.startswith("{"):
            return self._process_txt_line(line)
        try:
            obj = json.loads(line)
        except ValueError:
            return False

        props = obj.get("Properties") or {}
        cls = props.get("ClassName", "")
        ts_raw = obj.get("Timestamp", "")
        dt = parse_log_timestamp(ts_raw) if ts_raw else None

        if cls == "ChangeMachineStateQueueItemCommand":
            return self._apply_hmi_state(
                str(props.get("1") or "").strip(),
                str(props.get("2") or "").strip(),
                props.get("3"),
                dt,
            )

        if cls == "MachineStateProvider" and props.get("0") == "UpdateRunningState":
            cur = str(props.get("2") or "")
            m = HMI_RUNNING_STATE_RE.search(cur)
            if m:
                return self._apply_hmi_state(m.group(1), "", None, dt, source="MachineStateProvider")
            return False

        if cls == "DepositBundleCommand" and props.get("0") == "DepositLeadsetAsync":
            self._record_deposit(props.get("5"), dt)
            return False

        if cls == "ErrorQueueItemCommand":
            msg = str(props.get("2") or "")
            if msg:
                self.last_event = f"Error: {msg}"
            if dt is not None:
                self.last_heartbeat_at = dt.isoformat(timespec="milliseconds")
            err_id = str(props.get("1") or "").strip() or None
            self._record_cfa_error(msg, dt, err_id)
            return False

        return False

    def _load_today_history(self, log_dir: Path, prod_date_str: str) -> None:
        self.current_date = prod_date_str
        self.file_offsets.clear()
        self._seen_cfa_error_ids.clear()
        self.run_started_at = None
        self._crimp_times.clear()
        self.shift_totals = {
            "A": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
            "B": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
            "C": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
        }
        files = find_hmi_logs_for_prod_day(log_dir, prod_date_str)
        for path in files:
            try:
                with open_shared_read(path) as fh:
                    raw = fh.read()
                    last_nl = raw.rfind(b"\n")
                    if last_nl == -1:
                        self.file_offsets[path] = 0
                        continue
                    chunk = raw[: last_nl + 1].decode("utf-8", errors="replace")
                    self.file_offsets[path] = last_nl + 1
                self.current_file = path
                for line in chunk.splitlines():
                    self._process_line(line)
            except OSError:
                continue
        self._prune_crimps()

    def poll_log(self, log_dir: Path, prod_date_str: str) -> bool:
        if self.current_date != prod_date_str:
            self._load_today_history(log_dir, prod_date_str)
            return self.current_file is not None

        files = find_hmi_logs_for_prod_day(log_dir, prod_date_str)
        if not files:
            return False

        # If a new/rotated log file appeared or an active file shrank (log rotation),
        # rebuild from scratch so rotated entries are never double-counted.
        needs_reload = any(p not in self.file_offsets for p in files)
        if not needs_reload:
            for path in files:
                try:
                    if path.stat().st_size < self.file_offsets.get(path, 0):
                        needs_reload = True
                        break
                except OSError:
                    continue
        if needs_reload:
            prev_status = self.log_status
            self._load_today_history(log_dir, prod_date_str)
            return self.log_status != prev_status

        changed = False
        for path in files:
            prev_offset = self.file_offsets.get(path, 0)
            try:
                size = path.stat().st_size
                if size == prev_offset:
                    continue
                with open_shared_read(path) as fh:
                    fh.seek(prev_offset)
                    raw = fh.read()
                    last_nl = raw.rfind(b"\n")
                    if last_nl == -1:
                        continue
                    chunk = raw[: last_nl + 1].decode("utf-8", errors="replace")
                    self.file_offsets[path] = prev_offset + last_nl + 1
                self.current_file = path
                for line in chunk.splitlines():
                    if self._process_line(line):
                        changed = True
            except OSError:
                continue
        self._prune_crimps()
        return changed


class TopwinLogTracker:
    """Tails TopwinLogger daily LogOutputYYYYMMDD.txt for real-time state (fallback)."""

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
        self.last_crimp_at: str | None = None
        self._job_ticks: dict[str, tuple[int, int]] = {}

    def _process_line(self, line: str) -> bool:
        changed = False
        m = DEVICE_STATE_RE.match(line)
        if m:
            ts_str, _tz, dev_state = m.groups()
            dt = parse_log_timestamp(ts_str)
            code, mapped = DEVICE_STATE_MAP.get(dev_state, (2, "IDLE"))
            if mapped != self.log_status or dev_state != self.state_name:
                changed = True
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
                    if isinstance(cur_state, str) and cur_state in DEVICE_STATE_MAP:
                        prod_ticks = int(item.get("Productive") or 0)
                        idle_ticks = (
                            int(item.get("Error") or 0)
                            + int(item.get("WaitingForOperator") or 0)
                            + int(item.get("Paused") or 0)
                            + int(item.get("Ready") or 0)
                            + int(item.get("BatchInterrupt") or 0)
                        )
                        prev = self._job_ticks.get(job_key)
                        self._job_ticks[job_key] = (prod_ticks, idle_ticks)

                        mapped_name = cur_state
                        if prev is not None:
                            d_prod = prod_ticks - prev[0]
                            d_idle = idle_ticks - prev[1]
                            if d_prod > 0:
                                code, mapped = (4, "RUNNING")
                                mapped_name = "Running"
                            elif d_idle > 0 and cur_state == "BatchInterrupt":
                                code, mapped = (2, "IDLE")
                            else:
                                code, mapped = DEVICE_STATE_MAP[cur_state]
                        else:
                            code, mapped = DEVICE_STATE_MAP[cur_state]

                        if mapped != self.log_status or mapped_name != self.state_name:
                            changed = True
                        self.log_status = mapped
                        self.state_code = code
                        self.state_name = mapped_name
                        self.last_event = f"Job({job_key}): {mapped_name}"
                    if dt is not None:
                        self.last_event_dt = dt
                        self.last_heartbeat_at = dt.isoformat(timespec="milliseconds")
            except (ValueError, TypeError):
                pass
            return changed

        return False

    def poll_log(self, log_dir: Path, prod_date_str: str) -> bool:
        files = find_logs_for_prod_day(log_dir, prod_date_str, ext="txt")
        if not files:
            return False

        changed = False
        for path in files:
            if self.current_file != path:
                self.current_file = path
                self.offset = 0
                changed = True
            try:
                size = path.stat().st_size
                if size < self.offset:
                    self.offset = 0
                if size == self.offset:
                    continue
                with open_shared_read(path) as fh:
                    fh.seek(self.offset)
                    raw = fh.read()
                    last_nl = raw.rfind(b"\n")
                    if last_nl == -1:
                        continue
                    chunk = raw[: last_nl + 1].decode("utf-8", errors="replace")
                    self.offset += last_nl + 1
                for line in chunk.splitlines():
                    if self._process_line(line):
                        changed = True
            except OSError:
                continue
        return changed


class TopwinDbReader:
    """Queries TopwinLogger\\Data\\app.db (read-only) for shift production, runtime & CFM errors."""

    def __init__(self, db_path: Path, logger: logging.Logger, refresh_sec: float = 5.0) -> None:
        self.db_path = db_path
        self.logger = logger
        self.refresh_sec = refresh_sec
        self._last_read_at: float = 0.0
        self._cached_prod_date: str = ""
        self._cached_shifts: dict[str, dict[str, Any]] = self._empty_shifts()
        self._state_prod_date: str = ""
        self._row_baselines: dict[str, dict[str, int]] = {}
        self._accumulated_shifts: dict[str, dict[str, Any]] = self._empty_shifts()

    @staticmethod
    def _empty_shifts() -> dict[str, dict[str, Any]]:
        return {
            "A": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
            "B": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
            "C": {"production_count": 0, "runtime_seconds": 0.0, "cfm_error_f": 0, "cfm_error_r": 0},
        }

    def _state_file_path(self, prod_date_str: str) -> Path:
        return BASE_DIR / f".g448_db_state_{prod_date_str}.json"

    def _load_state(self, prod_date_str: str) -> None:
        if self._state_prod_date == prod_date_str:
            return
        self._state_prod_date = prod_date_str
        self._row_baselines = {}
        self._accumulated_shifts = self._empty_shifts()
        state_path = self._state_file_path(prod_date_str)
        if state_path.exists():
            try:
                data = json.loads(state_path.read_text(encoding="utf-8"))
                if isinstance(data.get("row_baselines"), dict):
                    self._row_baselines = data["row_baselines"]
                if isinstance(data.get("shifts"), dict):
                    for sid in ("A", "B", "C"):
                        if isinstance(data["shifts"].get(sid), dict):
                            self._accumulated_shifts[sid]["production_count"] = int(data["shifts"][sid].get("production_count", 0))
                            self._accumulated_shifts[sid]["cfm_error_f"] = int(data["shifts"][sid].get("cfm_error_f", 0))
                            self._accumulated_shifts[sid]["cfm_error_r"] = int(data["shifts"][sid].get("cfm_error_r", 0))
            except (OSError, ValueError, TypeError):
                pass

    def _save_state(self, prod_date_str: str) -> None:
        state_path = self._state_file_path(prod_date_str)
        try:
            payload = {
                "prod_date": prod_date_str,
                "row_baselines": self._row_baselines,
                "shifts": {
                    sid: {
                        "production_count": int(self._accumulated_shifts[sid]["production_count"]),
                        "cfm_error_f": int(self._accumulated_shifts[sid]["cfm_error_f"]),
                        "cfm_error_r": int(self._accumulated_shifts[sid]["cfm_error_r"]),
                    }
                    for sid in ("A", "B", "C")
                },
            }
            state_path.write_text(json.dumps(payload), encoding="utf-8")
        except OSError:
            pass

    def invalidate_cache(self) -> None:
        self._last_read_at = 0.0

    def get_shift_metrics(self, prod_date_str: str) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        if (
            prod_date_str == self._cached_prod_date
            and (now - self._last_read_at) < self.refresh_sec
        ):
            return self._cached_shifts

        self._load_state(prod_date_str)
        shifts = self._empty_shifts()
        for sid in ("A", "B", "C"):
            shifts[sid]["production_count"] = int(self._accumulated_shifts[sid]["production_count"])
            shifts[sid]["cfm_error_f"] = int(self._accumulated_shifts[sid]["cfm_error_f"])
            shifts[sid]["cfm_error_r"] = int(self._accumulated_shifts[sid]["cfm_error_r"])

        if not self.db_path.exists():
            return shifts

        try:
            prod_dt = datetime.strptime(prod_date_str, "%Y%m%d")
        except ValueError:
            return shifts

        start_local = prod_dt.replace(hour=6, minute=0, second=0, tzinfo=IST_OFFSET)
        end_local = (prod_dt + timedelta(days=1)).replace(hour=6, minute=5, second=0, tzinfo=IST_OFFSET)
        start_utc_str = (start_local - timedelta(hours=12)).astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        end_utc_str = end_local.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

        uri = f"file:{self.db_path}?mode=ro"
        conn: sqlite3.Connection | None = None
        state_dirty = False
        try:
            conn = sqlite3.connect(uri, uri=True, timeout=5.0)
            cur = conn.cursor()

            # 1. Production count & Side 1 (F) / Side 2 (R) CFM errors from ProductionRecords
            # Use per-row delta tracking so open batches never jump or double-count across shift changes.
            rows = cur.execute(
                """
                SELECT rowid, DateTimeInWork, DateTimeEnd, TotalGood, NoGoodTerminalSide1, NoGoodTerminalSide2
                FROM ProductionRecords
                WHERE DateTimeInWork >= ? AND DateTimeInWork <= ?
                """,
                (start_utc_str, end_utc_str),
            ).fetchall()
            now_local = datetime.now()
            curr_prod_date = get_prod_date_and_shift(now_local)[0]
            for row_id, dt_in_work, dt_end, total_good, ng_s1, ng_s2 in rows:
                good = max(0, int(total_good or 0))
                err_f = max(0, int(ng_s1 or 0))
                err_r = max(0, int(ng_s2 or 0))
                if good <= 0 and err_f <= 0 and err_r <= 0:
                    continue

                row_key = f"{row_id}|{dt_in_work or ''}"
                prev = self._row_baselines.get(row_key)
                end_dt = parse_utc_timestamp(dt_end)
                in_dt = parse_utc_timestamp(dt_in_work)

                if prev is None:
                    # First time seeing this batch row: anchor open batch to its start time (or current time if same shift)
                    ref_dt = end_dt if end_dt is not None else in_dt
                    if ref_dt is None and curr_prod_date == prod_date_str:
                        ref_dt = now_local
                    delta_good, delta_f, delta_r = good, err_f, err_r
                else:
                    delta_good = max(0, good - int(prev.get("good", 0)))
                    delta_f = max(0, err_f - int(prev.get("f", 0)))
                    delta_r = max(0, err_r - int(prev.get("r", 0)))
                    if end_dt is not None:
                        ref_dt = end_dt
                    elif curr_prod_date == prod_date_str:
                        ref_dt = now_local
                    else:
                        ref_dt = in_dt

                if prev is None or good != prev.get("good") or err_f != prev.get("f") or err_r != prev.get("r"):
                    self._row_baselines[row_key] = {"good": good, "f": err_f, "r": err_r}
                    state_dirty = True

                if ref_dt is None or (delta_good <= 0 and delta_f <= 0 and delta_r <= 0):
                    continue

                p_date, sid = get_prod_date_and_shift(ref_dt)
                if p_date == prod_date_str and sid in self._accumulated_shifts:
                    self._accumulated_shifts[sid]["production_count"] += delta_good
                    self._accumulated_shifts[sid]["cfm_error_f"] += delta_f
                    self._accumulated_shifts[sid]["cfm_error_r"] += delta_r
                    shifts[sid]["production_count"] = self._accumulated_shifts[sid]["production_count"]
                    shifts[sid]["cfm_error_f"] = self._accumulated_shifts[sid]["cfm_error_f"]
                    shifts[sid]["cfm_error_r"] = self._accumulated_shifts[sid]["cfm_error_r"]
                    state_dirty = True

            if state_dirty:
                self._save_state(prod_date_str)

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
            self.logger.warning("SQLite read error on %s: %s", self.db_path, exc)
        finally:
            if conn is not None:
                conn.close()

        return shifts


def post_status(server_url: str, payload: dict[str, Any], timeout: float) -> tuple[bool, str | None]:
    """Send status JSON to the LAN server via HTTP POST. Returns (ok, error_msg)."""
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        server_url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if 200 <= resp.status < 300:
                return True, None
            return False, f"HTTP {resp.status}"
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return False, str(exc)


def build_payload(
    cfg: dict[str, Any],
    tracker: KomaxHmiLogTracker | TopwinLogTracker,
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

    if db_reader is not None and db_reader.db_path.exists():
        shifts = db_reader.get_shift_metrics(date_str)
    elif isinstance(tracker, KomaxHmiLogTracker):
        shifts = tracker.get_shift_metrics()
    else:
        shifts = TopwinDbReader._empty_shifts()
    runtime_sec = round(sum(s["runtime_seconds"] for s in shifts.values()), 1)
    prod_day_total = sum(s["production_count"] for s in shifts.values())
    err_f_total = sum(s["cfm_error_f"] for s in shifts.values())
    err_r_total = sum(s["cfm_error_r"] for s in shifts.values())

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
        "cfm_f": {"error_count": err_f_total, "wave_records": 0, "last_value": None, "last_time": None},
        "cfm_r": {"error_count": err_r_total, "wave_records": 0, "last_value": None, "last_time": None},
        "cfm_error_total_today": err_f_total + err_r_total,
        "process_running": proc_running,
        "cfm_connected": effective_status != "POWER_OFF",
        "last_crimp_at": tracker.last_crimp_at or tracker.last_heartbeat_at,
        "last_heartbeat_at": tracker.last_heartbeat_at,
        "last_event": tracker.last_event,
        "log_file": tracker.current_file.name if tracker.current_file else None,
        "timestamp": datetime.now().isoformat(timespec="milliseconds"),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Production PC Komax G_448 status agent")
    parser.add_argument(
        "--config",
        default=str(BASE_DIR / "config.json"),
        help="Path to config.json",
    )
    parser.add_argument(
        "--date",
        default=None,
        help="Override YYYYMMDD date (useful for testing against archived logs/DB)",
    )
    parser.add_argument("--once", action="store_true", help="Read current logs & app.db, send once, and exit")
    parser.add_argument(
        "--crash-after",
        type=float,
        default=None,
        help="Simulated crash with exit code 1 after N seconds (for service recovery testing).",
    )
    parser.add_argument(
        "--hang-after",
        type=float,
        default=None,
        help="Stop ticking after N seconds while staying alive (for watchdog testing).",
    )
    args = parser.parse_args()

    logger = setup_logging()
    register_signals()

    py_ver = " ".join(sys.version.splitlines())
    logger.info(
        "Startup | version=%s | pid=%d | exe=%s | python=%s | cwd=%s | user=%s | console=%s",
        VERSION,
        os.getpid(),
        sys.executable,
        py_ver,
        os.getcwd(),
        getpass.getuser(),
        has_console(),
    )

    if not check_dependencies(logger):
        return 1

    if not acquire_lock(logger):
        return 1

    check_previous_run(logger)

    try:
        cfg = load_config(Path(args.config))
    except (OSError, ValueError) as exc:
        logger.critical("Fatal config error: %s", exc)
        if LOCK_FILE.exists():
            try:
                if LOCK_FILE.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    LOCK_FILE.unlink()
            except OSError:
                pass
        return 1

    hmi_log_dir = Path(cfg["hmi_log_dir"]) if cfg.get("hmi_log_dir") else None
    log_dir = Path(cfg["log_dir"]) if cfg.get("log_dir") else None
    db_path = Path(cfg["db_path"]) if cfg.get("db_path") else None
    server_url = cfg["server_url"]
    process_name = cfg.get("process_name", "")
    poll_sec = max(0.2, float(cfg.get("poll_interval_sec", 1.0)))
    heartbeat_sec = max(0.5, float(cfg.get("heartbeat_interval_sec", 2.0)))
    timeout_sec = max(1.0, float(cfg.get("request_timeout_sec", 3.0)))
    watchdog_sec = max(30.0, float(cfg.get("watchdog_minutes", DEFAULT_WATCHDOG_MINUTES)) * 60.0)
    gap_threshold_sec = max(3.0 * poll_sec, 10.0)

    hmi_tracker = KomaxHmiLogTracker()
    tw_tracker = TopwinLogTracker()
    db_reader = (
        TopwinDbReader(db_path, logger, refresh_sec=float(cfg.get("db_refresh_sec", 5.0)))
        if db_path is not None
        else None
    )

    last_sent_at = 0.0
    last_hb_file_wall = 0.0
    last_effective_status: str | None = None
    network_ok: bool | None = None
    backoff_sec = BACKOFF_MIN_SEC
    next_retry_mono = 0.0

    start_wall = time.time()
    last_progress_mono = time.monotonic()
    last_sleep_end_wall: float | None = None
    tick = 0
    hanging = False

    def watchdog_loop() -> None:
        while not stop_event.wait(10.0):
            stalled = time.monotonic() - last_progress_mono
            if stalled > watchdog_sec:
                logger.critical(
                    "Watchdog timeout: no main loop progress for %.1fs (limit %.1fs); exiting for restart",
                    stalled,
                    watchdog_sec,
                )
                os._exit(1)

    wd_thread = threading.Thread(target=watchdog_loop, name="watchdog", daemon=True)
    wd_thread.start()

    logger.info(
        "Configured machine_id=%s | server_url=%s | hmi_log_dir=%s | log_dir=%s | db_path=%s",
        cfg["machine_id"],
        server_url,
        hmi_log_dir,
        log_dir,
        db_path,
    )

    try:
        while not stop_event.is_set():
            now_wall = time.time()
            uptime = now_wall - start_wall

            if args.crash_after is not None and uptime >= args.crash_after:
                logger.error("Simulated crash triggered after %.1fs (--crash-after)", uptime)
                return 1

            if args.hang_after is not None and uptime >= args.hang_after and not hanging:
                hanging = True
                logger.warning("Simulated hang triggered after %.1fs (--hang-after); stopping ticks", uptime)

            if not hanging:
                try:
                    tick += 1
                    if last_sleep_end_wall is not None:
                        gap = now_wall - last_sleep_end_wall
                        if gap > gap_threshold_sec:
                            logger.warning(
                                "Gap detected: %.1fs since last tick (possible sleep/hibernate/freeze)",
                                gap,
                            )
                            last_sent_at = 0.0
                            next_retry_mono = 0.0
                            backoff_sec = BACKOFF_MIN_SEC
                            if db_reader is not None:
                                db_reader.invalidate_cache()

                    date_str = args.date or get_prod_date_and_shift(datetime.now())[0]

                    active_tracker: KomaxHmiLogTracker | TopwinLogTracker = tw_tracker
                    state_changed = False
                    if hmi_log_dir is not None and hmi_log_dir.exists():
                        hmi_changed = hmi_tracker.poll_log(hmi_log_dir, date_str)
                        if hmi_tracker.current_file is not None:
                            active_tracker = hmi_tracker
                            state_changed = hmi_changed
                    if active_tracker is tw_tracker and log_dir is not None:
                        state_changed = tw_tracker.poll_log(log_dir, date_str)

                    proc_running = is_process_running(process_name)
                    payload = build_payload(cfg, active_tracker, db_reader, proc_running, date_str)

                    now_mono = time.monotonic()
                    status_flipped = payload["status"] != last_effective_status
                    should_send = state_changed or status_flipped or (now_mono - last_sent_at >= heartbeat_sec)

                    if should_send and now_mono >= next_retry_mono:
                        ok, err_msg = post_status(server_url, payload, timeout_sec)
                        last_sent_at = now_mono
                        if ok:
                            if network_ok is not True:
                                logger.info("network OK (%s)", server_url)
                                network_ok = True
                            backoff_sec = BACKOFF_MIN_SEC
                            next_retry_mono = 0.0
                            if state_changed or status_flipped or tick == 1:
                                logger.info(
                                    "%s -> %s (%s) | Prod=%s pcs/hr=%s Run=%s Err(F/R)=%s/%s",
                                    payload["machine_id"],
                                    payload["status"],
                                    payload["state_name"],
                                    payload["production_count_today"],
                                    payload["pcs_per_hr"],
                                    payload["runtime_formatted_today"],
                                    payload["cfm_f"]["error_count"],
                                    payload["cfm_r"]["error_count"],
                                )
                            last_effective_status = payload["status"]
                        else:
                            if network_ok is not False:
                                logger.warning("network DOWN (%s): %s", server_url, err_msg)
                                network_ok = False
                            jitter = random.uniform(0.8, 1.2)
                            wait_s = min(BACKOFF_MAX_SEC, backoff_sec * jitter)
                            next_retry_mono = now_mono + wait_s
                            backoff_sec = min(BACKOFF_MAX_SEC, backoff_sec * 2.0)

                    if now_wall - last_hb_file_wall >= HEARTBEAT_FILE_INTERVAL_SEC or tick == 1:
                        last_hb_file_wall = now_wall
                        HEARTBEAT_FILE.write_text(
                            f"{now_str()} | tick={tick} | status={payload['status']} | prod={payload['production_count_today']} | cfm={payload['cfm_error_total_today']}\n",
                            encoding="utf-8",
                        )

                    last_progress_mono = time.monotonic()
                except Exception:
                    logger.exception("Unhandled error in main loop iteration")
                    last_progress_mono = time.monotonic()

            if args.once:
                break

            last_sleep_end_wall = time.time()
            stop_event.wait(poll_sec)

        if stop_event.is_set():
            logger.info("Shutdown signal received")
            LAST_EXIT_FILE.write_text(f"clean_shutdown | {now_str()}\n", encoding="utf-8")
            logger.info("Stopped cleanly")
        return 0
    finally:
        if LOCK_FILE.exists():
            try:
                if LOCK_FILE.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    LOCK_FILE.unlink()
            except OSError:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
