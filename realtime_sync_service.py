# realtime_sync_service.py
import base64
import concurrent.futures
import copy
import hmac
import json
import logging
import math
import os
import signal
import ssl
import sys
import threading
import time
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from logging.handlers import TimedRotatingFileHandler
from urllib.parse import parse_qs, urlparse

import config as app_config
from config import (
    DASHBOARD_FILE,
    SOURCE_DB_CONFIG,
    TABLES_CONFIG_FILE,
    TARGET_DB_CONFIG,
)
from dashboard_generator import generate_html_dashboard
from database import (
    get_db_connection,
    get_db_current_time,
    get_session_pool,
    thick_mode_hint,
    get_upsert_keys,
)
from migration_utils import (
    CONNECTION_ERROR_CODES,
    atomic_write_json,
    get_last_sync_time,
    is_connection_error,
    migrate,
    table_run_lock,
    update_last_sync_time,
)

# 스크립트의 절대 경로를 기준으로 파일 경로 설정
SCRIPT_DIR = os.path.abspath(os.path.dirname(__file__))
DASHBOARD_ABS_PATH = os.path.join(SCRIPT_DIR, DASHBOARD_FILE)
SERVICE_CONFIG_FILE = os.path.join(SCRIPT_DIR, "service_config.json")
SKIPPED_RANGES_FILE = os.path.join(SCRIPT_DIR, "logs", "skipped_ranges.jsonl")
RECONCILE_STATE_FILE = os.path.join(SCRIPT_DIR, "last_reconcile.json")

# 스레드 간 공유 데이터 보호를 위한 Lock 및 동기화 이벤트
file_update_lock = threading.Lock()     # last_sync.json 및 skipped_ranges.jsonl 보호
config_file_lock = threading.Lock()     # tables_config.json 및 service_config.json 보호
cycle_status_lock = threading.Lock()    # 대시보드 상태 딕셔너리 보호
service_state_lock = threading.Lock()   # SERVICE_RUNNING / SYNC_INTERVAL_SECONDS 보호

wakeup_event = threading.Event()        # 대기 루프 즉시 깨우기 이벤트
shutdown_event = threading.Event()      # Graceful Shutdown 이벤트


def load_service_config():
    if os.path.exists(SERVICE_CONFIG_FILE):
        try:
            with open(SERVICE_CONFIG_FILE, "r", encoding="utf-8-sig") as f:
                return json.load(f)
        except Exception as e:
            logging.warning(f"Failed to load service config: {e}")
    return {"service_running": False, "sync_interval": 30}


def save_service_config(config):
    with config_file_lock:
        try:
            atomic_write_json(SERVICE_CONFIG_FILE, config, encoding="utf-8", indent=4)
        except Exception as e:
            logging.error(f"Failed to save service config: {e}")


def _save_service_state():
    """실행 여부와 주기를 파일에 저장합니다.

    일부 테이블만 [시작]한 상태는 저장하지 않고 '중지'로 남깁니다. 어떤 테이블을 멈춰 두었는지는
    메모리에만 있어, 실행 중으로 저장하면 재시작했을 때 나머지 테이블까지 모두 실행되기 때문입니다.
    """
    with cycle_status_lock:
        partial = any(t.get("held") and t.get("enabled", True) for t in cycle_status["tables"].values())
    with service_state_lock:
        state = {"service_running": SERVICE_RUNNING and not partial, "sync_interval": SYNC_INTERVAL_SECONDS}
    save_service_config(state)


def _start_table(table_name):
    """테이블 하나를 시작합니다. 전체 중지 상태였으면 이 테이블만 실행하고 나머지는 멈춰 둡니다(held)."""
    global SERVICE_RUNNING
    with cycle_status_lock, service_state_lock:
        tables = cycle_status["tables"]
        if not SERVICE_RUNNING:
            for name, info in tables.items():
                info["held"] = name != table_name
            SERVICE_RUNNING = True
        info = tables[table_name]
        info["held"] = False
        info["enabled"] = True
        if info.get("status") not in ("in_progress", "reconciling"):  # 진행 중인 작업의 표시는 덮어쓰지 않음
            info.update({"status": "pending", "message": "시작됨 (곧 동기화합니다)"})


# 초기값 로드
_s_config = load_service_config()
SERVICE_RUNNING = bool(_s_config.get("service_running", False))
SYNC_INTERVAL_SECONDS = int(_s_config.get("sync_interval", 30))

# --- 서비스 상수 설정 --- #
MAX_WORKERS = 10
FETCH_SIZE = 10000
MAX_CONSECUTIVE_FAILURES = 3  # 연속 실패 최소 횟수 (서킷 브레이커 조건 1)
MAX_FAILURE_DURATION_MINUTES = 30  # 첫 실패 후 경과 시간 (서킷 브레이커 조건 2, 두 조건 모두 충족 시 구간 건너뜀)
SAFETY_MARGIN_SECONDS = 60    # 안전 마진 기본값 (1분) - 커밋 지연 데이터 누락 방지 (테이블별 safety_margin_seconds로 변경 가능)
# 재조정(Reconcile) 스캔 기본값: 안전 마진보다 늦게 커밋된 데이터를 주기적으로 다시 읽어 보정합니다.
# 테이블별 reconcile_interval_minutes / reconcile_lookback_hours로 변경 가능 (0이면 끔).
# PK 없는 테이블은 재조정이 구간 전체 DELETE+INSERT가 되어 부하가 크므로 기본적으로 끕니다.
DEFAULT_RECONCILE_INTERVAL_MINUTES = 60
DEFAULT_RECONCILE_LOOKBACK_HOURS = 3
# 재조정은 별도 실행기에서 돌려 사이클 장벽(모든 증분 워커 대기)을 막지 않습니다. 원본 부하를 위해 동시 1개.
RECONCILE_MAX_WORKERS = 1
# 저장 지점·재조정 시각이 DB 현재 시각보다 이만큼 넘게 미래면 잘못된 값(시각 대체 사고 등)으로 보고 회복합니다.
CLOCK_TOLERANCE_MINUTES = 5
# date_column이 없거나 자동 설정의 자리표시(CHECK_ME)인 테이블에 대시보드에 보일 안내
DATE_COLUMN_MISSING_MESSAGE = "날짜 컬럼 미설정 - tables_config.json의 date_column을 지정한 뒤 재시작하세요"
# 테이블별로 중지해 둔 테이블에 대시보드에 보일 안내
TABLE_OFF_MESSAGE = "중지한 테이블 ([전체 시작]에도 포함되지 않음)"
# 운영 모드(SYNC_ENV=production 또는 prod)에서 반드시 환경 변수로 받아야 하는 접속 정보
REQUIRED_CREDENTIAL_ENV_VARS = (
    "SOURCE_DB_USER",
    "SOURCE_DB_PASSWORD",
    "SOURCE_DB_DSN",
    "TARGET_DB_USER",
    "TARGET_DB_PASSWORD",
    "TARGET_DB_DSN",
)
# 대시보드 API는 이 헤더가 있는 POST만 받습니다(다른 사이트가 브라우저로 몰래 보내는 요청 차단).
API_CLIENT_HEADER = "X-Sync-Dashboard"
# 대시보드 API가 받는 Host 이름(포트 제외). 다른 이름으로 들어온 요청(DNS 리바인딩)은 거부합니다.
ALLOWED_API_HOSTS = {"127.0.0.1", "localhost"}
# 다른 PC에서 대시보드를 쓰려면 SYNC_DASHBOARD_API_KEY(이 길이 이상)와 SYNC_DASHBOARD_BIND(예: 0.0.0.0)를 설정합니다.
MIN_API_KEY_LENGTH = 16
LOCAL_BIND_HOSTS = {"127.0.0.1", "localhost"}
API_REQUEST_TIMEOUT_SECONDS = 10
AUTH_FAILURE_LIMIT = 5
AUTH_FAILURE_WINDOW_SECONDS = 60
SKIP_SOURCE_VALIDATION = True # 소스 DB 설정 검증 생략 여부 (PK가 None인 테이블만 조회)
# ------------------------ #

# 대시보드용 데이터를 담을 공유 딕셔너리
cycle_status = {"tables": {}}

# 재조정 실행기 (메인 루프에서 생성). None이면 증분 워커 스레드에서 바로 실행합니다(테스트 등).
RECONCILE_EXECUTOR = None
# 재조정 대기/실행 중인 테이블명. 이 테이블은 증분 제출을 건너뜁니다. cycle_status_lock으로 보호.
_reconcile_in_flight = set()

def _is_connection_error(exc, source_conn=None, target_conn=None):
    return is_connection_error(exc, source_conn, target_conn)


def _reset_failure(status):
    """성공 또는 구간 건너뛰기 확정 후 실패 추적 상태를 초기화합니다."""
    status["consecutive_failures"] = 0
    status["first_failure_mono"] = None


def _register_failure(status, now=None):
    """실패 1회를 기록하고 (구간 건너뛰기 여부, 남은 분)을 반환합니다.

    건너뛰기는 데이터 영구 누락이므로 '연속 실패 횟수'와 '첫 실패 후 경과 시간'을 모두 충족해야 합니다.
    경과 시간은 시스템 시계 변경에 영향받지 않는 time.monotonic()으로 잽니다.
    재시작 시 메모리 상태가 초기화되어 타이머가 다시 시작되는 것은 보수적(안전한) 동작입니다.
    """
    now = time.monotonic() if now is None else now
    failures = status.get("consecutive_failures", 0) + 1
    status["consecutive_failures"] = failures
    if status.get("first_failure_mono") is None:
        status["first_failure_mono"] = now
    elapsed = now - status["first_failure_mono"]
    limit_sec = MAX_FAILURE_DURATION_MINUTES * 60
    should_skip = failures >= MAX_CONSECUTIVE_FAILURES and elapsed >= limit_sec
    remaining_min = max(0, int((limit_sec - elapsed + 59) // 60))
    return should_skip, remaining_min


def _cfg_number(table_config, key, default):
    """테이블 설정의 숫자 값을 읽습니다. 없거나 null이면 기본값, 0은 그대로(끔), 음수·비숫자는 경고 후 기본값."""
    raw = table_config.get(key)
    if raw is None:
        return default
    try:
        if isinstance(raw, bool):
            raise ValueError
        val = float(raw)
        if val < 0 or not math.isfinite(val):
            raise ValueError
        return val
    except (TypeError, ValueError):
        logging.warning(f"[{table_config.get('table_name', '?')}] '{key}' 잘못된 값({raw!r}) -> 기본값({default}) 사용")
        return default


def _has_valid_date_column(table_config):
    """date_column이 비어 있지 않고 자동 설정의 자리표시(CHECK_ME)가 아닌지 확인합니다."""
    date_column = table_config.get("date_column")
    if not isinstance(date_column, str):
        return False
    cleaned = date_column.strip()
    return bool(cleaned) and cleaned.upper() != "CHECK_ME"


def _get_reconcile_settings(table_config):
    """테이블별 재조정 스캔 (주기 분, 조회 범위 시간)을 반환합니다. 주기 0이면 꺼짐."""
    default_interval = DEFAULT_RECONCILE_INTERVAL_MINUTES if table_config.get("primary_keys") else 0
    return (
        _cfg_number(table_config, "reconcile_interval_minutes", default_interval),
        _cfg_number(table_config, "reconcile_lookback_hours", DEFAULT_RECONCILE_LOOKBACK_HOURS),
    )


def _load_reconcile_times():
    try:
        with open(RECONCILE_STATE_FILE, "r", encoding="utf-8-sig") as f:
            return {k.upper(): v for k, v in json.load(f).items()}
    except FileNotFoundError:
        return {}
    except Exception as e:
        logging.warning(f"재조정 상태 파일 로드 실패 (빈 상태로 시작): {e}")
        return {}


def _save_reconcile_time(table_name, when):
    with file_update_lock:
        times = _load_reconcile_times()
        times[table_name.upper()] = when.isoformat()
        try:
            atomic_write_json(RECONCILE_STATE_FILE, times, encoding="utf-8", indent=4)
        except Exception as e:
            logging.error(f"[{table_name}] 재조정 시각 저장 실패: {e}")


def _reconcile_due(table_config, sync_start_time):
    """지금 재조정 스캔을 할 때인지 판단해 (due, rec_start)를 반환합니다.

    - 마지막 재조정 시각은 파일에 저장해 재시작 직후 모든 테이블이 한꺼번에 재조정하지 않게 합니다.
    - 기록이 없으면 테이블명 기반 오프셋으로 분산한 시각을 저장만 하고 다음 주기부터 실행합니다.
    """
    if shutdown_event.is_set():
        return False, None
    table_name = table_config["table_name"]
    interval_min, lookback_h = _get_reconcile_settings(table_config)
    if interval_min <= 0 or lookback_h <= 0:
        return False, None

    with file_update_lock:
        last_str = _load_reconcile_times().get(table_name.upper())
    if not last_str:
        # 내장 hash()는 프로세스마다 달라지므로 crc32로 재시작 후에도 같은 오프셋을 씁니다.
        offset_min = (zlib.crc32(table_name.upper().encode("utf-8")) & 0xFFFFFFFF) % interval_min
        _save_reconcile_time(table_name, sync_start_time - timedelta(minutes=offset_min))
        return False, None
    try:
        last_rec = datetime.fromisoformat(last_str)
    except ValueError:
        last_rec = None
    if last_rec is not None and last_rec > sync_start_time + timedelta(minutes=CLOCK_TOLERANCE_MINUTES):
        logging.warning(f"[{table_name}] 재조정 시각({last_rec})이 DB 현재 시각({sync_start_time})보다 미래라 잘못된 값으로 보고 지금 재조정합니다.")
    elif last_rec is not None and sync_start_time - last_rec < timedelta(minutes=interval_min):
        return False, None
    return True, sync_start_time - timedelta(hours=lookback_h)


def _is_conn_broken(conn, exc):
    """연결 하나가 끊겼는지 판단합니다. is_healthy()가 있으면 그것만 믿고, 없을 때만 오류 메시지 코드로 판단합니다."""
    is_healthy = getattr(conn, "is_healthy", None)
    if callable(is_healthy):
        try:
            return not is_healthy()
        except Exception:
            return True
    return exc is not None and is_connection_error(exc)


def reconcile_table(table_config, sync_start_time, source_pool=None, target_pool=None, on_start=None, rec_start=None):
    """최근 lookback 구간을 다시 읽어 안전 마진보다 늦게 커밋된 행을 보정합니다.

    - last_sync와 서킷 브레이커 카운트는 건드리지 않습니다 (증분 동기화와 완전 분리).
    - rec_start를 주지 않으면 _reconcile_due로 실행 시점인지 먼저 판단합니다.
    - 실패해도 시도 시각을 기록해 10초마다 큰 구간을 반복 재시도하지 않습니다.
    - on_start(rec_start, rec_end)는 실제 스캔을 시작할 때만 호출됩니다(대시보드 상태 표시용).
    """
    if shutdown_event.is_set():
        return None
    table_name = table_config["table_name"]
    if rec_start is None:
        due, rec_start = _reconcile_due(table_config, sync_start_time)
        if not due:
            return None

    logging.info(f"[{table_name}] 재조정 스캔 시작: {rec_start.isoformat()} ~ {sync_start_time.isoformat()}")
    _save_reconcile_time(table_name, sync_start_time)
    if on_start:
        on_start(rec_start, sync_start_time)

    source_conn, target_conn, last_exc = None, None, None
    try:
        source_conn = (
            acquire_connection_with_retry(source_pool, "Source") if source_pool else get_db_connection(SOURCE_DB_CONFIG)
        )
        target_conn = (
            acquire_connection_with_retry(target_pool, "Target") if target_pool else get_db_connection(TARGET_DB_CONFIG)
        )
        result = migrate(
            table_name=table_name,
            p_keys=table_config["primary_keys"],
            date_column_name=table_config["date_column"],
            fetchsize=FETCH_SIZE,
            start_date=rec_start,
            end_date=sync_start_time,
            source_conn=source_conn,
            target_conn=target_conn,
            hint_index_column=table_config.get("hint_index_column"),
            index_scan_gap_minutes=_cfg_number(table_config, "index_scan_gap_minutes", 0),
            hint=table_config.get("hint"),
        )
        if result["errors"]:
            logging.warning(f"[{table_name}] 재조정 스캔 중 적재 오류 {result['errors']}건 (다음 재조정 주기에 다시 시도)")
        else:
            logging.info(f"[{table_name}] 재조정 스캔 완료: {result['processed']}건 확인")
        return result
    except Exception as e:
        last_exc = e
        logging.warning(f"[{table_name}] 재조정 스캔 실패 (증분 동기화에는 영향 없음, 다음 주기에 재시도): {e}")
        return None
    finally:
        for pool, conn in ((source_pool, source_conn), (target_pool, target_conn)):
            if conn is None:
                continue
            try:
                if pool and _is_conn_broken(conn, last_exc):
                    pool.drop(conn)  # 끊긴 연결만 풀에 돌려주지 않고 버림 (멀쩡한 반대쪽 연결은 반납)
                elif pool:
                    pool.release(conn)
                else:
                    conn.close()
            except Exception:
                pass


def _skip_eta_text(status, remaining_min):
    failures = status.get("consecutive_failures", 0)
    if remaining_min > 0:
        return f"연속 {failures}회 실패, 약 {remaining_min}분 후 구간 건너뜀 예정"
    return f"연속 {failures}회 실패, {MAX_CONSECUTIVE_FAILURES}회 도달 시 구간 건너뜀 예정"


def record_skipped_range(table_name, start_dt, end_dt, error_count, reason):
    """서킷 브레이커 작동으로 건너뛴 데이터 구간을 Dead-Letter 로그(JSONL)에 기록하고 알림을 발송합니다. 파일 기록에 성공하면 True를 반환합니다."""
    entry = {
        "recorded_at": datetime.now().isoformat(),
        "table_name": table_name,
        "skipped_from": start_dt.isoformat() if isinstance(start_dt, datetime) else str(start_dt),
        "skipped_to": end_dt.isoformat() if isinstance(end_dt, datetime) else str(end_dt),
        "error_count": error_count,
        "reason": reason,
    }
    recorded = False
    with file_update_lock:
        try:
            parent_dir = os.path.dirname(SKIPPED_RANGES_FILE)
            if parent_dir and not os.path.exists(parent_dir):
                os.makedirs(parent_dir, exist_ok=True)
            with open(SKIPPED_RANGES_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())
            recorded = True
        except Exception as e:
            logging.error(f"[{table_name}] 건너뛴 구간 기록 실패: {e}")

    webhook_url = getattr(app_config, "ALERT_WEBHOOK_URL", "")
    if recorded and webhook_url:
        try:
            req = urllib.request.Request(
                webhook_url,
                data=json.dumps(entry, ensure_ascii=False).encode("utf-8"),
                headers={"Content-Type": "application/json; charset=utf-8"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5):
                pass
        except Exception as e:
            logging.warning(f"[{table_name}] 장애 알림 Webhook 전송 실패: {e}")
    return recorded


def _skip_failed_range(table_name, start_dt, sync_start_time, error_count, reason, status_fields):
    """건너뛸 구간을 먼저 기록하고, 기록에 성공했을 때만 저장 지점을 옮깁니다. 건너뛰었으면 True를 반환합니다."""
    recorded = record_skipped_range(
        table_name=table_name,
        start_dt=start_dt,
        end_dt=sync_start_time,
        error_count=error_count,
        reason=reason,
    )
    if not recorded:
        logging.critical(
            f"[{table_name}] 건너뛸 구간을 기록하지 못해 건너뛰지 않습니다. 저장 지점을 유지하고 다음 회차에 다시 시도합니다."
        )
        with cycle_status_lock:
            cycle_status["tables"][table_name].update(
                {
                    "status": "failed",
                    "message": "구간 건너뛰기 보류: 기록 파일 저장 실패 (저장 지점 유지, 재시도 중)",
                }
            )
        return False

    if not update_last_sync_time(table_name, sync_start_time, file_update_lock):
        logging.critical(
            f"[{table_name}] 건너뛸 구간은 기록했지만 저장 지점을 저장하지 못해 건너뛰지 않습니다. 저장 지점을 유지하고 다음 회차에 다시 시도합니다."
        )
        with cycle_status_lock:
            cycle_status["tables"][table_name].update(
                {
                    "status": "failed",
                    "message": "구간 건너뛰기 보류: 저장 지점 저장 실패 (건너뛸 구간은 기록됨, 저장 지점 유지, 재시도 중)",
                }
            )
        return False

    with cycle_status_lock:
        current_status = cycle_status["tables"][table_name]
        current_status.update(status_fields)
        current_status["last_sync_time"] = sync_start_time.strftime("%Y-%m-%d %H:%M:%S")
        _reset_failure(current_status)
    return True


def check_credentials_env():
    """SYNC_ENV를 보고 시작해도 되는지 확인합니다. 시작해도 되면 True를 반환합니다.

    - production/prod(운영 모드): 접속 정보 환경 변수 6개가 모두 있어야 합니다.
    - development/dev 또는 미설정(개발 모드): 없는 접속 정보는 config.py 값을 씁니다.
    - 그 밖의 값(오타 등): 실행을 중단합니다.
    서비스와 재처리 도구가 함께 씁니다.
    """
    missing = [name for name in REQUIRED_CREDENTIAL_ENV_VARS if not os.environ.get(name, "").strip()]
    sync_env = os.environ.get("SYNC_ENV", "").strip().lower()
    if sync_env in ("production", "prod"):
        if missing:
            logging.critical(f"운영 모드인데 접속 정보 환경 변수가 없습니다: {', '.join(missing)}. config.py 기본값으로 대신하지 않고 실행을 중단합니다.")
            return False
        return True
    if sync_env not in ("", "development", "dev"):
        logging.critical(
            f"알 수 없는 SYNC_ENV 값 {os.environ.get('SYNC_ENV')!r}입니다. "
            "허용된 값(production, prod, development, dev 또는 미설정)만 사용할 수 있어 실행을 중단합니다."
        )
        return False
    if missing:
        logging.info(f"개발 모드: 환경 변수가 없는 접속 정보는 config.py 값을 씁니다: {', '.join(missing)}")
    return True


def setup_logging():
    """로그 설정을 초기화합니다. 콘솔과 자정 기준 일별 로테이션 파일에 로그를 남깁니다."""
    log_dir = os.path.join(SCRIPT_DIR, "logs")
    os.makedirs(log_dir, exist_ok=True)

    log_format = "%(asctime)s - %(levelname)s - [%(threadName)s] - %(message)s"

    root_logger = logging.getLogger()
    sync_log_level = os.environ.get("SYNC_LOG_LEVEL", "INFO").upper()
    root_logger.setLevel(getattr(logging, sync_log_level) if sync_log_level in {"DEBUG", "INFO", "WARNING", "ERROR"} else logging.INFO)

    if root_logger.hasHandlers():
        root_logger.handlers.clear()

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(logging.Formatter(log_format))
    root_logger.addHandler(console_handler)

    # 자정(midnight) 기준 일별 로그 분리, 최대 30일 보관, UTF-8 인코딩
    log_file = os.path.join(log_dir, "sync_service.log")
    file_handler = TimedRotatingFileHandler(
        log_file, when="midnight", interval=1, backupCount=30, encoding="utf-8"
    )
    file_handler.suffix = "%Y-%m-%d"
    file_handler.setFormatter(logging.Formatter(log_format))
    root_logger.addHandler(file_handler)


def get_dashboard_api_key():
    """SYNC_DASHBOARD_API_KEY 값을 돌려줍니다. 없거나 MIN_API_KEY_LENGTH자보다 짧으면 빈 문자열(키 인증 끔)을 돌려줍니다."""
    key = os.environ.get("SYNC_DASHBOARD_API_KEY", "").strip()
    return key if len(key) >= MIN_API_KEY_LENGTH else ""


def resolve_api_bind_host():
    """대시보드 서버를 열 주소를 정합니다. 이 PC 밖으로 열려면 API 키가 있어야 하며, 없으면 127.0.0.1로 엽니다."""
    if os.environ.get("SYNC_DASHBOARD_API_KEY", "").strip() and not get_dashboard_api_key():
        logging.error(f"SYNC_DASHBOARD_API_KEY가 {MIN_API_KEY_LENGTH}자보다 짧아 API 키 인증을 쓰지 않습니다.")
    host = os.environ.get("SYNC_DASHBOARD_BIND", "").strip() or "127.0.0.1"
    if host.lower() in LOCAL_BIND_HOSTS:
        return host
    if not get_dashboard_api_key():
        logging.error(
            f"SYNC_DASHBOARD_BIND={host!r}로 다른 PC에 열려면 {MIN_API_KEY_LENGTH}자 이상의 SYNC_DASHBOARD_API_KEY가 필요합니다. "
            "대시보드는 이 PC(127.0.0.1)에서만 엽니다."
        )
        return "127.0.0.1"
    logging.warning(f"대시보드를 {host}에 엽니다. 다른 PC에서는 API 키로 로그인해야 합니다.")
    return host


def build_dashboard_ssl_context():
    """SYNC_DASHBOARD_CERT_FILE·SYNC_DASHBOARD_KEY_FILE로 HTTPS 설정을 만듭니다.
    둘 다 없으면 None(HTTP), 하나만 있거나 파일을 읽지 못하면 오류를 남기고 False를 돌려줍니다."""
    cert_file = os.environ.get("SYNC_DASHBOARD_CERT_FILE", "").strip()
    key_file = os.environ.get("SYNC_DASHBOARD_KEY_FILE", "").strip()
    if not cert_file and not key_file:
        return None
    if not cert_file or not key_file:
        logging.error("HTTPS를 쓰려면 SYNC_DASHBOARD_CERT_FILE과 SYNC_DASHBOARD_KEY_FILE을 함께 설정해야 합니다.")
        return False
    try:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(certfile=cert_file, keyfile=key_file)
        return context
    except Exception as e:
        logging.error(f"HTTPS 인증서 파일을 읽지 못했습니다: {e}")
        return False


class DashboardAPIHandler(BaseHTTPRequestHandler):
    timeout = API_REQUEST_TIMEOUT_SECONDS
    _auth_lock = threading.Lock()

    def _send_json(self, status_code, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _handle_api_route(self, parsed_path):
        global SERVICE_RUNNING, SYNC_INTERVAL_SECONDS
        query = parse_qs(parsed_path.query)

        if parsed_path.path == "/api/toggle":
            table_name = query.get("table", [None])[0]
            action = query.get("action", [None])[0]

            if table_name and action in ("start", "stop", "resume"):
                # start: 전체 중지 상태여도 이 테이블을 바로 실행. resume: 켜 두기만 하고 전체 중지는 풀지 않음.
                new_state = action != "stop"
                found = False
                status_copy = None

                with cycle_status_lock:
                    no_date_column = cycle_status["tables"].get(table_name, {}).get("no_date_column", False)
                if action == "start" and no_date_column:
                    self._send_json(400, {"success": False, "message": DATE_COLUMN_MISSING_MESSAGE})
                    return

                with cycle_status_lock:
                    known = table_name in cycle_status["tables"]
                if action == "start" and known:
                    _start_table(table_name)
                    found = True
                    with cycle_status_lock:
                        status_copy = copy.deepcopy(cycle_status)
                elif known:
                    with cycle_status_lock:
                        found = True
                        cycle_status["tables"][table_name]["enabled"] = new_state
                        cycle_status["tables"][table_name]["held"] = False
                        if not new_state:
                            cycle_status["tables"][table_name]["status"] = "paused"
                            cycle_status["tables"][table_name]["message"] = TABLE_OFF_MESSAGE
                        else:
                            cycle_status["tables"][table_name]["status"] = "pending"
                            cycle_status["tables"][table_name]["message"] = "재개됨 (대기 중)"
                        status_copy = copy.deepcopy(cycle_status)

                if found:
                    logging.info(f"[API] Table {table_name} set to {'ENABLED' if new_state else 'DISABLED'} (action={action})")
                    with config_file_lock:
                        try:
                            with open(TABLES_CONFIG_FILE, "r", encoding="utf-8-sig") as f:
                                configs = json.load(f)
                            for cfg in configs:
                                if cfg["table_name"] == table_name:
                                    cfg["enabled"] = new_state
                                    break
                            atomic_write_json(TABLES_CONFIG_FILE, configs, encoding="utf-8", indent=4, ensure_ascii=False)
                        except Exception as e:
                            logging.error(f"[API] 설정 파일 업데이트 실패: {e}")

                    with service_state_lock:
                        cur_interval = SYNC_INTERVAL_SECONDS
                        cur_running = SERVICE_RUNNING

                    if action == "start":
                        _save_service_state()
                        wakeup_event.set()

                    generate_html_dashboard(status_copy, cur_interval, DASHBOARD_ABS_PATH, cur_running)
                    self._send_json(200, {"success": True})
                    return

            self._send_json(400, {"success": False, "message": "Invalid parameters"})
            return

        if parsed_path.path == "/api/global":
            action = query.get("action", [None])[0]
            if action in ("start_all", "stop_all"):
                if action == "start_all":
                    with cycle_status_lock:
                        for info in cycle_status["tables"].values():
                            info["held"] = False
                with service_state_lock:
                    SERVICE_RUNNING = action == "start_all"
                    cur_running = SERVICE_RUNNING
                    cur_interval = SYNC_INTERVAL_SECONDS

                logging.info(f"[API] 전체 서비스 {'시작' if cur_running else '중지'} 명령 수신")
                _save_service_state()
                wakeup_event.set()

                with cycle_status_lock:
                    status_copy = copy.deepcopy(cycle_status)

                generate_html_dashboard(status_copy, cur_interval, DASHBOARD_ABS_PATH, cur_running)
                self._send_json(200, {"success": True})
                return

            self._send_json(400, {"success": False, "message": "Invalid action"})
            return

        if parsed_path.path == "/api/set_interval":
            new_val = query.get("value", [None])[0]
            if new_val and new_val.isdigit():
                parsed_val = int(new_val)
                if 5 <= parsed_val <= 86400:
                    with service_state_lock:
                        SYNC_INTERVAL_SECONDS = parsed_val
                        cur_running = SERVICE_RUNNING
                        cur_interval = SYNC_INTERVAL_SECONDS

                    logging.info(f"[API] 동기화 주기 변경: {cur_interval}초")
                    _save_service_state()
                    wakeup_event.set()

                    with cycle_status_lock:
                        status_copy = copy.deepcopy(cycle_status)

                    generate_html_dashboard(status_copy, cur_interval, DASHBOARD_ABS_PATH, cur_running)
                    self._send_json(200, {"success": True})
                    return

            self._send_json(400, {"success": False, "message": "Interval must be between 5 and 86400 seconds"})
            return

        self._send_json(404, {"success": False, "message": "Not found"})

    def _reject_if_unauthorized(self):
        """API 키가 설정돼 있으면 모든 요청에 기본 인증(비밀번호 칸에 API 키)을 요구합니다. 통과하지 못하면 401/429로 응답하고 True를 반환합니다."""
        key = get_dashboard_api_key()
        if not key:
            return False
        client_ip = self.client_address[0]
        now = time.monotonic()
        retry_after = None
        with self._auth_lock:
            failures = getattr(self.server, "_auth_failures", None)
            if failures is None:
                failures = {}
                setattr(self.server, "_auth_failures", failures)
            # 만료된 IP 기록 정리(메모리 누수 방지)
            expired = [
                ip for ip, info in failures.items()
                if now >= info["blocked_until"] and now - info["window_start"] >= AUTH_FAILURE_WINDOW_SECONDS
            ]
            for ip in expired:
                del failures[ip]
            entry = failures.get(client_ip)
            if entry and now < entry["blocked_until"]:
                retry_after = max(1, int(math.ceil(entry["blocked_until"] - now)))
        if retry_after is not None:
            # 전송이 느린 접속 하나가 다른 요청의 인증을 막지 않게 잠금을 푼 뒤 응답합니다.
            body = json.dumps({"success": False, "message": "Too many failed attempts"}, ensure_ascii=False).encode("utf-8")
            self.send_response(429)
            self.send_header("Retry-After", str(retry_after))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return True

        auth = self.headers.get("Authorization") or ""
        supplied = ""
        if auth[:6].lower() == "basic ":
            try:
                decoded = base64.b64decode(auth[6:].strip(), validate=True).decode("utf-8")
                supplied = decoded.split(":", 1)[1] if ":" in decoded else ""
            except Exception:
                supplied = ""
        if supplied and hmac.compare_digest(supplied.encode("utf-8"), key.encode("utf-8")):
            with self._auth_lock:
                failures = getattr(self.server, "_auth_failures", None)
                if failures is not None:
                    failures.pop(client_ip, None)
            return False
        if auth:
            with self._auth_lock:
                failures = getattr(self.server, "_auth_failures", None)
                if failures is None:
                    failures = {}
                    setattr(self.server, "_auth_failures", failures)
                entry = failures.get(client_ip)
                if entry is None or now - entry["window_start"] >= AUTH_FAILURE_WINDOW_SECONDS:
                    entry = {"count": 1, "window_start": now, "blocked_until": 0.0}
                    failures[client_ip] = entry
                else:
                    entry["count"] += 1
                count = entry["count"]
                if count >= AUTH_FAILURE_LIMIT:
                    entry["blocked_until"] = now + AUTH_FAILURE_WINDOW_SECONDS
            if count >= AUTH_FAILURE_LIMIT:
                logging.warning(
                    f"[API] API 키 인증에 실패한 요청이 {count}회 반복되어 {AUTH_FAILURE_WINDOW_SECONDS}초 동안 차단합니다: "
                    f"{client_ip} {self.command} {self.path!r}"
                )
            else:
                logging.warning(f"[API] API 키 인증에 실패한 요청을 거부했습니다: {client_ip} {self.command} {self.path!r}")
        body = json.dumps({"success": False, "message": "API key required"}, ensure_ascii=False).encode("utf-8")
        self.send_response(401)
        self.send_header("WWW-Authenticate", 'Basic realm="Sync Dashboard", charset="UTF-8"')
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        return True

    def _reject_if_bad_host(self):
        """Host 이름이 127.0.0.1·localhost가 아니면 403으로 응답하고 True를 반환합니다(DNS 리바인딩 차단).
        API 키를 쓰면 다른 PC의 주소로 들어오므로 이 확인 대신 키로 막습니다."""
        if get_dashboard_api_key():
            return False
        host = self.headers.get("Host") or ""
        hostname = host.split(":")[0].strip().lower()
        if hostname in ALLOWED_API_HOSTS:
            return False
        logging.warning(f"[API] 허용되지 않은 Host의 요청을 거부했습니다: {host!r} {self.command} {self.path!r}")
        self._send_json(403, {"success": False, "message": "Forbidden host"})
        return True

    def do_POST(self):
        if self._reject_if_bad_host() or self._reject_if_unauthorized():
            return
        parsed_path = urlparse(self.path)
        if parsed_path.path.startswith("/api/"):
            if self.headers.get(API_CLIENT_HEADER) != "1":
                logging.warning(f"[API] {API_CLIENT_HEADER} 헤더가 없는 요청을 거부했습니다: {self.path!r}")
                self._send_json(403, {"success": False, "message": f"Missing {API_CLIENT_HEADER} header"})
                return
            self._handle_api_route(parsed_path)
        else:
            self.send_response(404)
            self.end_headers()

    def do_GET(self):
        if self._reject_if_bad_host() or self._reject_if_unauthorized():
            return
        parsed_path = urlparse(self.path)
        if parsed_path.path.startswith("/api/"):
            self.send_response(405)
            self.send_header("Allow", "POST")
            self.send_header("Content-Type", "application/json; charset=utf-8")
            body = json.dumps(
                {"success": False, "message": "Method Not Allowed: use POST"},
                ensure_ascii=False,
            ).encode("utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed_path.path in ("/", "/dashboard.html"):
            try:
                with open(DASHBOARD_ABS_PATH, "rb") as f:
                    content = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
            except FileNotFoundError:
                self.send_response(404)
                self.end_headers()
        else:
            self.send_response(404)
            self.end_headers()


class DaemonThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        """암호화 연결 맺기 실패(인증서를 믿지 않는 브라우저, https 주소에 http로 접속 등)와 끊긴 연결은 오류 추적 없이 한 줄만 남깁니다."""
        exc = sys.exc_info()[1]
        if isinstance(exc, (ssl.SSLError, ConnectionError, TimeoutError)):
            logging.info(f"[API] {client_address[0]} 연결 오류(무시됨): {exc}")
            return
        super().handle_error(request, client_address)


def start_api_server(port=8081):
    host = resolve_api_bind_host()
    ssl_context = build_dashboard_ssl_context()
    if ssl_context is False:
        # HTTPS를 원했는데 설정이 틀렸으면, API 키가 암호화 없이 나가지 않게 이 PC에서만 HTTP로 엽니다.
        logging.error("HTTPS 설정 오류로 대시보드를 이 PC(127.0.0.1)에서만 HTTP로 엽니다.")
        host, ssl_context = "127.0.0.1", None
    elif ssl_context is None and host.lower() not in LOCAL_BIND_HOSTS:
        logging.warning("암호화(HTTPS)가 없어 API 키가 네트워크에 그대로 지나갑니다. 믿을 수 있는 내부망에서만 쓰거나 HTTPS를 설정하세요.")
    server = DaemonThreadingHTTPServer((host, port), DashboardAPIHandler)
    if ssl_context:
        # 암호화 연결 맺기(핸드셰이크)는 요청을 처리하는 스레드에서 하도록 미룹니다(느린 접속 하나가 다른 접속을 막지 않게).
        server.socket = ssl_context.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    scheme = "https" if ssl_context else "http"
    logging.info(f"API 서버가 포트 {port}에서 {host}로 시작되었습니다({scheme})." + (" (API 키 인증 사용)" if get_dashboard_api_key() else ""))
    return server


def load_table_configs():
    """JSON 설정 파일에서 동기화할 테이블 목록을 로드합니다."""
    try:
        with open(TABLES_CONFIG_FILE, "r", encoding="utf-8-sig") as f:
            return json.load(f)
    except FileNotFoundError:
        logging.error(f"'{TABLES_CONFIG_FILE}' 설정 파일을 찾을 수 없습니다.")
        return None
    except json.JSONDecodeError:
        logging.error(f"'{TABLES_CONFIG_FILE}' 파일의 형식이 잘못되었습니다.")
        return None


def enrich_table_configs(configs):
    """테이블 설정에 primary_keys 필드가 누락(None)된 경우에만 DB에서 조회하여 보강합니다."""
    active_configs = configs

    needs_enrichment = False
    if not SKIP_SOURCE_VALIDATION:
        needs_enrichment = True
    else:
        for config in active_configs:
            if config.get("primary_keys") is None:
                needs_enrichment = True
                logging.info(f"[{config['table_name']}] PK 설정이 미지정(None)된 테이블이 있어 DB 조회가 필요합니다.")
                break

    if not needs_enrichment:
        logging.info("소스 DB 검증 과정을 생략합니다. (SKIP_SOURCE_VALIDATION=True 및 모든 테이블 PK 정의됨)")
        return active_configs

    enriched_configs = []
    source_conn = None
    try:
        logging.info("테이블 설정 보강을 위해 소스 DB에 연결합니다...")
        source_conn = get_db_connection(SOURCE_DB_CONFIG)
        for config in active_configs:
            table_name = config["table_name"]
            if config.get("primary_keys") is None:
                upsert_keys = get_upsert_keys(source_conn, table_name)
                if upsert_keys:
                    config["primary_keys"] = upsert_keys
                else:
                    logging.warning(
                        f"[{table_name}] Primary Key 또는 Unique Key를 찾을 수 없습니다. (PK 없이 INSERT 모드로 진행)"
                    )
                    config["primary_keys"] = []

            enriched_configs.append(config)

    except Exception as e:
        logging.critical(f"테이블 설정 보강 중 오류: {e}", exc_info=True)
        return None
    finally:
        if source_conn:
            source_conn.close()
    return enriched_configs


def acquire_connection_with_retry(pool, db_label, max_retries=3):
    """세션 풀에서 연결을 가져오고 유효성을 검사(ping)하며 실패 시 재시도합니다."""
    last_exception = None
    for attempt in range(max_retries):
        conn = None
        try:
            logging.debug(f"[{db_label}] 세션 풀 연결 요청 중... (시도 {attempt + 1}/{max_retries})")
            conn = pool.acquire()
            conn.ping()
            return conn
        except Exception as e:
            last_exception = e
            logging.warning(f"[{db_label}] 세션 풀 연결 획득/검증 실패 (시도 {attempt + 1}/{max_retries}): {e}{thick_mode_hint(e)}")
            if conn:
                try:
                    pool.drop(conn)
                except Exception:
                    pass
            time.sleep(1)

    logging.error(f"[{db_label}] 세션 풀에서 유효한 연결을 가져오는데 실패했습니다.")
    raise last_exception


def _load_checkpoint(table_name, sync_start_time):
    """저장 지점을 읽고, DB 현재 시각보다 너무 미래면 3일 전으로 되돌립니다."""
    last_sync = get_last_sync_time(table_name, file_update_lock, reference_now=sync_start_time)
    if last_sync > sync_start_time + timedelta(minutes=CLOCK_TOLERANCE_MINUTES):
        logging.warning(
            f"[{table_name}] 저장 지점({last_sync})이 DB 현재 시각({sync_start_time})보다 미래라 잘못된 값으로 보고, "
            f"기록이 없을 때처럼 3일 전부터 다시 읽습니다."
        )
        last_sync = sync_start_time - timedelta(days=3)  # get_last_sync_time 기본값과 같음
    return last_sync


def _acquire_connection(table_name, pool, db_config, label, retry_count):
    """풀이 있으면 풀에서, 없으면 직접 DB 연결을 얻습니다."""
    if pool:
        logging.debug(f"[{table_name}] {label} DB 연결 획득 시도... (Retry: {retry_count})")
        return acquire_connection_with_retry(pool, label)
    return get_db_connection(db_config)


def _drop_connections(source_pool, source_conn, target_pool, target_conn):
    """연결 오류가 난 연결을 버립니다(풀이면 drop, 아니면 close). 오류는 무시합니다."""
    try:
        if source_pool and source_conn:
            source_pool.drop(source_conn)
        elif source_conn:
            source_conn.close()
    except Exception:
        pass
    try:
        if target_pool and target_conn:
            target_pool.drop(target_conn)
        elif target_conn:
            target_conn.close()
    except Exception:
        pass


def _release_connections(table_name, source_pool, source_conn, target_pool, target_conn):
    """작업이 끝난 연결을 돌려줍니다(풀이면 release, 아니면 close). 오류는 경고만 남깁니다."""
    # 원본 반납이 실패해도 대상 연결은 돌려주도록 따로 처리합니다.
    try:
        if source_pool and source_conn:
            source_pool.release(source_conn)
        elif source_conn:
            source_conn.close()
    except Exception as e:
        logging.warning(f"[{table_name}] 원본 연결 해제 중 오류 (무시됨): {e}")
    try:
        if target_pool and target_conn:
            target_pool.release(target_conn)
        elif target_conn:
            target_conn.close()
    except Exception as e:
        logging.warning(f"[{table_name}] 대상 연결 해제 중 오류 (무시됨): {e}")


def _finish_incremental(table_name, result, last_sync, start_date, sync_start_time):
    """증분 결과로 저장 지점과 상태를 갱신하고, 건너뛸 조건이면 구간을 건너뜁니다."""
    with cycle_status_lock:
        current_status = cycle_status["tables"][table_name]

        if result["errors"] == 0:
            # 안전 마진 재스캔으로 인해 과거 행만 조회된 경우(max_ts <= last_sync) 윈도우 종료 시각으로 전진시켜 무한 재스캔 방지
            if result["max_ts"] <= last_sync:
                new_last_sync_time = max(last_sync, sync_start_time)
            else:
                new_last_sync_time = result["max_ts"]

            if not update_last_sync_time(table_name, new_last_sync_time, file_update_lock):
                # 데이터는 옮겼지만 저장 지점을 남기지 못함: 성공으로 표시하지 않고 다음 회차에 같은 범위를 다시 읽습니다(MERGE·구간 재적재라 다시 읽어도 결과가 같음).
                logging.error(f"[{table_name}] 저장 지점을 파일에 저장하지 못했습니다. 다음 회차에 같은 범위를 다시 읽습니다. 디스크 공간과 파일 권한을 확인하세요.")
                current_status.update(
                    {
                        "status": "failed",
                        "processed": result["processed"],
                        "errors": 0,
                        "last_sync_time": last_sync.strftime("%Y-%m-%d %H:%M:%S"),
                        "message": "저장 지점 저장 실패: 데이터는 옮겼지만 저장 지점을 남기지 못해 다음 회차에 같은 범위를 다시 읽습니다 (디스크 확인)",
                    }
                )
            else:
                current_status["last_sync_time"] = new_last_sync_time.strftime("%Y-%m-%d %H:%M:%S")
                logging.log(logging.INFO if result["processed"] >= 1 else logging.DEBUG, f"[{table_name}] 동기화 완료: {result['processed']}건 처리, 새 저장 지점 {new_last_sync_time.isoformat()}")

                current_status.update(
                    {
                        "status": "success" if result["processed"] > 0 else "no_data",
                        "processed": result["processed"],
                        "errors": 0,
                        "message": (
                            f"성공 (처리: {result['processed']})"
                            if result["processed"] > 0
                            else "변경 데이터 없음"
                        ),
                    }
                )
                _reset_failure(current_status)
        else:
            should_record_skip, remaining_min = _register_failure(current_status)
            failures = current_status["consecutive_failures"]
            logging.warning(f"[{table_name}] 데이터 처리 중 오류 발생. 연속 실패: {failures}")

            if should_record_skip:
                logging.critical(
                    f"[{table_name}] 연속 실패 {failures}회 및 {MAX_FAILURE_DURATION_MINUTES}분 경과. 해당 구간 건너뜀."
                )
            else:
                current_status.update(
                    {
                        "status": "failed",
                        "processed": result["processed"],
                        "errors": result["errors"],
                        "message": (
                            f"일시적 실패: {result['errors']}건 오류. 재시도 예정 "
                            f"({_skip_eta_text(current_status, remaining_min)})."
                        ),
                    }
                )

    if result["errors"] > 0 and should_record_skip:
        _skip_failed_range(
            table_name,
            start_date,
            sync_start_time,
            result["errors"],
            "MAX_CONSECUTIVE_FAILURES_EXCEEDED",
            {
                "status": "persistent_failure",
                "processed": result["processed"],
                "errors": result["errors"],
                "message": f"영구 실패: {result['errors']}건 오류. 구간 건너뜀.",
            },
        )


def _handle_sync_failure(table_name, e, source_conn, target_conn, skip_start, sync_start_time):
    """예외로 실패했을 때 상태를 갱신하고, 건너뛸 조건이면 구간을 건너뜁니다. except 블록 안에서 불러야 오류 위치가 로그에 남습니다."""
    error_message = f"오류 발생: {str(e)}"
    logging.error(f"[{table_name}] 작업 실패. {error_message}", exc_info=True)
    is_conn_err = _is_connection_error(e, source_conn, target_conn)
    should_record_skip = False
    with cycle_status_lock:
        current_status = cycle_status["tables"][table_name]
        if not is_conn_err:
            should_record_skip, remaining_min = _register_failure(current_status)
            if should_record_skip:
                logging.critical(
                    f"[{table_name}] 비-연결 예외 연속 실패 및 {MAX_FAILURE_DURATION_MINUTES}분 경과. 해당 구간 건너뜀."
                )
            else:
                current_status.update(
                    {
                        "status": "failed",
                        "message": f"{error_message} ({_skip_eta_text(current_status, remaining_min)})",
                    }
                )
        else:
            # 연결 오류는 실패 횟수에 넣지 않되, 이미 시작된 실패 타이머는 유지합니다.
            current_status.update({"status": "failed", "message": error_message})
    if should_record_skip:
        _skip_failed_range(
            table_name,
            skip_start,
            sync_start_time,
            1,
            f"MAX_CONSECUTIVE_FAILURES_EXCEEDED: {type(e).__name__}",
            {
                "status": "persistent_failure",
                "message": f"영구 실패(예외): {str(e)}. 구간 건너뜀.",
            },
        )


def _maybe_start_reconcile(table_config, sync_start_time, source_pool, target_pool):
    """증분이 정상일 때만 주기적 재조정 스캔을 제출합니다(늦게 커밋된 데이터 보정)."""
    table_name = table_config["table_name"]
    with cycle_status_lock:
        info = cycle_status["tables"][table_name]
        orig_status = info.get("status")
        orig_msg = info.get("message", "")
        incremental_ok = orig_status in ("success", "no_data")
    if not incremental_ok:
        return
    due, rec_start = _reconcile_due(table_config, sync_start_time)
    if not due:
        return

    with cycle_status_lock:
        info = cycle_status["tables"][table_name]
        # 이미 실행 중이거나, 그 사이 상태가 바뀌었으면(예: [중지]) 제출하지 않음
        if table_name in _reconcile_in_flight or info.get("status") != orig_status:
            return
        if RECONCILE_EXECUTOR is not None and len(_reconcile_in_flight) >= RECONCILE_MAX_WORKERS:
            logging.debug(f"[{table_name}] 재조정 일꾼이 바빠 다음 회차에 다시 시도합니다.")
            return
        _reconcile_in_flight.add(table_name)
        info.update({"status": "reconciling", "message": "재조정 준비 중"})

    def _do_reconcile():
        rec_result, ran = None, False
        try:
            with cycle_status_lock:
                info = cycle_status["tables"][table_name]
                # 대기 중 사용자가 [중지]를 눌렀으면 이번 재조정은 건너뜀 (시각 미기록 -> 재개 후 다시 실행)
                ran = info.get("enabled", True) and info.get("status") == "reconciling"
            if ran:

                def _mark_started(r_start, r_end):
                    with cycle_status_lock:
                        info = cycle_status["tables"][table_name]
                        if info.get("status") == "reconciling":
                            info["message"] = f"재조정 중 {r_start:%m-%d %H:%M}~{r_end:%m-%d %H:%M}"

                with table_run_lock(table_name) as locked:
                    if locked:
                        rec_result = reconcile_table(
                            table_config, sync_start_time, source_pool, target_pool,
                            on_start=_mark_started, rec_start=rec_start,
                        )
                if not locked:
                    # 재처리 도구가 이 테이블을 처리 중이면 이번 재조정은 건너뜀 (시각 미기록 -> 다음에 다시 실행)
                    logging.info(f"[{table_name}] 재처리 도구가 이 테이블을 처리 중이라 재조정을 다음에 다시 시도합니다.")
                    ran = False
        finally:
            if rec_result is None and shutdown_event.is_set():
                suffix = "중단(서비스 종료)"
            elif rec_result is None:
                suffix = "실패"
            elif rec_result["errors"]:
                suffix = f"오류 {rec_result['errors']}건"
            else:
                suffix = f"{rec_result['processed']}건 확인"
            with cycle_status_lock:
                _reconcile_in_flight.discard(table_name)
                info = cycle_status["tables"][table_name]
                # 재조정 중 사용자가 [중지]를 누른 경우 등, 상태가 바뀌었으면 덮어쓰지 않음
                if info.get("status") == "reconciling":
                    info["status"] = orig_status
                    info["message"] = f"{orig_msg} | 재조정 {suffix}" if ran else orig_msg
                if ran and not shutdown_event.is_set():
                    info["last_reconcile"] = sync_start_time.strftime("%Y-%m-%d %H:%M:%S")
                    info["last_reconcile_result"] = suffix

    executor = RECONCILE_EXECUTOR
    if executor is None:
        _do_reconcile()  # 메인 루프 밖(테스트 등): 같은 스레드에서 바로 실행
        return
    try:
        executor.submit(_do_reconcile)
    except RuntimeError:  # 종료 중이라 실행기가 닫힘
        with cycle_status_lock:
            _reconcile_in_flight.discard(table_name)
            info = cycle_status["tables"][table_name]
            if info.get("status") == "reconciling":
                info.update({"status": orig_status, "message": orig_msg})


def _run_incremental(table_config, sync_start_time, source_pool=None, target_pool=None):
    """단일 테이블 증분 동기화를 수행하고 대시보드용 상태를 업데이트합니다. 테이블 잠금을 잡은 상태에서 부릅니다."""
    table_name = table_config["table_name"]
    start_op_time = time.monotonic()

    last_sync = _load_checkpoint(table_name, sync_start_time)

    logging.debug(f"[{table_name}] Worker 시작 - 초기 상태 설정 중")
    with cycle_status_lock:
        current_status = cycle_status["tables"][table_name]
        current_status.update(
            {
                "status": "in_progress",
                "message": "작업 시작",
                "last_sync_time": last_sync.strftime("%Y-%m-%d %H:%M:%S"),
                "consecutive_failures": current_status.get("consecutive_failures", 0),
            }
        )

    source_conn, target_conn = None, None
    max_retries = 3
    retry_count = 0
    current_sync_start_date = None

    try:
        logging.debug(f"[{table_name}] Previous sync time: {last_sync.isoformat()}")
        safety_margin = _cfg_number(table_config, "safety_margin_seconds", SAFETY_MARGIN_SECONDS)
        start_date = last_sync - timedelta(seconds=safety_margin)
        logging.debug(
            f"[{table_name}] 안전 마진 {safety_margin}초 적용: "
            f"{last_sync.isoformat()}부터가 아닌 {start_date.isoformat()}부터 스캔합니다."
        )
        logging.debug(f"[{table_name}] Current cycle window end: {sync_start_time.isoformat()}")

        current_sync_start_date = start_date

        while retry_count <= max_retries:
            try:
                if not source_conn:
                    source_conn = _acquire_connection(table_name, source_pool, SOURCE_DB_CONFIG, "Source", retry_count)
                if not target_conn:
                    target_conn = _acquire_connection(table_name, target_pool, TARGET_DB_CONFIG, "Target", retry_count)

                logging.debug(f"[{table_name}] DB 연결 획득 완료. 마이그레이션 시작 (Start: {current_sync_start_date})...")

                def _sync_progress_callback(progress_info):
                    nonlocal current_sync_start_date
                    # 슬라이스 전체가 정상 완료된 경우에만 재시도 체크포인트를 전진시켜 청크 중간 끊김 시 데이터 유실 방지
                    if progress_info.get("event") == "slice_complete":
                        current_sync_start_date = progress_info["completed_slice_end"]
                        return

                    with cycle_status_lock:
                        start_str = progress_info["slice_start"].strftime("%H:%M")
                        end_str = progress_info["slice_end"].strftime("%H:%M")
                        proc_count = progress_info["processed"]
                        current_status.update(
                            {
                                "message": f"[{start_str}~{end_str}] {proc_count:,}건 처리 중 (Retry: {retry_count})",
                                "processed": proc_count,
                                "last_sync_time": progress_info["current_max_ts"].strftime("%Y-%m-%d %H:%M:%S"),
                            }
                        )

                result = migrate(
                    table_name=table_name,
                    p_keys=table_config["primary_keys"],
                    date_column_name=table_config["date_column"],
                    fetchsize=FETCH_SIZE,
                    start_date=current_sync_start_date,
                    end_date=sync_start_time,
                    source_conn=source_conn,
                    target_conn=target_conn,
                    update_callback=_sync_progress_callback,
                    hint_index_column=table_config.get("hint_index_column"),
                    index_scan_gap_minutes=_cfg_number(table_config, "index_scan_gap_minutes", 0),
                    hint=table_config.get("hint"),
                )

                _finish_incremental(table_name, result, last_sync, start_date, sync_start_time)

                break

            except Exception as e:
                if _is_connection_error(e, source_conn, target_conn):
                    retry_count += 1
                    logging.warning(
                        f"[{table_name}] 연결 오류 감지: {e}. 재시도 {retry_count}/{max_retries}..."
                    )

                    _drop_connections(source_pool, source_conn, target_pool, target_conn)

                    source_conn = None
                    target_conn = None

                    if retry_count > max_retries:
                        logging.error(f"[{table_name}] 최대 재시도 횟수 초과. 작업을 중단합니다.")
                        raise

                    time.sleep(5)
                else:
                    raise

    except Exception as e:
        _handle_sync_failure(table_name, e, source_conn, target_conn, current_sync_start_date or sync_start_time, sync_start_time)
    finally:
        _release_connections(table_name, source_pool, source_conn, target_pool, target_conn)

        duration = time.monotonic() - start_op_time
        with cycle_status_lock:
            cycle_status["tables"][table_name]["duration"] = duration

        logging.debug(f"[{table_name}] 테이블 작업 종료.")


def sync_single_table(table_config, sync_start_time, source_pool=None, target_pool=None):
    """단일 테이블 동기화 작업을 수행하고 대시보드용 상태를 업데이트합니다.
    재처리 도구와 같은 테이블을 동시에 처리하지 않도록 테이블 잠금을 잡고, 잡지 못하면 이번 회차는 건너뜁니다."""
    table_name = table_config["table_name"]
    with table_run_lock(table_name) as locked:
        if locked:
            _run_incremental(table_config, sync_start_time, source_pool, target_pool)
    if not locked:
        logging.warning(f"[{table_name}] 재처리 도구가 이 테이블을 처리 중이라 이번 회차는 건너뜁니다.")
        with cycle_status_lock:
            cycle_status["tables"][table_name].update(
                {"status": "pending", "message": "재처리 도구가 처리 중이라 이번 회차는 건너뜀 (끝나면 다음 회차에 이어서 처리)"}
            )
        return
    _maybe_start_reconcile(table_config, sync_start_time, source_pool, target_pool)


def main_service_loop():
    """메인 서비스 루프. 주기적으로 모든 테이블의 동기화를 트리거하고 대시보드를 생성합니다."""
    global RECONCILE_EXECUTOR
    logging.info("실시간 동기화 서비스를 시작합니다.")

    table_configs = load_table_configs()
    if not table_configs:
        return

    enriched_configs = enrich_table_configs(table_configs)
    if not enriched_configs:
        logging.critical("동기화할 유효한 테이블 설정이 없습니다. 서비스를 종료합니다.")
        return

    logging.info(f"--- 총 {len(enriched_configs)}개 테이블 동기화 준비 완료 ---")
    for cfg in enriched_configs:
        logging.info(f"  - 테이블: {cfg['table_name']}, Upsert Keys: {cfg['primary_keys']}")
    logging.info("-----------------------------------------")

    with cycle_status_lock:
        cycle_status["tables"] = {}
        for config in enriched_configs:
            is_enabled = config.get("enabled", True)
            message = "다음 회차에 동기화" if is_enabled else TABLE_OFF_MESSAGE
            if not _has_valid_date_column(config):
                logging.warning(f"[{config['table_name']}] date_column이 없거나 CHECK_ME라 동기화에서 제외합니다. tables_config.json에서 날짜 컬럼을 지정하세요.")
                is_enabled = False
                message = DATE_COLUMN_MISSING_MESSAGE
            cycle_status["tables"][config["table_name"]] = {
                "status": "pending" if is_enabled else "paused",
                "message": message,
                "enabled": is_enabled,
                "held": False,
                "no_date_column": not _has_valid_date_column(config),
                "consecutive_failures": 0,
            }

    source_pool = None
    target_pool = None
    api_server = None
    try:
        pool_size = MAX_WORKERS + 3
        source_pool = get_session_pool(SOURCE_DB_CONFIG, min_conn=2, max_conn=pool_size)
        target_pool = get_session_pool(TARGET_DB_CONFIG, min_conn=2, max_conn=pool_size)

        api_server = start_api_server(port=8081)
        api_thread = threading.Thread(target=api_server.serve_forever, name="DashboardAPI", daemon=True)
        api_thread.start()

        RECONCILE_EXECUTOR = ThreadPoolExecutor(max_workers=RECONCILE_MAX_WORKERS, thread_name_prefix="ReconcileWorker")

        with ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="SyncWorker") as executor:
            while not shutdown_event.is_set():
                with service_state_lock:
                    is_running = SERVICE_RUNNING
                    current_interval = SYNC_INTERVAL_SECONDS

                # Source DB 서버 시각 기준으로 사이클 종료 시각 결정 (Clock Skew 방지)
                # 조회에 실패하면 로컬 시각으로 대체하지 않고 이번 회차를 건너뜁니다 (시간대가 다르면 저장 지점이 미래로 가 데이터가 누락됨).
                if is_running:
                    cycle_start_time = get_db_current_time(source_pool, fallback=False)
                    if cycle_start_time is None:
                        logging.warning(f"원본 DB 시각을 읽지 못해 이번 회차를 건너뜁니다. {current_interval}초 뒤 다시 시도합니다.")
                        wakeup_event.wait(timeout=current_interval)
                        wakeup_event.clear()
                        continue
                else:
                    cycle_start_time = datetime.now()
                cycle_start_mono = time.monotonic()
                logging.debug(
                    f"--- 동기화 사이클 체크: {cycle_start_time.isoformat()} (활성 스레드: {threading.active_count()}) ---"
                )

                if not is_running:
                    with cycle_status_lock:
                        cycle_status["last_updated"] = cycle_start_time.strftime("%Y-%m-%d %H:%M:%S")
                        status_copy = copy.deepcopy(cycle_status)
                    logging.debug("--- 서비스 중지 상태: 이벤트 또는 다음 주기까지 대기합니다. ---")
                    generate_html_dashboard(status_copy, current_interval, DASHBOARD_ABS_PATH, is_running)
                    wakeup_event.wait(timeout=current_interval)
                    wakeup_event.clear()
                    continue

                # 상태 초기화와 제출 대상 결정을 한 번의 잠금 안에서 해, 재조정 대기/실행 중인 테이블은
                # 상태를 덮어쓰지 않고 증분 제출도 건너뜁니다 (같은 테이블 증분·재조정 동시 실행 방지).
                with cycle_status_lock:
                    cycle_status["last_updated"] = cycle_start_time.strftime("%Y-%m-%d %H:%M:%S")
                    submit_configs = []
                    for config in enriched_configs:
                        t_name = config["table_name"]
                        if not cycle_status["tables"][t_name].get("enabled", True):
                            logging.debug(f"[{t_name}] 중지 상태이므로 이번 사이클에서 제외합니다.")
                        elif cycle_status["tables"][t_name].get("held"):
                            logging.debug(f"[{t_name}] 선택한 테이블만 실행 중이라 이번 사이클에서 제외합니다.")
                        elif not _has_valid_date_column(config):
                            # [재개]를 눌러도 날짜 컬럼이 없으면 실행하지 않고 다시 중지 상태로 둡니다.
                            cycle_status["tables"][t_name].update(
                                {"status": "paused", "enabled": False, "message": DATE_COLUMN_MISSING_MESSAGE}
                            )
                        elif t_name in _reconcile_in_flight:
                            logging.debug(f"[{t_name}] 재조정 대기/실행 중이므로 이번 사이클 증분을 건너뜁니다.")
                        else:
                            cycle_status["tables"][t_name].update(
                                {"status": "in_progress", "message": "작업 시작 중..."}
                            )
                            submit_configs.append(config)
                    status_copy = copy.deepcopy(cycle_status)

                generate_html_dashboard(status_copy, current_interval, DASHBOARD_ABS_PATH, is_running)

                futures = [
                    executor.submit(sync_single_table, config, cycle_start_time, source_pool, target_pool)
                    for config in submit_configs
                ]

                done, not_done = concurrent.futures.wait(futures, timeout=10)
                while not_done and not shutdown_event.is_set():
                    with cycle_status_lock:
                        status_copy = copy.deepcopy(cycle_status)
                        running_tables = [
                            name
                            for name, info in cycle_status["tables"].items()
                            if info.get("status") in ("in_progress", "reconciling")
                        ]
                    with service_state_lock:
                        cur_interval = SYNC_INTERVAL_SECONDS
                        cur_running = SERVICE_RUNNING

                    generate_html_dashboard(status_copy, cur_interval, DASHBOARD_ABS_PATH, cur_running)
                    logging.info(f"동기화 진행 중인 테이블({len(running_tables)}개): {running_tables}")
                    done, not_done = concurrent.futures.wait(futures, timeout=10)

                if shutdown_event.is_set():
                    logging.info("종료 신호 감지: 진행 중인 워커 마무리를 대기합니다...")
                    concurrent.futures.wait(futures)
                    break

                cycle_duration = max(time.monotonic() - cycle_start_mono, 0.0)

                with cycle_status_lock:
                    cycle_status["cycle_duration"] = cycle_duration
                    updated_tables_count = sum(
                        1
                        for ts in cycle_status["tables"].values()
                        if ts.get("status") in ("success", "persistent_failure")
                    )
                    cycle_status["updated_tables_count"] = updated_tables_count
                    status_copy = copy.deepcopy(cycle_status)

                with service_state_lock:
                    cur_interval = SYNC_INTERVAL_SECONDS
                    cur_running = SERVICE_RUNNING

                generate_html_dashboard(status_copy, cur_interval, DASHBOARD_ABS_PATH, cur_running)

                logging.info(f"사이클 완료 (소요 {cycle_duration:.1f}초, 갱신 테이블 {updated_tables_count}개). 다음 사이클까지 최대 {cur_interval}초 대기합니다.")
                wakeup_event.wait(timeout=cur_interval)
                wakeup_event.clear()
    finally:
        if RECONCILE_EXECUTOR is not None:
            # 대기 중인 재조정은 취소하고, 실행 중인 1건은 끝날 때까지 기다린 뒤 세션 풀을 닫습니다.
            logging.info("재조정 실행기를 종료합니다 (실행 중인 재조정 완료 대기)...")
            RECONCILE_EXECUTOR.shutdown(wait=True, cancel_futures=True)
            RECONCILE_EXECUTOR = None
            with cycle_status_lock:
                _reconcile_in_flight.clear()
        if api_server:
            try:
                api_server.shutdown()
                api_server.server_close()
            except Exception:
                pass
        if source_pool:
            source_pool.close()
        if target_pool:
            target_pool.close()
        logging.info("API 서버 및 데이터베이스 세션 풀이 종료되었습니다.")


def _handle_shutdown_signal(signum, _frame):
    logging.info(f"종료 시그널({signum}) 수신. 안전 종료를 시작합니다...")
    shutdown_event.set()
    wakeup_event.set()


if __name__ == "__main__":
    setup_logging()
    if not check_credentials_env():
        raise SystemExit(1)
    signal.signal(signal.SIGINT, _handle_shutdown_signal)
    signal.signal(signal.SIGTERM, _handle_shutdown_signal)
    try:
        main_service_loop()
    except KeyboardInterrupt:
        logging.info("사용자에 의해 서비스가 중지되었습니다.")
    except Exception as e:
        logging.critical(f"서비스 실행 중 심각한 오류 발생: {e}", exc_info=True)
