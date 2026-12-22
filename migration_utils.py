# migration_utils.py
import json
import logging
import os
import re
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta
from config import LAST_SYNC_TIME_FILE
from database import get_table_columns, cx_Oracle

# 시간 쪼개기 단위 설정 (기본 1시간)
TIME_SLICE_MINUTES = 60

_SAFE_IDENT_RE = re.compile(r'^[A-Za-z0-9_$#]+$')

# 연결 재시도 대상 오류 코드 (oracledb Thin DPY-* 및 구 ODPI-C DPI-*, Oracle 네트워크 오류)
CONNECTION_ERROR_CODES = (
    "DPY-1001",
    "DPY-4011",
    "DPY-6005",
    "DPI-1010",
    "DPI-1080",
    "ORA-03113",
    "ORA-03114",
    "ORA-03135",
    # 아래는 접속 자체가 안 되는 오류입니다. Thin 모드는 주로 DPY-600x로, Thick 모드는 ORA-로 알려 줍니다.
    # 빠지면 DB가 꺼져 있는 동안의 실패를 데이터 오류로 세어 구간을 건너뛸 수 있습니다.
    "DPY-6000",
    "DPY-6001",
    "DPY-6003",
    "ORA-01033",
    "ORA-01034",
    "ORA-01089",
    "ORA-12154",
    "ORA-12170",
    "ORA-12505",
    "ORA-12514",
    "ORA-12516",
    "ORA-12520",
    "ORA-12526",
    "ORA-12528",
    "ORA-12537",
    "ORA-12541",
    "ORA-12543",
    "ORA-12545",
    "ORA-12547",
    "ORA-12560",
)


def is_connection_error(exc, *conns):
    """예외 메시지 또는 연결 객체 상태(is_healthy)를 기반으로 연결 오류 여부를 판별합니다."""
    error_str = str(exc)
    if any(code in error_str for code in CONNECTION_ERROR_CODES):
        return True
    for conn in conns:
        if conn is not None and hasattr(conn, "is_healthy") and callable(conn.is_healthy):
            try:
                if conn.is_healthy() is False:
                    return True
            except Exception:
                return True
    return False


def _build_input_sizes(columns, rows, column_types):
    """CLOB/BLOB/TIMESTAMP 컬럼에 대한 Oracle setinputsizes 목록을 생성합니다."""
    input_sizes = []
    for i, col in enumerate(columns):
        col_type = column_types.get(col.upper(), "")
        if ("CLOB" in col_type or "NCLOB" in col_type) and hasattr(cx_Oracle, "DB_TYPE_CLOB"):
            input_sizes.append(cx_Oracle.DB_TYPE_CLOB)
        elif "BLOB" in col_type and hasattr(cx_Oracle, "DB_TYPE_BLOB"):
            input_sizes.append(cx_Oracle.DB_TYPE_BLOB)
        elif any(isinstance(r[i], datetime) for r in rows):
            input_sizes.append(cx_Oracle.TIMESTAMP)
        else:
            input_sizes.append(None)
    return input_sizes


def validate_sql_identifier(name):
    """Oracle SQL 식별자(테이블명, 스키마명, 컬럼명) 유효성을 검증합니다."""
    if not name or not isinstance(name, str):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    cleaned = name.replace('"', '').strip()
    for part in cleaned.split('.'):
        if not part or not _SAFE_IDENT_RE.match(part):
            raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return cleaned


def sanitize_sql_hint(hint):
    """Oracle 힌트 문자열에서 주석 탈출 시퀀스를 차단하고 정제합니다."""
    if not hint:
        return ""
    cleaned = str(hint).strip()
    if cleaned.startswith("/*+"):
        cleaned = cleaned[3:].strip()
    if cleaned.endswith("*/"):
        cleaned = cleaned[:-2].strip()
    if "*/" in cleaned or "/*" in cleaned or "--" in cleaned or ";" in cleaned:
        raise ValueError(f"Unsafe SQL hint: {hint!r}")
    return cleaned


def atomic_write_json(file_path, data, encoding='utf-8', indent=4, ensure_ascii=False):
    """임시 파일 기록 후 os.replace로 원자적(Atomic) JSON 저장을 수행합니다."""
    temp_path = f"{file_path}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(temp_path, 'w', encoding=encoding) as f:
            json.dump(data, f, indent=indent, ensure_ascii=ensure_ascii)
        os.replace(temp_path, file_path)
    except Exception:
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except OSError:
                pass
        raise


def get_quoted_table(table_name):
    """스키마를 포함한 테이블 명칭을 검증하고 각각 따옴표를 적용하여 반환합니다."""
    if not table_name:
        return table_name
    validated = validate_sql_identifier(table_name)
    if "." in validated:
        return ".".join([f'"{p}"' for p in validated.split(".")])
    return f'"{validated}"'


def OutputTypeHandler(cursor, name, defaultType, size, precision, scale):
    if defaultType == cx_Oracle.DB_TYPE_CLOB:
        return cursor.var(cx_Oracle.DB_TYPE_LONG, arraysize=cursor.arraysize)
    if defaultType == cx_Oracle.DB_TYPE_BLOB:
        return cursor.var(cx_Oracle.DB_TYPE_LONG_RAW, arraysize=cursor.arraysize)


def get_last_sync_time(table_name, lock=None, reference_now=None):
    base_now = reference_now or datetime.now()
    try:
        def _read_file():
            if os.path.exists(LAST_SYNC_TIME_FILE):
                with open(LAST_SYNC_TIME_FILE, 'r', encoding='utf-8-sig') as f:
                    data = json.load(f)
                    return {k.upper(): v for k, v in data.items()}
            return {}

        if lock:
            with lock:
                times = _read_file()
        else:
            times = _read_file()

        time_str = times.get(table_name.upper())
        if time_str:
            return datetime.fromisoformat(time_str)
        return base_now - timedelta(days=3)
    except Exception as e:
        logging.warning(f"[{table_name}] 마지막 동기화 시각 로드 실패 (기본값 사용): {e}")
        return base_now - timedelta(days=3)


def update_last_sync_time(table_name, sync_time, lock):
    """저장 지점을 파일에 저장합니다. 저장에 성공하면 True, 실패하면 False를 반환합니다."""
    with lock:
        try:
            times = {}
            if os.path.exists(LAST_SYNC_TIME_FILE):
                with open(LAST_SYNC_TIME_FILE, 'r', encoding='utf-8-sig') as f:
                    try:
                        raw = json.load(f)
                        times = {k.upper(): v for k, v in raw.items()}
                    except Exception:
                        times = {}
            times[table_name.upper()] = sync_time.isoformat()
            atomic_write_json(LAST_SYNC_TIME_FILE, times, encoding='utf-8', indent=4)
            return True
        except Exception as e:
            logging.error(f"Time save failed: {e}")
            return False


# 서비스와 재처리 도구가 함께 쓰는 테이블별 잠금 파일 폴더
TABLE_LOCK_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs", "locks")


@contextmanager
def table_run_lock(table_name):
    """서비스와 재처리 도구가 같은 테이블을 동시에 처리하지 않도록 테이블별 잠금 파일을 겁니다.
    잠금을 얻으면 True, 다른 프로그램이 잡고 있거나 잠금 파일을 열 수 없으면 False를 넘깁니다.
    기다리지 않고 바로 돌아오며, 프로그램이 죽으면 운영체제가 잠금을 풉니다."""
    safe_name = re.sub(r"[^A-Za-z0-9_.$#-]", "_", str(table_name).upper())
    path = os.path.join(TABLE_LOCK_DIR, f"{safe_name}.lock")
    try:
        os.makedirs(TABLE_LOCK_DIR, exist_ok=True)
        lock_file = open(path, "a+b")
    except OSError as e:
        logging.error(f"[{table_name}] 테이블 잠금 파일을 열지 못했습니다: {path} ({e})")
        yield False
        return
    locked = False
    try:
        try:
            if os.name == "nt":
                import msvcrt
                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            locked = True
        except OSError:
            locked = False
        yield locked
    finally:
        if locked:
            try:
                if os.name == "nt":
                    lock_file.seek(0)
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        lock_file.close()


def _build_change_condition(col_name, bind_alias, col_type_upper):
    """컬럼 데이터 타입(스칼라 vs LOB)에 맞는 NULL-안전 변경 비교 조건식을 반환합니다."""
    safe_col = validate_sql_identifier(col_name)
    if any(lob_kw in col_type_upper for lob_kw in ("CLOB", "NCLOB", "BLOB")):
        return (
            f'(T."{safe_col}" IS NULL AND S.{bind_alias} IS NOT NULL) '
            f'OR (T."{safe_col}" IS NOT NULL AND S.{bind_alias} IS NULL) '
            f'OR (DBMS_LOB.COMPARE(T."{safe_col}", S.{bind_alias}) != 0)'
        )
    if any(uncomp_kw in col_type_upper for uncomp_kw in ("LONG", "XML", "BFILE")):
        return "1=1"
    return (
        f'(T."{safe_col}" IS NULL AND S.{bind_alias} IS NOT NULL) '
        f'OR (T."{safe_col}" IS NOT NULL AND S.{bind_alias} IS NULL) '
        f'OR (T."{safe_col}" != S.{bind_alias})'
    )


def _load_data_merge(connection, table_name, p_keys, columns, rows, auto_commit=True, column_types=None):
    if not rows:
        return 0, 0
    num_errors = 0
    column_types = column_types or {}

    if not (cx_Oracle and hasattr(connection, 'username')):
        raise ValueError("Oracle Connection is required for migration.")

    safe_columns = [validate_sql_identifier(c) for c in columns]

    if p_keys:
        try:
            with connection.cursor() as cursor:
                col_map = {col: f"V_{i}" for i, col in enumerate(safe_columns)}
                col_map_upper = {col.upper(): f"V_{i}" for i, col in enumerate(safe_columns)}
                using_vals = ", ".join([f":{i+1} {col_map[col]}" for i, col in enumerate(safe_columns)])

                on_cond_list = []
                matched_pk_cols_upper = []
                for pk in p_keys:
                    pk_upper = validate_sql_identifier(pk).upper()
                    if pk_upper in col_map_upper:
                        actual_col = next(c for c in safe_columns if c.upper() == pk_upper)
                        on_cond_list.append(f'T."{actual_col}" = S.{col_map_upper[pk_upper]}')
                        matched_pk_cols_upper.append(pk_upper)

                if not on_cond_list:
                    raise ValueError(f"No valid PKs found for: {p_keys}")
                on_cond = " AND ".join(on_cond_list)

                update_cols = [col for col in safe_columns if col.upper() not in matched_pk_cols_upper]
                update_clause = ""
                if update_cols:
                    updates = [f'T."{c}"=S.{col_map[c]}' for c in update_cols]
                    # 실제로 값이 다른 경우에만 업데이트 하도록 WHERE 조건 추가 (Redo Log 생성 최소화 + LOB 안전 처리)
                    change_conds = [
                        _build_change_condition(c, col_map[c], column_types.get(c.upper(), ""))
                        for c in update_cols
                    ]
                    where_clause = f" WHERE {' OR '.join(change_conds)}"
                    update_clause = f"WHEN MATCHED THEN UPDATE SET {', '.join(updates)}{where_clause}"

                cols_str = ", ".join([f'"{c}"' for c in safe_columns])
                vals_str = ", ".join([f"S.{col_map[c]}" for c in safe_columns])

                quoted_table = get_quoted_table(table_name)
                merge_sql = (
                    f"MERGE INTO {quoted_table} T "
                    f"USING (SELECT {using_vals} FROM DUAL) S ON ({on_cond}) "
                    f"{update_clause} "
                    f"WHEN NOT MATCHED THEN INSERT ({cols_str}) VALUES ({vals_str})"
                )

                input_sizes = _build_input_sizes(safe_columns, rows, column_types)
                cursor.setinputsizes(*input_sizes)

                try:
                    cursor.executemany(merge_sql, rows)
                except cx_Oracle.Error as batch_err:
                    if is_connection_error(batch_err, connection):
                        raise
                    if auto_commit:
                        connection.rollback()
                    for row in rows:
                        try:
                            cursor.execute(merge_sql, row)
                        except Exception as e:
                            if is_connection_error(e, connection):
                                raise
                            num_errors += 1
                            logging.error(f"[{table_name}] Merge Error: {e}")

            if auto_commit and num_errors < len(rows):
                connection.commit()
            return len(rows) - num_errors, num_errors
        except Exception as e:
            logging.error(f"[{table_name}] Fatal Merge Error: {e}", exc_info=True)
            if auto_commit:
                connection.rollback()
            raise
    else:
        # INSERT Mode
        binds = ", ".join([f":{i+1}" for i in range(len(safe_columns))])
        quoted_cols = ", ".join([f'"{c}"' for c in safe_columns])
        quoted_table = get_quoted_table(table_name)
        sql = f"INSERT INTO {quoted_table} ({quoted_cols}) VALUES ({binds})"
        try:
            with connection.cursor() as cursor:
                input_sizes = _build_input_sizes(safe_columns, rows, column_types)
                if hasattr(cursor, "setinputsizes"):
                    cursor.setinputsizes(*input_sizes)
                try:
                    cursor.executemany(sql, rows, batcherrors=True)
                    for error in cursor.getbatcherrors():
                        num_errors += 1
                        logging.warning(f"[{table_name}] Batch Insert Error: {error.message}")
                except cx_Oracle.Error as batch_err:
                    if is_connection_error(batch_err, connection):
                        raise
                    if auto_commit:
                        connection.rollback()
                    for row in rows:
                        try:
                            cursor.execute(sql, row)
                        except Exception as row_err:
                            if is_connection_error(row_err, connection):
                                raise
                            num_errors += 1
                            logging.error(f"[{table_name}] Insert Error: {row_err}")
            if auto_commit and num_errors < len(rows):
                connection.commit()
            return len(rows) - num_errors, num_errors
        except Exception as e:
            logging.error(f"[{table_name}] Fatal Insert Error: {e}", exc_info=True)
            if auto_commit:
                connection.rollback()
            raise


def _probe_data_bounds(source_conn, quoted_table, safe_date_col, start_date, end_date, safe_hint_col, index_scan_gap_minutes, hint_clause):
    """넓은 시간 구간에서 MIN/MAX 날짜를 1회 조회하여 빈 슬라이스 순회를 방지합니다."""
    where = f'"{safe_date_col}" >= :1 AND "{safe_date_col}" < :2'
    params = [start_date, end_date]
    if safe_hint_col:
        idx_start = start_date - timedelta(minutes=index_scan_gap_minutes)
        where += f' AND "{safe_hint_col}" >= :3'
        params.append(idx_start)

    probe_sql = f'SELECT {hint_clause}MIN("{safe_date_col}"), MAX("{safe_date_col}") FROM {quoted_table} WHERE {where}'
    with source_conn.cursor() as cur:
        cur.execute(probe_sql, params)
        row = cur.fetchone()
        if row and len(row) == 2:
            min_ts, max_ts = row
            if (min_ts is None or isinstance(min_ts, datetime)) and (max_ts is None or isinstance(max_ts, datetime)):
                return True, min_ts, max_ts
    return False, None, None


def migrate(
    table_name,
    p_keys,
    date_column_name,
    fetchsize,
    start_date,
    end_date,
    source_conn,
    target_conn,
    update_callback=None,
    hint_index_column=None,
    index_scan_gap_minutes=0,
    hint=None,
):
    logging.debug(f"[{table_name}] Migration start: {start_date} -> {end_date}")
    total_rows = 0
    total_err = 0
    max_data_ts = None

    quoted_table = get_quoted_table(table_name)
    safe_date_col = validate_sql_identifier(date_column_name)
    safe_hint_col = validate_sql_identifier(hint_index_column) if hint_index_column else None
    if safe_hint_col and not p_keys:
        # PK 없는 테이블은 DELETE(날짜 조건만)와 SELECT 범위가 정확히 같아야 합니다.
        # 힌트 조건을 SELECT에만 붙이면 hint 컬럼이 오래된 행이 삭제만 되고 재적재되지 않아 데이터가 유실됩니다.
        logging.warning(
            f"[{table_name}] PK 없는 테이블은 데이터 정합성을 위해 hint_index_column({safe_hint_col}) 조건을 사용하지 않습니다."
        )
        safe_hint_col = None
    clean_hint = sanitize_sql_hint(hint)
    hint_clause = f"/*+ {clean_hint} */ " if clean_hint else ""

    # 1. Source / Target 컬럼 교집합 및 타입 확인
    target_cols = get_table_columns(target_conn, table_name)
    source_cols = get_table_columns(source_conn, table_name)
    column_types = {c[0].upper(): (c[1] or "").upper() for c in target_cols} if target_cols else {}

    if target_cols and source_cols:
        source_col_set = {c[0].upper() for c in source_cols}
        target_col_set = {c[0].upper() for c in target_cols}
        common_cols = [c[0] for c in target_cols if c[0].upper() in source_col_set]
        only_target = target_col_set - source_col_set
        only_source = source_col_set - target_col_set
        if only_target or only_source:
            logging.warning(
                f"[{table_name}] 스키마 컬럼 차이 감지 (교집합 {len(common_cols)}개만 동기화) - "
                f"Source 전용: {sorted(only_source)}, Target 전용: {sorted(only_target)}"
            )
        if not common_cols:
            raise ValueError(f"[{table_name}] Source와 Target 간 공통 컬럼이 없습니다.")
        sel_clause = ", ".join([f'"{validate_sql_identifier(c)}"' for c in common_cols])
    elif target_cols:
        sel_clause = ", ".join([f'"{validate_sql_identifier(c[0])}"' for c in target_cols])
    else:
        sel_clause = "*"

    # 2. 시간 쪼개기 범위 산정 (넓은 구간은 MIN/MAX 사전 탐색으로 빈 슬라이스 건너뛰기)
    current_start = start_date
    effective_end = end_date
    slice_delta = timedelta(minutes=TIME_SLICE_MINUTES)

    if (end_date - start_date) > slice_delta:
        try:
            probed, min_ts, max_ts = _probe_data_bounds(
                source_conn,
                quoted_table,
                safe_date_col,
                start_date,
                end_date,
                safe_hint_col,
                index_scan_gap_minutes,
                hint_clause,
            )
            if probed:
                if min_ts is None:
                    if not p_keys:
                        # PK 없는 테이블은 앞에서 힌트 조건을 꺼 두므로 DELETE 범위와 조회 범위가 항상 같습니다.
                        del_sql = f'DELETE FROM {quoted_table} WHERE "{safe_date_col}" >= :1 AND "{safe_date_col}" < :2'
                        with target_conn.cursor() as t_cur:
                            t_cur.execute(del_sql, [start_date, end_date])
                        target_conn.commit()
                    logging.debug(f"[{table_name}] 구간 내 변경 데이터 없음 (단일 스캔으로 빈 슬라이스 건너뜀)")
                    return {"processed": 0, "errors": 0, "max_ts": end_date}
                elif p_keys:
                    if min_ts > current_start:
                        logging.debug(f"[{table_name}] 앞선 빈 구간 건너뜀: {current_start} -> {min_ts}")
                        current_start = min_ts
                    if max_ts and max_ts + timedelta(seconds=1) < effective_end:
                        effective_end = max_ts + timedelta(seconds=1)
        except Exception as probe_err:
            logging.debug(f"[{table_name}] MIN/MAX 사전 탐색 생략 (일반 슬라이스 순회로 전환): {probe_err}")

    # 자율 주행 청킹 (Adaptive Chunking): 같은 호출 안에서는 구간이 바뀌어도 앞 구간에서 조절한 크기를 이어서 씁니다.
    current_fetchsize = fetchsize

    # 3. 시간 쪼개기 루프 시작
    while current_start < effective_end:
        current_slice_end = min(current_start + slice_delta, effective_end)
        logging.debug(f"[{table_name}] Processing Slice: {current_start} ~ {current_slice_end}")

        # [PK가 없는 경우] 중복 방지를 위한 'Delete-then-Insert' 전략 적용 (슬라이스 단위 단일 트랜잭션)
        if not p_keys:
            try:
                del_sql = f'DELETE FROM {quoted_table} WHERE "{safe_date_col}" >= :1 AND "{safe_date_col}" < :2'
                with target_conn.cursor() as t_cur:
                    t_cur.execute(del_sql, [current_start, current_slice_end])
                    deleted_rows = t_cur.rowcount
                if deleted_rows > 0:
                    logging.debug(f"[{table_name}] PK 없음: 중복 방지를 위해 기존 구간 데이터 삭제 예약 ({deleted_rows}건)")
            except Exception as e:
                logging.error(f"[{table_name}] 구간 삭제 실패 (INSERT 모드 중단): {e}")
                target_conn.rollback()
                raise

        with source_conn.cursor() as s_cur:
            if cx_Oracle and hasattr(source_conn, 'username'):
                s_cur.outputtypehandler = OutputTypeHandler

            where = f'"{safe_date_col}" >= :1 AND "{safe_date_col}" < :2'
            params = [current_start, current_slice_end]

            if safe_hint_col:
                idx_start = current_start - timedelta(minutes=index_scan_gap_minutes)
                where += f' AND "{safe_hint_col}" >= :3'
                params.append(idx_start)

            query = f'SELECT {hint_clause}{sel_clause} FROM {quoted_table} WHERE {where} ORDER BY "{safe_date_col}"'

            s_cur.arraysize = min(current_fetchsize, 20000)

            try:
                s_cur.execute(query, params)

                cols = [d[0] for d in s_cur.description]
                try:
                    date_idx = cols.index(date_column_name)
                except ValueError:
                    col_map = {c.upper(): i for i, c in enumerate(cols)}
                    date_idx = col_map[safe_date_col.upper()]

                slice_errors = 0
                use_auto_commit = bool(p_keys)

                while True:
                    t_chunk_start = time.monotonic()

                    logging.debug(f"[{table_name}] Fetching next chunk (Size: {current_fetchsize})...")
                    rows = s_cur.fetchmany(current_fetchsize)
                    if not rows:
                        break

                    chunk_max_ts = max(r[date_idx] for r in rows)
                    if max_data_ts is None or chunk_max_ts > max_data_ts:
                        max_data_ts = chunk_max_ts

                    suc, err = _load_data_merge(
                        target_conn,
                        table_name,
                        p_keys,
                        cols,
                        rows,
                        auto_commit=use_auto_commit,
                        column_types=column_types,
                    )
                    t_chunk_end = time.monotonic()

                    total_rows += suc
                    total_err += err
                    slice_errors += err

                    # 처리 속도 계산 및 fetchsize 자율 조정
                    duration = max(t_chunk_end - t_chunk_start, 0.1)
                    rows_per_sec = len(rows) / duration

                    # 덜 찬 묶음(구간 끝에 남은 행)은 속도를 재기에 부족하므로, 목표 시간 5초를 넘긴 경우에만 조절합니다.
                    if len(rows) >= current_fetchsize or duration > 5.0:
                        # 목표 시간 5초에 맞춘 다음 fetchsize 계산
                        ideal_fetchsize = int(len(rows) * (5.0 / duration))
                        # 급격한 변화 방지 (±50% 제한) 및 범위 제한 (100 ~ 처음 크기 fetchsize)
                        # 시험 DB에서 큰 묶음(15000행 이상)이 더 빠르지 않아(묶음 하나씩 재면 오히려 느림), 다시 키울 때도 처음 크기보다 키우지 않습니다.
                        next_fetchsize = max(min(ideal_fetchsize, current_fetchsize * 1.5), current_fetchsize * 0.5)
                        current_fetchsize = int(max(min(next_fetchsize, fetchsize), 100))
                        s_cur.arraysize = min(current_fetchsize, 20000)

                        logging.debug(f"[{table_name}] 처리 속도: {rows_per_sec:.1f} row/s, 다음 Fetch Size: {current_fetchsize}")

                    # 청크 단위 UI 진행률 업데이트 (슬라이스 완료 아님)
                    if update_callback:
                        update_callback({
                            "event": "chunk",
                            "current_max_ts": chunk_max_ts,
                            "slice_start": current_start,
                            "slice_end": current_slice_end,
                            "processed": total_rows,
                        })

                if not p_keys:
                    if slice_errors == 0:
                        target_conn.commit()
                    else:
                        logging.warning(f"[{table_name}] 슬라이스 적재 오류({slice_errors}건)로 인해 DELETE+INSERT 트랜잭션을 롤백합니다.")
                        target_conn.rollback()

                # 슬라이스 전체가 오류 없이 완료된 경우에만 재시도 체크포인트 전진 알림
                if slice_errors == 0 and update_callback:
                    update_callback({
                        "event": "slice_complete",
                        "completed_slice_end": current_slice_end,
                        "current_max_ts": max_data_ts or current_slice_end,
                        "slice_start": current_start,
                        "slice_end": current_slice_end,
                        "processed": total_rows,
                    })

            except Exception as e:
                logging.error(f"[{table_name}] Slice Failed ({current_start}): {e}")
                if not p_keys:
                    try:
                        target_conn.rollback()
                    except Exception:
                        pass
                raise

        # 다음 슬라이스로 이동
        current_start = current_slice_end

    return {
        "processed": total_rows,
        "errors": total_err,
        "max_ts": max_data_ts if max_data_ts is not None else end_date,
    }
