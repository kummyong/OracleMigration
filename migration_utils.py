# migration_utils.py
import logging
import os
import json
import time
from datetime import datetime, timedelta
from config import LAST_SYNC_TIME_FILE
from database import get_table_columns, cx_Oracle

# 시간 쪼개기 단위 설정 (기본 1시간)
TIME_SLICE_MINUTES = 60 

def get_quoted_table(table_name):
    """스키마를 포함한 테이블 명칭에 대해 각각 따옴표를 적용하여 반환합니다."""
    if not table_name:
        return table_name
    if "." in table_name:
        return ".".join([f'"{p}"' for p in table_name.split(".")])
    return f'"{table_name}"'

def OutputTypeHandler(cursor, name, defaultType, size, precision, scale):
    if defaultType == cx_Oracle.DB_TYPE_CLOB:
        return cursor.var(cx_Oracle.DB_TYPE_LONG, arraysize=cursor.arraysize)
    if defaultType == cx_Oracle.DB_TYPE_BLOB:
        return cursor.var(cx_Oracle.DB_TYPE_LONG_RAW, arraysize=cursor.arraysize)

def get_last_sync_time(table_name, lock=None):
    try:
        times = {}
        def _read_file():
            if os.path.exists(LAST_SYNC_TIME_FILE):
                with open(LAST_SYNC_TIME_FILE, 'r') as f:
                    data = json.load(f)
                    return {k.upper(): v for k, v in data.items()}
            return {}
        if lock:
            with lock: times = _read_file()
        else: times = _read_file()
        
        default_start = (datetime.now() - timedelta(days=3)).isoformat()
        time_str = times.get(table_name.upper())
        
        if time_str:
            return datetime.fromisoformat(time_str)
        return datetime.fromisoformat(default_start)
    except Exception as e:
        return datetime.now() - timedelta(days=3)

def update_last_sync_time(table_name, sync_time, lock):
    with lock:
        try:
            times = {}
            if os.path.exists(LAST_SYNC_TIME_FILE):
                with open(LAST_SYNC_TIME_FILE, 'r') as f:
                    try:
                        times = json.load(f)
                    except: times = {}
            times[table_name] = sync_time.isoformat()
            with open(LAST_SYNC_TIME_FILE, 'w') as f:
                json.dump(times, f, indent=4)
        except Exception as e: logging.error(f"Time save failed: {e}")

def _load_data_merge(connection, table_name, p_keys, columns, rows, auto_commit=True):
    if not rows: return 0, 0
    num_errors = 0
    
    if not (cx_Oracle and hasattr(connection, 'username')):
        raise ValueError("Oracle Connection is required for migration.")

    if p_keys:
        try:
            with connection.cursor() as cursor:

                
                col_map = {col: f"V_{i}" for i, col in enumerate(columns)}
                col_map_upper = {col.upper(): f"V_{i}" for i, col in enumerate(columns)}
                using_vals = ", ".join([f":{i+1} {col_map[col]}" for i, col in enumerate(columns)])
                
                on_cond_list = []
                matched_pk_cols_upper = []
                for pk in p_keys:
                    pk_upper = pk.upper()
                    if pk_upper in col_map_upper:
                        actual_col = next(c for c in columns if c.upper() == pk_upper)
                        on_cond_list.append(f"T.\"{actual_col}\" = S.{col_map_upper[pk_upper]}")
                        matched_pk_cols_upper.append(pk_upper)
                
                if not on_cond_list: raise ValueError(f"No valid PKs found for: {p_keys}")
                on_cond = " AND ".join(on_cond_list)
                
                update_cols = [col for col in columns if col.upper() not in matched_pk_cols_upper]
                update_clause = ""
                if update_cols:
                    updates = [f"T.\"{c}\"=S.{col_map[c]}" for c in update_cols]
                    # 실제로 값이 다른 경우에만 업데이트 하도록 WHERE 조건 추가 (Redo Log 생성 최소화)
                    change_conds = [f"(T.\"{c}\" IS NULL AND S.{col_map[c]} IS NOT NULL) OR (T.\"{c}\" IS NOT NULL AND S.{col_map[c]} IS NULL) OR (T.\"{c}\" != S.{col_map[c]})" for c in update_cols]
                    where_clause = f" WHERE {' OR '.join(change_conds)}"
                    update_clause = f"WHEN MATCHED THEN UPDATE SET {', '.join(updates)}{where_clause}"
                
                cols_str = ", ".join([f"\"{c}\"" for c in columns])
                vals_str = ", ".join([f"S.{col_map[c]}" for c in columns])
                
                quoted_table = get_quoted_table(table_name)
                merge_sql = f"MERGE INTO {quoted_table} T USING (SELECT {using_vals} FROM DUAL) S ON ({on_cond}) {update_clause} WHEN NOT MATCHED THEN INSERT ({cols_str}) VALUES ({vals_str})"

                input_sizes = [
                    cx_Oracle.TIMESTAMP
                    if any(isinstance(r[i], datetime) for r in rows)
                    else None
                    for i in range(len(columns))
                ]
                cursor.setinputsizes(*input_sizes)

                try:
                    cursor.executemany(merge_sql, rows)
                except cx_Oracle.Error:
                    connection.rollback()
                    for row in rows:
                        try: cursor.execute(merge_sql, row)
                        except Exception as e:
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
        binds = ", ".join([f":{i+1}" for i in range(len(columns))])
        quoted_cols = ", ".join([f"\"{c}\"" for c in columns])
        quoted_table = get_quoted_table(table_name)
        sql = f"INSERT INTO {quoted_table} ({quoted_cols}) VALUES ({binds})"
        try:
            with connection.cursor() as cursor:
                try:
                    cursor.executemany(sql, rows, batcherrors=True)
                    for error in cursor.getbatcherrors():
                        num_errors += 1
                        logging.warning(f"[{table_name}] Batch Insert Error: {error.message}")
                except cx_Oracle.Error as e:
                    if auto_commit:
                        connection.rollback()
                    for row in rows:
                        try:
                            cursor.execute(sql, row)
                        except Exception as row_err:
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

def migrate(table_name, p_keys, date_column_name, fetchsize, start_date, end_date, source_conn, target_conn, update_callback=None, hint_index_column=None, index_scan_gap_minutes=0, hint=None):
    logging.info(f"[{table_name}] Migration start: {start_date} -> {end_date}")
    total_rows = 0
    total_err = 0
    max_data_ts = None
    
    # 1. 대상 컬럼 확인
    target_cols = get_table_columns(target_conn, table_name)
    if not target_cols:
        sel_clause = "*"
    else:
        sel_clause = ", ".join([f"\"{c[0]}\"" for c in target_cols])

    # 2. 시간 쪼개기 루프 시작
    current_start = start_date
    slice_delta = timedelta(minutes=TIME_SLICE_MINUTES)

    while current_start < end_date:
        current_slice_end = min(current_start + slice_delta, end_date)
        logging.info(f"[{table_name}] Processing Slice: {current_start} ~ {current_slice_end}")

        # [PK가 없는 경우] 중복 방지를 위한 'Delete-then-Insert' 전략 적용 (슬라이스 단위 단일 트랜잭션)
        if not p_keys:
            try:
                quoted_table = get_quoted_table(table_name)
                del_sql = f"DELETE FROM {quoted_table} WHERE \"{date_column_name}\" >= :1 AND \"{date_column_name}\" < :2"
                
                with target_conn.cursor() as t_cur:
                    t_cur.execute(del_sql, [current_start, current_slice_end])
                    deleted_rows = t_cur.rowcount
                if deleted_rows > 0:
                    logging.info(f"[{table_name}] PK 없음: 중복 방지를 위해 기존 구간 데이터 삭제 예약 ({deleted_rows}건)")
            except Exception as e:
                logging.error(f"[{table_name}] 구간 삭제 실패 (INSERT 모드 중단): {e}")
                target_conn.rollback()
                raise

        with source_conn.cursor() as s_cur:
            if cx_Oracle and hasattr(source_conn, 'username'):
                s_cur.outputtypehandler = OutputTypeHandler

            where = f"\"{date_column_name}\" >= :1 AND \"{date_column_name}\" < :2"
            params = [current_start, current_slice_end]

            if hint_index_column:
                idx_start = current_start - timedelta(minutes=index_scan_gap_minutes)
                where += f" AND \"{hint_index_column}\" >= :3"
                params.append(idx_start)
            
            # 힌트 적용
            hint_clause = f"/*+ {hint} */ " if hint else ""
            quoted_table = get_quoted_table(table_name)
            query = f"SELECT {hint_clause}{sel_clause} FROM {quoted_table} WHERE {where} ORDER BY \"{date_column_name}\""

            s_cur.arraysize = fetchsize
            
            try:
                s_cur.execute(query, params)
                
                cols = [d[0] for d in s_cur.description]
                try: date_idx = cols.index(date_column_name)
                except: 
                    col_map = {c.upper(): i for i, c in enumerate(cols)}
                    date_idx = col_map[date_column_name.upper()]

                # 자율 주행 청킹 (Adaptive Chunking) 초기화
                current_fetchsize = fetchsize
                slice_errors = 0
                use_auto_commit = bool(p_keys)
                
                while True:
                    t_chunk_start = time.monotonic()
                    
                    logging.debug(f"[{table_name}] Fetching next chunk (Size: {current_fetchsize})...")
                    rows = s_cur.fetchmany(current_fetchsize)
                    if not rows: break
                    
                    chunk_max_ts = max(r[date_idx] for r in rows)
                    if max_data_ts is None or chunk_max_ts > max_data_ts:
                        max_data_ts = chunk_max_ts
                    
                    suc, err = _load_data_merge(target_conn, table_name, p_keys, cols, rows, auto_commit=use_auto_commit)
                    t_chunk_end = time.monotonic()
                    
                    total_rows += suc
                    total_err += err
                    slice_errors += err
                    
                    # 처리 속도 계산 및 fetchsize 자율 조정
                    duration = max(t_chunk_end - t_chunk_start, 0.1)
                    rows_per_sec = len(rows) / duration
                    
                    # 목표 시간 5초에 맞춘 다음 fetchsize 계산
                    ideal_fetchsize = int(len(rows) * (5.0 / duration))
                    # 급격한 변화 방지 (±50% 제한) 및 범위 제한 (100 ~ 100,000)
                    next_fetchsize = max(min(ideal_fetchsize, current_fetchsize * 1.5), current_fetchsize * 0.5)
                    current_fetchsize = int(max(min(next_fetchsize, 100000), 100))
                    
                    logging.info(f"[{table_name}] 처리 속도: {rows_per_sec:.1f} row/s, 다음 Fetch Size: {current_fetchsize}")
                    
                    # 중간 진행 상황 콜백 보강
                    if update_callback:
                        update_callback({
                            "current_max_ts": chunk_max_ts,
                            "slice_start": current_start,
                            "slice_end": current_slice_end,
                            "processed": total_rows
                        })

                if not p_keys:
                    if slice_errors == 0:
                        target_conn.commit()
                    else:
                        logging.warning(f"[{table_name}] 슬라이스 적재 오류({slice_errors}건)로 인해 DELETE+INSERT 트랜잭션을 롤백합니다.")
                        target_conn.rollback()

            except Exception as e:
                logging.error(f"[{table_name}] Slice Failed ({current_start}): {e}")
                if not p_keys:
                    try:
                        target_conn.rollback()
                    except Exception:
                        pass
                # 슬라이스 하나 실패해도 다음으로 넘어갈지 여부는 정책에 따라 다름. 여기서는 중단.
                raise

        # 다음 슬라이스로 이동
        current_start = current_slice_end

    return {"processed": total_rows, "errors": total_err, "max_ts": max_data_ts if max_data_ts is not None else end_date}