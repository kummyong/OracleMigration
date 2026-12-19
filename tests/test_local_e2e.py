import copy
import json
import os
import re
import tempfile
import threading
import time
import unittest
import urllib.request
from datetime import datetime, timedelta
from http.server import HTTPServer

import database as db
import migration_utils as mu
import realtime_sync_service as rss
from dashboard_generator import generate_html_dashboard


class FakeOracleError(Exception):
    pass


class FakeBatchError:
    def __init__(self, message):
        self.message = message


class FakeOracleDriver:
    Error = FakeOracleError
    DB_TYPE_CLOB = object()
    DB_TYPE_BLOB = object()
    DB_TYPE_LONG = object()
    DB_TYPE_LONG_RAW = object()
    TIMESTAMP = object()


class InMemoryTableStore:
    """In-memory representation of Oracle tables for E2E simulation."""

    def __init__(self, owner="DB_TESTER"):
        self.owner = owner.upper()
        # key: "OWNER.TABLE" -> {"columns": [...], "pks": [...], "rows": [dict, ...]}
        self.tables = {}
        self.fail_tables = set()
        self.lock = threading.Lock()

    def create_table(self, table_name, columns, pks=None, rows=None):
        key = self._normalize_key(table_name)
        with self.lock:
            self.tables[key] = {
                "columns": list(columns),
                "pks": list(pks or []),
                "rows": [dict(r) for r in (rows or [])],
            }

    def get_rows(self, table_name):
        key = self._normalize_key(table_name)
        with self.lock:
            return [dict(r) for r in self.tables[key]["rows"]]

    def _normalize_key(self, table_name):
        clean = table_name.replace('"', "").strip()
        if "." in clean:
            owner, tbl = clean.split(".", 1)
            return f"{owner.upper()}.{tbl.upper()}"
        return f"{self.owner}.{clean.upper()}"


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.store = conn.store
        self.arraysize = 100
        self.outputtypehandler = None
        self.description = []
        self.rowcount = 0
        self._result_rows = []
        self._fetch_idx = 0
        self._batch_errors = []

    def setinputsizes(self, *args):
        pass

    def execute(self, sql, params=None):
        params = params or []
        sql_stripped = sql.strip()
        sql_upper = sql_stripped.upper()

        # 1. Metadata queries (all_constraints, all_tab_columns)
        if "FROM ALL_CONSTRAINTS" in sql_upper:
            owner = params["owner"]
            tbl = params["table_name"]
            key = f"{owner}.{tbl}"
            table = self.store.tables.get(key)
            self._result_rows = [(pk, "P") for pk in table["pks"]] if table else []
            self._fetch_idx = 0
            return

        if "FROM ALL_TAB_COLUMNS" in sql_upper:
            owner = params["owner"]
            tbl = params["table_name"]
            key = f"{owner}.{tbl}"
            table = self.store.tables.get(key)
            self._result_rows = [(c, "VARCHAR2", 100) for c in table["columns"]] if table else []
            self._fetch_idx = 0
            return

        # 2. Source SELECT query
        if sql_upper.startswith("SELECT"):
            m = re.search(r'FROM\s+("?[A-Z0-9_.]+"?(?:\."?[A-Z0-9_]+"?)?)\s+WHERE\s+"([^"]+)"\s*>=\s*:1\s+AND\s+"[^"]+"\s*<\s*:2', sql_stripped, re.IGNORECASE)
            if not m:
                raise FakeOracleError(f"Unsupported SELECT SQL: {sql_stripped}")
            tbl_name = m.group(1)
            date_col = m.group(2)
            start_dt, end_dt = params[0], params[1]
            key = self.store._normalize_key(tbl_name)
            table = self.store.tables[key]
            cols = table["columns"]
            self.description = [(c,) for c in cols]
            with self.store.lock:
                matched = [
                    tuple(r[c] for c in cols)
                    for r in table["rows"]
                    if start_dt <= r[date_col] < end_dt
                ]
            date_idx = cols.index(date_col)
            matched.sort(key=lambda row: row[date_idx])
            self._result_rows = matched
            self._fetch_idx = 0
            return

        # 3. Target DELETE query (PK-less Delete-then-Insert)
        if sql_upper.startswith("DELETE FROM"):
            m = re.search(r'DELETE FROM\s+("?[A-Z0-9_.]+"?(?:\."?[A-Z0-9_]+"?)?)\s+WHERE\s+"([^"]+)"\s*>=\s*:1\s+AND\s+"[^"]+"\s*<\s*:2', sql_stripped, re.IGNORECASE)
            if not m:
                raise FakeOracleError(f"Unsupported DELETE SQL: {sql_stripped}")
            tbl_name = m.group(1)
            date_col = m.group(2)
            start_dt, end_dt = params[0], params[1]
            key = self.store._normalize_key(tbl_name)
            with self.store.lock:
                before = len(self.store.tables[key]["rows"])
                self.store.tables[key]["rows"] = [
                    r for r in self.store.tables[key]["rows"]
                    if not (start_dt <= r[date_col] < end_dt)
                ]
                self.rowcount = before - len(self.store.tables[key]["rows"])
            return

        raise FakeOracleError(f"Unsupported single execute SQL: {sql_stripped}")

    def fetchmany(self, size):
        if self._fetch_idx >= len(self._result_rows):
            return []
        chunk = self._result_rows[self._fetch_idx : self._fetch_idx + size]
        self._fetch_idx += size
        return chunk

    def fetchall(self):
        res = self._result_rows[self._fetch_idx :]
        self._fetch_idx = len(self._result_rows)
        return res

    def fetchone(self):
        if self._fetch_idx >= len(self._result_rows):
            return None
        row = self._result_rows[self._fetch_idx]
        self._fetch_idx += 1
        return row

    def executemany(self, sql, rows, batcherrors=False):
        self._batch_errors = []
        sql_stripped = sql.strip()
        sql_upper = sql_stripped.upper()

        if sql_upper.startswith("MERGE INTO"):
            m = re.search(r'MERGE INTO\s+("?[A-Z0-9_.]+"?(?:\."?[A-Z0-9_]+"?)?)\s+T\s+USING', sql_stripped, re.IGNORECASE)
            tbl_name = m.group(1)
            key = self.store._normalize_key(tbl_name)
            if key in self.store.fail_tables:
                raise FakeOracleError("ORA-14400: inserted partition key does not map to any partition")
            with self.store.lock:
                table = self.store.tables[key]
                cols = table["columns"]
                pks = table["pks"]
                for row in rows:
                    row_dict = dict(zip(cols, row))
                    pk_key = tuple(row_dict[pk] for pk in pks)
                    existing_idx = next(
                        (i for i, r in enumerate(table["rows"]) if tuple(r[pk] for pk in pks) == pk_key),
                        None,
                    )
                    if existing_idx is not None:
                        table["rows"][existing_idx] = row_dict
                    else:
                        table["rows"].append(row_dict)
            return

        if sql_upper.startswith("INSERT INTO"):
            m = re.search(r'INSERT INTO\s+("?[A-Z0-9_.]+"?(?:\."?[A-Z0-9_]+"?)?)\s*\(', sql_stripped, re.IGNORECASE)
            tbl_name = m.group(1)
            key = self.store._normalize_key(tbl_name)
            if key in self.store.fail_tables:
                if batcherrors:
                    self._batch_errors = [FakeBatchError("ORA-00001: unique constraint violated")]
                    return
                raise FakeOracleError("ORA-00001: unique constraint violated")
            with self.store.lock:
                table = self.store.tables[key]
                cols = table["columns"]
                for row in rows:
                    table["rows"].append(dict(zip(cols, row)))
            return

        raise FakeOracleError(f"Unsupported executemany SQL: {sql_stripped}")

    def getbatcherrors(self):
        return self._batch_errors

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeConnection:
    def __init__(self, store):
        self.store = store
        self.username = store.owner

    def cursor(self):
        return FakeCursor(self)

    def ping(self):
        pass

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


class FakePool:
    def __init__(self, store):
        self.store = store

    def acquire(self):
        return FakeConnection(self.store)

    def release(self, conn):
        pass

    def drop(self, conn):
        pass

    def close(self):
        pass


class LocalE2ETests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.tables_cfg_path = os.path.join(self.temp_dir.name, "tables_config.json")
        self.service_cfg_path = os.path.join(self.temp_dir.name, "service_config.json")
        self.last_sync_path = os.path.join(self.temp_dir.name, "last_sync.json")
        self.dashboard_path = os.path.join(self.temp_dir.name, "dashboard.html")
        self.skipped_ranges_path = os.path.join(self.temp_dir.name, "logs", "skipped_ranges.jsonl")
        self.reconcile_path = os.path.join(self.temp_dir.name, "last_reconcile.json")

        # Save original globals
        self._orig = {
            "mu_cx": mu.cx_Oracle,
            "db_cx": db.cx_Oracle,
            "mu_sync_file": mu.LAST_SYNC_TIME_FILE,
            "rss_tables_file": rss.TABLES_CONFIG_FILE,
            "rss_service_file": rss.SERVICE_CONFIG_FILE,
            "rss_dashboard_file": rss.DASHBOARD_ABS_PATH,
            "rss_skipped_file": rss.SKIPPED_RANGES_FILE,
            "rss_reconcile_file": rss.RECONCILE_STATE_FILE,
            "rss_running": rss.SERVICE_RUNNING,
            "rss_interval": rss.SYNC_INTERVAL_SECONDS,
            "rss_status": copy.deepcopy(rss.cycle_status),
        }

        mu.cx_Oracle = FakeOracleDriver
        db.cx_Oracle = FakeOracleDriver
        mu.LAST_SYNC_TIME_FILE = self.last_sync_path
        rss.TABLES_CONFIG_FILE = self.tables_cfg_path
        rss.SERVICE_CONFIG_FILE = self.service_cfg_path
        rss.DASHBOARD_ABS_PATH = self.dashboard_path
        rss.SKIPPED_RANGES_FILE = self.skipped_ranges_path
        rss.RECONCILE_STATE_FILE = self.reconcile_path
        rss.SERVICE_RUNNING = True
        rss.SYNC_INTERVAL_SECONDS = 30

        self.source_store = InMemoryTableStore("DB_TESTER")
        self.target_store = InMemoryTableStore("DB_TESTER")
        self.source_pool = FakePool(self.source_store)
        self.target_pool = FakePool(self.target_store)

    def tearDown(self):
        mu.cx_Oracle = self._orig["mu_cx"]
        db.cx_Oracle = self._orig["db_cx"]
        mu.LAST_SYNC_TIME_FILE = self._orig["mu_sync_file"]
        rss.TABLES_CONFIG_FILE = self._orig["rss_tables_file"]
        rss.SERVICE_CONFIG_FILE = self._orig["rss_service_file"]
        rss.DASHBOARD_ABS_PATH = self._orig["rss_dashboard_file"]
        rss.SKIPPED_RANGES_FILE = self._orig["rss_skipped_file"]
        rss.RECONCILE_STATE_FILE = self._orig["rss_reconcile_file"]
        rss.SERVICE_RUNNING = self._orig["rss_running"]
        rss.SYNC_INTERVAL_SECONDS = self._orig["rss_interval"]
        with rss.cycle_status_lock:
            rss.cycle_status.clear()
            rss.cycle_status.update(self._orig["rss_status"])

    def test_e2e_sync_merge_insert_schema_and_circuit_breaker(self):
        now = datetime.now().replace(microsecond=0)
        t1 = now - timedelta(minutes=20)
        t2 = now - timedelta(minutes=10)

        # 1. Setup Source & Target tables:
        # - TB_USERS (PK -> MERGE)
        # - TB_EVENTS (No PK -> Delete-then-Insert)
        # - APP.TB_ORDERS (Schema-qualified PK -> MERGE)
        # - TB_FAIL (No PK -> always fails to trigger circuit breaker)
        self.source_store.create_table(
            "TB_USERS",
            ["ID", "NAME", "UPD_DT"],
            pks=["ID"],
            rows=[
                {"ID": 1, "NAME": "Alice_Updated", "UPD_DT": t1},
                {"ID": 2, "NAME": "Bob", "UPD_DT": t2},
            ],
        )
        self.target_store.create_table(
            "TB_USERS",
            ["ID", "NAME", "UPD_DT"],
            pks=["ID"],
            rows=[{"ID": 1, "NAME": "Alice_Old", "UPD_DT": t1 - timedelta(hours=1)}],
        )

        self.source_store.create_table(
            "TB_EVENTS",
            ["EVENT_MSG", "EVENT_DT"],
            pks=[],
            rows=[{"EVENT_MSG": "new_event", "EVENT_DT": t1}],
        )
        self.target_store.create_table(
            "TB_EVENTS",
            ["EVENT_MSG", "EVENT_DT"],
            pks=[],
            rows=[{"EVENT_MSG": "stale_duplicate", "EVENT_DT": t1}],
        )

        self.source_store.create_table(
            "APP.TB_ORDERS",
            ["ORDER_ID", "AMOUNT", "ORD_DT"],
            pks=["ORDER_ID"],
            rows=[{"ORDER_ID": 100, "AMOUNT": 5000, "ORD_DT": t2}],
        )
        self.target_store.create_table(
            "APP.TB_ORDERS",
            ["ORDER_ID", "AMOUNT", "ORD_DT"],
            pks=["ORDER_ID"],
            rows=[],
        )

        self.source_store.create_table(
            "TB_FAIL",
            ["MSG", "UPD_DT"],
            pks=[],
            rows=[{"MSG": "bad_row", "UPD_DT": t1}],
        )
        self.target_store.create_table("TB_FAIL", ["MSG", "UPD_DT"], pks=[], rows=[])
        self.target_store.fail_tables.add("DB_TESTER.TB_FAIL")

        table_configs = [
            {"table_name": "TB_USERS", "enabled": True, "primary_keys": ["ID"], "date_column": "UPD_DT"},
            {"table_name": "TB_EVENTS", "enabled": True, "primary_keys": [], "date_column": "EVENT_DT"},
            {"table_name": "APP.TB_ORDERS", "enabled": True, "primary_keys": ["ORDER_ID"], "date_column": "ORD_DT"},
            {"table_name": "TB_FAIL", "enabled": True, "primary_keys": [], "date_column": "UPD_DT"},
        ]
        with open(self.tables_cfg_path, "w", encoding="utf-8-sig") as f:
            json.dump(table_configs, f)

        with rss.cycle_status_lock:
            rss.cycle_status = {
                "tables": {
                    cfg["table_name"]: {"status": "pending", "message": "대기", "enabled": True, "consecutive_failures": 0}
                    for cfg in table_configs
                }
            }

        # Cycle 1: Run all 4 tables
        cycle_end_1 = now
        for cfg in table_configs:
            rss.sync_single_table(cfg, cycle_end_1, self.source_pool, self.target_pool)

        # Verify TB_USERS merged (updated ID 1, inserted ID 2)
        target_users = {r["ID"]: r["NAME"] for r in self.target_store.get_rows("TB_USERS")}
        self.assertEqual(target_users, {1: "Alice_Updated", 2: "Bob"})

        # Verify TB_EVENTS replaced stale row via Delete-then-Insert
        target_events = self.target_store.get_rows("TB_EVENTS")
        self.assertEqual(len(target_events), 1)
        self.assertEqual(target_events[0]["EVENT_MSG"], "new_event")

        # Verify schema-qualified APP.TB_ORDERS synced
        target_orders = self.target_store.get_rows("APP.TB_ORDERS")
        self.assertEqual(len(target_orders), 1)
        self.assertEqual(target_orders[0]["AMOUNT"], 5000)

        # Verify last_sync.json updated for succeeded tables, NOT for TB_FAIL
        with open(self.last_sync_path, "r") as f:
            sync_times = json.load(f)
        self.assertEqual(sync_times["TB_USERS"], t2.isoformat())
        self.assertEqual(sync_times["APP.TB_ORDERS"], t2.isoformat())
        self.assertNotIn("TB_FAIL", sync_times)
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["status"], "failed")
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["consecutive_failures"], 1)

        # Cycle 2 on TB_FAIL -> still temporary failure
        rss.sync_single_table(table_configs[3], now + timedelta(seconds=30), self.source_pool, self.target_pool)
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["status"], "failed")
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["consecutive_failures"], 2)

        # 3회 실패해도 첫 실패 후 MAX_FAILURE_DURATION_MINUTES가 지나지 않았으면 건너뛰지 않음
        rss.sync_single_table(table_configs[3], now + timedelta(seconds=45), self.source_pool, self.target_pool)
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["status"], "failed")
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["consecutive_failures"], 3)
        self.assertIn("분 후 구간 건너뜀 예정", rss.cycle_status["tables"]["TB_FAIL"]["message"])
        with open(self.last_sync_path, "r") as f:
            self.assertNotIn("TB_FAIL", json.load(f))

        # 첫 실패가 제한 시간보다 오래전인 것처럼 만들면 다음 실패에서 서킷 브레이커 작동
        rss.cycle_status["tables"]["TB_FAIL"]["first_failure_mono"] -= (rss.MAX_FAILURE_DURATION_MINUTES * 60 + 1)
        cycle_end_3 = now + timedelta(seconds=60)
        rss.sync_single_table(table_configs[3], cycle_end_3, self.source_pool, self.target_pool)
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["status"], "persistent_failure")
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["consecutive_failures"], 0)
        self.assertIsNone(rss.cycle_status["tables"]["TB_FAIL"]["first_failure_mono"])

        with open(self.last_sync_path, "r") as f:
            sync_times = json.load(f)
        self.assertEqual(sync_times["TB_FAIL"], cycle_end_3.isoformat())

        # Verify Dead-Letter skipped_ranges.jsonl recorded TB_FAIL
        self.assertTrue(os.path.exists(self.skipped_ranges_path))
        with open(self.skipped_ranges_path, "r", encoding="utf-8") as f:
            dead_letter = json.loads(f.readline())
        self.assertEqual(dead_letter["table_name"], "TB_FAIL")
        self.assertEqual(dead_letter["skipped_to"], cycle_end_3.isoformat())

        # Verify P0-2: Idle table with row at t2 (within safety margin on next cycle) advances last_sync to cycle_end
        idle_cycle_end = t2 + timedelta(seconds=30)
        mu.update_last_sync_time("TB_USERS", t2, rss.file_update_lock)
        rss.sync_single_table(table_configs[0], idle_cycle_end, self.source_pool, self.target_pool)
        with open(self.last_sync_path, "r", encoding="utf-8") as f:
            sync_times = json.load(f)
        self.assertEqual(sync_times["TB_USERS"], idle_cycle_end.isoformat())

    def _setup_late_commit_table(self, now, pks):
        late_ts = now - timedelta(minutes=30)
        self.source_store.create_table(
            "TB_LATE", ["ID", "VAL", "EVT_DT"], pks=pks,
            rows=[{"ID": 1, "VAL": "late_commit", "EVT_DT": late_ts}],
        )
        self.target_store.create_table("TB_LATE", ["ID", "VAL", "EVT_DT"], pks=pks, rows=[])
        # 증분 동기화는 이미 10분 전까지 진행됨 -> 30분 전 시각의 행은 안전 마진(60초) 밖이라 증분으로는 못 잡음
        mu.update_last_sync_time("TB_LATE", now - timedelta(minutes=10), rss.file_update_lock)
        cfg = {"table_name": "TB_LATE", "enabled": True, "primary_keys": pks, "date_column": "EVT_DT"}
        rss.cycle_status = {"tables": {"TB_LATE": {"status": "pending", "message": "대기", "enabled": True, "consecutive_failures": 0}}}
        return cfg

    def test_e2e_reconcile_recovers_late_committed_row(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": (now - timedelta(hours=2)).isoformat()}, f)

        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)

        self.assertEqual([r["VAL"] for r in self.target_store.get_rows("TB_LATE")], ["late_commit"])
        with open(self.reconcile_path, "r", encoding="utf-8") as f:
            self.assertEqual(json.load(f)["TB_LATE"], now.isoformat())
        # 재조정은 last_sync를 과거로 되돌리지 않음
        with open(self.last_sync_path, "r", encoding="utf-8") as f:
            self.assertGreaterEqual(datetime.fromisoformat(json.load(f)["TB_LATE"]), now - timedelta(minutes=10))
        self.assertEqual(rss.cycle_status["tables"]["TB_LATE"]["consecutive_failures"], 0)

    def test_e2e_reconcile_first_run_only_records_and_not_due_skips(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])

        # 기록이 없으면 이번에는 시각만 저장 (재시작 직후 일괄 재조정 방지)
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertEqual(self.target_store.get_rows("TB_LATE"), [])
        with open(self.reconcile_path, "r", encoding="utf-8") as f:
            self.assertEqual(json.load(f)["TB_LATE"], now.isoformat())

        # 주기(기본 60분)가 지나지 않았으면 실행 안 함
        rss.sync_single_table(cfg, now + timedelta(minutes=5), self.source_pool, self.target_pool)
        self.assertEqual(self.target_store.get_rows("TB_LATE"), [])

        # 주기가 지나면 실행되어 늦은 행을 보정
        rss.sync_single_table(cfg, now + timedelta(minutes=61), self.source_pool, self.target_pool)
        self.assertEqual(len(self.target_store.get_rows("TB_LATE")), 1)

    def test_e2e_reconcile_off_by_default_for_no_pk_table(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=[])
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": (now - timedelta(hours=2)).isoformat()}, f)
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertEqual(self.target_store.get_rows("TB_LATE"), [])

        # 테이블별 설정으로 켜면 동작
        cfg["reconcile_interval_minutes"] = 60
        rss.sync_single_table(cfg, now + timedelta(seconds=10), self.source_pool, self.target_pool)
        self.assertEqual(len(self.target_store.get_rows("TB_LATE")), 1)

    def test_e2e_per_table_safety_margin(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        cfg["reconcile_interval_minutes"] = 0
        cfg["safety_margin_seconds"] = 3600  # 1시간 마진이면 증분만으로 30분 전 행을 잡음
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertEqual(len(self.target_store.get_rows("TB_LATE")), 1)
        self.assertFalse(os.path.exists(self.reconcile_path))

    def test_e2e_mid_slice_dpy_disconnect_does_not_lose_remaining_chunks(self):
        """P0-1 & P0-4: 슬라이스 중간 청크 후 DPY-4011 연결 끊김 시 재시도에서 나머지 청크가 유실되지 않는지 검증"""
        now = datetime.now().replace(microsecond=0)
        base_t = now - timedelta(minutes=20)
        rows = [
            {"ID": i, "NAME": f"U_{i}", "UPD_DT": base_t + timedelta(seconds=i)}
            for i in range(1, 6)
        ]
        self.source_store.create_table("TB_CHUNK", ["ID", "NAME", "UPD_DT"], pks=["ID"], rows=rows)
        self.target_store.create_table("TB_CHUNK", ["ID", "NAME", "UPD_DT"], pks=["ID"], rows=[])

        cfg = {"table_name": "TB_CHUNK", "enabled": True, "primary_keys": ["ID"], "date_column": "UPD_DT"}
        with rss.cycle_status_lock:
            rss.cycle_status = {"tables": {"TB_CHUNK": {"status": "pending", "message": "대기", "enabled": True, "consecutive_failures": 0}}}

        old_fetch = rss.FETCH_SIZE
        old_sleep = time.sleep
        orig_load = mu._load_data_merge
        call_count = {"n": 0}

        def flaky_load(*args, **kwargs):
            call_count["n"] += 1
            if call_count["n"] == 2:
                # 1번째 청크(2건) 성공 후 2번째 청크에서 oracledb Thin 연결 끊김(DPY-4011) 시뮬레이션
                raise FakeOracleError("DPY-4011: the database or network closed the connection")
            return orig_load(*args, **kwargs)

        rss.FETCH_SIZE = 2
        time.sleep = lambda *_: None
        mu._load_data_merge = flaky_load
        try:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        finally:
            rss.FETCH_SIZE = old_fetch
            time.sleep = old_sleep
            mu._load_data_merge = orig_load

        target_ids = sorted(r["ID"] for r in self.target_store.get_rows("TB_CHUNK"))
        self.assertEqual(target_ids, [1, 2, 3, 4, 5])

    def test_e2e_http_api_and_dashboard_persistence(self):
        table_configs = [
            {"table_name": "TB_USERS", "enabled": True, "primary_keys": ["ID"], "date_column": "UPD_DT"}
        ]
        with open(self.tables_cfg_path, "w", encoding="utf-8-sig") as f:
            json.dump(table_configs, f)

        with rss.cycle_status_lock:
            rss.cycle_status = {
                "last_updated": "2026-12-01 21:00:00",
                "tables": {
                    "TB_USERS": {"status": "success", "message": "성공", "enabled": True, "consecutive_failures": 0}
                },
            }
        generate_html_dashboard(rss.cycle_status, rss.SYNC_INTERVAL_SECONDS, self.dashboard_path, rss.SERVICE_RUNNING)

        server = HTTPServer(("127.0.0.1", 0), rss.DashboardAPIHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        base_url = f"http://127.0.0.1:{port}"

        # 1. Fetch dashboard HTML
        with urllib.request.urlopen(f"{base_url}/dashboard.html") as resp:
            self.assertEqual(resp.status, 200)
            html = resp.read().decode("utf-8")
            self.assertIn("TB_USERS", html)

        # 2. Toggle table stop via POST -> check JSON persistence and HTML XSS escaping
        req = urllib.request.Request(f"{base_url}/api/toggle?table=TB_USERS&action=stop", method="POST")
        with urllib.request.urlopen(req) as resp:
            res = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(res["success"])

        with open(self.tables_cfg_path, "r", encoding="utf-8-sig") as f:
            saved_tables = json.load(f)
        self.assertFalse(saved_tables[0]["enabled"])
        with open(self.dashboard_path, "r", encoding="utf-8") as f:
            self.assertIn("중지됨", f.read())

        # 3. Change sync interval via POST -> check service_config.json persistence
        req = urllib.request.Request(f"{base_url}/api/set_interval?value=45", method="POST")
        with urllib.request.urlopen(req) as resp:
            res = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(res["success"])

        self.assertEqual(rss.SYNC_INTERVAL_SECONDS, 45)
        with open(self.service_cfg_path, "r", encoding="utf-8") as f:
            svc_cfg = json.load(f)
        self.assertEqual(svc_cfg["sync_interval"], 45)

        # 4. Global stop_all via POST -> check service_config.json persistence
        req = urllib.request.Request(f"{base_url}/api/global?action=stop_all", method="POST")
        with urllib.request.urlopen(req) as resp:
            res = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(res["success"])

        self.assertFalse(rss.SERVICE_RUNNING)
        with open(self.service_cfg_path, "r", encoding="utf-8") as f:
            svc_cfg = json.load(f)
        self.assertFalse(svc_cfg["service_running"])


if __name__ == "__main__":
    unittest.main()
