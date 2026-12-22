import concurrent.futures
import copy
import json
import logging
import os
import re
import tempfile
import threading
import time
import unittest
import urllib.request
import zlib
from datetime import datetime, timedelta
from http.server import HTTPServer
from unittest import mock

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
            "mu_lock_dir": getattr(mu, "TABLE_LOCK_DIR", None),
        }
        mu.TABLE_LOCK_DIR = os.path.join(self.temp_dir.name, "logs", "locks")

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
        if self._orig["mu_lock_dir"] is None:
            del mu.TABLE_LOCK_DIR
        else:
            mu.TABLE_LOCK_DIR = self._orig["mu_lock_dir"]
        with rss.cycle_status_lock:
            rss.cycle_status.clear()
            rss.cycle_status.update(self._orig["rss_status"])
            rss._reconcile_in_flight.clear()
        rss.RECONCILE_EXECUTOR = None
        rss.shutdown_event.clear()
        rss.wakeup_event.clear()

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
        # 테이블명 crc32 기반 오프셋만큼 과거로 당겨 저장해 테이블별 재조정 시점을 분산
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertEqual(self.target_store.get_rows("TB_LATE"), [])
        offset_min = zlib.crc32(b"TB_LATE") % rss.DEFAULT_RECONCILE_INTERVAL_MINUTES
        with open(self.reconcile_path, "r", encoding="utf-8") as f:
            self.assertEqual(json.load(f)["TB_LATE"], (now - timedelta(minutes=offset_min)).isoformat())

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

    def test_reconcile_first_record_is_staggered_per_table(self):
        now = datetime(2026, 12, 19, 12, 0, 0)
        names = [f"TB_SENSOR_{i:03d}" for i in range(1, 51)]
        for name in names:
            rss.reconcile_table({"table_name": name, "primary_keys": ["ID"], "date_column": "D"}, now)
        with open(self.reconcile_path, "r", encoding="utf-8") as f:
            saved = json.load(f)
        offsets = {now - datetime.fromisoformat(saved[n]) for n in names}
        # 50개 테이블이 한 시점에 몰리지 않고 여러 시점으로 분산되며, 모두 [0, 60분) 범위
        self.assertGreater(len(offsets), 20)
        self.assertTrue(all(timedelta(0) <= o < timedelta(minutes=60) for o in offsets))

    def test_cfg_number_handles_null_zero_and_invalid(self):
        cfg = {"table_name": "T", "a": None, "b": 0, "c": -5, "d": "abc", "e": float("nan"), "f": True, "g": "120"}
        self.assertEqual(rss._cfg_number(cfg, "a", 60), 60)
        self.assertEqual(rss._cfg_number(cfg, "b", 60), 0)
        self.assertEqual(rss._cfg_number(cfg, "c", 60), 60)
        self.assertEqual(rss._cfg_number(cfg, "d", 60), 60)
        self.assertEqual(rss._cfg_number(cfg, "e", 60), 60)
        self.assertEqual(rss._cfg_number(cfg, "f", 60), 60)
        self.assertEqual(rss._cfg_number(cfg, "g", 60), 120)
        self.assertEqual(rss._cfg_number(cfg, "missing", 60), 60)
        # null 설정은 기본값(PK 테이블: 켜짐), 0은 꺼짐
        self.assertEqual(rss._get_reconcile_settings({"primary_keys": ["ID"], "reconcile_interval_minutes": None})[0],
                         rss.DEFAULT_RECONCILE_INTERVAL_MINUTES)
        self.assertEqual(rss._get_reconcile_settings({"primary_keys": ["ID"], "reconcile_interval_minutes": 0})[0], 0)

    def test_e2e_null_safety_margin_uses_default(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        cfg["safety_margin_seconds"] = None
        cfg["reconcile_interval_minutes"] = 0
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertIn(rss.cycle_status["tables"]["TB_LATE"]["status"], ("success", "no_data"))

    def test_e2e_reconciling_status_shown_then_restored(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": (now - timedelta(hours=2)).isoformat()}, f)
        seen = {}
        orig_migrate = rss.migrate

        def spy_migrate(**kwargs):
            with rss.cycle_status_lock:
                seen.setdefault("statuses", []).append(rss.cycle_status["tables"]["TB_LATE"]["status"])
            return orig_migrate(**kwargs)

        rss.migrate = spy_migrate
        try:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        finally:
            rss.migrate = orig_migrate
        # 첫 호출은 증분(in_progress), 두 번째 호출은 재조정(reconciling)
        self.assertEqual(seen["statuses"], ["in_progress", "reconciling"])
        info = rss.cycle_status["tables"]["TB_LATE"]
        self.assertIn(info["status"], ("success", "no_data"))
        self.assertIn("재조정 1건 확인", info["message"])
        self.assertEqual(info["last_reconcile"], now.strftime("%Y-%m-%d %H:%M:%S"))
        self.assertEqual(info["last_reconcile_result"], "1건 확인")
        self.assertEqual(rss._reconcile_in_flight, set())

    def test_e2e_pause_during_reconcile_is_not_overwritten(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": (now - timedelta(hours=2)).isoformat()}, f)
        orig_reconcile = rss.reconcile_table

        def fake_reconcile(table_config, sync_start_time, source_pool=None, target_pool=None, on_start=None, **_kw):
            on_start(sync_start_time - timedelta(hours=3), sync_start_time)
            with rss.cycle_status_lock:  # 재조정 도중 사용자가 [중지] 누름
                rss.cycle_status["tables"]["TB_LATE"].update({"status": "paused", "enabled": False})
            return {"processed": 0, "errors": 0, "max_ts": sync_start_time}

        rss.reconcile_table = fake_reconcile
        try:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        finally:
            rss.reconcile_table = orig_reconcile
        self.assertEqual(rss.cycle_status["tables"]["TB_LATE"]["status"], "paused")

    def test_reconcile_drops_broken_connection(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": (now - timedelta(hours=2)).isoformat()}, f)
        calls = {"drop": 0, "release": 0}
        pool = self.source_pool
        pool.drop = lambda c: calls.__setitem__("drop", calls["drop"] + 1)
        pool.release = lambda c: calls.__setitem__("release", calls["release"] + 1)
        orig_migrate = rss.migrate

        def broken_migrate(**kwargs):
            raise FakeOracleError("DPY-4011: the database or network closed the connection")

        rss.migrate = broken_migrate
        try:
            self.assertIsNone(rss.reconcile_table(cfg, now, pool, pool))
        finally:
            rss.migrate = orig_migrate
        self.assertEqual(calls, {"drop": 2, "release": 0})

    def _gate_reconcile_migrate(self, now, gate, started=None):
        """재조정 호출(1시간보다 이전부터 읽는 migrate)만 gate가 열릴 때까지 멈추게 합니다."""
        orig_migrate = rss.migrate

        def gated(**kw):
            if kw["start_date"] < now - timedelta(hours=1):
                if started is not None:
                    started.set()
                gate.wait(5)
            return orig_migrate(**kw)

        return orig_migrate, gated

    def test_e2e_background_reconcile_does_not_block_worker(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": (now - timedelta(hours=2)).isoformat()}, f)
        gate, started = threading.Event(), threading.Event()
        orig_migrate, rss.migrate = self._gate_reconcile_migrate(now, gate, started)
        rss.RECONCILE_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            t0 = time.monotonic()
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
            # 증분 워커는 재조정을 기다리지 않고 바로 끝남
            self.assertLess(time.monotonic() - t0, 2)
            self.assertTrue(started.wait(2))
            self.assertIn("TB_LATE", rss._reconcile_in_flight)
            self.assertEqual(rss.cycle_status["tables"]["TB_LATE"]["status"], "reconciling")
            self.assertIn("재조정 중", rss.cycle_status["tables"]["TB_LATE"]["message"])
            gate.set()
            rss.RECONCILE_EXECUTOR.shutdown(wait=True)
        finally:
            gate.set()
            rss.migrate = orig_migrate
            rss.RECONCILE_EXECUTOR = None
        info = rss.cycle_status["tables"]["TB_LATE"]
        self.assertEqual(rss._reconcile_in_flight, set())
        self.assertIn(info["status"], ("success", "no_data"))
        self.assertEqual(info["last_reconcile_result"], "1건 확인")
        self.assertEqual(len(self.target_store.get_rows("TB_LATE")), 1)

    def test_e2e_queued_reconcile_skipped_when_paused(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        old_rec = (now - timedelta(hours=2)).isoformat()
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": old_rec}, f)
        blocker = threading.Event()
        rss.RECONCILE_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            rss.RECONCILE_EXECUTOR.submit(blocker.wait, 5)  # 실행기를 점유해 재조정을 대기열에 묶어 둠
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
            self.assertEqual(rss.cycle_status["tables"]["TB_LATE"]["message"], "재조정 준비 중")
            with rss.cycle_status_lock:  # 대기 중 사용자가 [중지]
                rss.cycle_status["tables"]["TB_LATE"].update({"status": "paused", "enabled": False})
            blocker.set()
            rss.RECONCILE_EXECUTOR.shutdown(wait=True)
        finally:
            blocker.set()
            rss.RECONCILE_EXECUTOR = None
        self.assertEqual(rss.cycle_status["tables"]["TB_LATE"]["status"], "paused")
        self.assertEqual(rss._reconcile_in_flight, set())
        self.assertEqual(self.target_store.get_rows("TB_LATE"), [])  # 재조정 실행 안 됨
        with open(self.reconcile_path, "r", encoding="utf-8") as f:
            self.assertEqual(json.load(f)["TB_LATE"], old_rec)  # 시각 미기록 -> 재개 후 다시 실행

    def test_main_loop_keeps_cycling_other_tables_during_reconcile(self):
        now = datetime.now().replace(microsecond=0)
        tables = ("TB_A", "TB_B")
        for t in tables:
            for st in (self.source_store, self.target_store):
                st.create_table(t, ["ID", "D"], pks=["ID"], rows=[{"ID": 1, "D": now - timedelta(minutes=5)}])
            mu.update_last_sync_time(t, now - timedelta(minutes=1), rss.file_update_lock)
        with open(self.reconcile_path, "w", encoding="utf-8") as f:  # TB_A만 재조정 시점 도래
            json.dump({"TB_A": (now - timedelta(hours=2)).isoformat(), "TB_B": now.isoformat()}, f)
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": t, "enabled": True, "primary_keys": ["ID"], "date_column": "D"} for t in tables], f)

        class DummyServer:
            def serve_forever(self): pass
            def shutdown(self): pass
            def server_close(self): pass

        pools = iter([self.source_pool, self.target_pool])
        calls = {t: 0 for t in tables}
        gate, started = threading.Event(), threading.Event()
        saved = {k: getattr(rss, k) for k in ("migrate", "sync_single_table", "get_session_pool", "get_db_current_time", "start_api_server")}
        orig_sync = rss.sync_single_table

        def counting_sync(cfg, *a):
            calls[cfg["table_name"]] += 1
            return orig_sync(cfg, *a)

        _, rss.migrate = self._gate_reconcile_migrate(now, gate, started)
        rss.sync_single_table = counting_sync
        rss.get_session_pool = lambda *a, **k: next(pools)
        rss.get_db_current_time = lambda *a, **k: now
        rss.start_api_server = lambda port=8081: DummyServer()
        rss.SYNC_INTERVAL_SECONDS = 0
        loop = threading.Thread(target=rss.main_service_loop, daemon=True)
        try:
            loop.start()
            self.assertTrue(started.wait(3))
            deadline = time.monotonic() + 3
            while calls["TB_B"] < 5 and time.monotonic() < deadline:
                time.sleep(0.01)
            # TB_A 재조정이 멈춰 있는 동안에도 TB_B 증분은 계속 사이클을 돌고, TB_A 증분은 겹쳐 제출되지 않음
            self.assertGreaterEqual(calls["TB_B"], 5)
            self.assertEqual(calls["TB_A"], 1)
            self.assertEqual(rss.cycle_status["tables"]["TB_A"]["status"], "reconciling")
            gate.set()
            deadline = time.monotonic() + 3
            while "TB_A" in rss._reconcile_in_flight and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertNotIn("TB_A", rss._reconcile_in_flight)
        finally:
            gate.set()
            rss.shutdown_event.set()
            rss.wakeup_event.set()
            loop.join(5)
            for k, v in saved.items():
                setattr(rss, k, v)
        self.assertFalse(loop.is_alive())
        self.assertIsNone(rss.RECONCILE_EXECUTOR)

    def test_main_loop_waiting_table_keeps_incremental_sync(self):
        """재조정 일꾼이 바쁠 때 차례를 기다리는 테이블도 평소 동기화를 계속해야 함 (대기열 없음)."""
        now = datetime.now().replace(microsecond=0)
        tables = ("TB_A", "TB_B", "TB_C")
        for t in tables:
            for st in (self.source_store, self.target_store):
                st.create_table(t, ["ID", "D"], pks=["ID"], rows=[{"ID": 1, "D": now - timedelta(minutes=5)}])
            mu.update_last_sync_time(t, now - timedelta(minutes=1), rss.file_update_lock)
        old = (now - timedelta(hours=2)).isoformat()
        with open(self.reconcile_path, "w", encoding="utf-8") as f:  # TB_A, TB_B 둘 다 재조정 시점
            json.dump({"TB_A": old, "TB_B": old, "TB_C": now.isoformat()}, f)
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": t, "enabled": True, "primary_keys": ["ID"], "date_column": "D"} for t in tables], f)

        class DummyServer:
            def serve_forever(self): pass
            def shutdown(self): pass
            def server_close(self): pass

        pools = iter([self.source_pool, self.target_pool])
        calls = {t: 0 for t in tables}
        gate, first_started = threading.Event(), threading.Event()
        running_rec = []
        saved = {k: getattr(rss, k) for k in ("migrate", "sync_single_table", "get_session_pool", "get_db_current_time", "start_api_server")}
        orig_sync, orig_migrate = rss.sync_single_table, rss.migrate

        def counting_sync(cfg, *a):
            calls[cfg["table_name"]] += 1
            return orig_sync(cfg, *a)

        def gated(**kw):
            if kw["start_date"] < now - timedelta(hours=1):
                running_rec.append(kw["table_name"])
                if len(running_rec) == 1:  # 첫 재조정만 오래 걸리게
                    first_started.set()
                    gate.wait(5)
            return orig_migrate(**kw)

        rss.migrate, rss.sync_single_table = gated, counting_sync
        rss.get_session_pool = lambda *a, **k: next(pools)
        rss.get_db_current_time = lambda *a, **k: now
        rss.start_api_server = lambda port=8081: DummyServer()
        rss.SYNC_INTERVAL_SECONDS = 0
        loop = threading.Thread(target=rss.main_service_loop, daemon=True)
        try:
            loop.start()
            self.assertTrue(first_started.wait(3))
            busy, waiting = running_rec[0], ({"TB_A", "TB_B"} - {running_rec[0]}).pop()
            deadline = time.monotonic() + 3
            while calls[waiting] < 5 and time.monotonic() < deadline:
                time.sleep(0.01)
            # 재조정 중인 테이블만 쉬고, 차례를 기다리는 테이블은 평소 동기화를 계속함
            self.assertGreaterEqual(calls[waiting], 5)
            self.assertEqual(calls[busy], 1)
            with rss.cycle_status_lock:
                self.assertEqual(rss._reconcile_in_flight, {busy})
                self.assertNotEqual(rss.cycle_status["tables"][waiting]["status"], "reconciling")
            gate.set()
            # 일꾼이 비면 기다리던 테이블도 다음 회차에 재조정됨
            deadline = time.monotonic() + 3
            while "last_reconcile_result" not in rss.cycle_status["tables"][waiting] and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(rss.cycle_status["tables"][waiting].get("last_reconcile_result"), "1건 확인")
        finally:
            gate.set()
            rss.shutdown_event.set()
            rss.wakeup_event.set()
            loop.join(5)
            for k, v in saved.items():
                setattr(rss, k, v)
        self.assertFalse(loop.is_alive())
        self.assertEqual(rss._reconcile_in_flight, set())

    def test_e2e_reconcile_interrupted_by_shutdown_message(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": (now - timedelta(hours=2)).isoformat()}, f)
        orig_reconcile = rss.reconcile_table

        def interrupted(*a, **kw):  # 재조정 직전에 서비스 종료 신호가 들어와 바로 None 반환
            rss.shutdown_event.set()
            return None

        rss.reconcile_table = interrupted
        try:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        finally:
            rss.reconcile_table = orig_reconcile
        info = rss.cycle_status["tables"]["TB_LATE"]
        self.assertIn("재조정 중단(서비스 종료)", info["message"])
        self.assertNotIn("재조정 실패", info["message"])
        self.assertNotIn("last_reconcile", info)

    def test_db_time_without_fallback_returns_none_on_failure(self):
        class BrokenPool:
            def acquire(self):
                raise FakeOracleError("DPY-6005: cannot connect")

        self.assertIsNone(db.get_db_current_time(BrokenPool(), fallback=False))
        self.assertIsNone(db.get_db_current_time(None, fallback=False))
        self.assertIsInstance(db.get_db_current_time(BrokenPool()), datetime)  # 기본값은 예전처럼 로컬 시각

    def test_main_loop_skips_cycle_when_db_time_unavailable(self):
        """DB 시각을 못 읽으면 로컬 시각(시간대가 다를 수 있음)으로 대체하지 않고 회차를 건너뛰어야 함."""
        now = datetime.now().replace(microsecond=0) - timedelta(hours=9)  # DB가 이 컴퓨터보다 9시간 늦은 상황
        self.source_store.create_table("TB_A", ["ID", "D"], pks=["ID"], rows=[])
        self.target_store.create_table("TB_A", ["ID", "D"], pks=["ID"], rows=[])
        mu.update_last_sync_time("TB_A", now - timedelta(minutes=1), rss.file_update_lock)
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": "TB_A", "enabled": True, "primary_keys": ["ID"], "date_column": "D",
                        "reconcile_interval_minutes": 0}], f)

        class DummyServer:
            def serve_forever(self): pass
            def shutdown(self): pass
            def server_close(self): pass

        pools = iter([self.source_pool, self.target_pool])
        db_ok = threading.Event()
        time_calls, sync_times = [], []
        saved = {k: getattr(rss, k) for k in ("sync_single_table", "get_session_pool", "get_db_current_time", "start_api_server")}
        orig_sync = rss.sync_single_table

        def fake_db_time(*a, **k):
            fallback = k.get("fallback", True)
            time_calls.append(fallback)
            if db_ok.is_set():
                return now
            return datetime.now() if fallback else None  # 실패 시 예전 동작은 로컬 시각 대체

        def recording_sync(cfg, start, *a):
            sync_times.append(start)
            return orig_sync(cfg, start, *a)

        rss.get_db_current_time, rss.sync_single_table = fake_db_time, recording_sync
        rss.get_session_pool = lambda *a, **k: next(pools)
        rss.start_api_server = lambda port=8081: DummyServer()
        rss.SYNC_INTERVAL_SECONDS = 0
        loop = threading.Thread(target=rss.main_service_loop, daemon=True)
        try:
            loop.start()
            deadline = time.monotonic() + 2
            while len(time_calls) < 5 and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertGreaterEqual(len(time_calls), 5)
            self.assertEqual(sync_times, [])  # DB 시각을 못 읽는 동안은 동기화하지 않음
            db_ok.set()
            deadline = time.monotonic() + 2
            while not sync_times and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(sync_times[0], now)  # 회복 후 첫 회차는 DB 시각 기준
        finally:
            db_ok.set()
            rss.shutdown_event.set()
            rss.wakeup_event.set()
            loop.join(5)
            for k, v in saved.items():
                setattr(rss, k, v)
        self.assertFalse(loop.is_alive())
        self.assertNotIn(True, time_calls)  # 로컬 시각 대체를 허용하는 호출이 한 번도 없음
        self.assertLessEqual(mu.get_last_sync_time("TB_A", rss.file_update_lock), now)  # 저장 지점이 DB 시각을 넘지 않음

    def test_e2e_future_checkpoint_is_recovered(self):
        now = datetime.now().replace(microsecond=0)
        self.source_store.create_table("TB_Q", ["ID", "D"], pks=["ID"], rows=[{"ID": 1, "D": now - timedelta(minutes=10)}])
        self.target_store.create_table("TB_Q", ["ID", "D"], pks=["ID"], rows=[])
        mu.update_last_sync_time("TB_Q", now + timedelta(hours=9), rss.file_update_lock)  # 시각 대체 사고로 미래가 된 저장 지점
        cfg = {"table_name": "TB_Q", "enabled": True, "primary_keys": ["ID"], "date_column": "D", "reconcile_interval_minutes": 0}
        rss.cycle_status = {"tables": {"TB_Q": {"status": "pending", "message": "대기", "enabled": True, "consecutive_failures": 0}}}
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertEqual([r["ID"] for r in self.target_store.get_rows("TB_Q")], [1])
        self.assertLessEqual(mu.get_last_sync_time("TB_Q", rss.file_update_lock), now)

    def test_reconcile_due_when_saved_time_is_in_future(self):
        now = datetime.now().replace(microsecond=0)
        cfg = {"table_name": "TB_R", "primary_keys": ["ID"], "date_column": "D"}  # 기본 주기 60분, 조회 3시간
        cases = (
            (now + timedelta(hours=9), True),     # 허용 범위(5분)를 넘는 미래 -> 잘못된 값, 지금 재조정
            (now + timedelta(minutes=2), False),  # 작은 시계 오차는 허용
            (now - timedelta(minutes=10), False),
            (now - timedelta(minutes=61), True),
        )
        for saved_time, expected in cases:
            with open(self.reconcile_path, "w", encoding="utf-8") as f:
                json.dump({"TB_R": saved_time.isoformat()}, f)
            due, rec_start = rss._reconcile_due(cfg, now)
            self.assertEqual(due, expected, saved_time)
            if due:
                self.assertEqual(rec_start, now - timedelta(hours=3))

    def _setup_log_table(self, now, rows):
        self.source_store.create_table("TB_LOGCHK", ["ID", "D"], pks=["ID"], rows=rows)
        self.target_store.create_table("TB_LOGCHK", ["ID", "D"], pks=["ID"], rows=list(rows))
        mu.update_last_sync_time("TB_LOGCHK", now - timedelta(minutes=1), rss.file_update_lock)
        rss.cycle_status = {"tables": {"TB_LOGCHK": {"status": "pending", "message": "대기", "enabled": True, "consecutive_failures": 0}}}
        return {"table_name": "TB_LOGCHK", "enabled": True, "primary_keys": ["ID"], "date_column": "D", "reconcile_interval_minutes": 0}

    def test_quiet_table_cycle_writes_no_info_log(self):
        """변경 없는 테이블의 한 회차는 INFO 로그를 한 줄도 남기지 않아야 함 (일상 기록은 DEBUG)."""
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_log_table(now, [{"ID": 1, "D": now - timedelta(days=1)}])
        with self.assertNoLogs(level="INFO"):
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertEqual(rss.cycle_status["tables"]["TB_LOGCHK"]["status"], "no_data")

    def test_changed_table_cycle_writes_one_info_summary(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_log_table(now, [])
        self.source_store.create_table("TB_LOGCHK", ["ID", "D"], pks=["ID"], rows=[{"ID": 7, "D": now - timedelta(seconds=30)}])
        with self.assertLogs(level="DEBUG") as cm:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        info = [r.getMessage() for r in cm.records if r.levelno >= logging.INFO]
        self.assertEqual(len(info), 1, info)
        self.assertIn("[TB_LOGCHK] 동기화 완료: 1건 처리, 새 저장 지점", info[0])
        self.assertTrue(any("Processing Slice" in r.getMessage() for r in cm.records if r.levelno == logging.DEBUG))

    def test_log_level_from_environment(self):
        root = logging.getLogger()
        saved_handlers, saved_level = list(root.handlers), root.level
        saved_dir = rss.SCRIPT_DIR
        rss.SCRIPT_DIR = self.temp_dir.name  # 로그 파일은 임시 폴더에만 만듦
        try:
            for env, expected in (({"SYNC_LOG_LEVEL": "debug"}, logging.DEBUG), ({"SYNC_LOG_LEVEL": "WARNING"}, logging.WARNING),
                                  ({"SYNC_LOG_LEVEL": "nonsense"}, logging.INFO), ({}, logging.INFO)):
                with mock.patch.dict(os.environ, env, clear=False):
                    if not env:
                        os.environ.pop("SYNC_LOG_LEVEL", None)
                    rss.setup_logging()
                    self.assertEqual(root.level, expected, env)
                    for h in list(root.handlers):
                        h.close()
        finally:
            rss.SCRIPT_DIR = saved_dir
            root.handlers[:] = saved_handlers
            root.setLevel(saved_level)

    def _setup_skip_ready_table(self, now):
        """적재가 항상 실패하고, 이번 실패로 건너뛰기 조건(3회·30분)을 채우는 테이블."""
        self.source_store.create_table("TB_FAIL", ["MSG", "UPD_DT"], pks=[], rows=[{"MSG": "x", "UPD_DT": now - timedelta(seconds=30)}])
        self.target_store.create_table("TB_FAIL", ["MSG", "UPD_DT"], pks=[], rows=[])
        self.target_store.fail_tables.add("DB_TESTER.TB_FAIL")
        mu.update_last_sync_time("TB_FAIL", now - timedelta(minutes=1), rss.file_update_lock)
        rss.cycle_status = {"tables": {"TB_FAIL": {
            "status": "failed", "message": "", "enabled": True, "consecutive_failures": 2,
            "first_failure_mono": time.monotonic() - (rss.MAX_FAILURE_DURATION_MINUTES * 60 + 1)}}}
        return {"table_name": "TB_FAIL", "enabled": True, "primary_keys": [], "date_column": "UPD_DT"}

    def _dead_letters(self):
        if not os.path.exists(self.skipped_ranges_path):
            return []
        with open(self.skipped_ranges_path, encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]

    def test_skip_waits_when_dead_letter_cannot_be_written(self):
        """건너뛴 구간을 기록하지 못하면 저장 지점을 옮기지 않고(건너뛰지 않고) 다음 회차에 다시 시도해야 함."""
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_skip_ready_table(now)
        before = mu.get_last_sync_time("TB_FAIL", rss.file_update_lock)
        rss.SKIPPED_RANGES_FILE = self.temp_dir.name  # 폴더 경로라 파일로 열 수 없음 -> 기록 실패
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        info = rss.cycle_status["tables"]["TB_FAIL"]
        self.assertEqual(mu.get_last_sync_time("TB_FAIL", rss.file_update_lock), before)  # 저장 지점 그대로
        self.assertEqual(info["status"], "failed")
        self.assertIn("구간 건너뛰기 보류", info["message"])
        self.assertEqual(info["consecutive_failures"], 3)  # 실패 횟수 유지 -> 다음 회차에 바로 다시 시도

        rss.SKIPPED_RANGES_FILE = self.skipped_ranges_path  # 기록이 다시 가능해지면 그때 건너뜀
        later = now + timedelta(seconds=10)
        rss.sync_single_table(cfg, later, self.source_pool, self.target_pool)
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["status"], "persistent_failure")
        self.assertEqual(mu.get_last_sync_time("TB_FAIL", rss.file_update_lock), later)
        letters = self._dead_letters()
        self.assertEqual(len(letters), 1)
        self.assertEqual((letters[0]["table_name"], letters[0]["skipped_to"]), ("TB_FAIL", later.isoformat()))

    def test_skip_records_range_before_moving_checkpoint(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_skip_ready_table(now)
        order = []
        orig_record, orig_update = rss.record_skipped_range, rss.update_last_sync_time

        def record(*a, **k):
            order.append("record")
            return orig_record(*a, **k)

        def update(*a, **k):
            order.append("checkpoint")
            return orig_update(*a, **k)

        rss.record_skipped_range, rss.update_last_sync_time = record, update
        try:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        finally:
            rss.record_skipped_range, rss.update_last_sync_time = orig_record, orig_update
        self.assertEqual(order, ["record", "checkpoint"])
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["status"], "persistent_failure")

    def _checkpoint_save_fails(self):
        """저장 지점 파일(last_sync.json)만 저장에 실패하게 만듭니다. 다른 파일 저장은 그대로입니다."""
        orig = mu.atomic_write_json

        def failing(path, *a, **k):
            if path == mu.LAST_SYNC_TIME_FILE:
                raise OSError("disk full")
            return orig(path, *a, **k)

        return mock.patch.object(mu, "atomic_write_json", failing)

    def test_sync_not_marked_success_when_checkpoint_cannot_be_saved(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_plain_table(now)
        before = mu.get_last_sync_time("TB_P", rss.file_update_lock)
        with self._checkpoint_save_fails(), self.assertLogs(level="ERROR") as logs:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        info = rss.cycle_status["tables"]["TB_P"]
        self.assertEqual(info["status"], "failed")
        self.assertIn("저장 지점 저장 실패", info["message"])
        self.assertTrue(any("저장 지점을 파일에 저장하지 못했습니다" in line for line in logs.output))
        self.assertEqual(info["last_sync_time"], before.strftime("%Y-%m-%d %H:%M:%S"))  # 화면도 파일과 같은 저장 지점
        self.assertEqual(mu.get_last_sync_time("TB_P", rss.file_update_lock), before)
        self.assertEqual(info["consecutive_failures"], 0)  # 데이터 오류가 아니므로 건너뛰기 횟수에 넣지 않음
        self.assertEqual([r["ID"] for r in self.target_store.get_rows("TB_P")], [1])  # 데이터는 옮김
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)  # 저장이 다시 되면 정상
        self.assertEqual(rss.cycle_status["tables"]["TB_P"]["status"], "success")
        self.assertGreater(mu.get_last_sync_time("TB_P", rss.file_update_lock), before)
        self.assertEqual([r["ID"] for r in self.target_store.get_rows("TB_P")], [1])  # 다시 읽어도 중복 없음

    def test_skip_waits_when_checkpoint_cannot_be_saved(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_skip_ready_table(now)
        before = mu.get_last_sync_time("TB_FAIL", rss.file_update_lock)
        with self._checkpoint_save_fails():
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        info = rss.cycle_status["tables"]["TB_FAIL"]
        self.assertEqual(info["status"], "failed")  # "영구 실패"로 바꾸지 않음
        self.assertIn("구간 건너뛰기 보류", info["message"])
        self.assertIn("저장 지점 저장 실패", info["message"])
        self.assertEqual(mu.get_last_sync_time("TB_FAIL", rss.file_update_lock), before)
        self.assertEqual(info["consecutive_failures"], 3)  # 실패 횟수 유지 -> 다음 회차에 바로 다시 시도
        self.assertEqual(len(self._dead_letters()), 1)
        later = now + timedelta(seconds=10)
        rss.sync_single_table(cfg, later, self.source_pool, self.target_pool)  # 저장이 다시 되면 그때 건너뜀
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["status"], "persistent_failure")
        self.assertEqual(mu.get_last_sync_time("TB_FAIL", rss.file_update_lock), later)
        self.assertEqual(len(self._dead_letters()), 2)  # 같은 구간이 한 번 더 기록될 수 있음

    def test_target_connection_released_even_if_source_release_fails(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_plain_table(now)
        released = []
        orig_target_release = self.target_pool.release

        def bad_release(conn):
            raise RuntimeError("source release failed")

        def target_release(conn):
            released.append("target")
            return orig_target_release(conn)

        self.source_pool.release = bad_release
        self.target_pool.release = target_release
        with self.assertLogs(level="WARNING") as logs:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertEqual(released, ["target"])  # 원본 반납이 실패해도 대상 연결은 돌려줌
        self.assertTrue(any("원본 연결 해제 중 오류 (무시됨): source release failed" in line for line in logs.output))
        self.assertEqual(rss.cycle_status["tables"]["TB_P"]["status"], "success")

    def test_exception_skip_waits_when_dead_letter_cannot_be_written(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_skip_ready_table(now)
        before = mu.get_last_sync_time("TB_FAIL", rss.file_update_lock)
        orig_migrate = rss.migrate

        def broken_migrate(**kw):
            raise ValueError("schema mismatch")  # 연결 오류가 아닌 예외

        rss.migrate = broken_migrate
        try:
            rss.SKIPPED_RANGES_FILE = self.temp_dir.name
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
            self.assertEqual(mu.get_last_sync_time("TB_FAIL", rss.file_update_lock), before)
            self.assertIn("구간 건너뛰기 보류", rss.cycle_status["tables"]["TB_FAIL"]["message"])
            rss.SKIPPED_RANGES_FILE = self.skipped_ranges_path
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        finally:
            rss.migrate = orig_migrate
        self.assertEqual(rss.cycle_status["tables"]["TB_FAIL"]["status"], "persistent_failure")
        self.assertEqual(mu.get_last_sync_time("TB_FAIL", rss.file_update_lock), now)
        self.assertIn("ValueError", self._dead_letters()[0]["reason"])

    def test_valid_date_column_check(self):
        for value, ok in [("UPD_DT", True), (" upd_dt ", True), ("CHECK_ME", False), ("check_me", False),
                          ("", False), ("   ", False), (None, False), (123, False)]:
            self.assertEqual(rss._has_valid_date_column({"date_column": value}), ok, value)
        self.assertFalse(rss._has_valid_date_column({}))

    def test_main_loop_never_runs_table_without_date_column(self):
        """date_column이 CHECK_ME이거나 빠진 테이블은 켜져 있어도 실행하지 않고, 다시 켜도 중지 상태로 둬야 함."""
        now = datetime.now().replace(microsecond=0)
        for name in ("TB_OK", "TB_NODATE", "TB_MISSING"):
            self.source_store.create_table(name, ["ID", "D"], pks=["ID"], rows=[])
            self.target_store.create_table(name, ["ID", "D"], pks=["ID"], rows=[])
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([
                {"table_name": "TB_OK", "enabled": True, "primary_keys": ["ID"], "date_column": "D", "reconcile_interval_minutes": 0},
                {"table_name": "TB_NODATE", "enabled": True, "primary_keys": ["ID"], "date_column": "CHECK_ME"},
                {"table_name": "TB_MISSING", "enabled": True, "primary_keys": ["ID"]},
            ], f)

        class DummyServer:
            def serve_forever(self): pass
            def shutdown(self): pass
            def server_close(self): pass

        pools = iter([self.source_pool, self.target_pool])
        synced = []
        saved = {k: getattr(rss, k) for k in ("sync_single_table", "get_session_pool", "get_db_current_time", "start_api_server")}

        def recording_sync(cfg, start, *a):
            synced.append(cfg["table_name"])
            return True

        def wait_for(cond):
            deadline = time.monotonic() + 2
            while not cond() and time.monotonic() < deadline:
                time.sleep(0.01)

        rss.sync_single_table = recording_sync
        rss.get_db_current_time = lambda *a, **k: now
        rss.get_session_pool = lambda *a, **k: next(pools)
        rss.start_api_server = lambda port=8081: DummyServer()
        rss.SYNC_INTERVAL_SECONDS = 0
        loop = threading.Thread(target=rss.main_service_loop, daemon=True)
        try:
            loop.start()
            wait_for(lambda: synced.count("TB_OK") >= 2)
            self.assertGreaterEqual(synced.count("TB_OK"), 2)
            for name in ("TB_NODATE", "TB_MISSING"):
                self.assertNotIn(name, synced)
                with rss.cycle_status_lock:
                    info = dict(rss.cycle_status["tables"][name])
                self.assertEqual((info["status"], info["enabled"]), ("paused", False))
                self.assertEqual(info["message"], rss.DATE_COLUMN_MISSING_MESSAGE)

            with rss.cycle_status_lock:  # API resume과 같은 상태 변경
                rss.cycle_status["tables"]["TB_NODATE"].update({"enabled": True, "status": "pending", "message": "재개됨 (대기 중)"})
            rss.wakeup_event.set()
            start = synced.count("TB_OK")
            wait_for(lambda: synced.count("TB_OK") >= start + 2)
            self.assertNotIn("TB_NODATE", synced)
            with rss.cycle_status_lock:
                info = dict(rss.cycle_status["tables"]["TB_NODATE"])
            self.assertEqual((info["status"], info["enabled"], info["message"]), ("paused", False, rss.DATE_COLUMN_MISSING_MESSAGE))
        finally:
            rss.shutdown_event.set()
            rss.wakeup_event.set()
            loop.join(5)
            for k, v in saved.items():
                setattr(rss, k, v)
        self.assertFalse(loop.is_alive())

    def test_init_config_adds_table_without_date_column_disabled(self):
        import init_config

        class FakeCursor:
            def __init__(self):
                self.rows = []

            def execute(self, query, params=None):
                q = " ".join(query.split()).upper()
                if "FROM ALL_TABLES" in q:
                    self.rows = [("TB_HAS_DATE",), ("TB_NO_DATE",)]
                elif "FROM ALL_TAB_COLUMNS" in q:
                    self.rows = [("UPD_DT",)] if params["table_name"] == "TB_HAS_DATE" else []
                elif "FROM ALL_IND_COLUMNS" in q:
                    self.rows = [("IDX_UPD", "UPD_DT", 1)]
                else:
                    raise AssertionError(query)

            def fetchall(self):
                return self.rows

        class FakeConn:
            def cursor(self):
                return FakeCursor()

            def close(self):
                pass

        out = os.path.join(self.temp_dir.name, "generated_tables.json")
        saved = (init_config.TABLES_CONFIG_FILE, init_config.get_db_connection, init_config.get_upsert_keys)
        init_config.TABLES_CONFIG_FILE = out
        init_config.get_db_connection = lambda cfg: FakeConn()
        init_config.get_upsert_keys = lambda conn, table: ["ID"]
        try:
            with self.assertLogs(level="WARNING") as logs:
                init_config.main()
        finally:
            init_config.TABLES_CONFIG_FILE, init_config.get_db_connection, init_config.get_upsert_keys = saved
        with open(out, encoding="utf-8") as f:
            cfgs = {c["table_name"]: c for c in json.load(f)}
        self.assertTrue(cfgs["TB_HAS_DATE"]["enabled"])
        self.assertEqual(cfgs["TB_HAS_DATE"]["date_column"], "UPD_DT")
        self.assertEqual(cfgs["TB_HAS_DATE"]["description"], "자동 생성됨")
        self.assertFalse(cfgs["TB_NO_DATE"]["enabled"])
        self.assertEqual(cfgs["TB_NO_DATE"]["date_column"], "CHECK_ME")
        self.assertIn("날짜 컬럼을 찾지 못해", cfgs["TB_NO_DATE"]["description"])
        self.assertTrue(any("TB_NO_DATE" in line and "꺼진 상태로 추가" in line for line in logs.output))

    CRED_VARS = ("SOURCE_DB_USER", "SOURCE_DB_PASSWORD", "SOURCE_DB_DSN", "TARGET_DB_USER", "TARGET_DB_PASSWORD", "TARGET_DB_DSN")

    def _env_without_credentials(self, **extra):
        env = {k: v for k, v in os.environ.items() if k not in self.CRED_VARS and k != "SYNC_ENV"}
        env.update(extra)
        return mock.patch.dict(os.environ, env, clear=True)

    def test_production_mode_refuses_missing_credentials(self):
        with self._env_without_credentials(SYNC_ENV=" Production ", SOURCE_DB_PASSWORD="s3cret-value", TARGET_DB_USER="  "):
            with self.assertLogs(level="CRITICAL") as logs:
                self.assertFalse(rss.check_credentials_env())
        text = "\n".join(logs.output)
        for name in ("SOURCE_DB_USER", "SOURCE_DB_DSN", "TARGET_DB_USER", "TARGET_DB_PASSWORD", "TARGET_DB_DSN"):
            self.assertIn(name, text)
        self.assertNotIn("SOURCE_DB_PASSWORD", text)  # 있는 변수는 빠진 목록에 없음
        self.assertNotIn("s3cret-value", text)  # 값은 로그에 남기지 않음

    def test_production_mode_starts_with_all_credentials(self):
        with self._env_without_credentials(SYNC_ENV="prod", **{k: "x" for k in self.CRED_VARS}):
            with self.assertNoLogs(level="WARNING"):
                self.assertTrue(rss.check_credentials_env())

    def test_development_mode_keeps_config_defaults(self):
        with self._env_without_credentials():
            with self.assertLogs(level="INFO") as logs:
                self.assertTrue(rss.check_credentials_env())
        self.assertIn("SOURCE_DB_PASSWORD", "\n".join(logs.output))

    def test_unknown_sync_env_refuses_to_start(self):
        # 운영 환경 변수 오타(예: produciton)는 접속 정보가 있어도 fail-closed로 시작을 거부해야 함
        for extra in ({}, {k: "x" for k in self.CRED_VARS}):
            with self._env_without_credentials(SYNC_ENV="produciton", **extra):
                with self.assertLogs(level="CRITICAL") as logs:
                    self.assertFalse(rss.check_credentials_env())
            criticals = [r for r in logs.records if r.levelno == logging.CRITICAL]
            self.assertEqual(len(criticals), 1)
            self.assertIn("'produciton'", criticals[0].getMessage())
            self.assertIn("production", criticals[0].getMessage())

    def test_refusal_messages_fit_service_and_reprocess_tool(self):
        # 같은 확인을 서비스와 재처리 도구가 함께 쓰므로 문구에 "서비스"를 넣지 않음
        for env in ({"SYNC_ENV": "prod"}, {"SYNC_ENV": "produciton"}):
            with self._env_without_credentials(**env):
                with self.assertLogs(level="CRITICAL") as logs:
                    self.assertFalse(rss.check_credentials_env())
            message = logs.records[-1].getMessage()
            self.assertTrue(message.endswith("실행을 중단합니다."), message)
            self.assertNotIn("서비스", message)

    def test_known_sync_env_values_do_not_warn(self):
        for value in ("", "  ", "development", " DEV ", "dev"):
            with self._env_without_credentials(SYNC_ENV=value):
                with self.assertNoLogs(level="WARNING"):
                    self.assertTrue(rss.check_credentials_env(), value)

    def _start_api(self):
        with rss.cycle_status_lock:
            rss.cycle_status = {"last_updated": "t", "tables": {
                "TB_USERS": {"status": "success", "message": "성공", "enabled": True, "consecutive_failures": 0}}}
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": "TB_USERS", "enabled": True, "primary_keys": ["ID"], "date_column": "D"}], f)
        generate_html_dashboard(rss.cycle_status, rss.SYNC_INTERVAL_SECONDS, self.dashboard_path, rss.SERVICE_RUNNING)
        server = HTTPServer(("127.0.0.1", 0), rss.DashboardAPIHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server.server_address[1]

    def _call(self, port, path, method="GET", headers=None):
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, headers=headers or {})
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status
        except urllib.error.HTTPError as e:
            return e.code

    def test_api_requires_dashboard_header(self):
        port = self._start_api()
        with self.assertLogs(level="WARNING"):
            self.assertEqual(self._call(port, "/api/global?action=stop_all", "POST"), 403)
            self.assertEqual(self._call(port, "/api/toggle?table=TB_USERS&action=stop", "POST", {"X-Sync-Dashboard": "0"}), 403)
        self.assertTrue(rss.SERVICE_RUNNING)
        self.assertTrue(rss.cycle_status["tables"]["TB_USERS"]["enabled"])
        # 다른 출처 브라우저의 사전 확인(OPTIONS)은 지원하지 않으므로 헤더를 붙인 요청이 브라우저에서 막힘
        self.assertEqual(self._call(port, "/api/global?action=stop_all", "OPTIONS"), 501)
        self.assertEqual(self._call(port, "/api/toggle?table=TB_USERS&action=stop", "POST", {"X-Sync-Dashboard": "1"}), 200)
        self.assertFalse(rss.cycle_status["tables"]["TB_USERS"]["enabled"])

    def test_api_rejects_unknown_host(self):
        port = self._start_api()
        with self.assertLogs(level="WARNING"):
            self.assertEqual(self._call(port, "/dashboard.html", headers={"Host": f"evil.example:{port}"}), 403)
            self.assertEqual(self._call(port, "/api/global?action=stop_all", "POST",
                                        {"Host": "rebind.example", "X-Sync-Dashboard": "1"}), 403)
        self.assertTrue(rss.SERVICE_RUNNING)
        self.assertEqual(self._call(port, "/dashboard.html", headers={"Host": f"LOCALHOST:{port}"}), 200)
        self.assertEqual(self._call(port, "/dashboard.html"), 200)

    # --- 다른 PC용 API 키 인증 ---
    TEST_API_KEY = "test-dashboard-key-1234"

    def _with_api_env(self, **env):
        base = {k: v for k, v in os.environ.items() if k not in ("SYNC_DASHBOARD_API_KEY", "SYNC_DASHBOARD_BIND")}
        base.update(env)
        patcher = mock.patch.dict(os.environ, base, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    @staticmethod
    def _basic(key, user="admin"):
        import base64
        return {"Authorization": "Basic " + base64.b64encode(f"{user}:{key}".encode("utf-8")).decode("ascii")}

    def test_api_key_required_for_every_request_when_set(self):
        self._with_api_env(SYNC_DASHBOARD_API_KEY=self.TEST_API_KEY)
        port = self._start_api()
        req = urllib.request.Request(f"http://127.0.0.1:{port}/dashboard.html")
        with self.assertRaises(urllib.error.HTTPError) as cm:
            urllib.request.urlopen(req)
        self.assertEqual(cm.exception.code, 401)
        self.assertIn("Basic", cm.exception.headers.get("WWW-Authenticate", ""))  # 브라우저가 로그인 창을 띄움
        with self.assertLogs(level="WARNING") as logs:
            self.assertEqual(self._call(port, "/dashboard.html", headers=self._basic("wrong-key-wrong-key")), 401)
            self.assertEqual(self._call(port, "/api/global?action=stop_all", "POST",
                                        {"X-Sync-Dashboard": "1", **self._basic("wrong-key-wrong-key")}), 401)
        self.assertTrue(any("API 키 인증에 실패" in line for line in logs.output))
        self.assertFalse(any("wrong-key" in line for line in logs.output))  # 넣은 키는 로그에 남기지 않음
        self.assertTrue(rss.SERVICE_RUNNING)
        self.assertEqual(self._call(port, "/dashboard.html", headers=self._basic(self.TEST_API_KEY)), 200)
        self.assertEqual(self._call(port, "/dashboard.html", headers=self._basic(self.TEST_API_KEY, user="")), 200)  # 사용자 이름은 보지 않음

    def test_api_key_allows_other_host_but_keeps_header_check(self):
        self._with_api_env(SYNC_DASHBOARD_API_KEY=self.TEST_API_KEY)
        port = self._start_api()
        auth = self._basic(self.TEST_API_KEY)
        # 다른 PC에서는 Host가 서버 IP·이름이므로, 키가 있으면 Host 이름 확인 대신 키로 막음
        self.assertEqual(self._call(port, "/dashboard.html", headers={"Host": f"192.168.0.10:{port}", **auth}), 200)
        with self.assertLogs(level="WARNING"):  # 다른 사이트가 몰래 보내는 요청 차단(헤더 확인)은 그대로
            self.assertEqual(self._call(port, "/api/global?action=stop_all", "POST", {"Host": "192.168.0.10", **auth}), 403)
        self.assertTrue(rss.SERVICE_RUNNING)
        self.assertEqual(self._call(port, "/api/global?action=stop_all", "POST",
                                    {"Host": "192.168.0.10", "X-Sync-Dashboard": "1", **auth}), 200)
        self.assertFalse(rss.SERVICE_RUNNING)

    def test_without_api_key_nothing_changes(self):
        self._with_api_env()
        port = self._start_api()
        self.assertEqual(self._call(port, "/dashboard.html"), 200)  # 이 PC에서는 키 없이 그대로
        with self.assertLogs(level="WARNING"):
            self.assertEqual(self._call(port, "/dashboard.html", headers={"Host": "192.168.0.10", **self._basic("anything-anything")}), 403)

    def test_api_bind_host_needs_long_enough_key(self):
        cases = [
            ({}, "127.0.0.1", None),
            ({"SYNC_DASHBOARD_BIND": "localhost"}, "localhost", None),
            ({"SYNC_DASHBOARD_BIND": "0.0.0.0"}, "127.0.0.1", "ERROR"),
            ({"SYNC_DASHBOARD_BIND": "0.0.0.0", "SYNC_DASHBOARD_API_KEY": "short-key"}, "127.0.0.1", "ERROR"),
            ({"SYNC_DASHBOARD_BIND": " 0.0.0.0 ", "SYNC_DASHBOARD_API_KEY": self.TEST_API_KEY}, "0.0.0.0", "WARNING"),
        ]
        for env, host, level in cases:
            with self.subTest(env=env):
                self._with_api_env(**env)
                if level is None:
                    self.assertEqual(rss.resolve_api_bind_host(), host)
                else:
                    with self.assertLogs(level=level) as logs:
                        self.assertEqual(rss.resolve_api_bind_host(), host)
                    self.assertFalse(any(self.TEST_API_KEY in line or "short-key" in line for line in logs.output))
        self._with_api_env(SYNC_DASHBOARD_API_KEY="short-key")
        self.assertEqual(rss.get_dashboard_api_key(), "")  # 16자 미만이면 키 인증을 켜지 않음

    # --- 대시보드 HTTPS ---
    _cached_cert_pem = None

    @staticmethod
    def _find_openssl():
        import shutil
        openssl_bin = shutil.which("openssl")
        if openssl_bin:
            return openssl_bin
        if os.name == "nt":
            candidate = r"C:\Program Files\Git\usr\bin\openssl.exe"
            if os.path.exists(candidate):
                return candidate
        return None

    def _make_cert_with_openssl(self, cert_path, key_path):
        import subprocess
        openssl_bin = self._find_openssl()
        if not openssl_bin:
            self.skipTest("HTTPS 시험용 인증서를 만들 cryptography 또는 openssl이 없습니다.")
        subprocess.run(
            [
                openssl_bin, "req", "-x509",
                "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                "-nodes", "-keyout", key_path, "-out", cert_path,
                "-days", "1", "-subj", "/CN=localhost",
                "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
            ],
            check=True, capture_output=True,
        )

    def _make_cert(self):
        """시험용 자체 서명 인증서(127.0.0.1·localhost)를 임시 폴더에 만들고 (인증서, 개인 키) 경로를 돌려줍니다."""
        cert_path = os.path.join(self.temp_dir.name, "dashboard.crt")
        key_path = os.path.join(self.temp_dir.name, "dashboard.key")
        if type(self)._cached_cert_pem is None:
            try:
                import ipaddress
                from cryptography import x509
                from cryptography.hazmat.primitives import hashes, serialization
                from cryptography.hazmat.primitives.asymmetric import ec
                from cryptography.x509.oid import NameOID
                from datetime import timezone
                key = ec.generate_private_key(ec.SECP256R1())
                name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
                now = datetime.now(timezone.utc)
                cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
                        .serial_number(x509.random_serial_number()).not_valid_before(now - timedelta(minutes=5))
                        .not_valid_after(now + timedelta(days=1))
                        .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), critical=False)
                        .sign(key, hashes.SHA256()))
                cert_bytes = cert.public_bytes(serialization.Encoding.PEM)
                key_bytes = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
            except ImportError:
                self._make_cert_with_openssl(cert_path, key_path)
                with open(cert_path, "rb") as f:
                    cert_bytes = f.read()
                with open(key_path, "rb") as f:
                    key_bytes = f.read()
            type(self)._cached_cert_pem = (cert_bytes, key_bytes)
        cert_bytes, key_bytes = type(self)._cached_cert_pem
        with open(cert_path, "wb") as f:
            f.write(cert_bytes)
        with open(key_path, "wb") as f:
            f.write(key_bytes)
        return cert_path, key_path

    def _with_https_env(self, **env):
        names = ("SYNC_DASHBOARD_API_KEY", "SYNC_DASHBOARD_BIND", "SYNC_DASHBOARD_CERT_FILE", "SYNC_DASHBOARD_KEY_FILE")
        base = {k: v for k, v in os.environ.items() if k not in names}
        base.update(env)
        patcher = mock.patch.dict(os.environ, base, clear=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _serve(self):
        server = rss.start_api_server(port=0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def test_ssl_context_settings(self):
        cert, key = self._make_cert()
        self._with_https_env()
        self.assertIsNone(rss.build_dashboard_ssl_context())  # 둘 다 없으면 지금처럼 HTTP
        for env in ({"SYNC_DASHBOARD_CERT_FILE": cert}, {"SYNC_DASHBOARD_KEY_FILE": key},
                    {"SYNC_DASHBOARD_CERT_FILE": cert + ".none", "SYNC_DASHBOARD_KEY_FILE": key}):
            with self.subTest(env=env):
                self._with_https_env(**env)
                with self.assertLogs(level="ERROR"):
                    self.assertIs(rss.build_dashboard_ssl_context(), False)
        self._with_https_env(SYNC_DASHBOARD_CERT_FILE=cert, SYNC_DASHBOARD_KEY_FILE=key)
        ctx = rss.build_dashboard_ssl_context()
        import ssl
        self.assertIsInstance(ctx, ssl.SSLContext)
        self.assertGreaterEqual(ctx.minimum_version, ssl.TLSVersion.TLSv1_2)

    def test_dashboard_served_over_https_with_api_key(self):
        import ssl
        cert, key = self._make_cert()
        self._with_https_env(SYNC_DASHBOARD_CERT_FILE=cert, SYNC_DASHBOARD_KEY_FILE=key, SYNC_DASHBOARD_API_KEY=self.TEST_API_KEY)
        generate_html_dashboard({"last_updated": "t", "tables": {}}, 30, self.dashboard_path, True)
        with self.assertLogs(level="INFO") as logs:
            server = self._serve()
        self.assertTrue(any("https" in line for line in logs.output))
        port = server.server_address[1]
        client = ssl.create_default_context(cafile=cert)
        def get(headers=None):
            req = urllib.request.Request(f"https://127.0.0.1:{port}/dashboard.html", headers=headers or {})
            try:
                with urllib.request.urlopen(req, context=client, timeout=5) as resp:
                    return resp.status
            except urllib.error.HTTPError as e:
                return e.code
        self.assertEqual(get(), 401)
        self.assertEqual(get(self._basic(self.TEST_API_KEY)), 200)
        with self.assertRaises(Exception):  # 암호화 없는 http로는 받지 않음
            urllib.request.urlopen(f"http://127.0.0.1:{port}/dashboard.html", timeout=5).read()

    def test_https_handshake_does_not_block_other_clients(self):
        import socket, ssl
        cert, key = self._make_cert()
        self._with_https_env(SYNC_DASHBOARD_CERT_FILE=cert, SYNC_DASHBOARD_KEY_FILE=key)
        generate_html_dashboard({"last_updated": "t", "tables": {}}, 30, self.dashboard_path, True)
        port = self._serve().server_address[1]
        idle = socket.create_connection(("127.0.0.1", port))  # 연결만 하고 아무것도 보내지 않는 접속
        self.addCleanup(idle.close)
        client = ssl.create_default_context(cafile=cert)
        with urllib.request.urlopen(f"https://127.0.0.1:{port}/dashboard.html", context=client, timeout=5) as resp:
            self.assertEqual(resp.status, 200)

    def test_https_bad_client_logs_one_line_without_traceback(self):
        import contextlib, io
        cert, key = self._make_cert()
        self._with_https_env(SYNC_DASHBOARD_CERT_FILE=cert, SYNC_DASHBOARD_KEY_FILE=key)
        port = self._serve().server_address[1]
        err = io.StringIO()
        with contextlib.redirect_stderr(err), self.assertLogs(level="INFO") as logs:
            with self.assertRaises(Exception):  # https 주소에 http로 접속(인증서를 믿지 않는 브라우저와 같은 연결 실패)
                urllib.request.urlopen(f"http://127.0.0.1:{port}/dashboard.html", timeout=5).read()
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline and not any("연결 오류(무시됨)" in r.getMessage() for r in logs.records):
                time.sleep(0.05)
        self.assertTrue(any("연결 오류(무시됨)" in line for line in logs.output))
        self.assertNotIn("Traceback", err.getvalue())  # 서비스 화면에 긴 오류 추적을 찍지 않음

    def test_bad_https_settings_fall_back_to_local_http(self):
        opened = []

        class FakeServer:
            def __init__(self, address, handler):
                import socket
                opened.append(address)
                self.socket = socket.socket()
                self.server_address = address
            def close(self):
                self.socket.close()

        cert, key = self._make_cert()
        with mock.patch.object(rss, "DaemonThreadingHTTPServer", FakeServer):
            self._with_https_env(SYNC_DASHBOARD_BIND="0.0.0.0", SYNC_DASHBOARD_API_KEY=self.TEST_API_KEY,
                                 SYNC_DASHBOARD_CERT_FILE=cert + ".none", SYNC_DASHBOARD_KEY_FILE=key)
            with self.assertLogs(level="WARNING") as logs:
                srv = rss.start_api_server(port=8081)
            srv.close()
            self.assertEqual(opened[-1], ("127.0.0.1", 8081))  # HTTPS를 원했는데 설정이 틀리면 키가 그대로 나가지 않게 이 PC에서만
            self.assertTrue(any("HTTPS 설정 오류" in line for line in logs.output))

            self._with_https_env(SYNC_DASHBOARD_BIND="0.0.0.0", SYNC_DASHBOARD_API_KEY=self.TEST_API_KEY)
            with self.assertLogs(level="WARNING") as logs:
                rss.start_api_server(port=8081).close()
            self.assertEqual(opened[-1], ("0.0.0.0", 8081))
            self.assertTrue(any("HTTPS" in line and "그대로" in line for line in logs.output))  # 암호화 없음 경고

            self._with_https_env(SYNC_DASHBOARD_BIND="0.0.0.0", SYNC_DASHBOARD_API_KEY=self.TEST_API_KEY,
                                 SYNC_DASHBOARD_CERT_FILE=cert, SYNC_DASHBOARD_KEY_FILE=key)
            with self.assertLogs(level="INFO") as logs:
                rss.start_api_server(port=8081).close()
            self.assertEqual(opened[-1], ("0.0.0.0", 8081))
            self.assertFalse(any("그대로" in line for line in logs.output))  # HTTPS면 암호화 없음 경고를 내지 않음

    def test_idle_connection_times_out_and_closes(self):
        import socket, ssl
        cert, key = self._make_cert()
        self._with_https_env(SYNC_DASHBOARD_CERT_FILE=cert, SYNC_DASHBOARD_KEY_FILE=key)
        generate_html_dashboard({"last_updated": "t", "tables": {}}, 30, self.dashboard_path, True)
        with mock.patch.object(rss.DashboardAPIHandler, "timeout", 0.2):
            port = self._serve().server_address[1]
            idle = socket.create_connection(("127.0.0.1", port))
            self.addCleanup(idle.close)
            idle.settimeout(2)
            self.assertEqual(idle.recv(1024), b"")
            client = ssl.create_default_context(cafile=cert)
            with urllib.request.urlopen(f"https://127.0.0.1:{port}/dashboard.html", context=client, timeout=5) as resp:
                self.assertEqual(resp.status, 200)

    def test_api_key_repeated_failures_rate_limited_without_log_flood(self):
        self._with_api_env(SYNC_DASHBOARD_API_KEY=self.TEST_API_KEY)
        port = self._start_api()
        for _ in range(6):
            self.assertEqual(self._call(port, "/dashboard.html"), 401)
        wrong = self._basic("wrong-key-wrong-key")
        with self.assertLogs(level="WARNING") as logs:
            for _ in range(5):
                self.assertEqual(self._call(port, "/dashboard.html", headers=wrong), 401)
        self.assertTrue(any("차단합니다" in line for line in logs.output))
        self.assertFalse(any("wrong-key" in line for line in logs.output))
        with self.assertNoLogs(level="WARNING"):
            for _ in range(10):
                req = urllib.request.Request(f"http://127.0.0.1:{port}/dashboard.html", headers=wrong)
                with self.assertRaises(urllib.error.HTTPError) as cm:
                    urllib.request.urlopen(req)
                self.assertEqual(cm.exception.code, 429)
                self.assertIn("Retry-After", cm.exception.headers)
        req = urllib.request.Request(f"http://127.0.0.1:{port}/dashboard.html", headers=self._basic(self.TEST_API_KEY))
        with self.assertRaises(urllib.error.HTTPError) as cm:
            urllib.request.urlopen(req)
        self.assertEqual(cm.exception.code, 429)
        future = time.monotonic() + 61
        with mock.patch.object(rss.time, "monotonic", return_value=future):
            self.assertEqual(self._call(port, "/dashboard.html", headers=self._basic(self.TEST_API_KEY)), 200)

    def test_blocked_response_is_sent_without_holding_auth_lock(self):
        self._with_api_env(SYNC_DASHBOARD_API_KEY=self.TEST_API_KEY)
        port = self._start_api()
        wrong = self._basic("wrong-key-wrong-key")
        for _ in range(rss.AUTH_FAILURE_LIMIT):
            self.assertEqual(self._call(port, "/dashboard.html", headers=wrong), 401)
        lock_held = []
        original = rss.DashboardAPIHandler.send_response

        def spy(handler, code, message=None):
            if code == 429:
                lock_held.append(handler._auth_lock.locked())
            original(handler, code, message)

        with mock.patch.object(rss.DashboardAPIHandler, "send_response", spy):
            self.assertEqual(self._call(port, "/dashboard.html", headers=wrong), 429)
        self.assertEqual(lock_held, [False])

    def test_make_cert_falls_back_to_openssl_without_cryptography(self):
        import ssl, sys
        if not self._find_openssl():
            self.skipTest("openssl 실행 파일이 없습니다.")
        orig_cache = type(self)._cached_cert_pem
        type(self)._cached_cert_pem = None
        try:
            with mock.patch.dict(sys.modules, {"cryptography": None, "cryptography.x509": None}):
                cert, key = self._make_cert()
        finally:
            type(self)._cached_cert_pem = orig_cache
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(certfile=cert, keyfile=key)

    def test_dashboard_buttons_send_api_header(self):
        generate_html_dashboard({"last_updated": "t", "tables": {}}, 30, self.dashboard_path, True)
        with open(self.dashboard_path, encoding="utf-8") as f:
            html_text = f.read()
        self.assertEqual(html_text.count("method: 'POST', headers: { 'X-Sync-Dashboard': '1' }"), 3)

    def test_dashboard_includes_filter_controls_and_row_attributes(self):
        status_data = {
            "last_updated": "t",
            "tables": {
                "TB_OK": {"status": "success", "enabled": True},
                "TB_STOP": {"status": "success", "enabled": False},
                "TB_FAIL": {"status": "failed", "enabled": True},
                'TB_"XSS"': {"status": "unknown_state", "enabled": True},
            },
        }
        generate_html_dashboard(status_data, 30, self.dashboard_path, True)
        with open(self.dashboard_path, encoding="utf-8") as f:
            html_text = f.read()
        for token in ('id="filter_search"', 'id="filter_status"', 'id="filter_count"', "resetFilters()", "localStorage"):
            self.assertIn(token, html_text)
        self.assertIn('data-table="TB_OK" data-status="success"', html_text)
        self.assertIn('data-table="TB_STOP" data-status="paused"', html_text)
        self.assertIn('data-table="TB_FAIL" data-status="failed"', html_text)
        self.assertIn('data-table="TB_&quot;XSS&quot;" data-status="pending"', html_text)

    def _reprocess_setup(self, now, pks=("ID",), enabled=False, service_running=True, target_rows=()):
        """건너뛴 구간 1개(2시간 전~1시간 전)와 그 앞뒤 행을 가진 테이블을 만들고 다시 처리 도구를 돌려줍니다."""
        import reprocess_skipped
        pks = list(pks)
        self.rp_start, self.rp_end = now - timedelta(hours=2), now - timedelta(hours=1)
        rows = [
            {"ID": 1, "VAL": "in1", "D": self.rp_start + timedelta(minutes=10)},
            {"ID": 2, "VAL": "in2", "D": self.rp_end - timedelta(minutes=1)},
            {"ID": 3, "VAL": "before", "D": self.rp_start - timedelta(minutes=1)},
            {"ID": 4, "VAL": "after", "D": self.rp_end},
        ]
        self.source_store.create_table("TB_RP", ["ID", "VAL", "D"], pks=pks, rows=rows)
        self.target_store.create_table("TB_RP", ["ID", "VAL", "D"], pks=pks, rows=list(target_rows))
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": "TB_RP", "enabled": enabled, "primary_keys": pks, "date_column": "D"}], f)
        with open(self.service_cfg_path, "w", encoding="utf-8") as f:
            json.dump({"service_running": service_running, "sync_interval": 30}, f)
        self.assertTrue(rss.record_skipped_range("TB_RP", self.rp_start, self.rp_end, 3, "MAX_CONSECUTIVE_FAILURES_EXCEEDED"))
        pools = {id(rss.SOURCE_DB_CONFIG): self.source_pool, id(rss.TARGET_DB_CONFIG): self.target_pool}
        patcher = mock.patch.object(rss, "get_db_connection", lambda cfg: pools[id(cfg)].acquire())
        patcher.start()
        self.addCleanup(patcher.stop)
        return reprocess_skipped

    def _rp(self, rp, *args, **env):
        import contextlib
        import io
        buf = io.StringIO()
        with self._env_without_credentials(**env), contextlib.redirect_stdout(buf):
            code = rp.main(list(args))
        return code, buf.getvalue()

    def _target_ids(self):
        return sorted(r["ID"] for r in self.target_store.tables["DB_TESTER.TB_RP"]["rows"])

    def test_reprocess_copies_only_skipped_range_and_marks_done(self):
        rp = self._reprocess_setup(datetime.now().replace(microsecond=0))
        code, out = self._rp(rp, "--list")
        self.assertEqual(code, 0)
        self.assertIn("1. [미처리] TB_RP", out)
        code, out = self._rp(rp, "--run", "1")
        self.assertEqual(code, 0, out)
        self.assertIn("다시 처리 완료: 2건 처리, 오류 0건", out)
        self.assertEqual(self._target_ids(), [1, 2])  # 구간 밖(3: 시작 전, 4: 끝 시각)은 옮기지 않음
        self.assertIn("1. [처리 완료] TB_RP", self._rp(rp, "--list")[1])
        code, out = self._rp(rp, "--run", "1")
        self.assertEqual(code, 1)
        self.assertIn("--again", out)
        self.assertEqual(self._rp(rp, "--run", "1", "--again")[0], 0)
        self.assertFalse(os.path.exists(self.last_sync_path))  # 저장 지점은 건드리지 않음

    def test_reprocess_refuses_while_table_may_be_running(self):
        rp = self._reprocess_setup(datetime.now().replace(microsecond=0), enabled=True, service_running=True)
        code, out = self._rp(rp, "--run", "1")
        self.assertEqual(code, 1)
        self.assertIn("--force", out)
        self.assertEqual(self._target_ids(), [])
        self.assertFalse(os.path.exists(os.path.join(os.path.dirname(self.skipped_ranges_path), "reprocessed_ranges.jsonl")))
        self.assertEqual(self._rp(rp, "--run", "1", "--force")[0], 0)
        self.assertEqual(self._target_ids(), [1, 2])

    def test_reprocess_allowed_when_whole_service_stopped(self):
        rp = self._reprocess_setup(datetime.now().replace(microsecond=0), enabled=True, service_running=False)
        self.assertEqual(self._rp(rp, "--run", "1")[0], 0)
        self.assertEqual(self._target_ids(), [1, 2])

    def test_reprocess_with_load_errors_stays_pending(self):
        rp = self._reprocess_setup(datetime.now().replace(microsecond=0))
        self.target_store.fail_tables.add("DB_TESTER.TB_RP")
        code, out = self._rp(rp, "--run", "1")
        self.assertEqual(code, 1)
        self.assertIn("다시 처리 중 오류 2건", out)
        self.assertIn("1. [미처리] TB_RP", self._rp(rp, "--list")[1])
        with open(os.path.join(os.path.dirname(self.skipped_ranges_path), "reprocessed_ranges.jsonl"), encoding="utf-8") as f:
            self.assertEqual(json.loads(f.readline())["errors"], 2)  # 실패한 시도도 기록은 남김
        self.target_store.fail_tables.discard("DB_TESTER.TB_RP")  # 원인을 고친 뒤
        self.assertEqual(self._rp(rp, "--run", "1")[0], 0)  # --again 없이 다시 할 수 있음
        self.assertEqual(self._target_ids(), [1, 2])

    def test_reprocess_pkless_table_replaces_only_the_range(self):
        now = datetime.now().replace(microsecond=0)
        stale = [{"ID": 9, "VAL": "stale", "D": now - timedelta(hours=2) + timedelta(minutes=5)},
                 {"ID": 8, "VAL": "outside", "D": now - timedelta(minutes=30)}]
        rp = self._reprocess_setup(now, pks=(), target_rows=stale)
        self.assertEqual(self._rp(rp, "--run", "1")[0], 0)
        self.assertEqual(self._target_ids(), [1, 2, 8])  # 구간 안의 옛 행(9)은 지우고 다시 넣음, 구간 밖(8)은 그대로

    def test_reprocess_rejects_bad_number_and_missing_production_credentials(self):
        rp = self._reprocess_setup(datetime.now().replace(microsecond=0))
        code, out = self._rp(rp, "--run", "5")
        self.assertEqual(code, 2)
        self.assertIn("번호가 범위를 벗어났습니다. (1~1)", out)
        with self.assertLogs(level="CRITICAL"):
            self.assertEqual(self._rp(rp, "--run", "1", SYNC_ENV="production")[0], 1)
        self.assertEqual(self._target_ids(), [])

    def test_reprocess_guard_messages(self):
        import reprocess_skipped
        self.assertIn("건너뛴 구간 기록이 없습니다.", self._rp(reprocess_skipped, "--list")[1])
        rp = self._reprocess_setup(datetime.now().replace(microsecond=0))
        with open(self.skipped_ranges_path, "a", encoding="utf-8") as f:
            f.write("{깨진 줄\n")
        with self.assertLogs(level="WARNING"):
            out = self._rp(rp, "--list")[1]
        self.assertIn("1. [미처리] TB_RP", out)
        self.assertNotIn("2. [", out)
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": "TB_OTHER", "enabled": False, "primary_keys": ["ID"], "date_column": "D"}], f)
        self.assertIn("tables_config.json에 없는 테이블입니다.", self._rp(rp, "--run", "1")[1])
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": "TB_RP", "enabled": False, "primary_keys": ["ID"], "date_column": "CHECK_ME"}], f)
        self.assertIn("date_column이 지정되지 않아", self._rp(rp, "--run", "1")[1])
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": "TB_RP", "enabled": False, "primary_keys": ["ID"], "date_column": "D"}], f)

        def broken(cfg):
            raise RuntimeError("DPY-6005: cannot connect")

        with mock.patch.object(rss, "get_db_connection", broken):
            code, out = self._rp(rp, "--run", "1")
        self.assertEqual(code, 1)
        self.assertIn("다시 처리하지 못했습니다: DPY-6005", out)
        self.assertEqual(self._target_ids(), [])

    # --- sync_single_table 나누기 전 동작 고정용 시험 ---
    def _setup_plain_table(self, now):
        self.source_store.create_table("TB_P", ["ID", "D"], pks=["ID"], rows=[{"ID": 1, "D": now - timedelta(seconds=30)}])
        self.target_store.create_table("TB_P", ["ID", "D"], pks=["ID"], rows=[])
        mu.update_last_sync_time("TB_P", now - timedelta(minutes=1), rss.file_update_lock)
        rss.cycle_status = {"tables": {"TB_P": {"status": "pending", "message": "대기", "enabled": True, "consecutive_failures": 0}}}
        return {"table_name": "TB_P", "enabled": True, "primary_keys": ["ID"], "date_column": "D", "reconcile_interval_minutes": 0}

    def test_sync_connection_error_retries_then_stops_without_counting_failure(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_plain_table(now)
        before = mu.get_last_sync_time("TB_P", rss.file_update_lock)
        calls, drops, sleeps = [], [], []

        def conn_lost(**kw):
            calls.append(kw["start_date"])
            raise RuntimeError("DPY-4011: the database or network closed the connection")

        self.source_pool.drop = lambda c: drops.append("source")
        self.target_pool.drop = lambda c: drops.append("target")
        with mock.patch.object(rss, "migrate", conn_lost), mock.patch.object(rss.time, "sleep", lambda sec: sleeps.append(sec)):
            with self.assertLogs(level="ERROR"):
                rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        info = rss.cycle_status["tables"]["TB_P"]
        self.assertEqual(len(calls), 4)  # 처음 1회 + 재시도 3회
        self.assertEqual(sleeps, [5, 5, 5])
        self.assertEqual(drops, ["source", "target"] * 4)  # 연결 오류마다 두 연결을 버림
        self.assertEqual(info["status"], "failed")
        self.assertTrue(info["message"].startswith("오류 발생: DPY-4011"), info["message"])
        self.assertEqual(info["consecutive_failures"], 0)  # 연결 오류는 실패 횟수에 넣지 않음
        self.assertEqual(mu.get_last_sync_time("TB_P", rss.file_update_lock), before)
        self.assertIn("duration", info)

    def test_sync_first_non_connection_exception_marks_failed_and_counts(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_plain_table(now)
        before = mu.get_last_sync_time("TB_P", rss.file_update_lock)

        def broken(**kw):
            raise ValueError("schema mismatch")

        with mock.patch.object(rss, "migrate", broken):
            with self.assertLogs(level="ERROR"):
                rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        info = rss.cycle_status["tables"]["TB_P"]
        self.assertEqual(info["status"], "failed")
        self.assertEqual(info["consecutive_failures"], 1)
        self.assertEqual(info["message"], f"오류 발생: schema mismatch (연속 1회 실패, 약 {rss.MAX_FAILURE_DURATION_MINUTES}분 후 구간 건너뜀 예정)")
        self.assertIsNotNone(info["first_failure_mono"])
        self.assertEqual(mu.get_last_sync_time("TB_P", rss.file_update_lock), before)
        self.assertFalse(os.path.exists(self.skipped_ranges_path))

    def test_sync_without_pools_opens_and_closes_direct_connections(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_plain_table(now)
        opened, closed = [], []

        def direct(db_config):
            store = self.source_store if db_config is rss.SOURCE_DB_CONFIG else self.target_store
            conn = FakeConnection(store)
            label = "source" if store is self.source_store else "target"
            opened.append(label)
            conn.close = lambda: closed.append(label)
            return conn

        with mock.patch.object(rss, "get_db_connection", direct):
            rss.sync_single_table(cfg, now)
        self.assertEqual(opened, ["source", "target"])
        self.assertEqual(sorted(closed), ["source", "target"])
        self.assertEqual(rss.cycle_status["tables"]["TB_P"]["status"], "success")
        self.assertEqual([r["ID"] for r in self.target_store.get_rows("TB_P")], [1])

    def test_sync_connection_release_error_is_only_logged(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_plain_table(now)

        def bad_release(conn):
            raise RuntimeError("release failed")

        self.source_pool.release = bad_release
        with self.assertLogs(level="WARNING") as logs:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertTrue(any("연결 해제 중 오류 (무시됨): release failed" in line for line in logs.output))
        info = rss.cycle_status["tables"]["TB_P"]
        self.assertEqual(info["status"], "success")
        self.assertIn("duration", info)

    def test_reconcile_submit_after_executor_shutdown_restores_status(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": (now - timedelta(hours=2)).isoformat()}, f)
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        executor.shutdown(wait=True)
        rss.RECONCILE_EXECUTOR = executor
        try:
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        finally:
            rss.RECONCILE_EXECUTOR = None
        info = rss.cycle_status["tables"]["TB_LATE"]
        self.assertEqual((info["status"], info["message"]), ("no_data", "변경 데이터 없음"))
        self.assertEqual(rss._reconcile_in_flight, set())
        self.assertEqual(self.target_store.get_rows("TB_LATE"), [])

    # --- 테이블 잠금: 서비스와 재처리 도구가 같은 테이블을 동시에 처리하지 않음 ---
    def test_sync_skips_table_while_another_program_holds_its_lock(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_plain_table(now)
        before = mu.get_last_sync_time("TB_P", rss.file_update_lock)
        with mu.table_run_lock("TB_P") as held:
            self.assertTrue(held)
            with self.assertLogs(level="WARNING") as logs:
                rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        info = rss.cycle_status["tables"]["TB_P"]
        self.assertEqual(info["status"], "pending")
        self.assertIn("재처리 도구", info["message"])
        self.assertTrue(any("재처리 도구" in line for line in logs.output))
        self.assertEqual(info["consecutive_failures"], 0)  # 실패로 세지 않음
        self.assertEqual(self.target_store.get_rows("TB_P"), [])
        self.assertEqual(mu.get_last_sync_time("TB_P", rss.file_update_lock), before)
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)  # 잠금이 풀리면 다음 회차에 처리
        self.assertEqual(rss.cycle_status["tables"]["TB_P"]["status"], "success")
        self.assertEqual([r["ID"] for r in self.target_store.get_rows("TB_P")], [1])

    def test_reconcile_waits_for_next_time_while_table_is_locked(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        old_rec = (now - timedelta(hours=2)).isoformat()
        with open(self.reconcile_path, "w", encoding="utf-8") as f:
            json.dump({"TB_LATE": old_rec}, f)
        blocker = threading.Event()
        rss.RECONCILE_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            rss.RECONCILE_EXECUTOR.submit(blocker.wait, 5)  # 재조정을 대기열에 묶어 둠
            rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
            with mu.table_run_lock("TB_LATE") as held:  # 재조정이 시작될 때 재처리 도구가 잡고 있는 상황
                self.assertTrue(held)
                blocker.set()
                rss.RECONCILE_EXECUTOR.shutdown(wait=True)
        finally:
            blocker.set()
            rss.RECONCILE_EXECUTOR = None
        info = rss.cycle_status["tables"]["TB_LATE"]
        self.assertEqual((info["status"], info["message"]), ("no_data", "변경 데이터 없음"))
        self.assertNotIn("last_reconcile", info)
        self.assertEqual(rss._reconcile_in_flight, set())
        self.assertEqual(self.target_store.get_rows("TB_LATE"), [])  # 재조정 안 함
        with open(self.reconcile_path, "r", encoding="utf-8") as f:
            self.assertEqual(json.load(f)["TB_LATE"], old_rec)  # 시각 미기록 -> 다음에 다시 실행
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)  # 잠금이 풀린 뒤
        self.assertEqual([r["ID"] for r in self.target_store.get_rows("TB_LATE")], [1])

    def test_reprocess_refuses_while_table_locked_even_with_force(self):
        rp = self._reprocess_setup(datetime.now().replace(microsecond=0), enabled=False)
        with mu.table_run_lock("TB_RP") as held:
            self.assertTrue(held)
            code, out = self._rp(rp, "--run", "1", "--force")
        self.assertEqual(code, 1)
        self.assertIn("처리하고 있습니다", out)
        self.assertEqual(self._target_ids(), [])
        self.assertFalse(os.path.exists(os.path.join(os.path.dirname(self.skipped_ranges_path), "reprocessed_ranges.jsonl")))
        self.assertEqual(self._rp(rp, "--run", "1")[0], 0)  # 잠금이 풀리면 실행됨
        self.assertEqual(self._target_ids(), [1, 2])

    def test_reconcile_drops_only_unhealthy_connection(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])

        class HealthConn(FakeConnection):
            def __init__(self, store, healthy):
                super().__init__(store)
                self._healthy = healthy

            def is_healthy(self):
                return self._healthy

        class HealthPool(FakePool):
            def __init__(self, store, healthy):
                super().__init__(store)
                self.healthy, self.dropped, self.released = healthy, 0, 0

            def acquire(self):
                return HealthConn(self.store, self.healthy)

            def drop(self, conn):
                self.dropped += 1

            def release(self, conn):
                self.released += 1

        src_pool, tgt_pool = HealthPool(self.source_store, False), HealthPool(self.target_store, True)
        orig_migrate = rss.migrate

        def broken_migrate(**kwargs):
            raise FakeOracleError("DPY-4011: the database or network closed the connection")

        rss.migrate = broken_migrate
        try:
            self.assertIsNone(rss.reconcile_table(cfg, now, src_pool, tgt_pool, rec_start=now - timedelta(hours=3)))
        finally:
            rss.migrate = orig_migrate
        # 끊긴 원본 연결만 버리고, 멀쩡한 대상 연결은 풀에 반납
        self.assertEqual((src_pool.dropped, src_pool.released), (1, 0))
        self.assertEqual((tgt_pool.dropped, tgt_pool.released), (0, 1))

    def test_e2e_null_index_scan_gap_with_hint(self):
        now = datetime.now().replace(microsecond=0)
        cfg = self._setup_late_commit_table(now, pks=["ID"])
        cfg.update({"hint_index_column": "EVT_DT", "index_scan_gap_minutes": None, "reconcile_interval_minutes": 0})
        rss.sync_single_table(cfg, now, self.source_pool, self.target_pool)
        self.assertIn(rss.cycle_status["tables"]["TB_LATE"]["status"], ("success", "no_data"))

    def _render_rows(self, tables, is_running):
        generate_html_dashboard({"tables": tables}, 30, self.dashboard_path, is_running)
        with open(self.dashboard_path, encoding="utf-8") as f:
            page = f.read()
        import re
        body = page.split("<tbody>")[1].split("</tbody>")[0]
        return page, dict(zip(sorted(tables), re.split(r"<tr\b[^>]*>", body)[1:]))

    def test_dashboard_status_and_buttons_match_what_will_run(self):
        """전체 중지 상태에서 '대기'·[중지]로 보여 주기가 지나면 실행될 것처럼 읽히지 않아야 함."""
        tables = {
            "TB_A": {"status": "pending", "message": "다음 회차에 동기화", "enabled": True},
            "TB_B": {"status": "success", "message": "성공 (처리: 3)", "enabled": True},
            "TB_C": {"status": "paused", "message": rss.TABLE_OFF_MESSAGE, "enabled": False},
        }
        page, rows = self._render_rows(tables, False)
        self.assertIn("전체 중지 상태입니다", page)
        self.assertIn("테이블 2개를", page)
        self.assertIn(">중지됨</td>", rows["TB_A"])
        self.assertNotIn("다음 회차", rows["TB_A"])
        self.assertIn(">성공</td>", rows["TB_B"])  # 이미 나온 결과는 그대로
        for row in rows.values():
            self.assertIn(">시작</button>", row)
            self.assertNotIn(">중지</button>", row)

        page, rows = self._render_rows(tables, True)
        self.assertNotIn("전체 중지 상태입니다", page)
        self.assertIn(">대기</td>", rows["TB_A"])
        self.assertIn(">중지</button>", rows["TB_A"])
        self.assertIn(">시작</button>", rows["TB_C"])

        tables["TB_A"]["held"] = True
        page, rows = self._render_rows(tables, True)
        self.assertIn("일부 테이블만 실행 중", page)
        self.assertIn("나머지 1개", page)
        self.assertIn(">중지됨</td>", rows["TB_A"])
        self.assertIn(">시작</button>", rows["TB_A"])
        self.assertIn(">중지</button>", rows["TB_B"])

        tables["TB_B"]["enabled"] = False  # 하나만 시작했던 테이블을 [중지]
        page, _ = self._render_rows(tables, True)
        self.assertIn("실행 중인 테이블이 없습니다", page)

    def _start_api_with_tables(self, running):
        port = self._start_api()
        rss.SERVICE_RUNNING = running
        with rss.cycle_status_lock:
            rss.cycle_status = {"tables": {
                "TB_A": {"status": "pending", "message": "", "enabled": True},
                "TB_B": {"status": "pending", "message": "", "enabled": True},
                "TB_OFF": {"status": "paused", "message": "", "enabled": False},
                "TB_NODATE": {"status": "paused", "message": "", "enabled": False, "no_date_column": True},
            }}
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": t, "enabled": i["enabled"]} for t, i in rss.cycle_status["tables"].items()], f)

        def post(path):
            return self._call(port, path, "POST", {"X-Sync-Dashboard": "1"})

        def runnable():
            return [t for t, i in rss.cycle_status["tables"].items() if i["enabled"] and not i.get("held")]
        return post, runnable

    def test_api_start_table_runs_only_that_table_when_all_stopped(self):
        post, runnable = self._start_api_with_tables(running=False)
        self.assertEqual(post("/api/toggle?table=TB_NODATE&action=start"), 400)
        self.assertEqual(post("/api/toggle?table=NOPE&action=start"), 400)
        self.assertFalse(rss.SERVICE_RUNNING)

        self.assertEqual(post("/api/toggle?table=TB_A&action=start"), 200)
        self.assertTrue(rss.SERVICE_RUNNING)
        self.assertEqual(runnable(), ["TB_A"])
        self.assertEqual(post("/api/set_interval?value=60"), 200)
        self.assertFalse(rss.load_service_config()["service_running"])  # 재시작 때 나머지까지 실행되지 않게

        self.assertEqual(post("/api/toggle?table=TB_OFF&action=start"), 200)
        self.assertEqual(runnable(), ["TB_A", "TB_OFF"])
        with open(self.tables_cfg_path, encoding="utf-8") as f:
            saved = {c["table_name"]: c["enabled"] for c in json.load(f)}
        self.assertEqual(saved, {"TB_A": True, "TB_B": True, "TB_OFF": True, "TB_NODATE": False})

        self.assertEqual(post("/api/global?action=start_all"), 200)
        self.assertEqual(runnable(), ["TB_A", "TB_B", "TB_OFF"])
        self.assertTrue(rss.load_service_config()["service_running"])

        self.assertEqual(post("/api/global?action=stop_all"), 200)
        self.assertEqual(post("/api/toggle?table=TB_B&action=start"), 200)
        self.assertEqual(runnable(), ["TB_B"])

    def test_api_start_and_resume_while_running_or_stopped(self):
        post, runnable = self._start_api_with_tables(running=True)
        self.assertEqual(post("/api/toggle?table=TB_OFF&action=start"), 200)
        self.assertEqual(runnable(), ["TB_A", "TB_B", "TB_OFF"])  # 실행 중이면 다른 테이블은 그대로
        self.assertEqual(post("/api/toggle?table=TB_OFF&action=stop"), 200)
        rss.SERVICE_RUNNING = False
        self.assertEqual(post("/api/toggle?table=TB_OFF&action=resume"), 200)
        self.assertFalse(rss.SERVICE_RUNNING)  # resume은 전과 같이 전체 중지를 풀지 않음

    def test_main_loop_runs_only_started_table(self):
        now = datetime.now().replace(microsecond=0)
        with open(self.tables_cfg_path, "w", encoding="utf-8") as f:
            json.dump([{"table_name": t, "enabled": True, "primary_keys": ["ID"], "date_column": "D"} for t in ("TB_A", "TB_B")], f)
        pools = iter([self.source_pool, self.target_pool])
        synced = []

        def wait_for(cond):
            deadline = time.monotonic() + 3
            while not cond() and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(cond())

        rss.SERVICE_RUNNING = False
        rss.SYNC_INTERVAL_SECONDS = 0
        with mock.patch.multiple(
            rss,
            sync_single_table=lambda cfg, *a: synced.append(cfg["table_name"]),
            get_db_current_time=lambda *a, **k: now,
            get_session_pool=lambda *a, **k: next(pools),
            start_api_server=lambda port=8081: mock.Mock(),
        ):
            loop = threading.Thread(target=rss.main_service_loop, daemon=True)
            loop.start()
            try:
                wait_for(lambda: "TB_B" in rss.cycle_status["tables"] and rss.cycle_status.get("last_updated"))
                time.sleep(0.1)
                self.assertEqual(synced, [])  # 전체 중지 상태에서는 주기가 지나도 실행 안 함
                rss._start_table("TB_A")
                wait_for(lambda: len(synced) >= 3)
                self.assertEqual(set(synced), {"TB_A"})
                rss._start_table("TB_B")
                wait_for(lambda: "TB_B" in synced)
            finally:
                rss.shutdown_event.set()
                rss.wakeup_event.set()
                loop.join(5)
        self.assertFalse(loop.is_alive())

    def test_dashboard_shows_last_reconcile(self):
        status = {"tables": {"TB_X": {"status": "success", "enabled": True, "last_sync_time": "2026-12-19 10:00:00",
                                      "last_reconcile": "2026-12-19 09:30:00", "last_reconcile_result": "<b>3건 확인</b>"}}}
        generate_html_dashboard(status, 10, self.dashboard_path, True)
        with open(self.dashboard_path, "r", encoding="utf-8") as f:
            page = f.read()
        self.assertIn("재조정: 2026-12-19 09:30:00 (&lt;b&gt;3건 확인&lt;/b&gt;)", page)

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
        req = urllib.request.Request(f"{base_url}/api/toggle?table=TB_USERS&action=stop", method="POST", headers={"X-Sync-Dashboard": "1"})
        with urllib.request.urlopen(req) as resp:
            res = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(res["success"])

        with open(self.tables_cfg_path, "r", encoding="utf-8-sig") as f:
            saved_tables = json.load(f)
        self.assertFalse(saved_tables[0]["enabled"])
        with open(self.dashboard_path, "r", encoding="utf-8") as f:
            self.assertIn("중지됨", f.read())

        # 3. Change sync interval via POST -> check service_config.json persistence
        req = urllib.request.Request(f"{base_url}/api/set_interval?value=45", method="POST", headers={"X-Sync-Dashboard": "1"})
        with urllib.request.urlopen(req) as resp:
            res = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(res["success"])

        self.assertEqual(rss.SYNC_INTERVAL_SECONDS, 45)
        with open(self.service_cfg_path, "r", encoding="utf-8") as f:
            svc_cfg = json.load(f)
        self.assertEqual(svc_cfg["sync_interval"], 45)

        # 4. Global stop_all via POST -> check service_config.json persistence
        req = urllib.request.Request(f"{base_url}/api/global?action=stop_all", method="POST", headers={"X-Sync-Dashboard": "1"})
        with urllib.request.urlopen(req) as resp:
            res = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(res["success"])

        self.assertFalse(rss.SERVICE_RUNNING)
        with open(self.service_cfg_path, "r", encoding="utf-8") as f:
            svc_cfg = json.load(f)
        self.assertFalse(svc_cfg["service_running"])


if __name__ == "__main__":
    unittest.main()
