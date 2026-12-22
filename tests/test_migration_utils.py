import unittest
from datetime import datetime, timedelta
import os
import types
from unittest import mock

import migration_utils as mu


class DummyCxOracle:
    class Error(Exception):
        pass

    DB_TYPE_CLOB = object()
    DB_TYPE_BLOB = object()
    DB_TYPE_LONG = object()
    DB_TYPE_LONG_RAW = object()
    TIMESTAMP = object()


class DummyBatchError:
    def __init__(self, message):
        self.message = message


class FakeTargetCursor:
    def __init__(self, batch_error_count=0):
        self._batch_error_count = batch_error_count
        self._batch_errors = []
        self.rowcount = 0

    def execute(self, sql, params=None):
        if sql.strip().upper().startswith("DELETE"):
            self.rowcount = 1

    def executemany(self, sql, rows, batcherrors=False):
        if batcherrors and self._batch_error_count > 0:
            self._batch_errors = [DummyBatchError("dup key")] * self._batch_error_count
        else:
            self._batch_errors = []

    def getbatcherrors(self):
        return self._batch_errors

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeTargetConn:
    username = "TEST"

    def __init__(self, batch_error_count=0):
        self._batch_error_count = batch_error_count
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return FakeTargetCursor(batch_error_count=self._batch_error_count)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class FakeSourceCursor:
    def __init__(self, rows, columns):
        self._rows = rows
        self._columns = columns
        self.description = [(c,) for c in columns]
        self._idx = 0
        self.arraysize = 0

    def execute(self, query, params):
        self._idx = 0

    def fetchmany(self, size):
        if self._idx >= len(self._rows):
            return []
        chunk = self._rows[self._idx : self._idx + size]
        self._idx += size
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeSourceConn:
    def __init__(self, rows, columns):
        self._rows = rows
        self._columns = columns

    def cursor(self):
        return FakeSourceCursor(self._rows, self._columns)


class SlicedSourceCursor:
    """조회 조건(시작~끝)에 맞는 행만 돌려주고, 구간마다 fetchmany에 요청한 크기를 기록합니다."""

    def __init__(self, conn):
        self.conn = conn
        self.description = [(c,) for c in conn.columns]
        self.arraysize = 0
        self._rows, self._idx = [], 0

    def execute(self, query, params):
        if "MIN(" in query.upper():
            raise RuntimeError("probe not supported in this fake")  # 사전 탐색은 생략시키고 구간을 하나씩 돌게 함
        start, end = params[0], params[1]
        self._rows = [r for r in self.conn.rows if start <= r[1] < end]
        self._idx = 0
        self.conn.arraysizes.append(self.arraysize)
        self.conn.fetches.append([])

    def fetchmany(self, size):
        self.conn.fetches[-1].append(size)
        chunk = self._rows[self._idx : self._idx + size]
        self._idx += len(chunk)
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class SlicedSourceConn:
    def __init__(self, rows, columns):
        self.rows, self.columns = rows, columns
        self.fetches, self.arraysizes = [], []

    def cursor(self):
        return SlicedSourceCursor(self)


def _rows_per_slice(counts, base=datetime(2026, 2, 1)):
    """구간(1시간)마다 counts에 적힌 개수만큼 행을 만듭니다."""
    rows, n = [], 0
    for hour, count in enumerate(counts):
        for k in range(count):
            n += 1
            rows.append((n, base + timedelta(hours=hour, seconds=k)))
    return rows


class MigrationUtilsTests(unittest.TestCase):
    def test_insert_mode_returns_error_count(self):
        # Arrange: force cx_Oracle presence and simulate batch errors
        old_cx = mu.cx_Oracle
        mu.cx_Oracle = DummyCxOracle

        try:
            rows = [(1, "a"), (2, "b"), (3, "c")]
            columns = ["ID", "VAL"]
            conn = FakeTargetConn(batch_error_count=1)

            # Act
            success, errors = mu._load_data_merge(conn, "TB", [], columns, rows)

            # Assert
            self.assertEqual(success, 2)
            self.assertEqual(errors, 1)
        finally:
            mu.cx_Oracle = old_cx

    def test_migrate_returns_max_ts_from_data(self):
        # Arrange: avoid DB dependencies
        old_cx = mu.cx_Oracle
        old_get_table_columns = mu.get_table_columns
        old_loader = mu._load_data_merge

        mu.cx_Oracle = None
        mu.get_table_columns = lambda *_: []

        def _fake_loader(*_args, **_kwargs):
            rows = _args[4]
            return len(rows), 0

        mu._load_data_merge = _fake_loader

        try:
            start = datetime(2026, 2, 1, 0, 0, 0)
            end = datetime(2026, 2, 1, 2, 0, 0)
            rows = [
                (1, datetime(2026, 2, 1, 0, 30, 0)),
                (2, datetime(2026, 2, 1, 1, 30, 0)),
            ]
            columns = ["ID", "EVENT_TIME"]
            source_conn = FakeSourceConn(rows, columns)
            target_conn = object()

            # Act
            result = mu.migrate(
                table_name="TB",
                p_keys=["ID"],
                date_column_name="EVENT_TIME",
                fetchsize=100,
                start_date=start,
                end_date=end,
                source_conn=source_conn,
                target_conn=target_conn,
            )

            # Assert: expect max_ts to be the max timestamp from rows, not end_date
            self.assertEqual(result["max_ts"], datetime(2026, 2, 1, 1, 30, 0))
        finally:
            # Cleanup
            mu.cx_Oracle = old_cx
            mu.get_table_columns = old_get_table_columns
            mu._load_data_merge = old_loader

    def test_delete_then_insert_rolls_back_on_insert_error(self):
        old_cx = mu.cx_Oracle
        old_get_table_columns = mu.get_table_columns
        mu.cx_Oracle = DummyCxOracle
        mu.get_table_columns = lambda *_: []

        try:
            start = datetime(2026, 2, 1, 0, 0, 0)
            end = datetime(2026, 2, 1, 0, 30, 0)
            rows = [(1, datetime(2026, 2, 1, 0, 10, 0))]
            source_conn = FakeSourceConn(rows, ["ID", "EVENT_TIME"])
            target_conn = FakeTargetConn(batch_error_count=1)

            result = mu.migrate(
                table_name="TB_NO_PK",
                p_keys=[],
                date_column_name="EVENT_TIME",
                fetchsize=100,
                start_date=start,
                end_date=end,
                source_conn=source_conn,
                target_conn=target_conn,
            )

            self.assertEqual(result["errors"], 1)
            self.assertEqual(target_conn.commits, 0)
            self.assertEqual(target_conn.rollbacks, 1)
        finally:
            mu.cx_Oracle = old_cx
            mu.get_table_columns = old_get_table_columns

    def test_empty_slice_jump_skips_30_days_in_one_probe(self):
        """P1-1: 넓은 빈 구간에서 MIN/MAX 사전 탐색이 수백 번의 슬라이스 루프를 생략하는지 검증"""
        old_cx = mu.cx_Oracle
        old_get_table_columns = mu.get_table_columns
        mu.cx_Oracle = DummyCxOracle
        mu.get_table_columns = lambda *_: []

        execute_calls = []

        class ProbeSourceCursor(FakeSourceCursor):
            def execute(self, query, params):
                execute_calls.append(query)
                super().execute(query, params)

            def fetchone(self):
                # MIN/MAX 결과가 모두 None (데이터 없음)
                return (None, None)

        class ProbeSourceConn:
            def cursor(self):
                return ProbeSourceCursor([], ["ID", "EVENT_TIME"])

        try:
            start = datetime(2026, 1, 1, 0, 0, 0)
            end = datetime(2026, 2, 1, 0, 0, 0)  # 31일 (744개 슬라이스 구간)
            result = mu.migrate(
                table_name="TB_IDLE",
                p_keys=["ID"],
                date_column_name="EVENT_TIME",
                fetchsize=100,
                start_date=start,
                end_date=end,
                source_conn=ProbeSourceConn(),
                target_conn=FakeTargetConn(),
            )
            self.assertEqual(result, {"processed": 0, "errors": 0, "max_ts": end})
            # 744회 슬라이스 쿼리 대신 단 1회의 MIN/MAX 프로브만 실행되어야 함
            self.assertEqual(len(execute_calls), 1)
            self.assertIn('MIN("EVENT_TIME")', execute_calls[0])
        finally:
            mu.cx_Oracle = old_cx
            mu.get_table_columns = old_get_table_columns

    def test_source_target_column_intersection(self):
        """P1-5: Source와 Target 컬럼 구성이 다를 때 공통 컬럼(교집합)만 SELECT하는지 검증"""
        old_cx = mu.cx_Oracle
        old_get_table_columns = mu.get_table_columns
        old_loader = mu._load_data_merge
        mu.cx_Oracle = None

        source_conn = FakeSourceConn([(1, "Alice", datetime(2026, 2, 1, 0, 10, 0))], ["ID", "NAME", "UPD_DT"])
        target_conn = object()

        def fake_get_cols(conn, _tbl):
            if conn is source_conn:
                return [("ID", "NUMBER", 22), ("NAME", "VARCHAR2", 50), ("SRC_ONLY", "VARCHAR2", 10), ("UPD_DT", "TIMESTAMP", 11)]
            return [("ID", "NUMBER", 22), ("NAME", "VARCHAR2", 50), ("TGT_ONLY", "VARCHAR2", 10), ("UPD_DT", "TIMESTAMP", 11)]

        executed_queries = []
        orig_cursor = source_conn.cursor

        class CapturingSourceConn:
            def cursor(self):
                cur = orig_cursor()
                orig_exec = cur.execute

                def wrapped_exec(q, p):
                    executed_queries.append(q)
                    return orig_exec(q, p)

                cur.execute = wrapped_exec
                return cur

        capturing_source = CapturingSourceConn()

        def fake_get_cols_wrapped(conn, tbl):
            if conn is capturing_source:
                return fake_get_cols(source_conn, tbl)
            return fake_get_cols(target_conn, tbl)

        mu.get_table_columns = fake_get_cols_wrapped
        mu._load_data_merge = lambda *_a, **_kw: (1, 0)

        try:
            mu.migrate(
                table_name="TB_DIFF",
                p_keys=["ID"],
                date_column_name="UPD_DT",
                fetchsize=100,
                start_date=datetime(2026, 2, 1, 0, 0, 0),
                end_date=datetime(2026, 2, 1, 0, 30, 0),
                source_conn=capturing_source,
                target_conn=target_conn,
            )
            self.assertEqual(len(executed_queries), 1)
            self.assertIn('"ID", "NAME", "UPD_DT"', executed_queries[0])
            self.assertNotIn("SRC_ONLY", executed_queries[0])
            self.assertNotIn("TGT_ONLY", executed_queries[0])
        finally:
            mu.cx_Oracle = old_cx
            mu.get_table_columns = old_get_table_columns
            mu._load_data_merge = old_loader

    def test_merge_and_insert_fail_fast_on_connection_error(self):
        """executemany 연결 오류 시 단건 폴백 루프로 빠지지 않고 즉시 예외를 전파하는지 검증"""
        old_cx = mu.cx_Oracle
        mu.cx_Oracle = DummyCxOracle

        class DisconnectingCursor(FakeTargetCursor):
            def __init__(self):
                super().__init__()
                self.single_exec_calls = 0

            def setinputsizes(self, *args):
                self.input_sizes = args

            def executemany(self, sql, rows, batcherrors=False):
                raise DummyCxOracle.Error("DPY-4011: the database or network closed the connection")

            def execute(self, sql, params=None):
                self.single_exec_calls += 1

        class DisconnectingConn:
            username = "TEST"

            def __init__(self):
                self.cur = DisconnectingCursor()

            def cursor(self):
                return self.cur

            def rollback(self):
                pass

            def commit(self):
                pass

        try:
            for p_keys in (["ID"], []):
                conn = DisconnectingConn()
                with self.assertRaises(DummyCxOracle.Error):
                    mu._load_data_merge(conn, "TB", p_keys, ["ID", "VAL"], [(1, "a"), (2, "b")])
                self.assertEqual(conn.cur.single_exec_calls, 0)
        finally:
            mu.cx_Oracle = old_cx

    def test_insert_mode_sets_input_sizes(self):
        """PK 없는 INSERT 모드에서도 CLOB/BLOB/TIMESTAMP용 setinputsizes가 호출되는지 검증"""
        old_cx = mu.cx_Oracle
        mu.cx_Oracle = DummyCxOracle
        captured = {}

        class SpyCursor(FakeTargetCursor):
            def setinputsizes(self, *args):
                captured["sizes"] = args

        class SpyConn(FakeTargetConn):
            def cursor(self):
                return SpyCursor()

        try:
            ts = datetime(2026, 2, 1, 12, 0, 0)
            mu._load_data_merge(
                SpyConn(),
                "TB_NO_PK",
                [],
                ["ID", "BODY", "EVENT_DT"],
                [(1, "text", ts)],
                column_types={"ID": "NUMBER", "BODY": "CLOB", "EVENT_DT": "TIMESTAMP"},
            )
            self.assertEqual(
                captured["sizes"],
                (None, DummyCxOracle.DB_TYPE_CLOB, DummyCxOracle.TIMESTAMP),
            )
        finally:
            mu.cx_Oracle = old_cx

    def test_pkless_probe_ignores_hint_and_deletes_empty_range(self):
        """PK 없는 테이블은 hint_index_column을 무시하므로, 날짜 기준 MIN/MAX가 비면 대상 구간을 1회 정리하는지 검증"""
        old_cx = mu.cx_Oracle
        old_get_table_columns = mu.get_table_columns
        mu.cx_Oracle = DummyCxOracle
        mu.get_table_columns = lambda *_: []

        deleted = {"count": 0}

        class ProbeSourceCursor(FakeSourceCursor):
            def fetchone(self):
                return (None, None)

        class ProbeSourceConn:
            def cursor(self):
                return ProbeSourceCursor([], ["ID", "EVENT_TIME"])

        class SpyTargetCursor(FakeTargetCursor):
            def execute(self, sql, params=None):
                if sql.strip().upper().startswith("DELETE"):
                    deleted["count"] += 1

        class SpyTargetConn(FakeTargetConn):
            def cursor(self):
                return SpyTargetCursor()

        try:
            start = datetime(2026, 1, 1, 0, 0, 0)
            end = datetime(2026, 1, 3, 0, 0, 0)
            result = mu.migrate(
                table_name="TB_NO_PK_HINT",
                p_keys=[],
                date_column_name="EVENT_TIME",
                fetchsize=100,
                start_date=start,
                end_date=end,
                source_conn=ProbeSourceConn(),
                target_conn=SpyTargetConn(),
                hint_index_column="CREATE_TIME",
                index_scan_gap_minutes=5,
            )
            self.assertEqual(result, {"processed": 0, "errors": 0, "max_ts": end})
            self.assertEqual(deleted["count"], 1)
        finally:
            mu.cx_Oracle = old_cx
            mu.get_table_columns = old_get_table_columns

    def test_get_upsert_keys_returns_all_composite_unique_columns(self):
        """PK가 없고 복합 Unique 제약조건이 있을 때 모든 컬럼을 반환하는지 검증"""
        import database as db

        class UkCursor:
            def execute(self, _sql, _params=None):
                pass

            def fetchall(self):
                return [
                    ("TENANT_ID", "U", "UK_TB_COMPOSITE"),
                    ("USER_CODE", "U", "UK_TB_COMPOSITE"),
                    ("OTHER_COL", "U", "UK_TB_OTHER"),
                ]

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

        class UkConn:
            username = "TEST_USER"

            def cursor(self):
                return UkCursor()

        keys = db.get_upsert_keys(UkConn(), "TB_COMPOSITE")
        self.assertEqual(keys, ["TENANT_ID", "USER_CODE"])

    def _run_migrate_capturing_source_sql(self, p_keys):
        """hint_index_column을 준 채 migrate를 돌리고 원본에 보낸 SQL 목록을 돌려줍니다."""
        captured = []

        class RecordingSourceCursor(FakeSourceCursor):
            def execute(self, query, params):
                captured.append(query)
                super().execute(query, params)

            def fetchone(self):
                return (datetime(2026, 2, 1, 0, 10, 0), datetime(2026, 2, 1, 1, 50, 0))

        class RecordingSourceConn(FakeSourceConn):
            def cursor(self):
                return RecordingSourceCursor(self._rows, self._columns)

        old_cx = mu.cx_Oracle
        old_get_table_columns = mu.get_table_columns
        old_loader = mu._load_data_merge
        mu.cx_Oracle = DummyCxOracle
        mu.get_table_columns = lambda *_: []
        mu._load_data_merge = lambda *a, **k: (len(a[4]), 0)
        try:
            rows = [(1, datetime(2026, 2, 1, 0, 10, 0))]
            mu.migrate(
                table_name="TB",
                p_keys=p_keys,
                date_column_name="EVENT_TIME",
                fetchsize=100,
                start_date=datetime(2026, 2, 1, 0, 0, 0),
                end_date=datetime(2026, 2, 1, 2, 0, 0),
                source_conn=RecordingSourceConn(rows, ["ID", "EVENT_TIME"]),
                target_conn=FakeTargetConn(),
                hint_index_column="REG_DT",
                index_scan_gap_minutes=30,
            )
        finally:
            mu.cx_Oracle = old_cx
            mu.get_table_columns = old_get_table_columns
            mu._load_data_merge = old_loader
        return captured

    # --- 적재 묶음 크기 자동 조절 ---
    def _migrate_recording_fetches(self, counts, fetchsize, seconds_per_chunk=0.0, first_chunk_seconds=None):
        clock = [0.0]
        calls = [0]

        def loader(*args, **kwargs):
            calls[0] += 1
            clock[0] += first_chunk_seconds if (calls[0] == 1 and first_chunk_seconds is not None) else seconds_per_chunk
            return len(args[4]), 0

        conn = SlicedSourceConn(_rows_per_slice(counts), ["ID", "EVENT_TIME"])
        start = datetime(2026, 2, 1)
        with mock.patch.object(mu, "cx_Oracle", None), \
                mock.patch.object(mu, "get_table_columns", lambda *_: []), \
                mock.patch.object(mu, "_load_data_merge", loader), \
                mock.patch.object(mu, "time", types.SimpleNamespace(monotonic=lambda: clock[0])):
            result = mu.migrate(
                table_name="TB",
                p_keys=["ID"],
                date_column_name="EVENT_TIME",
                fetchsize=fetchsize,
                start_date=start,
                end_date=start + timedelta(hours=len(counts)),
                source_conn=conn,
                target_conn=object(),
            )
        return result, conn

    def test_fetch_size_carries_over_to_next_slice_and_never_exceeds_start(self):
        # 첫 묶음이 10초 걸려 500으로 줄고, 그다음은 빨라 750으로 다시 큽니다.
        # 다음 구간은 750에서 이어서 시작하고, 다시 키울 때도 처음 크기 1000을 넘지 않습니다(1125가 아님).
        result, conn = self._migrate_recording_fetches([1500, 1500], fetchsize=1000, first_chunk_seconds=10.0)
        self.assertEqual(result["processed"], 3000)
        self.assertEqual(conn.fetches, [[1000, 500, 750], [750, 1000, 1000]])
        self.assertEqual(conn.arraysizes, [1000, 750])

    def test_small_leftover_chunk_does_not_shrink_fetch_size(self):
        # 구간 끝에 남은 1행은 속도를 재기에 부족하므로 크기를 줄이지 않습니다.
        result, conn = self._migrate_recording_fetches([1001, 1001], fetchsize=1000)
        self.assertEqual(result["processed"], 2002)
        self.assertEqual(conn.fetches, [[1000, 1000, 1000], [1000, 1000, 1000]])

    def test_slow_chunk_still_shrinks_fetch_size(self):
        # 묶음마다 10초(목표 5초 초과)가 걸리면, 덜 찬 묶음이라도 크기를 줄입니다.
        result, conn = self._migrate_recording_fetches([1300], fetchsize=1000, seconds_per_chunk=10.0)
        self.assertEqual(result["processed"], 1300)
        self.assertEqual(conn.fetches, [[1000, 500, 250]])

    # --- 테이블 잠금 (서비스와 재처리 도구 동시 실행 막기) ---
    def _with_lock_dir(self):
        import tempfile
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        orig = getattr(mu, "TABLE_LOCK_DIR", None)
        mu.TABLE_LOCK_DIR = os.path.join(tmp.name, "logs", "locks")
        self.addCleanup(lambda: setattr(mu, "TABLE_LOCK_DIR", orig) if orig is not None else delattr(mu, "TABLE_LOCK_DIR"))
        return tmp.name

    def test_table_run_lock_is_exclusive_per_table_and_released(self):
        self._with_lock_dir()
        with mu.table_run_lock("TB_A") as first:
            self.assertTrue(first)
            with mu.table_run_lock("tb_a") as second:  # 같은 테이블(대소문자 무시)은 못 잡음
                self.assertFalse(second)
            with mu.table_run_lock("TB_B") as other:  # 다른 테이블은 잡힘
                self.assertTrue(other)
        with mu.table_run_lock("TB_A") as again:  # 끝나면 풀림
            self.assertTrue(again)

    def test_table_run_lock_blocks_other_process_until_it_exits(self):
        import subprocess
        import sys
        tmp = self._with_lock_dir()
        child_code = (
            "import sys\n"
            "sys.path.insert(0, sys.argv[1])\n"
            "import migration_utils as mu\n"
            "mu.TABLE_LOCK_DIR = sys.argv[2]\n"
            "with mu.table_run_lock('TB_X') as got:\n"
            "    print('LOCKED' if got else 'BUSY', flush=True)\n"
            "    sys.stdin.readline()\n"
        )
        proj = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        proc = subprocess.Popen([sys.executable, "-c", child_code, proj, mu.TABLE_LOCK_DIR],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, cwd=tmp)
        try:
            self.assertEqual(proc.stdout.readline().strip(), "LOCKED")
            with mu.table_run_lock("TB_X") as got:
                self.assertFalse(got)  # 다른 프로그램이 잡고 있음
            proc.stdin.write("\n")
            proc.stdin.flush()
            proc.wait(20)
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.stdin.close()
            proc.stdout.close()
        with mu.table_run_lock("TB_X") as got:
            self.assertTrue(got)  # 그 프로그램이 끝나면 잡힘

    def test_table_run_lock_reports_false_when_lock_file_cannot_open(self):
        tmp = self._with_lock_dir()
        blocker = os.path.join(tmp, "not_a_dir")
        open(blocker, "w").close()
        mu.TABLE_LOCK_DIR = blocker  # 폴더 자리에 파일이 있어 잠금 폴더를 못 만듦
        with self.assertLogs(level="ERROR"):
            with mu.table_run_lock("TB_A") as got:
                self.assertFalse(got)

    # --- 저장 지점 저장 결과 ---
    def _with_sync_file(self):
        import tempfile, threading
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        orig = mu.LAST_SYNC_TIME_FILE
        mu.LAST_SYNC_TIME_FILE = os.path.join(tmp.name, "last_sync.json")
        self.addCleanup(setattr, mu, "LAST_SYNC_TIME_FILE", orig)
        return threading.Lock()

    def test_update_last_sync_time_returns_true_when_saved(self):
        lock = self._with_sync_file()
        when = datetime(2026, 2, 1, 1, 2, 3)
        self.assertIs(mu.update_last_sync_time("tb", when, lock), True)
        self.assertEqual(mu.get_last_sync_time("TB", lock), when)

    def test_update_last_sync_time_returns_false_when_save_fails(self):
        lock = self._with_sync_file()

        def broken(*a, **k):
            raise OSError("disk full")

        with mock.patch.object(mu, "atomic_write_json", broken), self.assertLogs(level="ERROR"):
            self.assertIs(mu.update_last_sync_time("TB", datetime(2026, 2, 1), lock), False)
        self.assertFalse(os.path.exists(mu.LAST_SYNC_TIME_FILE))

    def test_no_pk_ignores_hint_index_column_to_match_delete_range(self):
        # PK 없는 테이블: DELETE는 날짜 조건만 쓰므로 SELECT에도 힌트 조건이 붙으면 안 됩니다(데이터 유실 방지).
        captured = self._run_migrate_capturing_source_sql(p_keys=[])
        self.assertTrue(captured)
        for sql in captured:
            self.assertNotIn('"REG_DT"', sql)

    def test_pk_table_still_uses_hint_index_column(self):
        captured = self._run_migrate_capturing_source_sql(p_keys=["ID"])
        self.assertTrue(any('"REG_DT"' in sql for sql in captured))


class ThickModeTests(unittest.TestCase):
    def _patch(self, lib_dir="", env=None, init_error=None):
        import database as db

        driver = mock.Mock()
        driver.clientversion.return_value = (19, 28, 0, 0, 0)
        driver.init_oracle_client.side_effect = init_error
        env_vars = {k: v for k, v in os.environ.items() if k != "ORACLE_CLIENT_LIB_DIR"}
        if env is not None:
            env_vars["ORACLE_CLIENT_LIB_DIR"] = env
        for patcher in (
            mock.patch.object(db, "cx_Oracle", driver),
            mock.patch.object(db, "_thick_mode_ready", False),
            mock.patch.object(db.app_config, "ORACLE_CLIENT_LIB_DIR", lib_dir, create=True),
            mock.patch.dict(os.environ, env_vars, clear=True),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        return db, driver

    CONFIG = {"user": "u", "password": "p", "dsn": "d"}

    def test_thin_mode_by_default(self):
        db, driver = self._patch()
        db.get_db_connection(self.CONFIG)
        driver.init_oracle_client.assert_not_called()
        self.assertIn("ORACLE_CLIENT_LIB_DIR", db.thick_mode_hint(Exception("DPY-3010: connections to this server version")))
        self.assertEqual(db.thick_mode_hint(Exception("ORA-01017: invalid username/password")), "")

    def test_thick_mode_initialized_once_before_first_connection(self):
        db, driver = self._patch(lib_dir="C:/from_config", env='"C:/from env"')
        db.get_session_pool(self.CONFIG)
        db.get_db_connection(self.CONFIG)
        driver.init_oracle_client.assert_called_once_with(lib_dir="C:/from env")
        names = [c[0] for c in driver.method_calls]
        self.assertLess(names.index("init_oracle_client"), names.index("create_pool"))
        self.assertEqual(db.thick_mode_hint(Exception("DPY-3010")), "")

    def test_thick_mode_failure_does_not_fall_back_to_thin(self):
        db, driver = self._patch(lib_dir="C:/wrong", init_error=Exception("DPI-1047: Cannot locate"))
        with self.assertRaisesRegex(RuntimeError, "C:/wrong.*DPI-1047"):
            db.get_db_connection(self.CONFIG)
        driver.connect.assert_not_called()

    def test_thick_mode_connect_errors_count_as_connection_errors(self):
        for code in ("ORA-12545", "ORA-12560", "ORA-01034", "ORA-12541"):
            self.assertTrue(mu.is_connection_error(Exception(f"{code}: x")), code)
        self.assertFalse(mu.is_connection_error(Exception("ORA-00001: unique constraint")))


if __name__ == "__main__":
    unittest.main()
