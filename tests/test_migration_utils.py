import unittest
from datetime import datetime, timedelta
import types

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

    def test_no_pk_ignores_hint_index_column_to_match_delete_range(self):
        # PK 없는 테이블: DELETE는 날짜 조건만 쓰므로 SELECT에도 힌트 조건이 붙으면 안 됩니다(데이터 유실 방지).
        captured = self._run_migrate_capturing_source_sql(p_keys=[])
        self.assertTrue(captured)
        for sql in captured:
            self.assertNotIn('"REG_DT"', sql)

    def test_pk_table_still_uses_hint_index_column(self):
        captured = self._run_migrate_capturing_source_sql(p_keys=["ID"])
        self.assertTrue(any('"REG_DT"' in sql for sql in captured))


if __name__ == "__main__":
    unittest.main()
