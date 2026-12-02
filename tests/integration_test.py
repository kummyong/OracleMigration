import unittest
import sys
try:
    import oracledb as cx_Oracle
except ImportError:
    try:
        import cx_Oracle
    except ImportError:
        cx_Oracle = None
import os
import json
import time
from datetime import datetime, timedelta

# 프로젝트 루트 경로 추가
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

# 실제 모듈 임포트
from migration_utils import migrate

# 테스트용 설정 (docker-compose와 일치해야 함)
TEST_SOURCE_DSN = "127.0.0.1:1521/XE"
TEST_TARGET_DSN = "127.0.0.1:1522/XE"
TEST_USER = "DB_TESTER"
TEST_PW = "test_password"


class IntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        """Docker DB가 뜰 때까지 대기"""
        cls.source_conn = None
        cls.target_conn = None

        print("Waiting for Oracle DBs to be ready...")
        max_retries = 40
        for i in range(max_retries):
            try:
                cls.source_conn = cx_Oracle.connect(
                    user=TEST_USER, password=TEST_PW, dsn=TEST_SOURCE_DSN
                )
                cls.target_conn = cx_Oracle.connect(
                    user=TEST_USER, password=TEST_PW, dsn=TEST_TARGET_DSN
                )
                print("\nOracle DB Connected!")
                break
            except cx_Oracle.Error as e:
                print(f".", end="", flush=True)
                time.sleep(5)

        if not cls.source_conn or not cls.target_conn:
            print("\n")
            raise Exception(
                "Failed to connect to Oracle DBs after long wait. Check container logs."
            )

    @classmethod
    def tearDownClass(cls):
        if cls.source_conn:
            cls.source_conn.close()
        if cls.target_conn:
            cls.target_conn.close()

    def test_1_auto_config_generation(self):
        """init_config.py 및 database.py의 지능형 PK 탐지 검증"""
        cursor = self.source_conn.cursor()
        from init_config import get_all_tables
        from database import get_upsert_keys

        tables = get_all_tables(cursor, TEST_USER)
        print(f"\nDetected tables for {TEST_USER}: {tables}")

        self.assertIn("TB_USER", tables)
        self.assertIn("TB_LOG", tables)

        # 지능형 PK 탐지 테스트 (TB_LOG는 PK가 없으나 LOG_ID를 가상 PK로 찾는지 확인)
        log_pk = get_upsert_keys(self.source_conn, "TB_LOG")
        print(f"Detected PK for TB_LOG: {log_pk}")
        self.assertIn("LOG_ID", log_pk)

    def test_2_adaptive_chunking(self):
        """데이터 동기화 및 자율 주행 청킹(Adaptive Chunking) 검증"""
        from migration_utils import migrate

        # 대량 테이블 중 하나 선택
        table_name = "TB_SENSOR_001"
        with self.source_conn.cursor() as cur:
            cur.execute(f"SELECT MIN(EVENT_TIME), MAX(EVENT_TIME) FROM {table_name}")
            min_ts, max_ts = cur.fetchone()
        last_sync = (min_ts - timedelta(hours=1)) if min_ts else datetime(2000, 1, 1)
        sync_start_time = (max_ts + timedelta(hours=1)) if max_ts else datetime.now()

        print(f"\nMigrating {table_name} with Adaptive Chunking...")
        # 초기 fetchsize 5000으로 시작
        result = migrate(
            table_name,
            ["SENSOR_ID"],
            "EVENT_TIME",
            5000,
            last_sync,
            sync_start_time,
            self.source_conn,
            self.target_conn,
        )

        print(f"Migration Result: {result}")
        self.assertEqual(result["errors"], 0)
        self.assertGreaterEqual(result["processed"], 100000)

    def test_3_pkless_delete_then_insert_atomic(self):
        """PK 없는 테이블(TB_LOG)의 Delete-then-Insert 동기화 검증"""
        from migration_utils import migrate

        now = datetime.now().replace(microsecond=0)
        t1 = now - timedelta(minutes=10)
        t2 = now - timedelta(minutes=5)

        with self.source_conn.cursor() as s_cur, self.target_conn.cursor() as t_cur:
            s_cur.execute("DELETE FROM TB_LOG")
            t_cur.execute("DELETE FROM TB_LOG")
            s_cur.execute(
                "INSERT INTO TB_LOG (LOG_ID, MSG, LOG_DT) VALUES (:1, :2, :3)",
                ["L1", "fresh_msg_1", t1],
            )
            s_cur.execute(
                "INSERT INTO TB_LOG (LOG_ID, MSG, LOG_DT) VALUES (:1, :2, :3)",
                ["L2", "fresh_msg_2", t2],
            )
            # Target에 동일 구간의 기존 중복/구버전 데이터 삽입
            t_cur.execute(
                "INSERT INTO TB_LOG (LOG_ID, MSG, LOG_DT) VALUES (:1, :2, :3)",
                ["L1", "stale_msg", t1],
            )
            self.source_conn.commit()
            self.target_conn.commit()

        result = migrate(
            "TB_LOG",
            [],
            "LOG_DT",
            100,
            now - timedelta(minutes=20),
            now,
            self.source_conn,
            self.target_conn,
        )

        self.assertEqual(result["errors"], 0)
        self.assertEqual(result["processed"], 2)

        with self.target_conn.cursor() as t_cur:
            t_cur.execute("SELECT LOG_ID, MSG FROM TB_LOG ORDER BY LOG_ID")
            rows = t_cur.fetchall()
        self.assertEqual(rows, [("L1", "fresh_msg_1"), ("L2", "fresh_msg_2")])

    def test_4_clob_schema_diff_and_empty_slice_jump(self):
        """실제 Oracle에서 CLOB MERGE, Source/Target 스키마 차이 교집합, 빈 슬라이스 점프, DB 시각 조회 검증"""
        from database import get_db_current_time
        from migration_utils import migrate

        db_now = get_db_current_time(self.source_conn)
        self.assertIsInstance(db_now, datetime)

        with self.source_conn.cursor() as s_cur, self.target_conn.cursor() as t_cur:
            s_cur.execute("BEGIN EXECUTE IMMEDIATE 'DROP TABLE TB_DOC_CLOB PURGE'; EXCEPTION WHEN OTHERS THEN NULL; END;")
            t_cur.execute("BEGIN EXECUTE IMMEDIATE 'DROP TABLE TB_DOC_CLOB PURGE'; EXCEPTION WHEN OTHERS THEN NULL; END;")

            # Source에는 SRC_EXTRA, Target에는 TGT_EXTRA 컬럼을 각각 다르게 추가해 교집합 매핑 검증
            s_cur.execute(
                "CREATE TABLE TB_DOC_CLOB ("
                "DOC_ID VARCHAR2(20) PRIMARY KEY, "
                "BODY CLOB, "
                "SRC_EXTRA VARCHAR2(20), "
                "UPD_DT TIMESTAMP)"
            )
            t_cur.execute(
                "CREATE TABLE TB_DOC_CLOB ("
                "DOC_ID VARCHAR2(20) PRIMARY KEY, "
                "BODY CLOB, "
                "TGT_EXTRA VARCHAR2(20), "
                "UPD_DT TIMESTAMP)"
            )

            t1 = db_now - timedelta(minutes=5)
            large_clob_v1 = "A" * 6000
            large_clob_v2 = "B" * 6500

            s_cur.execute(
                "INSERT INTO TB_DOC_CLOB (DOC_ID, BODY, SRC_EXTRA, UPD_DT) VALUES (:1, :2, :3, :4)",
                ["D1", large_clob_v2, "src_meta", t1],
            )
            s_cur.execute(
                "INSERT INTO TB_DOC_CLOB (DOC_ID, BODY, SRC_EXTRA, UPD_DT) VALUES (:1, :2, :3, :4)",
                ["D2", "short_clob", "src_meta", t1],
            )
            t_cur.execute(
                "INSERT INTO TB_DOC_CLOB (DOC_ID, BODY, TGT_EXTRA, UPD_DT) VALUES (:1, :2, :3, :4)",
                ["D1", large_clob_v1, "keep_me", t1 - timedelta(hours=1)],
            )
            self.source_conn.commit()
            self.target_conn.commit()

        # 30일 전부터 조회하더라도 MIN/MAX 점프로 즉시 처리되는지 확인
        t_start = time.monotonic()
        result = migrate(
            "TB_DOC_CLOB",
            ["DOC_ID"],
            "UPD_DT",
            100,
            db_now - timedelta(days=30),
            db_now + timedelta(minutes=1),
            self.source_conn,
            self.target_conn,
        )
        elapsed = time.monotonic() - t_start

        self.assertEqual(result["errors"], 0)
        self.assertEqual(result["processed"], 2)
        self.assertLess(elapsed, 2.0)

        with self.target_conn.cursor() as t_cur:
            t_cur.execute("SELECT DOC_ID, DBMS_LOB.GETLENGTH(BODY), TGT_EXTRA FROM TB_DOC_CLOB ORDER BY DOC_ID")
            rows = t_cur.fetchall()
        self.assertEqual(rows, [("D1", 6500, "keep_me"), ("D2", 10, None)])

        with self.source_conn.cursor() as s_cur, self.target_conn.cursor() as t_cur:
            s_cur.execute("BEGIN EXECUTE IMMEDIATE 'DROP TABLE TB_DOC_CLOB PURGE'; EXCEPTION WHEN OTHERS THEN NULL; END;")
            t_cur.execute("BEGIN EXECUTE IMMEDIATE 'DROP TABLE TB_DOC_CLOB PURGE'; EXCEPTION WHEN OTHERS THEN NULL; END;")


if __name__ == "__main__":
    unittest.main()
