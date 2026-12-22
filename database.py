import logging
import os
import re
import threading
from datetime import datetime
import config as app_config
from config import SOURCE_DB_CONFIG, TARGET_DB_CONFIG, LAST_SYNC_TIME_FILE

_SAFE_IDENT_RE = re.compile(r'^[A-Za-z0-9_$#]+$')

try:
    import oracledb
    # cx_Oracle과의 호환성을 위해 별칭 설정
    cx_Oracle = oracledb
    # 기본은 Thin 모드(Oracle Client 불필요), ORACLE_CLIENT_LIB_DIR을 설정하면 Thick 모드
except ImportError:
    try:
        import cx_Oracle
    except ImportError:
        cx_Oracle = None
        logging.error("oracledb 또는 cx_Oracle 모듈이 설치되지 않았습니다.")

_client_init_lock = threading.Lock()
_thick_mode_ready = False

# Thin 모드로는 접속할 수 없고 Thick 모드가 필요한 오류
THICK_REQUIRED_CODES = (
    "DPY-3001",   # Thin 모드가 지원하지 않는 기능(네트워크 암호화 등)
    "DPY-3010",   # 12.1보다 오래된 DB
    "DPY-3015",   # 오래된 비밀번호 방식(10G)
    "ORA-12660",  # 네트워크 암호화 설정이 맞지 않음
)


def get_client_lib_dir():
    """Thick 모드에 쓸 Oracle Client 폴더를 반환합니다. 빈 문자열이면 Thin 모드입니다."""
    value = os.environ.get("ORACLE_CLIENT_LIB_DIR") or getattr(app_config, "ORACLE_CLIENT_LIB_DIR", "") or ""
    return value.strip().strip('"')


def ensure_client_mode():
    """ORACLE_CLIENT_LIB_DIR이 있으면 첫 연결 전에 Thick 모드를 켭니다. 모드는 프로그램 전체에 한 번만 정할 수 있습니다.

    켜지 못하면 Thin 모드로 넘어가지 않고 오류를 냅니다. Thin 모드로 연결하면 원인과 다른 오류가 나와 헷갈리기 때문입니다.
    """
    global _thick_mode_ready
    lib_dir = get_client_lib_dir()
    if not lib_dir or _thick_mode_ready or not hasattr(cx_Oracle, "init_oracle_client"):
        return
    with _client_init_lock:
        if _thick_mode_ready:
            return
        try:
            if lib_dir.lower() == "auto":  # PATH(Windows)나 LD_LIBRARY_PATH(Linux)에서 찾기
                cx_Oracle.init_oracle_client()
            else:
                cx_Oracle.init_oracle_client(lib_dir=lib_dir)
        except Exception as e:
            raise RuntimeError(
                f"Oracle Client를 불러오지 못해 Thick 모드를 켤 수 없습니다 (ORACLE_CLIENT_LIB_DIR={lib_dir!r}). "
                "oci.dll이 들어 있는 폴더인지, 파이썬과 Oracle Client가 모두 64비트인지, "
                f"Visual C++ 재배포 패키지가 설치되어 있는지 확인하세요. 원인: {e}"
            ) from e
        _thick_mode_ready = True
        version = ".".join(str(v) for v in cx_Oracle.clientversion())
        logging.info(f"Oracle Thick 모드를 사용합니다. (Oracle Client {version})")


def thick_mode_hint(exc):
    """Thin 모드라서 생긴 접속 오류이면 해결 방법을, 아니면 빈 문자열을 반환합니다."""
    if _thick_mode_ready or not any(code in str(exc) for code in THICK_REQUIRED_CODES):
        return ""
    return (
        " -> Thin 모드로는 접속할 수 없는 DB입니다. Oracle Instant Client를 설치하고 "
        "ORACLE_CLIENT_LIB_DIR에 그 폴더를 지정하세요 (README의 'Thick 모드' 참고)."
    )


def get_db_connection(config):
    """지정된 설정으로 데이터베이스 연결을 생성합니다."""
    if cx_Oracle is None:
        raise ImportError("Oracle 접속 라이브러리(oracledb/cx_Oracle)가 설치되어 있지 않습니다.")
    ensure_client_mode()

    try:
        # oracledb 2.x+ 에서는 connect 파라미터가 약간 다를 수 있으나 기본은 호환됨
        conn = cx_Oracle.connect(
            user=config['user'],
            password=config['password'],
            dsn=config['dsn']
        )
        logging.info(f"성공적으로 Oracle DB에 연결되었습니다. (DSN: {config['dsn']})")
        return conn
    except Exception as e:
        logging.error(f"Oracle DB 연결 중 오류 발생 (DSN: {config['dsn']}): {e}{thick_mode_hint(e)}")
        raise

def get_session_pool(config, min_conn=1, max_conn=10):
    """지정된 설정으로 Oracle 세션 풀을 생성합니다."""
    if cx_Oracle is None:
        raise ImportError("Oracle 접속 라이브러리가 없어 세션 풀을 생성할 수 없습니다.")
    ensure_client_mode()

    try:
        # oracledb와 cx_Oracle의 SessionPool 파라미터 호환성 처리
        if hasattr(cx_Oracle, 'create_pool'): # oracledb 방식
            pool = cx_Oracle.create_pool(
                user=config['user'],
                password=config['password'],
                dsn=config['dsn'],
                min=min_conn,
                max=max_conn,
                increment=1,
                getmode=cx_Oracle.SPOOL_ATTRVAL_WAIT,
                ping_interval=60
            )
        else: # cx_Oracle 방식
            pool = cx_Oracle.SessionPool(
                user=config['user'],
                password=config['password'],
                dsn=config['dsn'],
                min=min_conn,
                max=max_conn,
                increment=1,
                encoding="UTF-8",
                threaded=True,
                getmode=cx_Oracle.SPOOL_ATTRVAL_WAIT,
                ping_interval=60
            )
        logging.info(f"Oracle 세션 풀이 생성되었습니다. (DSN: {config['dsn']}, Max: {max_conn})")
        return pool
    except Exception as e:
        logging.error(f"세션 풀 생성 중 오류 발생: {e}{thick_mode_hint(e)}")
        raise

def get_db_current_time(pool_or_conn=None, fallback=True):
    """Oracle DB 서버의 현재 시각(naive TIMESTAMP)을 조회합니다. 실패 시 fallback=True면 로컬 시각, False면 None을 반환합니다."""
    if pool_or_conn is None:
        return datetime.now() if fallback else None

    conn = None
    acquired_from_pool = False
    try:
        if hasattr(pool_or_conn, "acquire"):
            conn = pool_or_conn.acquire()
            acquired_from_pool = True
        else:
            conn = pool_or_conn

        with conn.cursor() as cursor:
            cursor.execute("SELECT CAST(SYSTIMESTAMP AS TIMESTAMP) FROM DUAL")
            row = cursor.fetchone()
            if row and isinstance(row[0], datetime):
                return row[0].replace(tzinfo=None)
    except Exception as e:
        logging.warning(f"DB 서버 시각 조회 실패 ({'로컬 시각으로 대체' if fallback else '대체하지 않음'}): {e}{thick_mode_hint(e)}")
    finally:
        if acquired_from_pool and conn is not None:
            try:
                pool_or_conn.release(conn)
            except Exception:
                pass
    return datetime.now() if fallback else None

def _get_db_user(connection):
    """안전하게 DB 사용자명을 가져옵니다. (connection.username이 None인 경우 대비)"""
    try:
        if hasattr(connection, 'username') and connection.username:
            return connection.username.upper()
        
        with connection.cursor() as cursor:
            cursor.execute("SELECT USER FROM DUAL")
            row = cursor.fetchone()
            if row:
                return row[0].upper()
    except Exception as e:
        logging.warning(f"DB 사용자명 조회 실패: {e}")
    return None

def _parse_owner_and_table(connection, table_name):
    """테이블명에서 스키마(owner)와 순수 테이블명을 대문자로 분리합니다."""
    if "." in table_name:
        parts = table_name.split(".", 1)
        return parts[0].strip().upper(), parts[1].strip().upper()
    return _get_db_user(connection), table_name.strip().upper()

def get_upsert_keys(connection, table_name):
    """지능형 PK 탐지 로직"""
    owner, table_name_upper = _parse_owner_and_table(connection, table_name)
    if not owner: return []

    query = """
    SELECT cols.column_name, cons.constraint_type, cons.constraint_name
    FROM all_constraints cons
    JOIN all_cons_columns cols ON cons.owner = cols.owner AND cons.constraint_name = cols.constraint_name
    WHERE cons.owner = :owner AND cons.table_name = :table_name
      AND cons.constraint_type IN ('P', 'U') AND cons.status = 'ENABLED'
    ORDER BY cons.constraint_type, cons.constraint_name, cols.position
    """
    try:
        with connection.cursor() as cursor:
            cursor.execute(query, {'owner': owner, 'table_name': table_name_upper})
            rows = cursor.fetchall()
            if rows:
                pk_rows = [r[0] for r in rows if r[1] == 'P']
                if pk_rows:
                    return pk_rows
                # PK가 없는 경우 첫 번째 Unique 제약조건의 모든 컬럼을 반환 (복합 UK 지원)
                first_uk_name = rows[0][2] if len(rows[0]) > 2 else None
                if first_uk_name is not None:
                    return [r[0] for r in rows if r[1] == 'U' and r[2] == first_uk_name]
                return [r[0] for r in rows if r[1] == 'U']

        candidate_keywords = ['ID', 'NO', 'CD', 'CODE', 'SEQ', 'NUM', 'KEY']
        candidate_query = """
        SELECT column_name FROM all_tab_columns 
        WHERE owner = :owner AND table_name = :table_name AND nullable = 'N'
        """
        with connection.cursor() as cursor:
            cursor.execute(candidate_query, {'owner': owner, 'table_name': table_name_upper})
            candidates = [r[0] for r in cursor.fetchall() if any(kw in r[0].upper() for kw in candidate_keywords)]
            
            for col in candidates:
                if not (_SAFE_IDENT_RE.match(col) and _SAFE_IDENT_RE.match(owner) and _SAFE_IDENT_RE.match(table_name_upper)):
                    continue
                prof_query = f'SELECT 1 FROM (SELECT "{col}" FROM "{owner}"."{table_name_upper}" GROUP BY "{col}" HAVING COUNT(*) > 1) WHERE ROWNUM = 1'
                try:
                    cursor.execute(prof_query)
                    if cursor.fetchone() is None:
                        return [col]
                except Exception:
                    continue
        return []
    except Exception as e:
        logging.error(f"[{table_name}] PK 탐색 중 오류: {e}")
        return []

def get_table_columns(connection, table_name):
    """컬럼 정보 조회"""
    owner, table_name_upper = _parse_owner_and_table(connection, table_name)
    if owner:
        query = """
        SELECT column_name, data_type, data_length
        FROM all_tab_columns
        WHERE owner = :owner AND table_name = :table_name
        ORDER BY column_id
        """
        try:
            with connection.cursor() as cursor:
                cursor.execute(query, {'owner': owner, 'table_name': table_name_upper})
                return cursor.fetchall()
        except Exception as e:
            logging.warning(f"[{table_name}] 컬럼 조회 실패: {e}")
            return []
    return []
