import os
import sys

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

try:
    import oracledb as cx_Oracle
except ImportError:
    import cx_Oracle

from config import SOURCE_DB_CONFIG


def add_data():
    conn = None
    try:
        conn = cx_Oracle.connect(**SOURCE_DB_CONFIG)
        with conn.cursor() as cursor:
            cursor.execute("INSERT INTO TB_USER (USER_ID, USER_NAME, AGE, REG_DT) VALUES ('user3', 'Charlie', 22, SYSDATE)")
        conn.commit()
        print("Successfully added 'user3' to Source DB.")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        if conn:
            conn.close()


if __name__ == "__main__":
    add_data()
