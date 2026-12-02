import os

try:
    import oracledb as cx_Oracle
except ImportError:
    import cx_Oracle

SYSTEM_CONFIG = {
    'user': os.getenv('ORACLE_SYSTEM_USER', 'SYSTEM'),
    'password': os.getenv('ORACLE_SYSTEM_PASSWORD', 'oracle'),
    'dsn': os.getenv('SOURCE_DB_DSN', '127.0.0.1:1521/XE'),
}
SYSTEM_CONFIG_TARGET = {
    'user': os.getenv('ORACLE_SYSTEM_USER', 'SYSTEM'),
    'password': os.getenv('ORACLE_SYSTEM_PASSWORD', 'oracle'),
    'dsn': os.getenv('TARGET_DB_DSN', '127.0.0.1:1522/XE'),
}


def cleanup_system_schema(config, label):
    print(f"Cleaning up SYSTEM schema on {label}...")
    conn = None
    try:
        conn = cx_Oracle.connect(**config)
        with conn.cursor() as cursor:
            tables_to_drop = [f"TB_SENSOR_{i:03d}" for i in range(1, 51)]
            tables_to_drop.extend(["TB_SENSOR_DATA", "TB_USER", "TB_LOG"])

            for table in tables_to_drop:
                try:
                    cursor.execute(f"DROP TABLE {table} PURGE")
                    print(f"  Dropped: {table}")
                except Exception as e:
                    if "ORA-00942" not in str(e):
                        print(f"  Error dropping {table}: {e}")

        conn.commit()
        print(f"Cleanup finished on {label}.\n")
    except Exception as e:
        print(f"Failed to connect to {label}: {e}")
    finally:
        if conn:
            conn.close()


if __name__ == "__main__":
    cleanup_system_schema(SYSTEM_CONFIG, "Source DB")
    cleanup_system_schema(SYSTEM_CONFIG_TARGET, "Target DB")
