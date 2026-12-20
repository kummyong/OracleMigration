"""건너뛴 구간(logs/skipped_ranges.jsonl)을 원인을 고친 뒤 다시 옮기는 도구입니다.

사용법:
  python reprocess_skipped.py --list
  python reprocess_skipped.py --run 번호 [--force] [--again]

--force: 테이블이 중지되지 않았어도 실행합니다(서비스가 꺼져 있을 때만 쓰세요). 서비스가 이 테이블을 처리하는 중이면 --force를 붙여도 실행하지 않습니다.
--again: 이미 다시 처리한 구간을 한 번 더 처리합니다.
저장 지점(last_sync.json)은 바꾸지 않습니다.
"""

import argparse
import json
import logging
import os
from datetime import datetime

import realtime_sync_service as rss


def _reprocessed_file():
    return os.path.join(os.path.dirname(rss.SKIPPED_RANGES_FILE), "reprocessed_ranges.jsonl")


def _entry_key(entry):
    return (
        str(entry.get("table_name", "")).upper(),
        entry.get("skipped_from"),
        entry.get("skipped_to"),
        entry.get("recorded_at"),
    )


def _read_jsonl(path):
    if not os.path.exists(path):
        return []
    items = []
    with open(path, "r", encoding="utf-8") as f:
        for line_no, raw_line in enumerate(f, 1):
            line = raw_line.strip()
            if not line:
                continue
            try:
                items.append(json.loads(line))
            except json.JSONDecodeError as e:
                logging.warning(f"{path} {line_no}번째 줄을 읽지 못해 건너뜁니다: {e}")
    return items


def load_entries():
    entries = _read_jsonl(rss.SKIPPED_RANGES_FILE)
    done = {_entry_key(r) for r in _read_jsonl(_reprocessed_file()) if r.get("errors") == 0}
    return entries, done


def list_entries(entries, done):
    if not entries:
        print("건너뛴 구간 기록이 없습니다.")
        return
    for idx, e in enumerate(entries, 1):
        status = "처리 완료" if _entry_key(e) in done else "미처리"
        print(
            f"{idx}. [{status}] {e.get('table_name')} {e.get('skipped_from')} ~ {e.get('skipped_to')} "
            f"(오류 {e.get('error_count')}건, 사유 {e.get('reason')}, 기록 {e.get('recorded_at')})"
        )


def _find_table_config(table_name):
    configs = rss.load_table_configs() or []
    target = table_name.upper()
    for cfg in configs:
        if cfg.get("table_name", "").upper() == target:
            return dict(cfg)
    return None


def _is_paused(table_config):
    if table_config.get("enabled", True) is False:
        return True
    if rss.load_service_config().get("service_running", False) is False:
        return True
    return False


def _append_result(entry, result):
    path = _reprocessed_file()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    record = {
        "reprocessed_at": datetime.now().isoformat(),
        "table_name": entry.get("table_name"),
        "skipped_from": entry.get("skipped_from"),
        "skipped_to": entry.get("skipped_to"),
        "recorded_at": entry.get("recorded_at"),
        "processed": result["processed"],
        "errors": result["errors"],
    }
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def reprocess(entry, done, force=False, again=False):
    table_name = entry.get("table_name") or ""
    if _entry_key(entry) in done and not again:
        print("이미 다시 처리한 구간입니다. 한 번 더 하려면 --again을 붙이세요.")
        return 1

    cfg = _find_table_config(table_name)
    if cfg is None:
        print(f"[{table_name}] tables_config.json에 없는 테이블입니다.")
        return 1

    if not rss._has_valid_date_column(cfg):
        print(f"[{table_name}] date_column이 지정되지 않아 다시 처리할 수 없습니다.")
        return 1

    if not force and not _is_paused(cfg):
        print(
            f"[{table_name}] 서비스가 이 테이블을 동기화하는 중일 수 있습니다. "
            "대시보드에서 이 테이블을 [중지]하거나 [전체 중지]하고, 진행 중인 회차가 끝난 뒤 다시 실행하세요. "
            "서비스가 꺼져 있다면 --force를 붙이세요."
        )
        return 1

    try:
        start = datetime.fromisoformat(entry["skipped_from"])
        end = datetime.fromisoformat(entry["skipped_to"])
    except (KeyError, TypeError, ValueError):
        print(f"[{table_name}] 구간 시각을 읽을 수 없습니다.")
        return 1

    if start >= end:
        print(f"[{table_name}] 구간 시작이 끝보다 늦거나 같습니다.")
        return 1

    enriched = rss.enrich_table_configs([cfg])
    if not enriched:
        print(f"[{table_name}] 테이블 설정을 준비하지 못했습니다.")
        return 1
    cfg = enriched[0]

    with rss.table_run_lock(cfg["table_name"]) as locked:
        if not locked:
            print(
                f"[{table_name}] 서비스가 지금 이 테이블을 처리하고 있습니다(회차 또는 재조정). "
                "끝난 뒤 다시 실행하세요."
            )
            return 1

        print(f"[{table_name}] {start.isoformat()} ~ {end.isoformat()} 구간을 다시 옮깁니다...")

        source_conn = target_conn = None
        try:
            source_conn = rss.get_db_connection(rss.SOURCE_DB_CONFIG)
            target_conn = rss.get_db_connection(rss.TARGET_DB_CONFIG)
            result = rss.migrate(
                table_name=cfg["table_name"],
                p_keys=cfg["primary_keys"],
                date_column_name=cfg["date_column"],
                fetchsize=rss.FETCH_SIZE,
                start_date=start,
                end_date=end,
                source_conn=source_conn,
                target_conn=target_conn,
                hint_index_column=cfg.get("hint_index_column"),
                index_scan_gap_minutes=rss._cfg_number(cfg, "index_scan_gap_minutes", 0),
                hint=cfg.get("hint"),
            )
        except Exception as e:
            print(f"[{table_name}] 다시 처리하지 못했습니다: {e}")
            return 1
        finally:
            for conn in (source_conn, target_conn):
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

    _append_result(entry, result)

    if result["errors"] == 0:
        print(f"[{table_name}] 다시 처리 완료: {result['processed']}건 처리, 오류 0건")
        return 0
    print(
        f"[{table_name}] 다시 처리 중 오류 {result['errors']}건 ({result['processed']}건 처리). "
        "원인을 고친 뒤 다시 실행하세요. 이 구간은 '미처리'로 남습니다."
    )
    return 1


def main(argv=None):
    parser = argparse.ArgumentParser(description="건너뛴 구간을 다시 옮깁니다.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--list", action="store_true", help="건너뛴 구간 목록과 처리 상태를 봅니다.")
    group.add_argument("--run", type=int, metavar="번호", help="목록의 번호에 해당하는 구간을 다시 옮깁니다.")
    parser.add_argument("--force", action="store_true", help="테이블이 중지되지 않았어도 실행합니다(서비스가 꺼져 있을 때만).")
    parser.add_argument("--again", action="store_true", help="이미 다시 처리한 구간을 한 번 더 처리합니다.")

    args = parser.parse_args(argv)
    entries, done = load_entries()

    if args.list:
        list_entries(entries, done)
        return 0

    if args.run < 1 or args.run > len(entries):
        print(f"번호가 범위를 벗어났습니다. (1~{len(entries)})")
        return 2

    if not rss.check_credentials_env():
        return 1

    return reprocess(entries[args.run - 1], done, force=args.force, again=args.again)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    raise SystemExit(main())
