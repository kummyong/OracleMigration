# dashboard_generator.py
import html
import logging
import os
import threading

HTML_TEMPLATE = """
<!DOCTYPE html>
<html lang="ko">
<head>
    <meta charset="UTF-8">
    <meta http-equiv="refresh" content="{refresh_interval}">
    <title>DB Sync Status</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; margin: 0; padding: 0; background-color: #f4f7f9; color: #333; }}
        .container {{ max-width: 1200px; margin: 40px auto; background: white; padding: 25px 40px; border-radius: 8px; box-shadow: 0 4px 10px rgba(0,0,0,0.05); }}
        .header-flex {{ display: flex; justify-content: space-between; align-items: center; border-bottom: 2px solid #e9ecef; margin-bottom: 20px; padding-bottom: 10px; }}
        h1 {{ color: #2c3e50; margin: 0; font-size: 2em; }}
        h2 {{ color: #2c3e50; font-size: 1.5em; margin-top: 30px; border-bottom: 1px solid #eee; padding-bottom: 5px; }}
        .global-controls {{ background-color: #fff; padding: 15px; border-radius: 8px; border: 1px solid #ddd; margin-bottom: 20px; display: flex; gap: 15px; align-items: center; }}
        .control-group {{ display: flex; align-items: center; gap: 8px; }}
        table {{ width: 100%; border-collapse: collapse; margin-top: 20px; }}
        th, td {{ padding: 12px 15px; border: 1px solid #ddd; text-align: left; }}
        th {{ background-color: #f2f2f2; font-weight: 600; }}
        tr:nth-child(even) {{ background-color: #f9f9f9; }}
        tr:hover {{ background-color: #f1f1f1; }}
        .status-success {{ color: #155724; background-color: #d4edda; }}
        .status-no_data {{ color: #555; }}
        .status-in_progress, .status-reconciling {{ color: #004085; background-color: #cce5ff; }}
        .status-failed {{ color: #721c24; background-color: #f8d7da; font-weight: bold; }}
        .status-persistent_failure {{ color: #fff; background-color: #dc3545; font-weight: bold; }}
        .status-paused {{ color: #856404; background-color: #fff3cd; }}
        .btn {{ padding: 8px 15px; border: none; border-radius: 4px; cursor: pointer; font-size: 0.9em; text-decoration: none; color: white; display: inline-block; font-weight: 500; }}
        .btn-stop {{ background-color: #dc3545; }}
        .btn-resume {{ background-color: #28a745; }}
        .btn-start-all {{ background-color: #007bff; }}
        .btn-stop-all {{ background-color: #6c757d; }}
        .btn-apply {{ background-color: #17a2b8; padding: 5px 10px; }}
        .btn-reset {{ background-color: #6c757d; padding: 5px 10px; }}
        .btn:hover {{ opacity: 0.8; }}
        .filter-bar {{ background-color: #f8f9fa; padding: 10px 15px; border-radius: 6px; border: 1px solid #ddd; margin-top: 15px; display: flex; flex-wrap: wrap; gap: 10px; align-items: center; }}
        .filter-bar input[type="text"], .filter-bar select {{ padding: 6px 10px; border: 1px solid #ccc; border-radius: 4px; font-size: 0.9em; }}
        .filter-bar input[type="text"] {{ width: 220px; }}
        .filter-count {{ margin-left: auto; font-size: 0.9em; color: #555; }}
        .footer {{ margin-top: 30px; font-size: 0.9em; color: #777; }}
        .footer ul {{ padding-left: 20px; }}
        .footer li {{ margin-bottom: 5px; }}
        .timestamp {{ font-weight: normal; font-size: 0.9em; color: #555; margin: 5px 0; }}
        .summary-box {{ background-color: #e9ecef; padding: 15px 20px; border-radius: 5px; margin-bottom: 25px; border: 1px solid #ced4da; }}
        .summary-box h2 {{ margin-top: 0; border-bottom: none; font-size: 1.2em; }}
        .summary-box p {{ margin: 5px 0 0; font-size: 1.1em; }}
        .stopped-notice {{ background-color: #f8d7da; color: #721c24; border: 1px solid #f1b0b7; padding: 12px 20px; border-radius: 5px; margin-bottom: 20px; }}
        .partial-notice {{ background-color: #fff3cd; color: #856404; border: 1px solid #ffe69c; padding: 12px 20px; border-radius: 5px; margin-bottom: 20px; }}
        .service-status {{ font-weight: bold; padding: 3px 8px; border-radius: 4px; }}
        .status-running {{ color: #28a745; border: 1px solid #28a745; }}
        .status-stopped {{ color: #dc3545; border: 1px solid #dc3545; }}
        input[type="number"] {{ padding: 5px; border: 1px solid #ccc; border-radius: 4px; width: 60px; }}
    </style>
</head>
<body>
    <div class="container">
        <div class="header-flex">
            <h1>DB 실시간 동기화 현황</h1>
            <div>
                <span class="service-status {service_status_class}">{service_status_text}</span>
            </div>
        </div>

        <div class="global-controls">
            <div class="control-group">
                <strong>전체 제어:</strong>
                <button class="btn btn-start-all" onclick="globalControl('start_all')">전체 시작</button>
                <button class="btn btn-stop-all" onclick="globalControl('stop_all')">전체 중지</button>
            </div>
            <div class="control-group" style="margin-left: auto;">
                <strong>동기화 주기:</strong>
                <input type="number" id="sync_interval_input" value="{refresh_interval}" min="5" max="86400"> 초
                <button class="btn btn-apply" onclick="setIntervalVal()">적용</button>
            </div>
        </div>
        
        {notice}

        <p class="timestamp">마지막 업데이트: {last_updated}</p>
        
        <script>
            const serviceRunning = {service_running_js};
            async function toggleTable(tableName, action) {{
                let msg = `테이블 ${{tableName}}의 동기화를 시작하시겠습니까?`;
                if (action === 'stop') {{
                    msg = `테이블 ${{tableName}}의 동기화를 중지하시겠습니까?\n중지한 테이블은 [전체 시작]에도 포함되지 않습니다.`;
                }} else if (!serviceRunning) {{
                    msg = `테이블 ${{tableName}}만 동기화를 시작하시겠습니까?\n다른 테이블은 중지 상태로 둡니다.`;
                }}
                if (!confirm(msg)) return;
                try {{
                    const url = `/api/toggle?table=${{encodeURIComponent(tableName)}}&action=${{encodeURIComponent(action)}}`;
                    const response = await fetch(url, {{ method: 'POST', headers: {{ 'X-Sync-Dashboard': '1' }} }});
                    const result = await response.json();
                    if (result.success) {{
                        location.reload();
                    }} else {{
                        alert('오류: ' + result.message);
                    }}
                }} catch (e) {{
                    alert('서버와 통신 중 오류가 발생했습니다.');
                }}
            }}

            async function globalControl(action) {{
                const msg = action === 'start_all' ? '전체 서비스를 시작하시겠습니까?' : '전체 서비스를 중지하시겠습니까?';
                if (!confirm(msg)) return;
                try {{
                    const response = await fetch(`/api/global?action=${{encodeURIComponent(action)}}`, {{ method: 'POST', headers: {{ 'X-Sync-Dashboard': '1' }} }});
                    const result = await response.json();
                    if (result.success) {{
                        location.reload();
                    }} else {{
                        alert('오류: ' + (result.message || '요청 처리 실패'));
                    }}
                }} catch (e) {{
                    alert('서버와 통신 중 오류가 발생했습니다.');
                }}
            }}

            async function setIntervalVal() {{
                const val = parseInt(document.getElementById('sync_interval_input').value, 10);
                if (!val || val < 5 || val > 86400) {{
                    alert('주기는 5초 이상 86400초 이하여야 합니다.');
                    return;
                }}
                try {{
                    const response = await fetch(`/api/set_interval?value=${{encodeURIComponent(val)}}`, {{ method: 'POST', headers: {{ 'X-Sync-Dashboard': '1' }} }});
                    const result = await response.json();
                    if (result.success) {{
                        alert('동기화 주기가 변경되었습니다.');
                        location.reload();
                    }} else {{
                        alert('오류: ' + (result.message || '주기 변경 실패'));
                    }}
                }} catch (e) {{
                    alert('서버와 통신 중 오류가 발생했습니다.');
                }}
            }}
            const FILTER_SEARCH_KEY = 'sync_dashboard_filter_search';
            const FILTER_STATUS_KEY = 'sync_dashboard_filter_status';

            function matchesStatus(rowStatus, filterStatus) {{
                if (filterStatus === 'all') return true;
                if (filterStatus === 'error') return rowStatus === 'failed' || rowStatus === 'persistent_failure';
                if (filterStatus === 'running') return rowStatus === 'in_progress' || rowStatus === 'reconciling';
                return rowStatus === filterStatus;
            }}

            function applyFilters() {{
                const searchEl = document.getElementById('filter_search');
                const statusEl = document.getElementById('filter_status');
                const countEl = document.getElementById('filter_count');
                if (!searchEl || !statusEl || !countEl) return;
                const query = searchEl.value.trim().toLowerCase();
                const status = statusEl.value;
                try {{
                    localStorage.setItem(FILTER_SEARCH_KEY, searchEl.value);
                    localStorage.setItem(FILTER_STATUS_KEY, status);
                }} catch (e) {{}}
                const rows = document.querySelectorAll('#sync_table tbody tr');
                let visible = 0;
                rows.forEach((row) => {{
                    const tableName = (row.dataset.table || '').toLowerCase();
                    const rowStatus = row.dataset.status || '';
                    const show = (!query || tableName.includes(query)) && matchesStatus(rowStatus, status);
                    row.style.display = show ? '' : 'none';
                    if (show) visible++;
                }});
                countEl.textContent = `표시 중: ${{visible}} / ${{rows.length}}개`;
            }}

            function resetFilters() {{
                const searchEl = document.getElementById('filter_search');
                const statusEl = document.getElementById('filter_status');
                if (searchEl) searchEl.value = '';
                if (statusEl) statusEl.value = 'all';
                applyFilters();
            }}

            document.addEventListener('DOMContentLoaded', () => {{
                const searchEl = document.getElementById('filter_search');
                const statusEl = document.getElementById('filter_status');
                if (!searchEl || !statusEl) return;
                try {{
                    const savedSearch = localStorage.getItem(FILTER_SEARCH_KEY);
                    const savedStatus = localStorage.getItem(FILTER_STATUS_KEY);
                    if (savedSearch !== null) searchEl.value = savedSearch;
                    if (savedStatus && Array.from(statusEl.options).some((opt) => opt.value === savedStatus)) {{
                        statusEl.value = savedStatus;
                    }}
                }} catch (e) {{}}
                searchEl.addEventListener('input', applyFilters);
                statusEl.addEventListener('change', applyFilters);
                applyFilters();
            }});
        </script>

        {summary_section}

        <h2>테이블별 동기화 상태</h2>
        <div class="filter-bar">
            <input type="text" id="filter_search" placeholder="테이블명 검색...">
            <select id="filter_status">
                <option value="all">전체 상태</option>
                <option value="error">실패 (일시적·영구)</option>
                <option value="persistent_failure">영구 실패</option>
                <option value="failed">일시적 실패</option>
                <option value="running">진행중·재조정 중</option>
                <option value="success">성공</option>
                <option value="no_data">변경 없음</option>
                <option value="paused">중지됨</option>
                <option value="pending">대기</option>
            </select>
            <button type="button" class="btn btn-reset" onclick="resetFilters()">초기화</button>
            <span id="filter_count" class="filter-count"></span>
        </div>
        <table id="sync_table">
            <thead>
                <tr>
                    <th>테이블명</th>
                    <th>상태</th>
                    <th>최종 데이터 시간</th>
                    <th>처리 건수</th>
                    <th>오류 건수</th>
                    <th>소요 시간(초)</th>
                    <th>상세 정보</th>
                    <th>동작</th>
                </tr>
            </thead>
            <tbody>
                {table_rows}
            </tbody>
        </table>

        <div class="footer">
            <p><strong>상태 설명:</strong></p>
            <ul>
                <li><strong style="color:#155724;">성공</strong>: 기간 내 변경 데이터를 성공적으로 동기화했습니다.</li>
                <li><strong style="color:#555;">변경 없음</strong>: 기간 내 변경된 데이터가 없습니다.</li>
                <li><strong style="color:#004085;">진행중</strong>: 현재 동기화 작업이 진행중입니다.</li>
                <li><strong style="color:#856404;">중지됨</strong>: 동기화 주기가 지나도 실행되지 않습니다. [시작]을 누르면 그 테이블을 동기화합니다.</li>
                <li><strong>대기</strong>: 곧 시작하거나 다음 회차에 동기화합니다.</li>
                <li><strong style="color:#721c24;">일시적 실패</strong>: 동기화 중 오류가 발생했습니다. 실행 중인 테이블이면 다음 주기에 재시도합니다.</li>
                <li><strong style="color:#dc3545;">영구 실패</strong>: 반복적인 오류로 인해 특정 데이터 구간을 건너뛰었습니다. 로그 확인이 필요합니다.</li>
            </ul>
        </div>
    </div>
</body>
</html>
"""


def generate_html_dashboard(status_data, interval, output_path, is_running=False):
    """주어진 상태 데이터로 HTML 대시보드 파일을 안전하게 생성합니다."""

    tables = [d for d in status_data.get('tables', {}).values() if d]
    enabled_count = sum(1 for d in tables if d.get('enabled') is not False)
    # held: 테이블 하나만 [시작]해서 나머지를 멈춰 둔 상태
    held_count = sum(1 for d in tables if d.get('enabled') is not False and d.get('held'))
    notice_html = ""
    if not is_running:
        service_status_text = "전체 중지됨"
        if enabled_count:
            next_step = (
                f"[전체 시작]을 누르면 테이블 {enabled_count}개를, 테이블의 [시작]을 누르면 그 테이블만 동기화합니다."
            )
        else:
            next_step = "[전체 시작]에 포함된 테이블이 없습니다. 동기화할 테이블의 [시작]을 누르세요."
        notice_html = (
            '<div class="stopped-notice"><strong>전체 중지 상태입니다.</strong> '
            f"동기화 주기가 지나도 실행되지 않습니다. {next_step}</div>"
        )
    elif tables and enabled_count == held_count:
        service_status_text = "실행 중인 테이블 없음"
        notice_html = (
            '<div class="partial-notice"><strong>실행 중인 테이블이 없습니다.</strong> '
            "동기화할 테이블의 [시작]을 누르세요.</div>"
        )
    elif held_count:
        service_status_text = "일부 테이블만 실행 중"
        notice_html = (
            '<div class="partial-notice"><strong>선택한 테이블만 실행 중입니다.</strong> '
            f"나머지 {held_count}개는 [시작]이나 [전체 시작]을 누를 때까지 실행되지 않습니다.</div>"
        )
    else:
        service_status_text = "서비스 실행 중"
    service_status_class = "status-running" if is_running else "status-stopped"

    updated_tables_count = status_data.get('updated_tables_count')
    cycle_duration = status_data.get('cycle_duration')
    duration_text = f"{cycle_duration:.2f}초" if cycle_duration is not None else "진행 중..."

    summary_section_html = ""
    if updated_tables_count is not None and updated_tables_count >= 0:
        total_tables = len(status_data.get('tables', {}))
        summary_section_html = f"""
        <div class="summary-box">
            <h2>최근 동기화 요약</h2>
            <p><strong>{int(updated_tables_count)} / {int(total_tables)}</strong> 개 테이블에서 데이터 변경이 감지되어 동기화 시간이 업데이트 되었습니다.</p>
            <p style="margin-top: 10px;"><strong>사이클 소요 시간:</strong> {html.escape(duration_text)}</p>
        </div>
        """

    table_rows = []
    sorted_tables = sorted(status_data.get('tables', {}).items())

    status_map = {
        'pending': '대기',
        'in_progress': '진행중',
        'reconciling': '재조정 중',
        'success': '성공',
        'no_data': '변경 없음',
        'failed': '일시적 실패',
        'persistent_failure': '영구 실패',
        'paused': '중지됨',
    }

    for table_name, data in sorted_tables:
        if not data:
            continue

        status_key = str(data.get('status', 'pending'))
        if data.get('enabled') is False:
            status_key = 'paused'
        # 다음 회차에 실제로 실행될 테이블인지. 버튼은 이 값에 맞춰 [중지] 또는 [시작]으로 보입니다.
        is_active = is_running and data.get('enabled') is not False and not data.get('held')
        waiting_for_start = status_key == 'pending' and not is_active
        if waiting_for_start:
            # '대기'로 보이면 주기가 지나면 실행될 것처럼 읽힙니다. 이미 나온 결과(성공, 실패 등)는 그대로 보여 줍니다.
            status_key = 'paused'

        safe_status_key = status_key if status_key in status_map else 'pending'
        status_text = html.escape(status_map.get(status_key, status_key))
        if waiting_for_start:
            message = "[시작]을 누르면 동기화합니다"
        else:
            message = html.escape(str(data.get('message', '대기')))
        status_class = f"status-{safe_status_key}"

        duration = f"{data.get('duration', 0):.2f}" if data.get('duration') is not None else "N/A"
        processed = data.get('processed', '')
        errors = data.get('errors', '')
        last_sync = html.escape(str(data.get('last_sync_time', 'N/A')))
        rec_time = data.get('last_reconcile')
        rec_res = data.get('last_reconcile_result')
        if rec_time:
            rec_label = html.escape(str(rec_time))
            if rec_res:
                rec_label += f" ({html.escape(str(rec_res))})"
            rec_html = f'<br><span style="font-size: 0.85em; color: #888;">재조정: {rec_label}</span>'
        else:
            rec_html = ""

        safe_table_name = html.escape(str(table_name), quote=True)
        processed_str = html.escape(str(processed)) if processed != '' else 'N/A'
        errors_str = html.escape(str(errors)) if errors != '' else '0'

        if not is_active:
            action_btn = (
                f'<button class="btn btn-resume" data-table="{safe_table_name}" '
                f'onclick="toggleTable(this.dataset.table, \'start\')">시작</button>'
            )
        else:
            action_btn = (
                f'<button class="btn btn-stop" data-table="{safe_table_name}" '
                f'onclick="toggleTable(this.dataset.table, \'stop\')">중지</button>'
            )

        row = f"""
        <tr data-table="{safe_table_name}" data-status="{safe_status_key}">
            <td>{safe_table_name}</td>
            <td class="{status_class}">{status_text}</td>
            <td style="font-family: monospace;">{last_sync}{rec_html}</td>
            <td>{processed_str}</td>
            <td>{errors_str}</td>
            <td>{html.escape(duration)}</td>
            <td>{message}</td>
            <td>{action_btn}</td>
        </tr>
        """
        table_rows.append(row)

    safe_interval = max(5, int(interval)) if str(interval).isdigit() or isinstance(interval, int) else 30
    safe_last_updated = html.escape(str(status_data.get('last_updated', 'N/A')))

    html_content = HTML_TEMPLATE.format(
        refresh_interval=safe_interval,
        last_updated=safe_last_updated,
        summary_section=summary_section_html,
        table_rows="\n".join(table_rows),
        notice=notice_html,
        service_running_js="true" if is_running else "false",
        service_status_text=service_status_text,
        service_status_class=service_status_class,
    )

    temp_output_path = f"{output_path}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(temp_output_path, 'w', encoding='utf-8') as f:
            f.write(html_content)
        os.replace(temp_output_path, output_path)
        logging.info(f"`{output_path}` 대시보드 파일이 업데이트되었습니다.")
    except IOError as e:
        logging.error(f"대시보드 파일 작성 실패: {e}")
        try:
            if os.path.exists(temp_output_path):
                os.remove(temp_output_path)
        except OSError:
            pass
