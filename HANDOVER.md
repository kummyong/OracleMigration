# 프로젝트 인수인계서

최종 갱신: 2026-12-21

## 1. 개요

Oracle DB에서 다른 Oracle DB로 바뀐 데이터를 주기적으로 옮기는 실시간 증분 동기화 서비스입니다.

파이썬과 `oracledb`를 씁니다. 기본은 Oracle Instant Client가 필요 없는 얇은 모드(Thin mode)입니다. 12.1보다 오래된 DB처럼 얇은 모드로 접속할 수 없으면 `ORACLE_CLIENT_LIB_DIR`에 Instant Client 폴더를 지정해 Thick 모드로 씁니다(README 참고). 의존성은 `requirements.txt`의 `oracledb>=2.0.0` 하나입니다.

주요 파일과 폴더는 다음과 같습니다.

- `realtime_sync_service.py`: 서비스 본체와 대시보드 화면 프로그래밍 인터페이스(API)
- `migration_utils.py`: 읽기·적재 처리와 저장 지점 파일 관리
- `database.py`: DB 연결과 연결 풀, DB 현재 시각 조회
- `dashboard_generator.py`: 대시보드 HTML 생성
- `init_config.py`: `tables_config.json` 자동 생성
- `reprocess_skipped.py`: 건너뛴 구간 다시 처리 도구
- `config.py`: 접속 정보 파일(`config.py.example`을 복사해 만들며, git에 올리지 않음)
- `dev_tools/`: 시험용 DB와 데이터 스크립트, `docker-compose.yml`
- `tests/`: 시험 코드

## 2. 동작 방식

1. 서비스는 회차(사이클)마다 동작합니다. 주기는 기본 `30`초이며 대시보드에서 `5`~`86400`초로 바꿀 수 있습니다. 테이블은 최대 `10`개를 동시에 처리합니다.
2. 회차의 기준 시각은 원본 DB의 현재 시각입니다. DB 시각을 못 읽으면 그 회차를 건너뜁니다. PC와 DB의 시간대가 다를 수 있어 PC 시각으로 대신하지 않습니다.
3. 테이블마다 `date_column` 값이 (마지막 저장 지점 − 안전 마진) 이상이고 회차 기준 시각 미만인 행을 읽습니다. 안전 마진은 기본 `60`초입니다. 늦게 반영(커밋)된 행을 놓치지 않으려고 조금 앞에서부터 다시 읽는 값입니다. 테이블별로 `safety_margin_seconds`로 바꿀 수 있습니다.
4. 적재 방식은 기본 키(PK) 유무에 따라 다릅니다. 기본 키가 있는 테이블은 MERGE로 넣고, 값이 실제로 바뀐 행만 갱신합니다. 기본 키가 없는 테이블은 `60`분 단위 구간마다 대상에서 그 구간을 지우고(DELETE) 다시 넣습니다(INSERT). 한 구간은 한 작업 단위(트랜잭션)라서 실패하면 그 구간 전체가 되돌려지고 기존 데이터는 그대로 남습니다.
5. 읽을 범위가 `1`시간보다 길면 먼저 최솟값과 최댓값(MIN/MAX)을 한 번 조회해 데이터가 없는 구간은 건너뜁니다.
6. 기본 키가 있는 테이블은 묶음 적재가 실패하면 한 행씩 다시 넣어 문제 있는 행만 오류로 셉니다. 기본 키가 없는 테이블은 4번처럼 그 구간 전체를 되돌립니다. 읽고 넣는 묶음 크기는 처음 `10000`행(`realtime_sync_service.py`의 `FETCH_SIZE`)에서 시작해, 묶음 하나가 약 `5`초에 끝나도록 `100`행과 처음 크기 사이에서 자동으로 조절합니다. 처음 크기보다 키우지 않는 이유는 시험 DB에서 큰 묶음이 더 빠르지 않았기 때문이며(한 번에 `15000`행 넘게 넣으면 1초에 넣는 행 수가 오히려 떨어짐), 운영 DB가 큰 묶음에서 더 빠르면 `FETCH_SIZE`를 키우면 됩니다. 조절한 크기는 같은 회차 안에서 다음 구간에도 이어서 씁니다.
7. 저장 지점(`last_sync.json`)은 그 회차에 오류가 하나도 없을 때만 옮깁니다. 옮길 위치는 읽은 데이터 중 가장 늦은 `date_column` 값이고, 새 데이터가 없으면 회차 기준 시각입니다. 저장 지점이 없으면 지금부터 `3`일 전부터 읽습니다. 저장 지점이 DB 현재 시각보다 `5`분 넘게 미래이면 잘못된 값으로 보고 `3`일 전부터 다시 읽습니다. 저장 지점을 파일에 저장하지 못하면(디스크 공간·권한 문제 등) 성공으로 표시하지 않고 "일시적 실패"와 안내 문구를 보여 주며, 다음 회차에 같은 범위를 다시 읽습니다. 다시 읽어도 결과는 같습니다.
8. 재조정 스캔(reconcile)으로 안전 마진보다 늦게 반영된 행을 잡습니다. 기본 키가 있는 테이블은 기본 `60`분마다 최근 `3`시간을 다시 읽습니다. 테이블별로 `reconcile_interval_minutes`(`0`이면 끔), `reconcile_lookback_hours`로 바꿀 수 있습니다. 기본 키가 없는 테이블은 부하가 커서 기본으로 꺼져 있습니다. 재조정은 별도 작업자 `1`개가 돌립니다. 마지막 재조정 시각은 `last_reconcile.json`에 저장합니다. 처음에는 테이블 이름에 따라 시각을 흩어 한꺼번에 몰리지 않게 합니다.
9. 실패 처리입니다. 연결 오류는 다음 회차에 다시 시도하며 건너뛰지 않습니다. 그 밖의 오류가 같은 테이블에서 `3`회 이상 연속으로 나고, 첫 실패 후 `30`분이 지나면 그 구간을 건너뜁니다(서킷 브레이커).
10. 구간을 건너뛸 때는 먼저 `logs/skipped_ranges.jsonl`에 한 줄을 기록합니다. 디스크에 저장된 것을 확인한 뒤에만 저장 지점을 옮기고 상태를 "영구 실패"로 바꿉니다. 기록 항목은 `recorded_at`, `table_name`, `skipped_from`, `skipped_to`, `error_count`, `reason`입니다. 기록에 실패하면 건너뛰지 않고 저장 지점을 그대로 둔 채 다음 회차에 다시 시도합니다. 이때 대시보드에 "구간 건너뛰기 보류"가 보입니다. `SYNC_ALERT_WEBHOOK_URL`이 있으면 같은 내용을 JSON으로 POST 전송합니다(제한 시간 `5`초). 원인을 고친 뒤 `reprocess_skipped.py`로 다시 옮길 수 있습니다(4장의 7번 참고). 건너뛸 구간은 기록했지만 저장 지점을 저장하지 못한 경우에도 건너뛰지 않고 다음 회차에 다시 시도합니다. 이때 같은 구간이 기록 파일에 한 번 더 남을 수 있습니다.
11. `date_column`이 없거나 비었거나 `CHECK_ME`인 테이블은 `enabled`가 참이어도 실행하지 않고 중지 상태로 둡니다. 대시보드에 안내 문구를 보여 줍니다. 대시보드에서 [시작]을 눌러도 안내 문구만 나오고 시작하지 않습니다. 날짜 컬럼을 지정하고 서비스를 다시 시작해야 합니다.
12. 재처리 도구가 테이블을 처리하는 중이면 서비스는 그 테이블만 이번 회차를 건너뛰고, 대시보드에 "대기"와 안내 문구를 보여 줍니다. 실패로 세지 않으며 다음 회차에 이어서 처리합니다. 재조정도 같은 경우 다음에 다시 합니다(4장의 7번 참고).

## 3. 설정

### tables_config.json

git에 포함되는 테이블 목록 설정 파일입니다. 주요 키는 다음과 같습니다.

- `table_name`: 테이블 이름입니다. `스키마.테이블` 형식도 됩니다.
- `enabled`: 동기화 여부입니다. 대시보드의 테이블별 [중지]/[시작] 버튼이 이 값을 바꿉니다.
- `primary_keys`: 기본 키 컬럼 목록입니다. `null`이면 시작할 때 DB에서 찾습니다. 빈 목록이면 기본 키 없는 테이블로 처리합니다.
- `date_column`: 변경 시각 컬럼입니다.
- `hint`: 원본 조회에 붙일 Oracle 힌트입니다(예: `INDEX(TB_A IDX_A)`).
- `hint_index_column`, `index_scan_gap_minutes`: 색인(인덱스)이 있는 다른 컬럼으로 조회 범위를 좁히는 설정입니다. 기본 키 없는 테이블에서는 정합성을 위해 쓰지 않습니다.
- `safety_margin_seconds`, `reconcile_interval_minutes`, `reconcile_lookback_hours`: 2장의 3번과 8번을 참고합니다.
- `description`: 설명입니다.
- `auto_schema_sync`: 자동 생성 설정에 들어 있지만 현재 쓰이지 않습니다.

### init_config.py

원본 DB 사용자의 모든 테이블을 훑어 `tables_config.json`을 만듭니다. 이미 있는 항목은 그대로 둡니다.

날짜 컬럼은 이름 우선순위로 고릅니다. `MOD`·`UPD`·`LAST`·`CHANGE`가 들어간 컬럼, 다음으로 `REG`·`INS`·`CRE`·`DATE`·`TIME`이 들어간 컬럼, 마지막으로 첫 날짜 컬럼 순서입니다.

날짜 컬럼을 앞에 둔 색인을 찾으면 `hint`를 채웁니다. 날짜 컬럼이 없는 새 테이블은 `enabled: false`, `date_column: "CHECK_ME"`로 넣고 경고를 남깁니다.

### service_config.json

`service_running`과 `sync_interval`을 저장합니다. 파일이 없으면 서비스는 중지 상태와 주기 `30`초로 시작하므로, 대시보드에서 [전체 시작]을 눌러야 합니다. 예시 파일은 `service_config.json.example`입니다.

### 환경 변수

| 이름 | 설명 |
| --- | --- |
| `SOURCE_DB_USER`, `SOURCE_DB_PASSWORD`, `SOURCE_DB_DSN`, `TARGET_DB_USER`, `TARGET_DB_PASSWORD`, `TARGET_DB_DSN` | 원본·대상 DB 접속 정보입니다. 없으면 `config.py`에 적힌 값을 씁니다. |
| `SYNC_ENV` | `production` 또는 `prod`이면 운영 모드입니다. 위 `6`개 중 하나라도 없으면 없는 이름만 기록하고 시작하지 않습니다(종료 코드 `1`). 값은 기록하지 않습니다. 없거나 `development`·`dev`이면 개발 모드입니다. 그 밖의 알 수 없는 값(오타 등)이면 오류를 기록하고 시작하지 않습니다(종료 코드 `1`). |
| `ORACLE_CLIENT_LIB_DIR` | Thick 모드에 쓸 Oracle Instant Client 폴더입니다. 비워 두면 Thin 모드입니다. 설정했는데 불러오지 못하면 Thin 모드로 넘어가지 않고 오류를 냅니다. |
| `SYNC_LOG_LEVEL` | `DEBUG`, `INFO`, `WARNING`, `ERROR` 중 하나를 지정합니다. 기본값은 `INFO`입니다. |
| `SYNC_ALERT_WEBHOOK_URL` | 구간을 건너뛸 때 알림을 보낼 주소입니다(2장의 10번 참고). |
| `SYNC_DASHBOARD_API_KEY` | 다른 PC에서 대시보드를 쓸 때의 API 키입니다. `16`자 이상이어야 하며, 설정하면 모든 요청에 로그인(사용자 이름은 아무거나, 비밀번호 칸에 이 키)을 요구합니다. 키 값은 기록하지 않습니다(5장 참고). |
| `SYNC_DASHBOARD_BIND` | 대시보드 서버를 열 주소입니다. 기본값은 `127.0.0.1`입니다. 다른 PC에서 쓰려면 `0.0.0.0`처럼 지정합니다. API 키가 없거나 `16`자보다 짧으면 오류를 기록하고 `127.0.0.1`로 엽니다. |
| `SYNC_DASHBOARD_CERT_FILE`, `SYNC_DASHBOARD_KEY_FILE` | 대시보드 HTTPS용 인증서 파일과 개인 키 파일의 경로입니다. 둘 다 있으면 HTTPS(TLS 1.2 이상)로 엽니다. 하나만 있거나 파일을 읽지 못하면 오류를 기록하고 이 PC에서만 HTTP로 엽니다(5장 참고). |

### 로그

로그 파일은 `logs/sync_service.log`입니다. 매일 자정에 새 파일로 바꾸고 `30`일치를 남깁니다.

`INFO` 수준에서는 회차마다 요약 한 줄과, 데이터가 바뀐 테이블마다 한 줄만 남깁니다. 경고와 오류는 항상 남습니다. 세부 진행은 `SYNC_LOG_LEVEL=DEBUG`로 봅니다.

### git에 올리지 않는 파일

다음 파일과 폴더는 git에 올리지 않습니다.

- `last_sync.json`
- `last_reconcile.json`
- `service_config.json`
- `dashboard.html`
- `logs/`
- `config.py`
- `certs/`

## 4. 실행 방법

1. 가상 환경을 만들고 필수 패키지를 설치합니다.

```powershell
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt
```

2. `config.py.example`을 `config.py`로 복사해 접속 정보를 채우거나, 3장의 환경 변수를 설정합니다.
3. 테이블 설정 파일을 만듭니다. `CHECK_ME`가 들어간 테이블은 날짜 컬럼을 지정한 뒤 `enabled`를 `true`로 바꿉니다.

```powershell
python init_config.py
```

4. 서비스를 실행합니다. 운영에서는 PowerShell에서 `$env:SYNC_ENV = "production"`과 접속 정보 환경 변수 `6`개를 넣고 실행합니다.

```powershell
python realtime_sync_service.py
```

5. 같은 PC의 브라우저에서 `http://127.0.0.1:8081`을 열어 대시보드를 봅니다. 기본으로는 서버가 `127.0.0.1`에서만 열려 다른 PC에서는 접속할 수 없습니다. 다른 PC에서 쓰는 방법은 5장을 봅니다. 화면은 동기화 주기마다 새로 고쳐집니다.
6. 서비스를 멈출 때는 `Ctrl+C`를 누릅니다. 진행 중인 작업을 정리하고 멈춥니다.
7. 건너뛴 구간을 다시 처리할 때는 원인을 고친 뒤 `reprocess_skipped.py`로 `logs/skipped_ranges.jsonl`의 구간을 다시 옮깁니다. 대시보드에서 그 테이블을 [중지]했거나 [전체 중지]한 경우에만 실행되고, 서비스가 꺼져 있으면 `--force`를 붙입니다. 서비스와 이 도구는 테이블별 잠금 파일(`logs/locks/테이블이름.lock`)을 함께 써서 같은 테이블을 동시에 처리하지 않습니다. 서비스가 그 테이블을 처리하는 중(회차 또는 재조정)이면 도구는 `--force`를 붙여도 거절합니다. 도구가 처리하는 동안 서비스는 그 테이블만 건너뛰고 다음 회차에 이어서 처리합니다. 잠금은 프로그램이 끝나거나 강제로 종료되면 운영체제가 풉니다.

```powershell
python reprocess_skipped.py --list
python reprocess_skipped.py --run 1
```

- `python reprocess_skipped.py --list`: 건너뛴 구간 목록을 번호와 함께 보여 주고, 각 구간의 상태를 `미처리` 또는 `처리 완료`로 보여 줍니다.
- `python reprocess_skipped.py --run 번호`: 그 번호의 구간을 다시 옮깁니다. 옮기는 방식은 서비스와 같습니다(기본 키가 있으면 MERGE, 없으면 구간을 지우고 다시 넣습니다).
- 이미 처리한 구간은 `--again`을 붙여야 다시 처리합니다.
- 결과는 `logs/reprocessed_ranges.jsonl`에 남습니다. 오류가 나면 그 구간은 `미처리`로 남으므로, 원인을 고친 뒤 다시 실행합니다. 저장 지점(`last_sync.json`)은 바꾸지 않습니다.
- 운영 모드(`SYNC_ENV`)의 접속 정보 확인은 서비스와 같습니다.
- 종료 코드: `0` 성공, `1` 실패 또는 거절, `2` 번호가 범위 밖입니다.

## 5. 대시보드와 API

대시보드 버튼은 [전체 시작]/[전체 중지], 동기화 주기 입력과 [적용], 테이블별 [중지]/[시작]입니다. 전체 중지는 진행 중인 회차가 끝난 뒤부터 적용됩니다.

테이블 버튼은 지금 실행 대상인 테이블에는 [중지], 아닌 테이블에는 [시작]으로 보입니다. 전체 중지 상태에서 [시작]을 누르면 그 테이블만 실행하고 나머지는 멈춰 둡니다. 멈춰 둔 테이블은 [시작]이나 [전체 시작]을 누를 때까지 실행되지 않습니다. 이 상태는 메모리에만 두고 `service_config.json`에는 "중지"로 저장하므로, 서비스를 다시 켜면 전체 중지 상태로 시작합니다. 테이블별 [중지]는 `enabled`를 `false`로 저장하므로 [전체 시작]에도 포함되지 않습니다.

아직 결과가 없고 실행 대상도 아닌 테이블은 "대기"가 아니라 "중지됨"으로 표시합니다. 이미 나온 결과(성공, 실패 등)는 그대로 보여 줍니다.

API는 POST 요청만 받습니다. `X-Sync-Dashboard: 1` 헤더가 없으면 거절합니다. 다른 웹사이트가 브라우저를 통해 몰래 보내는 요청을 막기 위한 것입니다. 요청 주소의 호스트 이름이 `127.0.0.1` 또는 `localhost`가 아니어도 거절합니다. DNS 리바인딩 공격을 막기 위한 것입니다. 대시보드 버튼은 이 헤더를 자동으로 붙입니다.

다른 PC에서 쓰려면 `SYNC_DASHBOARD_API_KEY`(`16`자 이상)와 `SYNC_DASHBOARD_BIND`(예: `0.0.0.0`)를 넣고 서비스를 실행합니다. Windows 방화벽에서 `8081` 포트를 열어야 할 수 있습니다. 다른 PC의 브라우저에서 `http://서버IP:8081`을 열면 로그인 창이 뜹니다. 사용자 이름은 아무거나, 비밀번호 칸에 API 키를 넣습니다. 키를 설정하면 이 PC에서도 로그인해야 하고, 호스트 이름 확인 대신 키로 막습니다. `X-Sync-Dashboard` 헤더 확인은 그대로입니다. 같은 주소에서 잘못된 키를 1분 안에 5번 연속 보내면 60초 동안 요청을 막습니다(429 응답). HTTPS를 설정하지 않으면 키가 네트워크에 그대로 지나가므로, 다른 PC에서 쓸 때는 아래처럼 HTTPS를 함께 설정합니다.

HTTPS를 쓰려면 인증서와 개인 키 파일을 만들고 `SYNC_DASHBOARD_CERT_FILE`, `SYNC_DASHBOARD_KEY_FILE`에 경로를 넣습니다. 그러면 주소가 `https://서버IP:8081`이 됩니다. 아래는 프로젝트 폴더에서 자체 서명 인증서를 만드는 예입니다. `192.168.0.10` 자리에 서버 IP를 넣습니다. PowerShell에서 `openssl`을 찾지 못하면 Git for Windows에 든 `C:\Program Files\Git\usr\bin\openssl.exe`를 씁니다. `certs` 폴더는 git에 올리지 않습니다(`.gitignore`).

```powershell
New-Item -ItemType Directory -Force certs
openssl req -x509 -newkey rsa:2048 -nodes -keyout certs/dashboard.key -out certs/dashboard.crt -days 365 -subj "/CN=sync-dashboard" -addext "subjectAltName=IP:192.168.0.10"
```

자체 서명 인증서라 브라우저가 처음 접속할 때 경고를 띄웁니다. 서버 IP가 맞는지 확인한 뒤 진행합니다. 회사에서 발급한 인증서가 있으면 그 파일 경로를 넣으면 경고가 뜨지 않습니다. 인증서는 시작할 때 한 번만 읽으므로, 365일 뒤 끝나면 같은 명령으로 다시 만든 뒤 서비스를 다시 시작합니다.

주소는 다음과 같습니다.

- `/api/toggle?table=테이블명&action=stop`, `action=start` 또는 `action=resume` (`start`는 전체 중지 상태여도 그 테이블을 실행하고, `resume`은 `enabled`만 켭니다)
- `/api/global?action=start_all` 또는 `action=stop_all`
- `/api/set_interval?value=초` (`5`~`86400`)

PowerShell 호출 예시는 다음과 같습니다.

```powershell
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8081/api/global?action=stop_all" -Headers @{ "X-Sync-Dashboard" = "1" }
```

`SYNC_DASHBOARD_API_KEY`를 설정하지 않으면 API에 비밀번호나 키가 없으며, 같은 PC에서만 열리는 것에 기댑니다. 키를 설정하면 API 요청에도 기본 인증(비밀번호 칸에 API 키)이 필요합니다.

## 6. 설계상 한계

- 원본에서 지운 행은 대상에서 지워지지 않습니다.
- `date_column` 값을 바꾸지 않은 수정은 찾지 못합니다.
- 안전 마진과 재조정 범위(기본 `3`시간)보다 더 늦게 반영된 행은 놓칠 수 있습니다. 기본 키 없는 테이블은 재조정이 기본으로 꺼져 있어 안전 마진(`60`초)보다 늦게 반영된 행을 놓칠 수 있습니다.
- 건너뛴 구간은 자동으로 다시 처리하지 않습니다. 원인을 고친 뒤 사람이 `reprocess_skipped.py`로 다시 옮겨야 합니다.
- 테이블 구조(컬럼) 변경은 자동으로 맞추지 않습니다.

## 7. 시험

가짜 DB 시험은 오라클 없이 실행합니다. 모두 `106`개입니다.

```powershell
.\.venv\Scripts\python.exe -m unittest tests.test_migration_utils tests.test_local_e2e tests.repro_issue_fix_test
```

실제 오라클 시험은 시험용 DB 두 개를 띄운 뒤 진행합니다. 이미지는 `gvenzl/oracle-xe:18.4.0-slim`이며 원본 포트는 `1521`, 대상 포트는 `1522`입니다. 시험 계정과 데이터는 `dev_tools/`의 스크립트로 준비합니다. 시험은 모두 `4`개입니다.

```powershell
docker compose -f dev_tools/docker-compose.yml up -d
.\.venv\Scripts\python.exe -m unittest tests.integration_test
```

## 8. 최근 주요 변경 (2026년 12월)

- 재조정을 별도 작업자에서 돌려 재조정이 회차를 붙잡지 않게 했습니다.
- 회차 기준을 원본 DB 시각으로 하고, DB 시각을 못 읽으면 회차를 건너뛰게 했습니다. 미래로 잘못 저장된 저장 지점을 회복하게 했습니다.
- 반복 로그를 `DEBUG`로 내리고 `SYNC_LOG_LEVEL`을 추가했습니다. 테이블 `50`개 기준 한 회차의 로그가 `562`줄에서 `1`줄로 줄었습니다.
- 건너뛸 구간을 먼저 기록하고, 기록에 성공했을 때만 저장 지점을 옮기게 했습니다.
- 날짜 컬럼이 없는 테이블을 자동 설정에서 꺼 두고, 서비스에서도 실행하지 않게 했습니다.
- 운영 모드(`SYNC_ENV`)의 접속 정보 확인과 대시보드 API 보호(헤더와 호스트 이름 확인)를 추가했습니다.
- 건너뛴 구간을 다시 처리하는 도구(`reprocess_skipped.py`)를 추가했습니다.
- `SYNC_ENV`에 알 수 없는 값(오타 등)이 들어오면 개발 모드로 넘어가지 않고 시작을 거부(fail-closed)하게 했습니다.
- `sync_single_table` 함수(`320`줄)를 동작은 그대로 두고 작은 함수 `7`개로 나눴습니다(저장 지점 읽기, 연결 얻기·버리기·돌려주기, 결과 반영, 예외 처리, 재조정 제출). 본문은 `115`줄이 됐습니다.
- 적재 묶음 크기 자동 조절이 구간마다 처음 값으로 돌아가던 문제를 고쳤습니다. 구간 끝에 남은 적은 행 때문에 크기가 줄지 않게 했습니다. 크기는 처음 값보다 키우지 않습니다(시험 DB에서 큰 묶음이 더 빠르지 않았음).
- 재처리 도구와 서비스(회차·재조정)가 테이블별 잠금 파일로 같은 테이블을 동시에 처리하지 않게 했습니다. 잠금을 못 잡으면 서비스는 그 테이블만 이번 회차를 건너뛰고, 도구는 `--force`를 붙여도 거절합니다.
- 저장 지점 저장에 실패하면 성공이나 영구 실패로 표시하지 않고 다음 회차에 다시 시도하게 했습니다. 원본 연결을 돌려주다 오류가 나도 대상 연결은 돌려주게 했습니다.
- 다른 PC에서 대시보드를 쓸 수 있게 API 키 인증(`SYNC_DASHBOARD_API_KEY`, `SYNC_DASHBOARD_BIND`)을 추가했습니다. 키가 없으면 전과 같이 이 PC에서만 열립니다.
- 대시보드에 HTTPS(암호화)를 추가했습니다(`SYNC_DASHBOARD_CERT_FILE`, `SYNC_DASHBOARD_KEY_FILE`). 설정이 틀리면 이 PC에서만 HTTP로 엽니다. 연결 맺기에 실패한 접속은 로그에 한 줄만 남깁니다.
- 대시보드 요청 제한 시간(`10`초)과 API 키 반복 실패 차단(1분 내 5회 실패 시 60초 동안 429 응답, 추가 경고 로그 없음)을 추가하고, HTTPS 시험용 인증서는 `cryptography`가 없으면 `openssl`로 만들게 했습니다.

## 9. 남은 과제

- 없음
