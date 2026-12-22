# OracleMigration

Oracle DB(원본)에서 다른 Oracle DB(대상)로 데이터를 옮기는 파이썬 동기화 서비스입니다. 테이블마다 날짜 컬럼을 기준으로 새로 생기거나 바뀐 행을 주기적으로 읽어 대상에 반영합니다. 웹 대시보드에서 상태를 보고 시작·중지할 수 있습니다.

- 테이블 구조가 같은 원본과 대상 사이의 **데이터**를 옮깁니다. 테이블을 만들거나 구조를 바꾸지는 않습니다.
- 기본은 Oracle Instant Client가 필요 없는 `oracledb` Thin 모드입니다. 접속할 수 없는 DB라면 [Thick 모드](#thin-모드로-접속할-수-없을-때-thick-모드)를 씁니다.
- 내부 동작과 변경 이력은 [HANDOVER.md](HANDOVER.md)에 자세히 있습니다.

## 실행 전에 꼭 확인하세요

대상에 이미 데이터가 있으면 **바뀌거나 지워질 수 있습니다.** 미리보기와 되돌리기 기능이 없으니 먼저 대상 테이블을 백업하세요.

| 대상의 기존 데이터 | `primary_keys`가 있는 테이블 | `primary_keys`가 `[]`인 테이블 |
|---|---|---|
| 원본과 키가 겹치는 행 | **원본 값으로 갱신** (값이 같으면 그대로) | 키를 비교하지 않음 |
| 대상에만 있는 행 | 그대로 남음 | **옮기는 기간에 들면 삭제** |
| 원본에만 있는 행 | 새로 입력 | 새로 입력 |

- `primary_keys`가 `[]`인 테이블은 `date_column`이 옮기는 기간에 드는 대상 행을 모두 지우고 원본 행을 다시 넣습니다. 그 기간에 원본 데이터가 없어도 지웁니다.
- 갱신된 행이 무엇인지는 로그에 남지 않습니다.
- 기존 값을 남기고 없는 행만 넣는 설정은 없습니다.

## 빠른 시작

명령은 Windows PowerShell 기준이며, 프로젝트 폴더에서 실행합니다.

### 1. 설치

```powershell
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt
```

### 2. 접속 정보 입력

```powershell
Copy-Item config.py.example config.py
```

`config.py`에 원본(`SOURCE_DB_CONFIG`)과 대상(`TARGET_DB_CONFIG`)의 접속 정보를 넣습니다. 아래 환경 변수가 있으면 그 값을 먼저 씁니다. `config.py`는 git에 올리지 않습니다.

- `SOURCE_DB_USER`, `SOURCE_DB_PASSWORD`, `SOURCE_DB_DSN`
- `TARGET_DB_USER`, `TARGET_DB_PASSWORD`, `TARGET_DB_DSN`

운영에서는 `SYNC_ENV=production`도 설정하세요. 위 6개 중 하나라도 없으면 서비스가 시작되지 않습니다.

#### Thin 모드로 접속할 수 없을 때 (Thick 모드)

접속할 때 아래 오류가 나면 Oracle Instant Client를 쓰는 Thick 모드로 바꿔야 합니다.

| 오류 | 원인 |
|---|---|
| `DPY-3010` | DB가 12.1보다 오래됨 (11g 등) |
| `DPY-3015` | 계정이 오래된 비밀번호 방식을 씀 |
| `DPY-3001`, `ORA-12660` | DB가 네트워크 암호화를 요구함 |

1. PC에 Oracle Client가 이미 설치되어 있으면(64비트) 그것을 씁니다. 없으면 Oracle 사이트에서 Instant Client **Basic** 패키지(Windows x64)를 받아 압축을 풉니다. 11.2 DB에 접속하려면 **19 버전**을 받으세요. 21 버전은 12.1 이상, 23 버전은 19 이상의 DB에만 접속합니다.
2. `oci.dll`이 들어 있는 폴더를 `config.py`에 적습니다. 설치형 Oracle Client는 보통 설치 폴더 아래의 `bin`입니다. `where.exe oci.dll`로 찾을 수 있습니다. 환경 변수 `ORACLE_CLIENT_LIB_DIR`로 지정해도 됩니다.

```python
ORACLE_CLIENT_LIB_DIR = r'C:\oracle\instantclient_19_28'
```

3. 서비스를 다시 시작합니다. 로그에 `Oracle Thick 모드를 사용합니다`가 나오면 적용된 것입니다.

- `PATH`에 등록된 Oracle Client를 그대로 쓰려면 값을 `auto`로 지정합니다.
- 원본과 대상 모두 같은 Oracle Client로 접속합니다. 두 DB의 버전을 모두 지원하는 것을 고르세요.
- `DPI-1047`이 나오면 폴더 경로, 파이썬이 64비트인지, Visual C++ 재배포 패키지가 설치되어 있는지 확인하세요.
- Linux에서는 `LD_LIBRARY_PATH`에 폴더를 넣고 값을 `auto`로 지정합니다.
- `dev_tools/`의 시험용 스크립트는 Thin 모드만 씁니다.

### 3. 테이블 목록 만들기

```powershell
python init_config.py
```

원본 DB 사용자의 테이블을 조회해 `tables_config.json`을 만듭니다.

- 이미 있는 테이블의 설정은 유지하고, 비어 있는 `hint`만 채웁니다.
- 원본 DB 사용자의 테이블이 아닌 항목은 파일에서 빠집니다. (저장소에 든 예시 `TB_SENSOR_001` 등)
- 날짜 컬럼을 찾은 새 테이블은 **`enabled: true`로 추가됩니다.** 옮기지 않을 테이블은 서비스를 켜기 전에 `false`로 바꾸세요.

### 4. 설정 확인

`tables_config.json`에서 테이블마다 아래를 확인합니다.

```json
{
    "table_name": "TB_CODE",
    "enabled": true,
    "primary_keys": ["CODE"],
    "date_column": "UPD_DT"
}
```

- `enabled`: 옮길 테이블만 `true`로 둡니다. 항목을 빼면 `true`로 처리합니다.
- `primary_keys`: 대상 테이블의 실제 키와 같아야 합니다. 원본에 PK나 UNIQUE 제약이 없으면 `init_config.py`가 컬럼 이름과 현재 데이터로 추정하므로 직접 확인하세요. 실제로 유일하지 않은 컬럼이면 서로 다른 행이 하나로 합쳐집니다.
- `date_column`: `CHECK_ME`이거나 비어 있으면 그 테이블은 실행되지 않습니다.

### 5. 시작 시점 정하기

**처음에는 최근 3일 데이터만 옮깁니다.** 더 오래된 데이터부터 옮기려면 서비스를 켜기 전에 프로젝트 폴더에 `last_sync.json`을 만들고 테이블별 시작 시각을 적습니다.

```json
{
    "TB_CODE": "2000-01-01T00:00:00",
    "TB_SITE": "2000-01-01T00:00:00"
}
```

기간은 1시간 단위로 나눠 처리하므로, 기간이 길면 행이 적어도 시간이 걸릴 수 있습니다.

### 6. 실행

```powershell
python realtime_sync_service.py
```

1. 같은 PC의 브라우저에서 `http://127.0.0.1:8081`을 엽니다. 처음에는 전체 중지 상태이며, 동기화 주기가 지나도 실행되지 않습니다.
2. [전체 시작]을 누릅니다. `enabled`가 `true`인 테이블만 처리합니다. 테이블 하나만 실행하려면 그 테이블의 [시작]을 누릅니다.
3. 한 번만 옮기는 작업이면 모두 끝난 뒤 [전체 중지]를 누릅니다. 그대로 두면 원본의 변경을 계속 가져옵니다.
4. 서비스를 끝낼 때는 `Ctrl+C`를 누릅니다.

[전체 시작] 상태는 `service_config.json`에 저장됩니다. 켜 둔 채 종료했다면 **다음에는 서비스를 실행하자마자 동기화가 시작됩니다.**

## 자주 쓰는 작업

### 특정 테이블만 옮기기

- **실행 전:** `tables_config.json`에서 나머지 테이블을 `"enabled": false`로 바꿉니다. 이 파일은 시작할 때만 읽으므로 직접 고쳤으면 서비스를 다시 시작합니다.
- **대시보드:** 전체 중지 상태에서 테이블의 [시작]을 누르면 **그 테이블만** 실행합니다. 나머지는 [시작]이나 [전체 시작]을 누를 때까지 실행되지 않습니다. 이 상태는 저장되지 않아, 서비스를 다시 켜면 전체 중지 상태로 시작합니다.
- **실행 중인 테이블 멈추기:** 그 테이블의 [중지]를 누릅니다. 다음 회차부터 적용되고 설정 파일에 `enabled: false`로 저장되어 [전체 시작]에도 포함되지 않습니다. 이미 처리 중인 회차는 끝까지 진행됩니다.

### 실패해서 건너뛴 구간 다시 옮기기

원인을 고치고 대시보드에서 그 테이블을 [중지]한 뒤 실행합니다.

```powershell
python reprocess_skipped.py --list
python reprocess_skipped.py --run 1
```

- `--force`: 테이블이 중지 상태가 아니어도 실행합니다. 서비스가 꺼져 있을 때만 씁니다.
- `--again`: 이미 처리한 구간을 한 번 더 처리합니다.

### 특정 기간만 옮기기

종료 시점을 지정하는 전용 기능은 없습니다. 임시로는 `logs/skipped_ranges.jsonl`에 아래 한 줄을 직접 추가하고, 위의 `reprocess_skipped.py`로 실행할 수 있습니다. 시작 시각은 포함하고 종료 시각은 포함하지 않습니다.

```json
{"table_name": "TB_CODE", "skipped_from": "2026-01-01T00:00:00", "skipped_to": "2026-02-01T00:00:00"}
```

## 오류가 나면

| 상황 | 처리 |
|---|---|
| 연결 오류 | 다시 시도하며, 구간을 건너뛰지 않습니다. |
| 행 오류 (`primary_keys` 있음) | 문제 행만 빠지고 나머지는 저장됩니다. |
| 행 오류 (`primary_keys`가 `[]`) | 그 구간(최대 1시간) 전체를 되돌립니다. 대상의 기존 데이터는 남습니다. |
| 3회 이상 연속 실패하고 첫 실패 후 30분 경과 | 구간을 `logs/skipped_ranges.jsonl`에 기록하고 건너뜁니다. 자동으로 다시 옮기지 않습니다. |

`primary_keys`가 겹치는 것은 오류가 아니라 갱신입니다. 중복 오류(`ORA-00001`)는 주로 `primary_keys`에 없는 다른 UNIQUE 컬럼이 겹칠 때 납니다.

로그는 `logs/sync_service.log`에 있습니다. 매일 새 파일로 바꾸고 30일치를 남깁니다.

## 설정

### tables_config.json

| 항목 | 설명 |
|---|---|
| `table_name` | 테이블 이름. `스키마.테이블` 형식도 됩니다. |
| `enabled` | 동기화 여부 |
| `primary_keys` | 키 컬럼 목록. `null`이면 시작할 때 원본 DB에서 찾고, `[]`이면 키 없는 테이블로 처리합니다. |
| `date_column` | 옮길 행을 고르는 날짜 컬럼. 수정할 때마다 바뀌는 컬럼이 좋습니다. |
| `hint` | 원본 조회에 붙일 Oracle 힌트 (예: `INDEX(TB_A IDX_A)`) |
| `hint_index_column`, `index_scan_gap_minutes` | 인덱스가 있는 다른 컬럼으로 조회 범위를 좁히는 설정 |
| `safety_margin_seconds` | 늦게 커밋된 행을 놓치지 않도록 앞에서부터 다시 읽는 시간 (기본 60초) |
| `reconcile_interval_minutes` | 최근 데이터를 다시 확인하는 주기 (기본 60분, 키 없는 테이블은 꺼짐, `0`이면 끔) |
| `reconcile_lookback_hours` | 다시 확인할 범위 (기본 3시간) |

### 선택 환경 변수

| 이름 | 설명 |
|---|---|
| `SYNC_ENV` | `production`/`prod` 또는 `development`/`dev`. 비워 두면 개발 모드이고, 그 밖의 값이면 시작하지 않습니다. |
| `ORACLE_CLIENT_LIB_DIR` | Thick 모드에 쓸 Oracle Instant Client 폴더. 비워 두면 Thin 모드 |
| `SYNC_LOG_LEVEL` | `DEBUG`, `INFO`(기본), `WARNING`, `ERROR` |
| `SYNC_ALERT_WEBHOOK_URL` | 구간을 건너뛸 때 알림을 보낼 주소 |
| `SYNC_DASHBOARD_BIND` | 대시보드를 열 주소 (기본 `127.0.0.1`) |
| `SYNC_DASHBOARD_API_KEY` | 다른 PC에서 접속할 때 쓰는 키 (16자 이상). 같은 IP에서 틀린 키를 1분 안에 5번 보내면 60초 동안 막히며, 그동안은 올바른 키로도 접속할 수 없습니다. |
| `SYNC_DASHBOARD_CERT_FILE`, `SYNC_DASHBOARD_KEY_FILE` | HTTPS 인증서와 개인 키 파일 경로 |

다른 PC에서 대시보드를 쓰는 방법과 HTTPS, API 주소는 [HANDOVER.md 5장](HANDOVER.md#5-대시보드와-api)에 있습니다.

## 한계

- 원본에서 지운 행은 대상에서 지워지지 않습니다. (`primary_keys`가 `[]`인 테이블은 다시 읽는 기간만 원본과 같아집니다.)
- `date_column`이 NULL인 행은 옮기지 않으며, `date_column`을 바꾸지 않은 수정은 찾지 못합니다.
- 사이트 코드 같은 조건으로 행을 골라 옮길 수 없습니다. 기간에 드는 행을 모두 옮깁니다.
- 과거 특정 시점의 DB 상태(SCN, Flashback)로는 옮길 수 없습니다. 항상 현재 데이터를 읽습니다.
- 테이블 구조가 다르면 양쪽에 모두 있는 컬럼만 옮깁니다.
- 테이블 순서를 정할 수 없습니다. 외래 키 때문에 자식 테이블이 먼저 실패하면 다음 회차에 다시 시도합니다.

## 파일 구성

| 파일 | 역할 |
|---|---|
| `realtime_sync_service.py` | 서비스 본체와 대시보드 API |
| `migration_utils.py` | 데이터 읽기·적재, 저장 지점 관리 |
| `database.py` | DB 연결, 키와 컬럼 조회 |
| `dashboard_generator.py` | 대시보드 화면 생성 |
| `init_config.py` | `tables_config.json` 생성 |
| `reprocess_skipped.py` | 건너뛴 구간 재처리 |
| `dev_tools/` | 시험용 DB와 데이터 준비 스크립트 |
| `tests/` | 시험 코드 |

## 시험

Oracle 없이 실행하는 시험입니다. 먼저 `config.py`가 있어야 합니다.

```powershell
python -m unittest tests.test_migration_utils tests.test_local_e2e tests.repro_issue_fix_test
```

실제 Oracle을 쓰는 시험은 [HANDOVER.md 7장](HANDOVER.md#7-시험)을 보세요.
