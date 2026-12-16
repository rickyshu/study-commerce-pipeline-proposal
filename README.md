# 거래 데이터 수집과 재전송 검증

같은 거래를 두 번 전송해도 분석에 사용할 고유 기록이 늘어나지 않는지 검증합니다. 로컬에서 Excel 10,000행을 Kafka로 두 번 보내고 PostgreSQL에 저장했습니다. **수신 이력은 20,000건으로 늘었고, 품질 검사를 통과한 고유 ID는 9,758개로 유지됐습니다.**

[현재 실행 경로](#현재-실행-경로) · [로컬 확장 계획](#로컬-확장-계획) · [재현 방법](#재현-방법) · [2차시 수집 기록](#2차시-수집-기록)

[두 파이프라인 비교와 체크포인트 선택](docs/STREAM.md) · [비교 그림 HTML](docs/compare.html) · [실행 기록](docs/evidence/replay-2026-12-15.json)

## 현재 실행 경로

3차시에는 로컬 Docker Compose로 Kafka와 PostgreSQL을 실행하고, 터미널에서 Python의 `send`와 `consume`을 차례로 실행했습니다. [파일 변환 코드](scripts/events.py)가 Excel에서 전송용 JSONL을 만들고 [전송·수신 코드](scripts/stream.py)가 메시지를 주고받습니다.

```mermaid
flowchart LR
 X[Excel] --> J[파일별 JSONL] --> P[Python Producer] --> K[Kafka retail.events.v1]
 K --> C[Python Consumer] --> R[(PostgreSQL receipts)]
 C --> E[(PostgreSQL events)]
 P -. ACK 확인 .-> T[(PostgreSQL progress)]
 C -. DB 저장 후 .-> O[Kafka offset]
```

실선은 데이터가 이동하는 방향이고 점선은 재시작 위치를 기록하는 방향입니다. 주문번호 invoice_no를 Kafka key로 지정해 같은 주문의 상품을 같은 파티션으로 보냅니다. 파티션 수는 3개입니다. event_id는 주문번호·상품코드·거래시각·수량·단가를 표준화한 값으로 계산합니다. 파일·행 번호·실행 회차는 ID에 포함하지 않습니다.

### 2026-12-15 로컬 측정 결과

UCI Online Retail 첫 10,000행을 같은 토픽으로 두 번 보냈습니다. 각 행의 숫자는 누적값입니다.

| 시점 | 전송 확인 | 수신 저장 | 수신 고유 ID | 품질 제외 행 | 정상 고유 저장 |
|---|---:|---:|---:|---:|---:|
| 최초 | 10,000 | 10,000 | 9,804 | 46 | 9,758 |
| 재전송 후 | 20,000 | 20,000 | 9,804 | 92 | 9,758 |

receipts는 토픽·파티션·위치가 같은 메시지를 한 번만 기록합니다. events는 품질 검사를 통과한 토픽·event_id 조합을 한 번만 저장합니다. 최초부터 거래 내용이 겹치는 추가 행이 196건 있습니다. 실제 별개 거래 여부가 불명확해 수신 기록을 보존합니다. 두 회차 모두 같은 ID의 내용 충돌은 0건이었습니다.

### Airflow로 두 회차를 한 번에 검증하기

기존 3차시 명령은 Airflow 없이 실행할 수 있습니다. [수동 DAG](dags/retail_replay.py)는 같은 Python 코드를 다음 순서로 호출합니다. 화살표는 앞 작업이 성공해야 다음 작업이 시작된다는 뜻입니다.

```mermaid
flowchart LR
    A[첫 전송] --> B[수신 및 건수 확인] --> C[같은 파일 재전송] --> D[수신 및 누적 건수 확인]
```

아래 [재현 방법](#재현-방법)에서 Excel, 프로젝트 가상환경, Kafka와 PostgreSQL을 먼저 준비합니다. Airflow는 별도 가상환경에서 실행합니다. 처음 한 번 설치하고 로컬 실행 기록용 DB를 초기화합니다.

```bash
python3.12 -m venv artifacts/airflow-venv
artifacts/airflow-venv/bin/python -m pip install apache-airflow==2.11.0 --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.12.txt
scripts/local-airflow db migrate
```

아래 명령을 한 번 실행하면 실제 메시지 20,000건이 별도 토픽으로 전송됩니다. 웹 서버와 스케줄러는 필요하지 않습니다.

```bash
scripts/local-airflow dags test retail_replay
```

[2026-12-16 실행 결과](docs/evidence/airflow-2026-12-16.json)에서 네 단계가 성공했습니다. 재전송 후 수신 20,000건, 고유 ID 9,804개, 정상 고유 ID 9,758개로 12월 15일의 수동 실행과 일치했습니다.

각 DAG 실행은 `retail.airflow.`로 시작하는 새 토픽을 사용합니다. 실행 ID는 토픽을 구분할 때만 사용합니다. 원래 토픽 `retail.events.v1`의 건수와 섞이지 않습니다. 실행할 때마다 Kafka와 PostgreSQL에 별도 실험 데이터가 누적됩니다. 검증 기준은 UCI 원본 첫 10,000행에 맞춰져 있습니다.

## 로컬 확장 계획

아래는 클라우드 없이 한 대의 컴퓨터에서 단계별로 확장할 **목표 구조**입니다. 초록색은 3차시와 추가 Airflow 실험에서 검증한 범위이고 회색은 앞으로 연결할 구성입니다. 실선은 데이터가 이동하는 방향입니다. 점선의 문구는 작업 실행과 지표 수집을 구분합니다.

```mermaid
flowchart TD
    X["Excel → JSONL"] --> P["Python Producer"]
    G["모의 거래 생성기"] --> P
    P --> K["Kafka"]
    K --> C["Python Consumer"]
    C --> R[("PostgreSQL<br/>수신 이력·고유 거래")]
    R --> B["Spark 배치"]
    B --> BR["Bronze Parquet<br/>수신 원본"]
    B --> RE["Rejected Parquet<br/>제외 행과 사유"]
    B --> SI["Silver Parquet<br/>정제 거래"]
    SI --> GO["Gold Parquet<br/>일별·상품별 집계"]
    GO --> M[("PostgreSQL<br/>배치 집계 표")]
    M --> MB["Metabase<br/>매출·취소 분석"]
    K --> S["Spark Structured Streaming"]
    S --> T[("PostgreSQL<br/>실시간 집계 표")]
    T --> MB
    A["Airflow 수동 DAG"] -. 파일 전송 실행 .-> P
    A -. 수신 및 검증 .-> C
    A -. 향후 배치 실행 .-> B
    K -. 처리 지연 지표 .-> PM["Prometheus"]
    R -. DB 상태 지표 .-> PM
    PM --> GF["Grafana<br/>운영 대시보드"]
    classDef current fill:#dcfce7,stroke:#15803d,color:#143522
    classDef planned fill:#f1f5f9,stroke:#64748b,color:#1e293b
    class X,P,K,C,R,A current
    class G,B,BR,RE,SI,GO,M,MB,S,T,PM,GF planned
```

### 단계별로 확인할 질문

| 순서 | 추가할 구성 | 검증할 내용 |
|---|---|---|
| 1 | Airflow | 파일 전송 → 수신 저장 → 건수 검증을 한 번의 수동 실행으로 관리하고, 실패한 작업을 다시 실행해도 고유 건수가 유지되는지 확인합니다. |
| 2 | Spark 배치와 Parquet | 수신 이력에서 원본·제외·정제·집계 결과를 나눠 저장하고, 같은 입력을 다시 처리해도 일별 합계가 유지되는지 대조합니다. |
| 3 | PostgreSQL 분석용 테이블과 Metabase | 집계 결과를 갱신하는 중에도 대시보드에서 일별 매출과 취소 금액을 조회할 수 있는지 확인합니다. |
| 4 | Prometheus와 Grafana | 지표 수집기를 연결하고 Consumer가 멈췄을 때 미처리 메시지 수가 늘어나는지, 재시작 후 언제 해소되는지 측정합니다. |
| 5 | 거래 생성기와 Spark Structured Streaming | 새 거래를 계속 발생시키면서 같은 구간의 실시간 집계와 배치 집계를 비교합니다. 네트워크 단절과 장시간 부하도 별도로 실험합니다. |

**실행 관리**는 Airflow 수동 DAG로 시작합니다. 파일 한 묶음처럼 끝이 있는 작업을 순서대로 실행하고 로그를 남깁니다. Kafka와 향후 상시 스트리밍 프로그램은 별도 서비스로 유지합니다.

**집계 기준**은 두 경로에서 동일하게 적용합니다. 배치와 실시간 결과는 각각 별도 테이블에 기록하고 같은 기간의 두 금액을 합산하지 않습니다. 원본에서 내용이 같은 행을 별개 구매로 볼지 결정하기 전까지는 고유 ID 기준 금액을 잠정 집계로 표시합니다.

**로컬 운영**은 실습 목적에 따라 분석·모니터링 서비스를 선택해서 켜는 방향입니다. 현재 [Compose 파일](compose.yaml)에는 Kafka와 PostgreSQL만 정의되어 있습니다. 전체 서비스를 동시에 실행할 때의 자원 사용량은 아직 측정하지 않았습니다.

## 재현 방법

Python 3.12, Docker Compose v2 이상, OpenSSL이 있는 로컬 환경에서 저장소 루트 기준으로 실행합니다. 원본이 없으면 아래 2차시 수집 명령으로 data/Online Retail.xlsx를 먼저 준비합니다. 해당 단계의 예전 ID는 Kafka에서 사용하지 않습니다.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-stream.txt
scripts/local-compose up -d --wait
.venv/bin/python scripts/stream.py send --pause-after 6500
.venv/bin/python scripts/stream.py send
.venv/bin/python scripts/stream.py consume --pause-after 3000
.venv/bin/python scripts/stream.py consume
.venv/bin/python scripts/stream.py send --batch second
.venv/bin/python scripts/stream.py consume
.venv/bin/python scripts/stream.py report
```

처음 실행한 토픽을 기준으로 합니다. 6,500건에서 Producer를 종료하고 재개했으며 Consumer도 3,000건 저장 후 종료하고 재개했습니다. 같은 회차는 이어받고, 새 회차 이름은 같은 입력을 다시 보냅니다. 다른 실험은 모든 명령에 동일한 새 토픽 옵션(예: `--topic retail.trial2`)을 지정합니다. Consumer는 10초 동안 새 메시지가 없고 끝까지 읽었다면 종료합니다.

```bash
# 여러 파일 예시. 파일당 첫 10,000행, --limit 0은 전체
.venv/bin/python scripts/stream.py send data/raw/*.xlsx --topic retail.files --rate 100
.venv/bin/python scripts/stream.py consume --topic retail.files
# 오프라인 검사와 별도 토픽의 실제 복구 실험
.venv/bin/python -m unittest discover -s tests/collection -v
.venv/bin/python -m unittest discover -s tests/stream -v
.venv/bin/python tests/stream/recovery_demo.py
# 볼륨을 유지하며 이 프로젝트만 정지
scripts/local-compose stop
```

복구 실험은 합성 Excel 두 파일에 A·B와 B·D를 넣고 실제 브로커 응답 뒤와 DB 저장 뒤에 각각 예외를 일으킵니다. 새 전송 위치와 기존 위치 재처리의 차이를 검증합니다. 실제 네트워크 차단, 장시간 부하, 다중 브로커 장애, Spark·Parquet 재연결과 BI는 후속 범위입니다.

로컬 전용 단일 Kafka 3.9.1과 PostgreSQL 16을 각각 127.0.0.1의 19092와 15432에 연결합니다. 초기 암호는 .env.stream에 생성되며 기존 DB 볼륨을 사용하는 동안 유지해야 합니다. 원본, data/stream, 환경 파일, 로컬 로그는 공개 대상에서 제외합니다. 운영 전에는 권한 분리, 인증·암호화, 백업과 보존 정책이 필요합니다.

---

## 2차시 수집 기록

2026-12-12에는 UCI 공개 파일을 읽고 첫 10,000행을 JSONL로 저장한 다음 수집 로그·공개 샘플·데이터 명세서를 남겼습니다. 아래 기록과 그림은 당시 기준입니다. [1차시 구상안](docs/SESSION1_PROPOSAL.md)과 [3차시 실행 경로](#현재-실행-경로)도 비교할 수 있습니다.

### 데이터와 저장 샘플

- 출처: [UCI Online Retail](https://archive.ics.uci.edu/dataset/352/online%2Bretail), 영국 소매업체의 2010-12-01~2011-12-09 거래·취소 541,909행.
- 이용 조건: Chen, D. (2015), [DOI](https://doi.org/10.24432/C5BW33), [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). 필드 이름·표현 변환은 [데이터 명세서](docs/data-spec.md)에 기록합니다.
- 저장 범위는 Excel 순서의 첫 10,000행입니다. 최신 주문 API 수집이나 대표 무작위 표본이 아닙니다.
- [공개 샘플](data/sample.json)은 고객 ID가 원래 null인 실제 저장 행 하나입니다. 마스킹하거나 합성하지 않았습니다. 대용량 원본·전체 JSONL은 Git 제외 대상입니다.

공개 샘플의 일부입니다. 전체 필드는 sample.json에 있습니다.

```json
{
  "source_row": 1445,
  "invoice_no": "536544",
  "stock_code": "21773",
  "quantity": "1",
  "unit_price": "2.51",
  "event_time": "2010-12-01T14:32:00",
  "customer_id": null,
  "country": "United Kingdom",
  "currency": "GBP"
}
```

수량 1 × 단가 2.51 = £2.51인 판매 기록입니다. 수집 단계에서는 수량·단가를 문자열로 보관합니다. 숫자 검사·정제는 후속 처리 범위입니다.

### 실행 환경과 명령

실제 확인 환경은 macOS 15.2 ARM64, Python **3.12.15**, openpyxl **3.1.5**입니다. Python 프로그램이 Excel을 읽어 파일을 쓰며 별도 서버는 필요하지 않습니다. 최초 패키지 설치·원본 다운로드에는 인터넷이 필요합니다.

저장소 루트에서 실행합니다.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-data.txt
.venv/bin/python scripts/prepare_data.py --limit 10000 --log-file artifacts/session2-collection.json
```

ZIP이 없으면 공식 파일을 다운로드하고, 있으면 재사용합니다. XLSX가 없으면 ZIP에서 추출합니다. 이번 실행은 **기존 ZIP·XLSX를 재사용**한 읽기·변환·저장 실행입니다. 다른 OS·Python 버전은 이번에 검증하지 않았습니다.

| 저장 위치 | 내용 |
|---|---|
| `data/online_retail.zip`, `data/Online Retail.xlsx` | 로컬 원본, Git 제외 |
| `data/prepared/events.jsonl` | 실제 저장한 10,000행, Git 제외 |
| `data/sample.json` | 고객 ID 없는 실제 행을 고른 공개 샘플 |
| `data/provenance.json` | 출처·원본 및 결과 해시·선택 범위 |
| `artifacts/session2-collection.json` | 이번 실행 요약 로그, Git 제외 |
| `docs/evidence/collection-2026-12-12.json` | 제출용으로 복사한 작은 실제 실행 로그 |

### 2차시 실제 실행 결과

[실행 로그 원문](docs/evidence/collection-2026-12-12.json) 기준입니다. 로그의 시각은 UTC입니다.

| 항목 | 결과 |
|---|---:|
| 실행 시각(KST) | 2026-12-12 14:54:20~14:54:37 |
| 입력 방식 | cached_archive — 기존 원본 재사용 |
| 원본 순회 행 수 | 541,909 |
| 저장 건수 | 10,000 |
| 실패 건수 | 0 |
| 소요 시간 | 17.361초 |
| 저장 표본 내 C 접두어 취소 행 | 100 |
| 공개 샘플 | 1행 |

취소가 0건이어도 정상 저장합니다. 현재 실행 로그의 `cancellation_count`는 저장 범위의 취소 행 수이며, `data/provenance.json`에도 전체·저장 범위의 취소 통계를 구분해 기록합니다. 아래 해석과 위 표는 12월 12일의 실제 증빙 기준이며, 당시 로그에는 새 `cancellation_count` 필드가 없습니다.

`failed_count`는 중단을 일으킨 수집·검증·저장 오류 횟수입니다. 첫 오류에서 중단하므로 실패 실행에서는 1이며, 미처리 행 수를 추정한 값이 아닙니다. 0 단가 등 후속 Spark 품질 제외 건수와 구분합니다. 전체 품질 통계를 위해 541,909행을 순회했지만 저장한 것은 첫 10,000행입니다.

저장 줄 수와 로그 건수를 대조했고 공개 샘플이 실제 저장 행과 같은지 확인했습니다. 재생성한 전체 JSONL의 SHA-256은 기존과 동일합니다. 이번에는 Spark·DB 전체 파이프라인을 재실행하지 않았습니다.

### 2차시 당시의 아키텍처

초록색은 2차시 실제 수집 경로입니다. 회색은 당시 실행하지 않은 단계로, 기존 Spark·DuckDB 구상을 포함합니다. 화살표는 데이터 전달·변환·저장을 뜻합니다.

```mermaid
flowchart LR
    U["UCI 공개 ZIP<br/>없을 때 다운로드"] --> X["로컬 Excel<br/>이번에는 재사용"]
    X --> P["Python prepare_data.py<br/>해시·헤더 확인·행 변환"]
    P --> J[("로컬 JSONL<br/>10,000행 저장")]
    P --> E["수집 로그·공개 샘플<br/>출처·선택 범위"]
    J --> K[("Kafka<br/>Python Producer로 전송")]
    K --> S["Spark 배치<br/>정제·중복 제거·집계"]
    S --> R[("Parquet<br/>원본·제외·정제·집계")]
    R --> D["Gold를 DuckDB에 적재<br/>독립 검증 후 SQL 조회"]
    classDef executed fill:#e8f5e9,stroke:#388e3c,color:#172b1a;
    classDef other fill:#f2f2f2,stroke:#999,color:#444;
    class X,P,J,E executed;
    class U,K,S,R,D other;
```

이번 수집은 Python·openpyxl로 Excel을 읽고 JSONL에 저장합니다. JSONL은 한 줄에 JSON 객체 하나인 파일 형식으로 다음 Kafka 세션에서 각 줄을 메시지로 사용하기 쉽습니다. 필수 수집 실행에는 Kafka·Spark·Airflow·DB를 추가하지 않았습니다. 기존 발표의 기술 계획을 교체한 것은 아니며 이번 실행 범위를 분리한 것입니다.

2차시 수집기를 다시 실행하면 원본을 처음부터 읽어 같은 결과를 재생성합니다. 3차시에는 별도 전송 경로에서 PostgreSQL에 진행 위치를 기록하고, Kafka 전송과 수신을 중단한 지점부터 재개했습니다.

### 명세서와 확인 절차

- [데이터 명세서](docs/data-spec.md): 필드·발생·식별·품질·변환·보안·보관.
- [수집 테스트·실행 근거](docs/SESSION2_VALIDATION.md): 성공·실패·기존 출력 보존·샘플 대조.
- [수집 실행 방법](docs/RUNNING.md): 이 저장소에서 재현하는 명령과 실행 범위.

```bash
# Docker나 AWS 없이 수집 코드의 정상·실패·공개 샘플 선택 검증
.venv/bin/python -m unittest discover -s tests/collection -v
```
