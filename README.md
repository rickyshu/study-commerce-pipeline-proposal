# 거래·취소 데이터 정합성 검증 파이프라인

거래·취소 기록을 수집·정제하고, 재전송·재처리해도 날짜·국가·상품별 금액이 중복 반영되지 않는 배치 파이프라인을 목표로 합니다.

**2차시 제출 범위:** UCI 공개 파일 읽기 → 첫 10,000행 JSONL 저장 → 수집 로그·공개 샘플·데이터 명세서. 2026-12-12에 이 경로를 실제 실행했습니다. AWS·Docker·Kafka는 이번 실행에 사용하지 않았습니다. [1차시 구상안](docs/SESSION1_PROPOSAL.md)은 별도로 보존합니다.

## 데이터와 저장 샘플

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

## 실행 환경과 명령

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

## 이번 실제 실행 결과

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

## 아키텍처 · 이번 실행 경로와 후속 범위

**초록색은 이번에 실제 실행한 수집 경로**, 회색은 이번 실행에서 수행하지 않은 배치 경로입니다. 화살표는 데이터 전달·변환·저장을 뜻합니다. Kafka 이후는 향후 연동할 경로이며 이번 제출 코드에는 포함하지 않았습니다.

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

멘토 피드백의 스트리밍·PostgreSQL·BI는 후속 고도화 계획입니다. 반복 수집·중단 지점부터 이어받기·새 스트리밍 구현은 이번 완료 항목에 포함하지 않습니다. 준비를 다시 실행하면 원본을 처음부터 읽어 같은 결과를 재생성합니다.

## 명세서와 확인 절차

- [데이터 명세서](docs/data-spec.md): 필드·발생·식별·품질·변환·보안·보관.
- [수집 테스트·실행 근거](docs/SESSION2_VALIDATION.md): 성공·실패·기존 출력 보존·샘플 대조.
- [수집 실행 방법](docs/RUNNING.md): 이 저장소에서 재현하는 명령과 실행 범위.

```bash
# Docker나 AWS 없이 수집 코드의 정상·실패·공개 샘플 선택 검증
.venv/bin/python -m unittest discover -s tests/collection -v
```
