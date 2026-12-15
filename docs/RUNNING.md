> 이 문서는 2차시 기준입니다. 현재 경로는 [3차시 실행](../README.md)과 [메시지 명세 및 복구 설계](STREAM.md)를 참고하세요.

# 2차시 수집 실행 방법

이 저장소는 현재 Python으로 공개 Excel을 읽어 JSONL 파일을 저장하는 경로를 포함합니다. Docker·Kafka·Spark·Airflow·DB·AWS는 이 단계에 필요하지 않습니다. 기존 발표의 전체 파이프라인은 [1차시 구상안](SESSION1_PROPOSAL.md)에 보존하고 후속 연결 계획으로 구분합니다.

## 준비와 실행

Python 3.12와 최초 패키지 설치·원본 다운로드를 위한 인터넷이 필요합니다. 아래 명령은 저장소 루트에서 실행합니다.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-data.txt
.venv/bin/python scripts/prepare_data.py --limit 10000 --log-file artifacts/session2-collection.json
```

openpyxl은 requirements-data.txt의 3.1.5로 고정합니다. 이번 실제 실행 환경은 Python 3.12.15, macOS 15.2 ARM64입니다. 실제 실행은 이미 설치된 Python 가상환경을 사용했습니다. 위의 새 가상환경 생성·설치 명령 자체를 이번 실행에서 다시 수행한 것은 아닙니다.

ZIP이 없으면 공식 파일을 다운로드하고, 있으면 재사용합니다. XLSX가 없으면 ZIP에서 추출합니다. 이번에는 기존 원본 사본을 이 저장소의 Git 제외 data/에 두고 실행했으며 신규 네트워크 다운로드를 검증하지 않았습니다.

## 남는 파일

- `data/prepared/events.jsonl`: 실제 저장한 첫 10,000행, Git 제외.
- `data/sample.json`: 실제 저장 행 중 고객 ID가 원래 null인 공개 샘플.
- `data/provenance.json`: 원본·결과 해시, 선택 범위와 원본 품질 통계.
- `artifacts/session2-collection.json`: 저장 건수·실패 건수·취소 건수(`cancellation_count`)·소요 시간·실행 상태.

처음부터 다시 읽어 출력 파일을 교체하는 방식이며 중단 행부터 이어받는 기능은 없습니다. 표본 검사 전 실패하면 기존 JSONL은 유지하고 부분 출력은 제거합니다. 첫 오류에 중단하므로 failed_count는 관찰한 실행 오류 0 또는 1이며 후속 품질 제외 행 수가 아닙니다.

## 검증

```bash
.venv/bin/python -m unittest discover -s tests/collection -v
```

합성 Excel을 사용하는 오프라인 테스트이며 네트워크·Kafka·AWS가 필요하지 않습니다. 정상 저장·공개 샘플 선택, 취소 0건 정상 저장, 행 변환 실패 시 기존 출력 보존, 원본 해시 불일치를 확인합니다. 실제 10,000행 실행 근거는 [검증 기록](SESSION2_VALIDATION.md), 필드 설명은 [데이터 명세서](data-spec.md)를 참고합니다.

취소가 없는 원본이나 저장 범위도 정상 처리합니다. C 접두어는 원본 거래 번호에서 읽고 건수만 기록하며, 취소가 없다는 이유로 중단하거나 원본에 C를 붙이지 않습니다. 고객 ID 없는 양수 단가 공개 샘플을 선택하는 조건은 계속 적용됩니다.
