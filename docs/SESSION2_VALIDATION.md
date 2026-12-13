# 2차시 실제 수집·검증 기록

`study-commerce-pipeline-proposal` 폴더에서 2026-12-12 KST, macOS 15.2 ARM64 / Python 3.12.15 / openpyxl 3.1.5에서 실행했습니다. AWS·Docker·Kafka·Spark·DB는 시작하지 않았습니다. 기존 UCI ZIP·XLSX를 사용하여 이 저장소의 수집 스크립트로 JSONL을 실제 생성했습니다. 실제 실행은 이미 설치된 Python 가상환경을 사용했으며, 아래 명령은 이 저장소에 가상환경을 준비한 경우의 재현 명령입니다.

## 1. 실제 실행과 로그

```bash
.venv/bin/python scripts/prepare_data.py --limit 10000 --log-file artifacts/session2-collection.json
```

공개 증빙은 [collection-2026-12-12.json](evidence/collection-2026-12-12.json)이며 로컬 로그를 그대로 복사한 것입니다.

| 항목 | 관찰 결과 |
|---|---|
| UTC 실행 | 2026-12-12T05:54:20.185192+00:00 ~ 2026-12-12T05:54:37.545428+00:00 |
| KST 실행 | 2026-12-12 14:54:20~14:54:37 |
| status / source_mode | success / cached_archive |
| saved_count / failed_count | 10,000 / 0 |
| elapsed_seconds | 17.361 |
| scanned_count | 541,909 |

전체 원본을 순회해 품질 통계를 내지만 JSONL에는 첫 10,000행만 저장합니다. 네트워크 다운로드 분기는 이번 실제 실행에서 통과 여부를 확인하지 않았습니다.

## 2. 결과 파일과 공개 샘플 대조

실제 JSONL의 줄을 읽어 파싱한 결과 10,000행이었고 로그의 saved_count와 같았습니다. 공개 샘플 1건의 모든 필드가 실제 저장 행과 같은지 대조했습니다. 선택한 행은 Excel 1445행으로 customer_id가 원래 null이며 값은 수정하지 않았습니다.

재생성한 JSONL SHA-256은 다음과 같습니다. 실행 전 기록해 둔 기존 해시와 동일하므로 수집 데이터 내용은 변하지 않았습니다.

```text
f0caed297f98892f5953c9ce8c78216caab3c0b23594681cffa2dc2b8c089a41
```

대용량 원본·전체 JSONL은 Git 제외 대상입니다. 공개 자료에는 고객 ID가 원래 null인 실제 샘플과 작은 실행 로그를 포함합니다.

## 3. 오프라인 수집 테스트

```bash
.venv/bin/python -m unittest discover -s tests/collection -v
```

합성 Excel을 임시 디렉터리에 만들고 네트워크 없이 3개 테스트가 통과했습니다.

1. 정상 저장 건수·실행 로그와 고객 ID 없는 실제 행의 공개 샘플 선택.
2. 표본에 취소 행이 없는 경우 실패 로그 기록, 이전 성공 출력 유지, 부분 파일 제거.
3. 원본 해시 불일치 시 실패 로그 기록.

테스트용 합성 행과 공개 UCI 샘플은 다른 자료입니다. 실패 테스트에서는 failed_count=1이며 실제 10,000행 실행의 실패 0과 구분합니다. 로그 저장 장치 자체 장애·네트워크 재시도·강제 종료 후 재개·후속 전체 파이프라인은 이번에 시험하지 않았습니다.
