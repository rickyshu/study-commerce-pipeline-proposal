# 거래 한 건을 따라가는 복구 설계

[두 구조를 나란히 보는 HTML](compare.html)은 내려받아 브라우저로 열면 거래 A의 재전송을 단계별로 볼 수 있습니다. [실행과 측정값](../README.md)도 함께 참고하세요.

## 기존 배치 분석 경로

아래 그림의 화살표는 데이터를 읽거나 저장하는 방향입니다. 기존 별도 구현을 기준으로 그렸습니다. 2차시 공개 실행은 첫 번째 JSONL까지만 진행했습니다.

```mermaid
flowchart LR
 X[Excel] --> J[JSONL] --> P[Producer] --> K[실행별 Kafka 토픽]
 K --> S[Spark 배치]
 S --> B[Bronze 원본]
 S --> R[Rejected 제외]
 S --> V[Silver 정제]
 V --> G[Gold 일별·상품별]
 G --> D[(DuckDB)]
```

Spark가 Kafka의 시작부터 실행 시점의 끝까지 직접 읽었습니다. 네 종류의 결과를 서로 다른 폴더에 Parquet 형식으로 저장하고 Gold를 DuckDB 테이블로 옮겼습니다. Parquet는 열 단위 분석에 유리한 파일 형식입니다. 여기서 폴더 분리는 처리 단계별 분류입니다. Kafka가 메시지를 나누는 파티션이나 날짜별 파일 분할과 의미가 다릅니다.

## 현재 저장과 복구 경로

실선은 데이터, 점선은 성공 확인 후 기록하는 진행 위치입니다. PostgreSQL 한 서버 안에 서로 다른 표를 둡니다.

```mermaid
flowchart LR
 X[여러 Excel] --> J[파일별 JSONL] --> P[Producer] --> K[Kafka]
 P -. 전송 확인 후 .-> T[(progress)]
 K --> C[Python Consumer]
 C --> R[(receipts와 제외 사유)]
 C --> E[(events 고유 기록)]
 C -. DB 확정 후 .-> O[Kafka 그룹 offset]
```

예를 들어 거래 A를 보낸 뒤 Kafka가 받았지만 전송 프로그램이 확인 기록을 남기기 전에 종료될 수 있습니다. 재시작하면 같은 A를 다시 보냅니다. 수신 기록은 두 위치를 모두 보존하고 정상 거래 표에는 A가 한 번만 들어갑니다. 반대로 DB에 저장한 직후 읽기 위치를 기록하지 못했다면 같은 Kafka 위치를 다시 읽습니다. 이때는 수신 기록도 늘어나지 않습니다.

| 기존 역할 | 이번 대응 | 변경 이유 |
|---|---|---|
| 원본 Excel과 JSONL | 원본 유지, 파일별 전송용 JSONL과 관리 파일 | 파일별 재개와 출처 확인 |
| Bronze | receipts | 새 전송과 같은 위치 다시 읽기를 구별 |
| Rejected | 전송 전 invalid.jsonl, 수신 후 reason | 일부 오류가 정상 행까지 막지 않도록 분리 |
| Silver | events | 재전송해도 ID별 한 건만 유지. 기존 Spark의 전체 변환과 동일하지 않음 |
| Gold · DuckDB | 이번 단계에서 미생성 | 고유 거래 식별의 한계를 먼저 검증하고 이후 집계 |
| 실험 단위 배치 | 같은 토픽에서 여러 회차를 누적 | 멈췄다 이어 보내기와 의도적인 재전송을 구분 |

향후 Spark가 수신 이력을 읽고 단계별 Parquet를 다시 만들 수 있습니다. 일별·상품별 집계는 검증 후 PostgreSQL에 적재해 Metabase에서 조회하는 방안입니다. 원본에는 완전히 같은 두 행이 별도 구매인지 알 수 없는 경우가 있어 현재 events를 그대로 매출 확정에 쓰지 않습니다.

## 체크포인트를 어디에 둘까?

체크포인트는 프로그램이 다시 시작할 때 읽는 진행 기록입니다. 어떤 처리를 누가 책임지는지에 따라 저장소를 선택합니다.

| 상황 | 저장 위치 | 선택 이유와 한계 |
|---|---|---|
| 한 기기에서 한 수집기가 로컬 파일 처리 | SQLite 파일 | 서버 없이 트랜잭션 사용 가능. 동시에 쓰는 작업은 한 번에 하나이며 여러 서버에서 파일을 공유하는 운영에는 제약 |
| 여러 파일·작업자가 진행 기록 공유 | PostgreSQL progress | 주키로 같은 작업을 찾고 행 잠금으로 같은 묶음의 중복 갱신을 방지. DB 가용성과 백업 관리 필요 |
| Kafka를 읽는 Python Consumer | Kafka 그룹별 offset | 파티션마다 다음에 읽을 위치를 관리. DB 확정 뒤에 수동 기록 |
| 향후 Spark Structured Streaming | 쿼리마다 별도의 영속 checkpointLocation | Spark가 입력 위치와 상태를 복구. 다중 노드라면 HDFS 등 모든 작업자가 접근할 수 있는 호환 저장소 필요 |

전송 프로그램은 토픽·전송 회차·파일 스냅샷별로 성공이 연속 확인된 건수를 보관합니다. 500건 단위로 한 건이라도 확인에 실패하면 해당 묶음의 진행 기록은 되돌아갑니다. 파일을 읽을 때 전송 전 제외된 행이 있으므로 이 숫자는 Excel 행 번호와 다를 수 있습니다. 같은 회차에서는 이미 완료한 파일을 건너뜁니다. 의도적으로 다시 보내려면 회차만 바꿉니다.

한 번에 하나의 묶음을 보내는 동안 DB 행 잠금을 유지합니다. 느린 네트워크에서 긴 트랜잭션이 생길 수 있어 대규모 운영에서는 작업 소유권과 만료 시각을 짧은 트랜잭션으로 관리하는 방식도 검토합니다. Kafka와 DB는 별도로 확정되므로 전송 자체는 중복될 수 있습니다. Kafka 보존 기간이 지나면 미처리 메시지가 사라질 수 있어 원본 보관과 지연 감시가 필요합니다. 토픽을 삭제했다가 같은 이름으로 만들면 위치가 다시 사용되므로 새 토픽 이름을 사용합니다.

## 메시지와 품질

- 첫 활성 시트에서 UCI와 같은 열 순서를 요구합니다. 파일의 SHA-256은 스냅샷 구분에만 쓰며 행 번호는 로컬 JSONL에만 둡니다. CustomerID는 전송하지 않습니다.
- invoice_no, stock_code의 양 끝 공백을 제거하고 event_time은 ISO 형식, quantity와 unit_price는 소수점 끝의 불필요한 0을 제거한 문자열로 변환합니다. 이 순서의 다섯 값을 공백 없는 JSON 배열로 직렬화하고 UTF-8 SHA-256을 계산해 event_id로 씁니다. description, country, currency도 전송합니다.
- 주문번호가 C로 시작하면 음수 수량, 그 외는 양수 수량을 기대합니다. 부호 불일치나 0 수량, 0 이하 단가는 수신 기록에 사유를 남기고 events에서 제외합니다. 취소 0건인 묶음은 허용합니다. 여러 규칙이 겹치면 부호를 먼저 기록합니다.
- 잘못된 메시지는 원문 대신 지문과 사유만 기록합니다. 같은 ID의 내용이 다르면 첫 정상 기록을 유지하고 conflicts 뷰에서 차이를 조회합니다. 수량·단가 정정은 새 ID가 되므로 원천 상세 거래 ID가 제공되면 교체해야 합니다.

[SQLite 적용 기준](https://www.sqlite.org/whentouse.html) · [PostgreSQL 충돌 처리](https://www.postgresql.org/docs/current/sql-insert.html) · [Kafka Consumer](https://kafka-python.readthedocs.io/en/2.3.2/apidoc/KafkaConsumer.html) · [Spark 복구](https://spark.apache.org/docs/3.5.3/structured-streaming-programming-guide.html)
