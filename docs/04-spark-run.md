# 4차시: Spark 로 중복을 거르고 집계해 저장

> 4차시 당시의 기록입니다. 4차시 코드는 커밋 `171fc8b` 에 있습니다. 그 뒤 입력을 날짜 폴더로 나눴고, 입력이 0건인 날짜는 실패로 끝나게 했으며, 확정된 블록만 받기로 하면서 최근 두 날짜를 다시 처리하는 계획은 뺐습니다([5차시 기록](05-airflow-run.md)).

3차시와 같은 블록 구간을 새 `producer.py` 로 다시 받아 Kafka 를 거쳐 저장한 거래(3차시처럼 마지막 10블록을 다시 보내 중복이 남아 있음)를 Spark 로 읽어 `event_id` 로 거르고, 블록별 가스비 요약을 날짜별 Parquet 로 저장했습니다. 지금 상태는 [README](../README.md)를 보세요.

## 이번에 바꾼 것

| 무엇을 | 어떻게 | 이유 |
|---|---|---|
| 금액 필드 | 거래에 `value_wei`(10진수 문자열), `gas_price_wei`(정수), 블록에 `base_fee_wei`(정수)를 더했습니다. `value_eth`, `gas_price_gwei`, `base_fee_gwei` 는 읽기 편한 값으로 남겼습니다. | 실수로 바꾼 ETH 값은 끝자리 오차가 생길 수 있어, 원본 wei 정수를 그대로 저장하고 집계는 wei 로 합니다. ETH·gwei 값은 읽기 편하라고 함께 둡니다. 100 ETH 는 10^20 wei 라 64비트 정수 범위를 넘으므로 `value_wei` 만 문자열입니다. |
| `producer.py --until <블록 번호>` | 그 블록까지 보내면 요약 로그를 남기고 끝납니다. 번호 파일이 없으면 오류로 끝나고, 이미 지난 번호면 아무것도 보내지 않습니다. | 밀린 블록은 1초 간격으로 빠르게 따라잡아서 Ctrl+C 로는 원하는 블록에서 정확히 멈출 수 없습니다. 다음 회차에 구간을 정해 실행할 때도 씁니다. |
| 입력 데이터 | 3차시와 같은 블록 구간을 새 `producer.py` 로 다시 받고, 3차시와 똑같이 마지막 10블록을 한 번 더 보냈습니다. 3차시 파일은 `data/consumed_3차시/` 에 보관했습니다. | 3차시 파일에는 wei 필드가 없습니다. 블록은 확정되면 내용이 바뀌지 않으므로, 같은 번호를 다시 받으면 거래와 `event_id` 는 같고 wei 필드만 더해집니다. |
| `preprocess.py` | 새로 만들었습니다(아래). | Spark 로 읽고, 거르고, 집계해서 저장합니다. |
| `consumer.py` | 코드는 그대로이고 설명 문구만 고쳤습니다. | |

## 같은 구간을 다시 받은 결과

레포 루트에서 아래 순서로 실행했습니다. 같은 순서로 실행하면 이번 입력을 그대로 다시 만들 수 있습니다.

```bash
# 1. 3차시 결과를 지우지 않고 옮겨 보관 (producer, consumer 는 꺼 둔 상태)
#    data/consumed/ 에 3차시 파일이 있을 때만 실행합니다. 새로 받은 레포라면 건너뜁니다.
#    다시 재현할 때도 data/consumed/ 를 비운 상태에서 시작합니다(보관 폴더 이름은 겹치지 않게).
mkdir -p data/consumed_3차시
mv data/consumed/*.jsonl data/consumed_3차시/
cp data/last_sent_block.txt data/consumed_3차시/

# 2. Kafka 를 비우고(down 은 토픽과 커밋 위치를 지웁니다) 토픽 두 개를 다시 만듦
docker compose down
docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic eth.blocks --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic eth.transactions --partitions 3 --replication-factor 1

# 3. 터미널 1
python consumer.py

# 4. 터미널 2: 블록 26,639,867 ~ 26,639,892 를 보낸 뒤, 마지막 10블록을 한 번 더 보냄
mkdir -p data
echo 26639866 > data/last_sent_block.txt
python producer.py --until 26639892
echo 26639882 > data/last_sent_block.txt
python producer.py --until 26639892

# 5. 모든 파티션의 LAG 가 0 인지 확인한 뒤 터미널 1 의 consumer 를 Ctrl+C 로 끄고 건수 확인
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group eth-jsonl-saver
python count.py
```

```text
... 수집 시작: 마지막 전송 블록 26639866, 최신 블록 26662633, 시작 블록 26639867, 밀린 블록 22767개
... 수집 종료(--until 26639892 도달): 실행 29초, 전송 블록 26개, 거래 5541건, 실패 0건, 경고 0건, 다음 시작 블록 26639893
... 수집 시작: 마지막 전송 블록 26639882, 최신 블록 26662635, 시작 블록 26639883, 밀린 블록 22753개
... 수집 종료(--until 26639892 도달): 실행 11초, 전송 블록 10개, 거래 1951건, 실패 0건, 경고 0건, 다음 시작 블록 26639893
```

시작 줄의 "밀린 블록"은 `--until` 과 상관없이 최신 블록까지 센 값입니다. 실제로 보낸 블록 수는 종료 줄에 있습니다.

| 확인한 것 | 3차시 | 이번 |
|---|---:|---:|
| `eth.blocks` 보냄 · 저장 · 고유 | 36 · 36 · 26 | 36 · 36 · 26 |
| `eth.transactions` 보냄 · 저장 · 고유 | 7,492 · 7,492 · 5,541 | 7,492 · 7,492 · 5,541 |
| `eth.transactions` 파티션별 끝 offset | 3,372 · 1,247 · 2,873 | 3,372 · 1,247 · 2,873 |

- 두 파일의 `event_id` 마다 나온 횟수가 3차시 파일과 모두 같습니다.
- 3차시에 있던 필드(블록 번호, 시각, 주소, 금액 등)의 값이 다른 레코드는 0건입니다.
- 모든 거래에서 `int(value_wei) / 10**18 == value_eth`, `gas_price_wei / 10**9 == gas_price_gwei` 이고, 모든 블록에서 `base_fee_wei / 10**9 == base_fee_gwei` 입니다.
- 가장 큰 송금은 `value_wei` 530,337,490,321,134,900,000(약 530 ETH)으로, 64비트 정수의 최댓값(약 9.2 × 10^18)을 넘습니다.

## Spark 작업 (`preprocess.py`)

**실행 환경:** macOS (Apple Silicon), Java 17 (Homebrew `openjdk@17`), Python 3.14.10, PySpark 4.3.0 (로컬 모드)

**실행 명령** (레포 루트에서, `.venv` 를 켠 상태)
```bash
export JAVA_HOME="$(brew --prefix openjdk@17)"
spark-submit preprocess.py --date 2026-12-16
```

| 항목 | 내용 |
|---|---|
| 입력 | `data/consumed/eth.transactions.jsonl` (`consumer.py` 가 저장한 거래 7,492줄, 다시 보낸 중복 1,951줄 포함) |
| 출력 | `output/block_gas/date=2026-12-16/` (Parquet). 날짜는 `block_time`(UTC)의 날짜입니다. |
| 중복 제거 | 처리할 날짜의 거래만 남긴 뒤 `dropDuplicates(["event_id"])` |
| 집계 | 블록마다 거래 수, 평균 가스 단가(gwei), 100 ETH 이상 송금 수, 송금 합계(wei)를 셉니다. |
| 다시 실행 | 같은 날짜를 다시 실행하면 그 날짜 폴더만 덮어씁니다(`mode("overwrite")` + `partitionOverwriteMode=dynamic`). |

**입력 스키마** (Spark 가 추측하지 않도록 직접 지정, 맞지 않는 줄이 있으면 `FAILFAST` 로 바로 멈춤)

| 필드 | Spark 타입 | 비고 |
|---|---|---|
| `event_id` | string | 중복을 거르는 값 |
| `tx_hash` | string | |
| `block_number` | long | |
| `block_time` | timestamp | `"2026-12-16T02:23:11Z"` 형식, 세션 시간대 UTC |
| `from_address` | string | |
| `to_address` | string | 컨트랙트 생성 거래는 null |
| `value_eth` | double | 읽기 편한 값 |
| `value_wei` | string | 계산할 때 `decimal(38,0)` 으로 바꿈 |
| `gas_price_gwei` | double | 읽기 편한 값 |
| `gas_price_wei` | long | |

`event_id`, `block_number`, `block_time`, `value_wei`, `gas_price_wei` 가 비어 있는 줄이 있으면 저장하지 않고 멈춥니다.

**출력 스키마** (`output/block_gas`)

| 열 | 타입 | 뜻 |
|---|---|---|
| `block_number` | long | 블록 번호 |
| `block_time` | timestamp | 블록 시각(UTC) |
| `tx_count` | long | 중복을 거른 거래 수 |
| `avg_gas_price_gwei` | double | 거래 가스 단가 평균(`gas_price_wei` 평균 ÷ 10^9) |
| `large_transfer_count` | long | `value_wei` 가 10^20(100 ETH) 이상인 거래 수 |
| `total_value_wei` | decimal(38,0) | 송금 합계(wei) |
| `date` | date | 폴더 이름(`date=YYYY-MM-DD`) |

저장된 한 줄 예시([`samples/block_gas_sample.json`](../samples/block_gas_sample.json)):
```json
{"block_number": 26639883, "block_time": "2026-12-16T02:26:23Z", "tx_count": 161, "avg_gas_price_gwei": 0.40967548170186335, "large_transfer_count": 1, "total_value_wei": "229380621397887914767", "date": "2026-12-16"}
```

## 건수

| 실행 | 입력 | 거른 뒤 | 집계 행 |
|---|---:|---:|---:|
| 1회차 | 7,492 | 5,541 | 26 |
| 2회차 (같은 입력) | 7,492 | 5,541 | 26 |

- 입력이 거른 뒤보다 1,951건 많습니다. 이번에 다시 보낸 10블록(3차시와 같은 구간)의 거래 수와 같습니다.
- 2회차도 그대로입니다. 저장 폴더를 다시 읽은 합계(거래 수 합계 5,541, 100 ETH 이상 송금 5건, 송금 합계 2,335,002,424,074,936,539,074 wei)도 두 번 모두 같습니다.
- 1회차 결과 폴더를 따로 복사해 두고 2회차 결과와 블록 번호로 맞춰 비교했습니다. 26행 모두 거래 수, 평균 가스 단가(소수 9자리), 100 ETH 이상 송금 수, 송금 합계가 같았습니다.

```text
... [2026-12-16] 입력 파일 전체에서 필수 필드(event_id, block_number, block_time, value_wei, gas_price_wei)가 비어 있는 줄 0건
... [2026-12-16] 입력 7492건, 중복을 거른 뒤 5541건, 집계 26행 (저장 위치 output/block_gas/date=2026-12-16)
... [2026-12-16] 저장 확인: 거래 수 합계 5541, 100 ETH 이상 송금 5건, 송금 합계 2335002424074936539074 wei
... [2026-12-16] 입력 파일 전체에서 필수 필드(event_id, block_number, block_time, value_wei, gas_price_wei)가 비어 있는 줄 0건
... [2026-12-16] 입력 7492건, 중복을 거른 뒤 5541건, 집계 26행 (저장 위치 output/block_gas/date=2026-12-16)
... [2026-12-16] 저장 확인: 거래 수 합계 5541, 100 ETH 이상 송금 5건, 송금 합계 2335002424074936539074 wei
... [2026-12-15] 입력 파일 전체에서 필수 필드(event_id, block_number, block_time, value_wei, gas_price_wei)가 비어 있는 줄 0건
... [2026-12-15] 처리할 거래가 없어 저장하지 않습니다
```

마지막 두 줄은 거래가 없는 날짜(`--date 2026-12-15`)를 실행한 것으로, 저장하지 않고 로그만 남깁니다. 덮어쓰기가 다른 날짜를 지우지 않는지도 확인했습니다. 결과 폴더를 `date=2000-01-01` 로 복사해 둔 뒤 다시 실행했더니 두 폴더가 모두 남았습니다(확인 후 복사본은 지움).

## 직접 확인

다시 보낸 블록 26,639,883 을 골라, 원본 JSONL 을 파이썬으로 직접 읽어 `event_id` 로 거른 뒤 계산했습니다.

| 값 | 파이썬으로 직접 계산 | Spark 결과 |
|---|---:|---:|
| 거래 수 | 161 | 161 |
| 평균 가스 단가 (gwei, 소수 9자리) | 0.409675482 | 0.409675482 |
| 100 ETH 이상 송금 수 | 1 | 1 |
| 송금 합계 (wei) | 229,380,621,397,887,914,767 | 229,380,621,397,887,914,767 |

- 블록 토픽에 저장된 이 블록의 `tx_count` 도 161 입니다. 26개 블록 모두 Spark 의 거래 수와 블록 토픽의 `tx_count` 가 같습니다.
- 26행 전체를 같은 방법으로 비교해도 모두 같았습니다. 100 ETH 이상 고유 거래는 파이썬으로 세도 5건입니다.

## 날짜 단위로 거르는 이유
쌓인 데이터 전체에서 `event_id` 를 찾으면 데이터가 늘수록 시간이 계속 늘어납니다. 그래서 처리할 날짜의 거래만 남긴 뒤 그 안에서 거르고, 결과도 날짜 폴더로 나눕니다. 날짜는 수집한 시각이 아니라 블록 시각(`block_time`)이라서, 다시 보낸 거래도 처음 것과 같은 날짜로 묶여 함께 걸러집니다. 늦게 들어온 거래도 `block_time` 이 같아 늘 같은 날짜로 가므로, 보관 중인 JSONL 에서 그 거래의 날짜를 `--date` 로 다시 실행하면 함께 걸러집니다. 다음 회차에 Airflow 로 매일 실행할 때는 최근 두 UTC 날짜(오늘과 전날)를 다시 처리할 계획입니다.

## 한계와 다음 할 일
- 지금은 JSONL 파일 하나를 통째로 읽은 뒤 날짜로 거릅니다. 데이터가 커지면 입력도 날짜별 파일로 나눠야 합니다.
- 그 날짜의 입력이 0건이면 저장하지 않고 끝나므로, 예전에 그 날짜로 저장한 폴더가 있으면 그대로 남습니다.
- Kafka 토픽을 Spark 가 직접 읽는 것, Structured Streaming, PostgreSQL 저장은 아직 하지 않았습니다.
- 다음 회차에 Airflow 가 날짜마다 `spark-submit preprocess.py --date <날짜>` 를 실행합니다.
