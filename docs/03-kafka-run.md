# 3차시: Kafka 를 거쳐 저장

> 3차시 당시의 기록입니다. 3차시 코드는 커밋 `d592a5e` 에 있습니다. 그 뒤 메시지에 wei 원본 필드를 더했고, 중복은 Spark 처리 단계에서 거르도록 정했습니다([4차시 기록](04-spark-run.md)). 아래 "앞으로 할 일"의 Kafka 직접 읽기·PostgreSQL 은 당시 계획이고, 실제 4차시에는 저장된 JSONL 을 Spark 배치로 읽었습니다. 지금 상태는 [README](../README.md)를 보세요.

**경로:** 공개 RPC → `producer.py` → Kafka 토픽 `eth.blocks` · `eth.transactions` → `consumer.py` → `data/consumed/<토픽>.jsonl`

**실행 환경:** macOS (Apple Silicon), Docker Desktop (Docker 29.9.2), Kafka `apache/kafka:4.4.0` (KRaft 방식 브로커 1대, [`docker-compose.yml`](../docker-compose.yml)), Python 3.14.10, requests 2.34.2, confluent-kafka 2.16.2

**실행 명령** (레포 루트에서, `.venv` 를 켠 상태)
```bash
pip install -r requirements.txt
docker compose up -d    # Kafka 켜기

# 토픽 만들기(처음 한 번). producer 를 켜기 전에 만들어야 합니다
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic eth.blocks --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic eth.transactions --partitions 3 --replication-factor 1

python consumer.py      # 터미널 1: 토픽에서 읽어 파일에 저장 (끝낼 때는 Ctrl+C)
python producer.py      # 터미널 2: 블록을 받아 토픽으로 전송 (끝낼 때는 Ctrl+C)
python count.py         # 저장 건수와 고유 건수 확인

docker compose stop     # Kafka 끄기 (토픽과 메시지는 남습니다)
```

토픽을 만들지 않고 producer 를 켜면 Kafka 가 파티션 1개짜리 토픽을 자동으로 만들어서, 아래 key 설명과 맞지 않게 됩니다.

**토픽과 key**

| 토픽 | 파티션 | 메시지 | key | key 를 고른 이유 | event_id |
|---|---|---|---|---|---|
| `eth.blocks` | 1개 | 블록 1개당 1건 | `eth-mainnet` (모두 같음) | 모든 블록을 한 파티션에 모아 보낸 순서대로 읽으려고 | `block:<블록 번호>` |
| `eth.transactions` | 3개 | 거래 1건당 1건 | 블록 번호 | 같은 블록의 거래를 한 파티션에 모아, 블록 안의 거래를 보낸 순서대로 읽으려고 | `tx:<거래 해시>` |

event_id 는 원본 RPC 응답에 있는 값으로 만듭니다. 블록 번호는 블록마다 하나뿐이고, `tx_hash` 는 파일 해시가 아니라 이더리움이 거래마다 정한 ID 라서 같은 블록을 다시 받아도 값이 같습니다.

**메시지 예시** (Kafka 에 실제로 들어간 메시지를 console consumer 로 읽은 것, 탭 앞이 key)
```text
eth-mainnet	{"event_id": "block:26639867", "block_number": 26639867, "block_time": "2026-12-16T02:23:11Z", "tx_count": 274, "base_fee_gwei": 0.165754683}
26639870	{"event_id": "tx:0x36a4b22639d86b3a2b0f4f07f3576efa4630eefc11b097a3f3759ce8745c23b2", "tx_hash": "0x36a4b22639d86b3a2b0f4f07f3576efa4630eefc11b097a3f3759ce8745c23b2", "block_number": 26639870, "block_time": "2026-12-16T02:23:47Z", "from_address": "0xc8f65219949995deb1390b60f60855a278a2262a", "to_address": "0xbea21545e31f76f90c7e4081794e4da6d9e54524", "value_eth": 0.0, "gas_price_gwei": 0.454838829}
```
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic eth.blocks --from-beginning --max-messages 1 --formatter-property print.key=true
# 거래 메시지는 --topic eth.transactions 로 바꿔 읽습니다
```

**저장 위치** (모두 `.gitignore` 대상이라 GitHub 에는 올리지 않습니다)

| 경로 | 내용 |
|---|---|
| `data/consumed/eth.blocks.jsonl` | `consumer.py` 가 받은 블록 메시지, 1건당 1줄 |
| `data/consumed/eth.transactions.jsonl` | `consumer.py` 가 받은 거래 메시지, 1건당 1줄 |
| `data/last_sent_block.txt` | 두 토픽 전송을 확인한 마지막 블록 번호 (2차시 `data/last_block.txt` 와 따로 씁니다) |
| `logs/producer.log`, `logs/consumer.log` | 실행 로그 |

**동작 방식**
- `producer.py`: 블록을 받는 방식(폴링, 1초·12초 대기)은 2차시와 같습니다. 블록 하나의 거래 메시지와 블록 메시지를 보낸 뒤, Kafka 가 메시지마다 알려 주는 전송 결과를 모두 확인하고 나서 `data/last_sent_block.txt` 에 번호를 적습니다. 하나라도 실패하면 번호를 그대로 두고 12초 뒤 같은 블록을 다시 보냅니다.
- `consumer.py`: 메시지 한 건을 파일 끝에 한 줄 덧붙인 뒤, 다음에 읽을 위치(그 메시지의 offset + 1)를 커밋합니다(자동 커밋은 끔). 같은 그룹 이름(`eth-jsonl-saver`)으로 다시 켜면 파티션마다 커밋한 위치부터 받습니다. 받은 메시지는 거르지 않고 그대로 저장합니다.
- 건수: **보냄**은 토픽의 파티션별 끝 offset 을 더한 값입니다. 빈 토픽에서 시작했으므로 토픽에 들어간 메시지 수와 같습니다. **저장**은 JSONL 파일의 줄 수, **고유**는 서로 다른 `event_id` 개수이며 `count.py` 로 셉니다.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic eth.transactions   # 파티션별 끝 offset
```

## 같은 데이터 다시 보내기

1. `docker compose down` 뒤 `up -d` 로 Kafka 를 새로 띄우고 토픽 두 개를 만들었습니다(`down` 은 토픽과 커밋 위치를 지웁니다). `data/consumed/` 와 `data/last_sent_block.txt` 도 지운 빈 상태에서 시작했습니다. 건수는 매번 `kafka-consumer-groups.sh --describe` 로 메시지가 든 모든 파티션의 LAG 가 0 인 것을 확인한 뒤 셌습니다.
2. **정상 실행:** `consumer.py` 를 켠 채 `producer.py` 를 5분 돌리고 Ctrl+C 로 껐습니다. 블록 26,639,867 ~ 26,639,892 (26개)를 보냈고, `consumer.py` 가 모두 받은 것을 확인한 뒤 `consumer.py` 도 껐습니다.
3. **다시 보내기:** `consumer.py` 가 꺼진 상태에서 체크포인트 `data/last_sent_block.txt` 를 26639892 에서 26639882 로 10 되돌리고 `producer.py` 를 다시 켰습니다. 26,639,883 ~ 26,639,892 (10개)를 다시 보낸 직후 Ctrl+C 로 꺼서, 그사이 나온 새 블록은 보내지 않았습니다.
   ```bash
   echo $(( $(cat data/last_sent_block.txt) - 10 )) > data/last_sent_block.txt
   ```
4. **Consumer 재시작 (선택 과제):** `consumer.py` 를 같은 그룹으로 다시 켜서, 꺼져 있는 동안 들어온 메시지를 받게 했습니다.

| 상황 | 토픽 | 보냄 | 저장 | 고유 |
|---|---|---:|---:|---:|
| 정상 실행 (블록 26,639,867 ~ 26,639,892) | `eth.blocks` | 26 | 26 | 26 |
| 정상 실행 | `eth.transactions` | 5,541 | 5,541 | 5,541 |
| 마지막 10블록을 한 번 더 보냄 (처음 것과 합계) | `eth.blocks` | 36 | 36 | 26 |
| 마지막 10블록을 한 번 더 보냄 (처음 것과 합계) | `eth.transactions` | 7,492 | 7,492 | 5,541 |

- 다시 보낸 블록 10건과 거래 1,951건이 그대로 중복 저장됐습니다(7,492 − 5,541 = 1,951). 두 번 나온 `event_id` 는 모두 26,639,883 ~ 26,639,892 블록의 것이고, 세 번 이상 나온 것은 없습니다.
- **Consumer 재시작 결과:** 다시 켠 `consumer.py` 는 커밋해 둔 위치(`eth.blocks` 는 offset 26)부터 블록 10건, 거래 1,951건을 받았습니다. 처음부터 다시 읽었다면 저장이 보냄보다 많았을 것이고, 빠뜨렸다면 적었을 것입니다. 저장과 보냄이 같으므로 멈춘 곳부터 빠짐없이 이어받았습니다.

**실행 로그** (`logs/producer.log`, `logs/consumer.log` 발췌, 로그 시각은 한국 시간, `block_time` 은 UTC)
```text
# producer: 정상 실행
2026-12-16 11:23:17 수집 시작: 마지막 전송 블록 없음, 최신 블록 26639867, 시작 블록 26639867, 밀린 블록 1개
2026-12-16 11:23:17 블록 26639867 전송: 거래 274건, 소요 0.14초
2026-12-16 11:23:30 블록 26639868 전송: 거래 179건, 소요 0.09초
...
2026-12-16 11:28:22 블록 26639892 전송: 거래 163건, 소요 0.09초
2026-12-16 11:28:22 수집 종료(Ctrl+C): 실행 305초, 전송 블록 26개, 거래 5541건, 실패 0건, 경고 0건, 다음 시작 블록 26639893
# producer: 번호를 10 되돌려 다시 보냄
2026-12-16 11:28:46 수집 시작: 마지막 전송 블록 26639882, 최신 블록 26639894, 시작 블록 26639883, 밀린 블록 12개
2026-12-16 11:28:46 블록 26639883 전송: 거래 161건, 소요 0.11초
...
2026-12-16 11:28:56 블록 26639892 전송: 거래 163건, 소요 0.08초
2026-12-16 11:28:56 수집 종료(Ctrl+C): 실행 10초, 전송 블록 10개, 거래 1951건, 실패 0건, 경고 0건, 다음 시작 블록 26639893
# consumer: 꺼 둔 뒤 다시 켬
2026-12-16 11:29:00 저장 시작: 그룹 eth-jsonl-saver, 토픽 eth.blocks, eth.transactions
2026-12-16 11:29:04 블록 26639883 저장 (offset 26)
...
2026-12-16 11:29:04 블록 26639892 저장 (offset 35)
2026-12-16 11:29:17 저장 종료(Ctrl+C): 이번 실행에서 받은 블록 10건, 거래 1951건
```

## 중복이 생기는 경우와 거를 곳
- **중복이 생기는 경우**
  - 이번처럼 체크포인트를 되돌려 같은 블록을 다시 보낼 때
  - `producer.py` 가 전송을 확인한 뒤 번호를 적기 전에 멈추거나, 한 블록의 메시지 중 일부만 전송에 실패해 블록 전체를 다시 보낼 때
  - `consumer.py` 가 파일에 쓴 뒤 커밋하기 전에 멈춰서, 다시 켰을 때 같은 메시지를 또 받을 때
- **중복을 거를 곳:** 저장 단계에서 `event_id` 로 거릅니다. 4회차에 PostgreSQL 테이블의 기본키를 `event_id` 로 두고 `INSERT ... ON CONFLICT DO NOTHING` 으로 넣으면, 같은 기록이 다시 와도 한 번만 저장됩니다.

## 실제로 돌려 본 것과 앞으로 할 일
- **실제로 돌려 본 것**
  - Docker 로 Kafka 브로커 1대를 띄우고 토픽 두 개(파티션 1개, 3개)를 만들었습니다.
  - producer → Kafka → consumer → JSONL 파일 경로로 5분 동안 블록 26개, 거래 5,541건을 보내고 저장했습니다.
  - 체크포인트를 10 되돌려 같은 블록을 다시 보내고, 중복이 저장되는 것을 보냄·저장·고유 건수로 확인했습니다.
  - `consumer.py` 를 멈췄다 다시 켜서 커밋한 offset 부터 이어받는 것을 확인했습니다.
- **앞으로 할 일**
  - 4회차: Spark 가 Kafka 토픽을 읽어 전처리하고, PostgreSQL 에 `event_id` 기본키와 `ON CONFLICT DO NOTHING` 으로 저장해 중복을 거릅니다. 거른 뒤 저장 건수가 고유 건수와 같은지 확인합니다.
  - 메시지에 수집 시각(`collected_at`)을 넣을지 정합니다. 지금은 Kafka 가 메시지마다 붙이는 시각만 있습니다.
  - Kafka 가 꺼져 있을 때 producer 가 전송에 실패하고 같은 블록을 다시 보내는지는 아직 직접 확인하지 않았습니다(실패로 판정되기까지 최대 5분이 걸릴 수 있습니다).
  - 6회차 로드 테스트에서 `data/consumed/` 에 쌓인 메시지를 빠르게 다시 보내 처리량을 잽니다.
