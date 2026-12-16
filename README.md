# 이더리움 실시간 거래 파이프라인

## 프로젝트 목표
이더리움 블록·거래를 실시간으로 수집해 **가스비 추이와 대형 ETH 송금**을 확인하는 데이터 파이프라인을 만듭니다.

> 3차시까지 블록·거래 수집(`producer.py`), Kafka 전송, Kafka 에서 읽어 파일로 저장하는 `consumer.py` 를 구현했습니다([3차시: Kafka 를 거쳐 저장](#3차시-kafka-를-거쳐-저장)). Spark 이후 단계는 계획이며, 회차가 진행되면서 채워 갑니다.

## 데이터

| 항목 | 내용 |
|---|---|
| 출처 | 이더리움 메인넷 공개 JSON-RPC (PublicNode, 키 불필요): https://ethereum-rpc.publicnode.com/ |
| 사용 API | `eth_blockNumber`(최신 블록 번호), `eth_getBlockByNumber(번호, true)`(블록 + 거래 목록): [JSON-RPC 명세](https://ethereum.org/en/developers/docs/apis/json-rpc/) |
| 실시간 | 약 12초마다 새 블록이 나오고, 블록마다 거래가 수백 건 들어 있습니다. 초당 20~30건 정도입니다. |
| 배치 | 쌓인 거래를 1시간마다 집계합니다. Airflow 가 Spark 배치 작업을 실행합니다. |
| 규모 | 하루 블록 약 7,100개, 거래 약 200만 건 안팎 |

### 이번 범위
- **가스비 추이:** 블록 기본료(base fee)와 거래가 gas 1단위에 낸 가격(gas 단가)이 시간에 따라 어떻게 바뀌는지 봅니다.
- **대형 ETH 송금:** 거래의 송금액(`value`)이 기준 이상이면 대형 송금으로 저장합니다. 처음 기준은 100 ETH 로 두고, 실제 분포를 보고 조정합니다. `value` 만 보기 때문에 이 목록에는 실패한 거래가 섞일 수 있고, 컨트랙트 안에서 옮겨진 ETH 는 빠집니다.
- **다루지 않는 것:** USDT 같은 토큰 송금, 거래 성공 여부, 거래별 실제 수수료는 블록 응답만으로는 정확히 알 수 없어서 이번에는 다루지 않습니다. 최신 블록이 드물게 다른 블록으로 바뀌는 체인 재구성(reorg)도 다루지 않습니다.

### 용어
- `1 ETH = 10^18 wei`, `1 gwei = 10^9 wei`. RPC 는 숫자를 16진수 문자열로, 금액을 wei 로 줍니다.
- gas: 거래를 처리하는 데 드는 계산량 단위입니다. 수수료는 사용한 gas 에 gas 단가를 곱한 값입니다.
- base fee(기본료): 블록마다 정해지는 gas 단가의 최솟값입니다. 네트워크가 붐비면 올라갑니다.

### 샘플
실제 메인넷 블록 26,589,369번(거래 200건)의 RPC 응답에서 이 프로젝트가 쓰는 필드와 거래 1건만 옮겼습니다. 필드를 조금 더 남긴 발췌와 Kafka 메시지 예시는 [`samples/`](samples/)에 있습니다.

**RPC 응답 발췌** (`eth_getBlockByNumber`)
```json
{
  "number": "0x195b8b9",
  "timestamp": "0x6b18afa7",
  "baseFeePerGas": "0xb9681e3",
  "transactions": [
    {
      "hash": "0x270a655dd7940140d6f728899412e1086633f92d50740b9833ef293d67a783fb",
      "from": "0x0a784e0c41dee3055ed881e19430ce09cc04a2b4",
      "to": "0x8d129381656dc218a9812a1e722757baf7cc857a",
      "value": "0x18cdaf99477a2800",
      "gasPrice": "0x178243e3"
    }
  ]
}
```

`producer.py` 는 거래 200건이 모두 담긴 원본 응답을 아래 두 메시지 형식으로 바꿉니다. 16진수는 10진수로, wei 는 ETH·gwei 로 바꾸고, 시각은 UTC 로 적습니다. 2차시에는 이 형식 그대로 로컬 JSONL 파일에 저장했고, 3차시부터는 맨 앞에 `event_id` 를 붙여 Kafka 로 보냅니다. 필드별 설명은 [데이터 명세서](docs/data-spec.md)에 있습니다.

토픽 `eth.blocks` (블록 1개당 메시지 1건, key `eth-mainnet`)
```json
{
  "event_id": "block:26589369",
  "block_number": 26589369,
  "block_time": "2026-12-09T01:32:23Z",
  "tx_count": 200,
  "base_fee_gwei": 0.194413027
}
```

토픽 `eth.transactions` (거래 1건당 메시지 1건, key 블록 번호 `"26589369"`)
```json
{
  "event_id": "tx:0x270a655dd7940140d6f728899412e1086633f92d50740b9833ef293d67a783fb",
  "tx_hash": "0x270a655dd7940140d6f728899412e1086633f92d50740b9833ef293d67a783fb",
  "block_number": 26589369,
  "block_time": "2026-12-09T01:32:23Z",
  "from_address": "0x0a784e0c41dee3055ed881e19430ce09cc04a2b4",
  "to_address": "0x8d129381656dc218a9812a1e722757baf7cc857a",
  "value_eth": 1.7872777,
  "gas_price_gwei": 0.394413027
}
```

컨트랙트를 새로 만드는 거래는 받는 주소가 없어서 `to_address` 가 null 입니다.

## 파이프라인 흐름

```mermaid
flowchart LR
    RPC["이더리움 공개 RPC<br/>(12초마다 새 블록)"] ==> P["producer.py"]
    P ==> K1[("Kafka<br/>eth.blocks")]
    P ==> K2[("Kafka<br/>eth.transactions")]
    K1 ==> C["consumer.py"]
    K2 ==> C
    C ==> J[("JSONL 파일<br/>data/consumed/")]
    K1 --> S["Spark 스트리밍<br/>preprocess.py"]
    K2 --> S
    S -->|전체 거래| PQ[("Parquet")]
    S -->|블록 · 대형 송금| PG[("PostgreSQL")]
    A["Airflow<br/>(1시간마다)"] --> B["Spark 배치<br/>aggregate.py"]
    PQ --> B
    B -->|시간별 통계| PG
    A -->|누락 블록 점검| PG
    PG --> API["FastAPI (선택)"]
    classDef done fill:#dcfce7,stroke:#16a34a,color:#14532d
    class RPC,P,K1,K2,C,J done
```

굵은 화살표와 초록 칸은 3차시까지 실제로 실행한 경로이고, 나머지는 앞으로 만들 부분입니다. 기술 선택은 바뀌지 않았습니다. `consumer.py` 는 Kafka 에 들어간 메시지를 받은 그대로 파일에 저장해 건수와 중복을 확인하는 용도이고, 4차시부터 Spark 가 Kafka 토픽을 읽어 처리합니다.

1. `producer.py` 가 새 블록을 확인해 블록 정보와 거래를 Kafka 토픽 두 개에 보냅니다. 한 블록의 메시지가 모두 전송된 것을 확인한 뒤 그 블록 번호를 파일에 적어 두어서, 다시 켜면 그다음 블록부터 받습니다.
2. `preprocess.py`(Spark 스트리밍)가 1분마다 메시지를 읽어 전체 거래는 날짜별 Parquet 에, 블록 정보와 대형 송금은 PostgreSQL 에 저장합니다.
3. Airflow 가 매시 10분쯤 `aggregate.py`(Spark 배치)를 실행해 직전 정각~정각 1시간의 거래 수와 평균 gas 단가를 계산하고(거래 해시로 중복 제거), 빠진 블록이 없는지 점검합니다. 10분 늦게 돌리는 것은 Spark 가 그 시간의 거래를 다 저장할 여유를 두기 위해서입니다.

| 단계 | 기술 | 고른 이유 |
|---|---|---|
| 수집 | Python + 공개 RPC | 키 없이 바로 쓸 수 있습니다. 블록 번호가 1씩 늘어나서 어디까지 받았는지 기록하고 이어 받기 쉽습니다. |
| 메시지 큐 | Kafka (브로커 1대, 토픽 2개: `eth.blocks` 파티션 1개, `eth.transactions` 파티션 3개) | 수집과 처리를 나눕니다. Spark 가 잠시 멈춰도 그동안 들어온 메시지는 Kafka 에 남아 있어서 다시 켜면 이어서 처리합니다. |
| 처리 | Spark (스트리밍 + 배치) | Kafka 메시지를 바로 읽을 수 있고, 같은 DataFrame 문법으로 실시간 처리와 시간별 집계를 모두 작성합니다. 어디까지 읽었는지 체크포인트에 기록해 재시작해도 이어서 처리합니다. 평소 양(초당 20~30건)은 작지만, 로드 테스트에서 데이터를 빠르게 재생해 처리량을 확인합니다. |
| 저장 | PostgreSQL + Parquet | PostgreSQL 에는 조회용 테이블(블록, 대형 송금, 시간별 통계)을 둡니다. 같은 기록을 구분하는 필드(블록 번호, 거래 해시)는 [데이터 명세서](docs/data-spec.md)에 정했고, 테이블에 적용하는 것은 4회차에 합니다. 전체 거래는 양이 많아 날짜별 Parquet 파일로 보관합니다. |
| 워크플로우 | Airflow | 1시간 집계와 누락 블록 점검을 DAG 로 실행합니다. 작업이 실패하면 기다리는 시간을 늘려 가며 다시 시도합니다(retry + exponential backoff). |
| 서빙 (선택) | FastAPI | 최신 가스비와 최근 대형 송금을 조회하는 API 를 만듭니다. |

**전체 파이프라인 실행 환경 (계획):** 노트북 한 대에서 Docker Compose 로 Kafka 와 PostgreSQL 을 띄우고, Spark 와 Airflow 는 로컬 모드로 실행합니다.

## 2차시: 데이터 수집 실행

> 2차시 당시의 기록입니다. 지금 `producer.py` 는 파일 대신 Kafka 로 보냅니다([3차시 절](#3차시-kafka-를-거쳐-저장)). 2차시 코드는 커밋 `2ed52d2` 에 있습니다.

`producer.py` 가 공개 RPC 에서 새 블록을 받아 블록·거래를 로컬 JSONL 파일에 저장합니다. 저장한 데이터의 형식과 규칙은 [데이터 명세서](docs/data-spec.md)에 정리했습니다.

**실행 환경:** macOS (Apple Silicon), Python 3.14.10 (3.10 이상 필요), requests 2.34.2

**실행 명령** (레포 루트에서)
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python producer.py    # 끝낼 때는 Ctrl+C
```

**저장 위치** (모두 `.gitignore` 대상이라 GitHub 에는 올리지 않습니다)

| 경로 | 내용 |
|---|---|
| `data/blocks/<블록 번호>.jsonl` | 블록 정보 1줄 |
| `data/transactions/<블록 번호>.jsonl` | 그 블록의 거래, 거래마다 1줄 |
| `data/last_block.txt` | 두 파일을 다 쓴 마지막 블록 번호 |
| `logs/producer.log` | 실행 로그 |

실제로 저장된 파일에서 잘라 낸 샘플은 [`samples/saved_eth_blocks.jsonl`](samples/saved_eth_blocks.jsonl)(블록 1줄)과 [`samples/saved_eth_transactions.jsonl`](samples/saved_eth_transactions.jsonl)(같은 블록의 거래 5줄)입니다.

**동작 방식**
- 처음 실행하면 최신 블록부터 받습니다. 과거 블록은 받지 않습니다.
- 블록 하나마다 거래 파일, 블록 파일을 쓴 뒤 `data/last_block.txt` 에 번호를 적습니다. 다시 켜면 그다음 블록부터 이어 받습니다.
- 밀린 블록을 따라잡을 때는 블록을 하나 저장할 때마다 1초 쉽니다. 최신 블록까지 받으면 12초를 더 쉬고 다시 확인하므로, 평소 로그 간격은 13~14초입니다. 오래 꺼 두었다면 따라잡는 데 시간이 걸립니다(하루치 약 7,100블록이면 2~3시간).
- 요청이나 저장이 실패하면 실패 1건을 기록하고, 번호를 올리지 않은 채 12초 뒤 같은 블록부터 다시 받습니다.

**실행 로그** (`logs/producer.log` 발췌: 10분 실행하고 끈 뒤 1분 뒤에 다시 실행했고, 두 번째 실행 중에 Wi-Fi 를 잠깐 껐다 켰습니다. 로그 시각은 한국 시간, `block_time` 은 UTC)
```text
2026-12-11 19:03:21 수집 시작: 마지막 저장 블록 없음, 최신 블록 26606247, 시작 블록 26606247, 밀린 블록 1개
2026-12-11 19:03:21 블록 26606247 저장: 거래 217건, 소요 0.12초
2026-12-11 19:03:34 블록 26606248 저장: 거래 451건, 소요 0.16초
...
2026-12-11 19:13:19 블록 26606296 저장: 거래 212건, 소요 0.09초
2026-12-11 19:13:21 수집 종료(Ctrl+C): 실행 600초, 저장 블록 50개, 거래 13944건, 실패 0건, 경고 0건, 다음 시작 블록 26606297
2026-12-11 19:14:28 수집 시작: 마지막 저장 블록 26606296, 최신 블록 26606302, 시작 블록 26606297, 밀린 블록 6개
2026-12-11 19:14:29 블록 26606297 저장: 거래 460건, 소요 0.17초
2026-12-11 19:14:30 블록 26606298 저장: 거래 342건, 소요 0.14초
...
2026-12-11 19:14:33 블록 26606301 저장: 거래 295건, 소요 0.27초
2026-12-11 19:14:35 실패: 블록 26606302 처리 중 ConnectionError: ('Connection aborted.', ConnectionResetError(54, 'Connection reset by peer')) (12초 뒤 같은 블록부터 다시)
2026-12-11 19:14:47 블록 26606302 저장: 거래 345건, 소요 0.15초
...
2026-12-11 19:17:42 블록 26606318 저장: 거래 264건, 소요 0.10초
2026-12-11 19:17:47 수집 종료(Ctrl+C): 실행 199초, 저장 블록 22개, 거래 6331건, 실패 1건, 경고 0건, 다음 시작 블록 26606319
```

두 번 실행해 블록 72개(26,606,247 ~ 26,606,318)와 거래 20,275건을 저장했습니다. 빠진 블록 번호가 없고, 블록마다 거래 파일의 줄 수가 `tx_count` 와 같습니다.

### 예상 장애와 대응 (선택 과제)
- **상황:** 수집 중에 네트워크가 끊겨 요청이 실패합니다. 두 번째 실행 중에 Wi-Fi 를 잠깐 꺼서 직접 재현했습니다. 공개 RPC 가 요청 한도를 넘었다며 HTTP 429 를 돌려줄 때도 같은 실패로 처리됩니다.
- **대응:** 실패한 블록의 번호를 올리지 않고 12초 뒤 같은 블록부터 다시 받습니다. 길게 끊겼다면 복구된 뒤 밀린 블록을 1초씩 쉬며 따라잡으므로 빠지는 블록이 없습니다. 위 로그에서 Wi-Fi 를 끄자 26,606,302번 블록이 `ConnectionError` 로 실패했고, 12초 뒤 같은 블록부터 다시 받아 저장했습니다.
- **한계:** 실행 직후 첫 요청이 실패하면 수집기가 그대로 종료되므로 다시 실행해야 합니다. 429 가 계속 나면 블록 사이 쉬는 시간(`BLOCK_SLEEP`)을 늘립니다.

## 3차시: Kafka 를 거쳐 저장

**경로:** 공개 RPC → `producer.py` → Kafka 토픽 `eth.blocks` · `eth.transactions` → `consumer.py` → `data/consumed/<토픽>.jsonl`

**실행 환경:** macOS (Apple Silicon), Docker Desktop (Docker 29.9.2), Kafka `apache/kafka:4.4.0` (KRaft 방식 브로커 1대, [`docker-compose.yml`](docker-compose.yml)), Python 3.14.10, requests 2.34.2, confluent-kafka 2.16.2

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

### 같은 데이터 다시 보내기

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

### 중복이 생기는 경우와 거를 곳
- **중복이 생기는 경우**
  - 이번처럼 체크포인트를 되돌려 같은 블록을 다시 보낼 때
  - `producer.py` 가 전송을 확인한 뒤 번호를 적기 전에 멈추거나, 한 블록의 메시지 중 일부만 전송에 실패해 블록 전체를 다시 보낼 때
  - `consumer.py` 가 파일에 쓴 뒤 커밋하기 전에 멈춰서, 다시 켰을 때 같은 메시지를 또 받을 때
- **중복을 거를 곳:** 저장 단계에서 `event_id` 로 거릅니다. 4회차에 PostgreSQL 테이블의 기본키를 `event_id` 로 두고 `INSERT ... ON CONFLICT DO NOTHING` 으로 넣으면, 같은 기록이 다시 와도 한 번만 저장됩니다.

### 실제로 돌려 본 것과 앞으로 할 일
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

## 진행 계획

| 회차 | 내용 | 산출물 |
|---|---|---|
| 1 | 주제·데이터 선정 | README (이 문서), 샘플 |
| 2 | 데이터 수집 실행, 데이터 명세 | `producer.py`(로컬 JSONL 저장), [데이터 명세서](docs/data-spec.md), 구성도 갱신 |
| 3 | Kafka 수집 | `docker-compose.yml`(Kafka), `producer.py` 의 Kafka 전송, `consumer.py`(JSONL 저장), `count.py`(건수 확인), 같은 데이터 다시 보내기 |
| 4 | Spark 전처리·저장 | `preprocess.py`, `aggregate.py`, 테이블 스키마 |
| 5 | Airflow | `dag.py`, retry/backoff, 스케줄 |
| 6 | 로드 테스트·장애 대응 | 저장해 둔 블록을 빠르게 재생해 처리량 측정, 재시작 후 누락·중복 확인 |
| 7 | (선택) API 연동 | FastAPI endpoint |
| 8 | 최종 발표 | 데모 |

## 샘플 다시 받기
샘플과 같은 블록(26,589,369 = `0x195b8b9`)을 받는 명령입니다. 최신 블록을 받으려면 `"0x195b8b9"` 를 `"latest"` 로 바꿉니다.

```bash
curl -s -X POST -H 'Content-Type: application/json' \
  --data '{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x195b8b9", true]}' \
  https://ethereum-rpc.publicnode.com
```
