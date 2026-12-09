# 이더리움 실시간 거래 파이프라인

## 프로젝트 목표
이더리움 블록·거래를 실시간으로 수집해 **가스비 추이와 대형 ETH 송금**을 확인하는 데이터 파이프라인을 만듭니다.

> 지금 문서는 구현 전 계획입니다. 회차가 진행되면서 코드와 실행 방법을 채워 갑니다.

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
- **다루지 않는 것:** USDT 같은 토큰 송금, 거래 성공 여부, 거래별 실제 수수료는 거래 영수증(receipt)을 따로 받아야 알 수 있어서 이번에는 다루지 않습니다. 최신 블록이 드물게 다른 블록으로 바뀌는 체인 재구성(reorg)도 다루지 않습니다.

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

`producer.py` 는 이 응답을 아래 두 메시지로 바꿔 Kafka 에 보냅니다. 16진수는 10진수로, wei 는 ETH·gwei 로 바꾸고, 시각은 UTC 로 적습니다.

토픽 `eth.blocks` (블록 1개당 메시지 1건)
```json
{
  "block_number": 26589369,
  "block_time": "2026-12-09T01:32:23Z",
  "tx_count": 200,
  "base_fee_gwei": 0.194413027
}
```

토픽 `eth.transactions` (거래 1건당 메시지 1건)
```json
{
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
    RPC["이더리움 공개 RPC<br/>(12초마다 새 블록)"] --> P["producer.py"]
    P --> K1[("Kafka<br/>eth.blocks")]
    P --> K2[("Kafka<br/>eth.transactions")]
    K1 --> S["Spark 스트리밍<br/>preprocess.py"]
    K2 --> S
    S -->|전체 거래| PQ[("Parquet")]
    S -->|블록 · 대형 송금| PG[("PostgreSQL")]
    A["Airflow<br/>(1시간마다)"] --> B["Spark 배치<br/>aggregate.py"]
    PQ --> B
    B -->|시간별 통계| PG
    A -->|누락 블록 점검| PG
    PG --> API["FastAPI (선택)"]
```

1. `producer.py` 가 새 블록을 확인해 블록 정보와 거래를 Kafka 토픽 두 개에 보냅니다. 한 블록의 메시지가 모두 전송된 것을 확인한 뒤 그 블록 번호를 파일에 적어 두어서, 다시 켜면 그다음 블록부터 받습니다.
2. `preprocess.py`(Spark 스트리밍)가 1분마다 메시지를 읽어 전체 거래는 날짜별 Parquet 에, 블록 정보와 대형 송금은 PostgreSQL 에 저장합니다.
3. Airflow 가 매시 10분쯤 `aggregate.py`(Spark 배치)를 실행해 직전 정각~정각 1시간의 거래 수와 평균 gas 단가를 계산하고(거래 해시로 중복 제거), 빠진 블록이 없는지 점검합니다. 10분 늦게 돌리는 것은 Spark 가 그 시간의 거래를 다 저장할 여유를 두기 위해서입니다.

| 단계 | 기술 | 고른 이유 |
|---|---|---|
| 수집 | Python + 공개 RPC | 키 없이 바로 쓸 수 있습니다. 블록 번호가 1씩 늘어나서 어디까지 받았는지 기록하고 이어 받기 쉽습니다. |
| 메시지 큐 | Kafka (브로커 1대, 토픽 2개) | 수집과 처리를 나눕니다. Spark 가 잠시 멈춰도 그동안 들어온 메시지는 Kafka 에 남아 있어서 다시 켜면 이어서 처리합니다. |
| 처리 | Spark (스트리밍 + 배치) | Kafka 메시지를 바로 읽을 수 있고, 같은 DataFrame 문법으로 실시간 처리와 시간별 집계를 모두 작성합니다. 어디까지 읽었는지 체크포인트에 기록해 재시작해도 이어서 처리합니다. 평소 양(초당 20~30건)은 작지만, 로드 테스트에서 데이터를 빠르게 재생해 처리량을 확인합니다. |
| 저장 | PostgreSQL + Parquet | PostgreSQL 에는 조회용 테이블(블록, 대형 송금, 시간별 통계)을 둡니다. 같은 데이터가 두 번 저장되지 않게 하는 키 설계는 2회차에 정합니다. 전체 거래는 양이 많아 날짜별 Parquet 파일로 보관합니다. |
| 워크플로우 | Airflow | 1시간 집계와 누락 블록 점검을 DAG 로 실행합니다. 작업이 실패하면 기다리는 시간을 늘려 가며 다시 시도합니다(retry + exponential backoff). |
| 서빙 (선택) | FastAPI | 최신 가스비와 최근 대형 송금을 조회하는 API 를 만듭니다. |

**실행 환경:** 노트북 한 대에서 Docker Compose 로 Kafka 와 PostgreSQL 을 띄우고, Spark 와 Airflow 는 로컬 모드로 실행합니다.

## 진행 계획

| 회차 | 내용 | 산출물 |
|---|---|---|
| 1 | 주제·데이터 선정 | README (이 문서), 샘플 |
| 2 | 데이터 및 구조 설계 | 구성도, 테이블 설계, 플랫폼 선정 이유 |
| 3 | Kafka 수집 | `producer.py`, `consumer.py`(메시지 확인용), 토픽 구성 |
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
