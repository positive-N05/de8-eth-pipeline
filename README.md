# 이더리움 실시간 거래 파이프라인

## 프로젝트 목표
이더리움 블록·거래를 실시간으로 수집해 **가스비 추이와 대형 ETH 송금**을 확인하는 데이터 파이프라인을 만듭니다.

> **지금 상태:** 수집(`producer.py`) → Kafka → 파일 저장(`consumer.py`) → Spark 로 중복을 거르고 블록별 가스비를 집계해 날짜별 Parquet 로 저장(`preprocess.py`)하고, Airflow 가 날짜마다 건수를 확인한 뒤 이 Spark 작업을 실행(`dags/block_gas_daily.py`)하는 것까지 실행했습니다. PostgreSQL·조회 API 는 다음 단계입니다. 회차별 실행 기록은 [아래](#회차별-실행-기록)에 있습니다.

## 데이터

| 항목 | 내용 |
|---|---|
| 출처 | 이더리움 메인넷 공개 JSON-RPC (PublicNode, 키 불필요): https://ethereum-rpc.publicnode.com/ |
| 사용 API | `eth_getBlockByNumber("finalized", false)`(확정된 블록 번호), `eth_getBlockByNumber(번호, true)`(블록 + 거래 목록): [JSON-RPC 명세](https://ethereum.org/en/developers/docs/apis/json-rpc/) |
| 실시간 | 약 12초마다 새 블록이 나오고, 블록마다 거래가 수백 건 들어 있습니다. 초당 20~30건 정도입니다. 확정된(finalized) 블록만 받으므로 그만큼 최신 블록보다 늦습니다([잰 값](docs/05-airflow-run.md#데이터가-얼마나-늦게-들어오는지)). |
| 배치 | 쌓인 거래를 하루(UTC 날짜) 단위로 Spark 가 집계합니다. Airflow 에서 날짜를 지정해 실행합니다. |
| 규모 | 하루 블록 약 7,100개, 거래 약 200만 건 안팎 |

### 이번 범위
- **가스비 추이:** 블록 기본료(base fee)와 거래가 gas 1단위에 낸 가격(gas 단가)이 시간에 따라 어떻게 바뀌는지 봅니다. 지금 Spark 집계는 거래 파일만 읽어 블록별 평균 gas 단가를 내고, 블록 기본료는 `eth.blocks` 에 모아 둡니다.
- **대형 ETH 송금:** 지금은 블록마다 송금액(`value`)이 100 ETH 이상인 거래 수를 셉니다. 대형 송금 목록을 따로 저장하는 것은 다음 단계입니다. `value` 만 보기 때문에 실패한 거래가 섞일 수 있고, 컨트랙트 안에서 옮겨진 ETH 는 빠집니다.
- **다루지 않는 것:** USDT 같은 토큰 송금, 거래 성공 여부, 거래별 실제 수수료는 블록 응답만으로는 정확히 알 수 없어서 이번에는 다루지 않습니다.
- **확정된 블록만 받기:** 최신 블록은 드물게 다른 블록으로 바뀔 수 있어서(체인 재구성, reorg), 더 바뀌지 않는다고 보는 확정된 블록까지만 받습니다.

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

`producer.py` 는 거래 200건이 모두 담긴 원본 응답을 아래 두 메시지 형식으로 바꿔 Kafka 로 보냅니다. 16진수는 10진수로 바꾸고, 시각은 UTC 로 적습니다. 금액은 원본 wei 정수(`*_wei`)를 그대로 두고, 읽기 편하게 ETH·gwei 로 바꾼 값도 함께 넣습니다. 필드별 설명은 [데이터 명세서](docs/data-spec.md)에 있습니다.

토픽 `eth.blocks` (블록 1개당 메시지 1건, key `eth-mainnet`)
```json
{
  "event_id": "block:26589369",
  "block_number": 26589369,
  "block_time": "2026-12-09T01:32:23Z",
  "tx_count": 200,
  "base_fee_gwei": 0.194413027,
  "base_fee_wei": 194413027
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
  "value_wei": "1787277700000000000",
  "gas_price_gwei": 0.394413027,
  "gas_price_wei": 394413027
}
```

컨트랙트를 새로 만드는 거래는 받는 주소가 없어서 `to_address` 가 null 입니다. 100 ETH 는 10^20 wei 라 64비트 정수 범위를 넘으므로 `value_wei` 만 문자열로 둡니다.

## 파이프라인 흐름

```mermaid
flowchart LR
    RPC["이더리움 공개 RPC<br/>(12초마다 새 블록)"] ==> P["producer.py"]
    P ==> K1[("Kafka<br/>eth.blocks")]
    P ==> K2[("Kafka<br/>eth.transactions")]
    K1 ==> C["consumer.py"]
    K2 ==> C
    C ==> J[("JSONL 파일<br/>data/consumed/")]
    J ==> S["Spark 배치<br/>preprocess.py --date"]
    S ==> PQ[("Parquet<br/>output/block_gas/date=…")]
    A["Airflow<br/>block_gas_daily"] ==>|"날짜(ds)"| S
    PQ --> PG[("PostgreSQL")]
    PG --> API["FastAPI (선택)"]
    classDef done fill:#dcfce7,stroke:#16a34a,color:#14532d
    class RPC,P,K1,K2,C,J,S,PQ,A done
```

굵은 화살표와 초록 칸은 실제로 실행한 경로이고, 나머지는 앞으로 만들 부분입니다.

1. `producer.py` 가 새로 확정된 블록을 받아 블록 정보와 거래를 Kafka 토픽 두 개에 보냅니다. 한 블록의 메시지가 모두 전송된 것을 확인한 뒤 그 블록 번호를 파일에 적어 두어서, 다시 켜면 그다음 블록부터 받습니다.
2. `consumer.py` 가 두 토픽을 읽어 받은 그대로 JSONL 파일에 덧붙입니다. 파일은 블록 시각의 UTC 날짜 폴더로 나눕니다. 같은 블록을 다시 보내면 같은 줄이 두 번 저장됩니다.
3. `preprocess.py`(Spark 배치)가 한 날짜에 저장된 거래를 읽어 `event_id` 로 중복을 거르고, 블록별 가스비 요약을 날짜 폴더에 Parquet 로 저장합니다.
4. Airflow DAG `block_gas_daily` 가 처리할 날짜의 거래 수가 맞는지 확인한 뒤, 날짜를 넘겨 주며 3번을 실행합니다.

| 단계 | 기술 | 고른 이유 |
|---|---|---|
| 수집 | Python + 공개 RPC | 키 없이 바로 쓸 수 있습니다. 블록 번호가 1씩 늘어나서 어디까지 받았는지 기록하고 이어 받기 쉽습니다. |
| 메시지 큐 | Kafka (브로커 1대, 토픽 2개: `eth.blocks` 파티션 1개, `eth.transactions` 파티션 3개) | 수집과 처리를 나눕니다. 처리 쪽이 잠시 멈춰도 그동안 들어온 메시지는 Kafka 에 남아 있어서 다시 켜면 이어서 처리합니다. |
| 처리 | Spark (배치) | 같은 DataFrame 문법으로 읽기, 중복 제거, 집계를 짧게 쓸 수 있고, 로드 테스트에서 데이터가 많아져도 같은 코드로 처리합니다. |
| 저장 | Parquet (지금), PostgreSQL (다음) | 집계 결과는 날짜별 Parquet 폴더에 둡니다. 조회용 테이블은 다음 단계에서 PostgreSQL 에 만듭니다. |
| 워크플로우 | Airflow | 날짜를 넘겨 주며 Spark 작업을 실행하고, 날짜마다 성공과 실패를 화면에서 볼 수 있습니다. 실패하면 1분 뒤 한 번 더 시도하고, 한 날짜만 골라 다시 실행(Clear)할 수 있습니다. |
| 서빙 (선택) | FastAPI | 최신 가스비와 최근 대형 송금을 조회하는 API 를 만듭니다. |

**토픽과 key**

| 토픽 | 파티션 | 메시지 | key | key 를 고른 이유 | event_id |
|---|---|---|---|---|---|
| `eth.blocks` | 1개 | 블록 1개당 1건 | `eth-mainnet` (모두 같음) | 모든 블록을 한 파티션에 모아 보낸 순서대로 읽으려고 | `block:<블록 번호>` |
| `eth.transactions` | 3개 | 거래 1건당 1건 | 블록 번호 | 같은 블록의 거래를 한 파티션에 모아, 블록 안의 거래를 보낸 순서대로 읽으려고 | `tx:<거래 해시>` |

event_id 는 원본 RPC 응답에 있는 값으로 만들어서, 같은 블록을 다시 받아도 값이 같습니다.

## 실행 방법

**실행 환경:** macOS (Apple Silicon), Docker Desktop, Kafka `apache/kafka:4.4.0` (브로커 1대, [`docker-compose.yml`](docker-compose.yml)), Python 3.14.10, Java 17 (Homebrew `openjdk@17`), 패키지는 [`requirements.txt`](requirements.txt)(requests, confluent-kafka, pyspark 4.3.0). Airflow 3.4.1 은 패키지 버전이 서로 부딪히지 않게 다른 가상환경(`.venv-airflow`)에 설치합니다.

아래 순서대로 실행하면 2026-12-17(UTC)의 블록 26개를 받아 집계합니다. 저장한 데이터와 Kafka 토픽이 없는 상태에서 시작하고, 터미널은 모두 레포 루트에서 엽니다.

**1. 준비 (처음 한 번)**

가상환경과 Java 를 설치하고, Kafka 를 켠 뒤 토픽 두 개를 만듭니다. 토픽은 producer 를 켜기 전에 만들어야 합니다.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
brew install openjdk@17
docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic eth.blocks --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic eth.transactions --partitions 3 --replication-factor 1
```

**2. 수집과 저장**

터미널 1: 토픽에서 읽어 `data/consumed/` 에 저장합니다. 켜 둡니다(Ctrl+C 로 끝냄).

```bash
source .venv/bin/activate
python consumer.py
```

터미널 2: 12-17 의 블록 26개를 보내고 저장 건수를 셉니다. 저장과 고유 건수가 모두 블록 26건, 거래 5,584건이면 다 저장된 것입니다. 적으면 잠시 뒤 `count.py` 를 다시 실행합니다.

```bash
source .venv/bin/activate
python producer.py --from 26647043 --until 26647068
python count.py
```

구간을 정하지 않고 새로 확정된 블록을 계속 받으려면 `python producer.py` 를 옵션 없이 실행합니다(Ctrl+C 로 끝냄).

**3. Spark 집계** (Airflow 없이 직접 실행할 때)

터미널 2: 입력 5,584건, 집계 26행이 나옵니다.

```bash
export JAVA_HOME="$(brew --prefix openjdk@17)"
spark-submit preprocess.py --date 2026-12-17
```

**4. Airflow 로 실행**

터미널 3: 새로 열어 처음 한 번 설치합니다. 터미널 2 는 `.venv` 를 켠 채로 둡니다.

```bash
python3 -m venv .venv-airflow
source .venv-airflow/bin/activate
pip install "apache-airflow==3.4.1" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.14.txt"
```

터미널 4 를 새로 열고, 터미널 3 과 4 에서 모두 실행합니다.

```bash
source .venv-airflow/bin/activate
export AIRFLOW_HOME="$PWD/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__HOST=127.0.0.1
export JAVA_HOME="$(brew --prefix openjdk@17)"
```

터미널 3: Airflow 를 켜 둡니다(Ctrl+C 로 끝냄). 화면은 http://localhost:8080 이고, 사용자는 `admin`, 비밀번호는 `airflow/simple_auth_manager_passwords.json.generated` 에 있습니다.

```bash
airflow standalone
```

터미널 4: 화면의 DAG 목록에 `block_gas_daily` 가 보이면 실행합니다. 새 DAG 는 멈춤 상태라 처음 한 번 `unpause` 로 풉니다.

```bash
airflow dags unpause block_gas_daily
airflow dags trigger block_gas_daily --logical-date 2026-12-17 --run-id manual__2026-12-17
```

`producer.py` 는 두 토픽 전송을 확인한 마지막 블록 번호를 `data/last_sent_block.txt` 에 적고, 파일이 없으면 확정된 블록 가운데 가장 최근 것부터 시작합니다. `--from` 을 쓰면 이 파일을 읽지도 쓰지도 않아서, 지난 구간을 다시 보내도 평소 수집 위치가 바뀌지 않습니다. `data/`, `output/`, `logs/`, `airflow/` 는 `.gitignore` 대상이라 GitHub 에 올리지 않습니다. 5차시 결과에 쓴 입력을 다시 만드는 명령은 [5차시 기록](docs/05-airflow-run.md#입력-데이터)에 있고, 데이터를 늘려 보내는 `replay.py` 는 [6차시 기록](docs/06-load-test.md)에 있습니다.

## Airflow DAG (`dags/block_gas_daily.py`)

| 항목 | 내용 |
|---|---|
| DAG 이름 | `block_gas_daily` |
| task 순서 | `check_counts`(블록에 적힌 거래 수와 중복을 뺀 저장 거래 수 비교) → `spark_block_gas`(`preprocess.py` 실행) |
| 날짜 전달 | Airflow 실행 날짜(logical date) → `{{ ds }}` → `check_counts` 와 `spark-submit preprocess.py --date {{ ds }}`. 코드에 날짜를 적어 두지 않습니다. |
| 날짜 기준 | **UTC**. 블록 시각(`block_time`)의 UTC 날짜입니다. Airflow 화면에서 실행할 때도 화면 시간대를 UTC 로 두고 날짜를 고릅니다. |
| 실행 방법 | 날짜를 지정해 직접 실행합니다(`schedule=None`). 한 번에 한 날짜만 실행합니다(`max_active_runs=1`). |
| 실패하면 | 1분 뒤 한 번 더 시도하고, 그래도 실패하면 실패로 끝냅니다. |
| 입력이 0건인 날짜 | 로그에 이유를 남기고 **실패**로 끝냅니다. 성공으로 두면 그 날짜를 다시 수집해야 한다는 것을 알 수 없기 때문입니다. |
| 거래가 일부만 들어온 날짜 | `check_counts` 가 **실패**로 끝내고 Spark 를 실행하지 않습니다([6차시 기록](docs/06-load-test.md#오류-2-일부만-들어온-날짜)). |

- 수집(`producer.py`, `consumer.py`)은 평소 계속 켜 두는 프로그램이라 DAG 에 넣지 않았습니다.
- 성공은 받아 둔 블록에 적힌 거래 수의 합계와 중복을 뺀 저장 거래 수가 같고, 그 거래를 집계했다는 뜻입니다. 하루치 블록이 모두 있다는 뜻은 아닙니다.
- 최근 며칠을 다시 처리하지는 않습니다. 이번에 잰 지연은 하루보다 훨씬 짧아서([잰 값](docs/05-airflow-run.md#데이터가-얼마나-늦게-들어오는지)), 그날의 확정된 블록을 모두 받은 뒤 한 번 처리하면 됩니다. 수집이 늦어진 날짜는 데이터를 받은 뒤 처리합니다. 이미 실행한 날짜는 `check_counts` 부터 Clear 로 다시 실행하고(`spark_block_gas` 만 Clear 하면 건수를 다시 확인하지 않습니다), 실행한 적이 없는 날짜는 날짜를 지정해 실행합니다.

## Spark 작업 (`preprocess.py`)

| 항목 | 내용 |
|---|---|
| 실행 명령 | `spark-submit preprocess.py --date <날짜>` |
| 입력 | `data/consumed/eth.transactions/date=<날짜>/` (`consumer.py` 가 저장한 거래, 다시 보낸 중복 포함) |
| 출력 | `output/block_gas/date=<날짜>/` (Parquet, 날짜는 `block_time` 의 UTC 날짜) |
| 스키마 | `event_id` string, `tx_hash` string, `block_number` long, `block_time` timestamp, `from_address` string, `to_address` string, `value_eth` double, `value_wei` string, `gas_price_gwei` double, `gas_price_wei` long (직접 지정) |
| 중복 제거 | 그 날짜 폴더의 거래만 읽어 `event_id` 기준 `dropDuplicates` |
| 집계가 세는 것 | 블록마다 거래 수, 평균 가스 단가(gwei), 100 ETH 이상 송금 수, 송금 합계(wei) |
| 다시 실행 | 그 날짜 폴더만 덮어써서 결과가 두 배로 늘지 않습니다. |
| 입력이 0건이면 | 이유를 로그에 남기고 종료 코드 1(실패)로 끝납니다. |

중복은 쌓인 데이터 전체가 아니라 그 날짜의 거래 안에서만 찾습니다. 입력도 날짜 폴더로 나뉘어 있어 다른 날짜의 파일은 읽지 않습니다. 날짜는 수집 시각이 아니라 블록 시각이라서, 다시 보낸 거래도 처음 것과 같은 날짜로 묶여 함께 걸러집니다. 늦게 들어온 거래도 `block_time` 이 같아 늘 같은 날짜로 가므로, 보관 중인 JSONL 에서 그 거래의 날짜를 `--date` 로 다시 실행하면 함께 걸러집니다. 출력 열과 저장 예시는 [4차시 기록](docs/04-spark-run.md)에 있습니다.

## 결과 요약

| 단계 | 결과 |
|---|---|
| 수집 (2차시) | 13분 동안 블록 72개, 거래 20,275건을 빠진 번호 없이 저장. 네트워크를 끊어도 같은 블록부터 다시 받음 |
| Kafka (3차시) | 블록 26개(거래 5,541건)를 보낸 뒤 마지막 10블록을 다시 보내 저장 7,492건, 고유 5,541건. consumer 를 껐다 켜도 멈춘 곳부터 이어 받음 |
| Spark (4차시) | 입력 7,492건 → 중복을 거른 뒤 5,541건 → 블록별 집계 26행. 같은 입력으로 다시 실행해도 같고, 한 블록을 원본에서 직접 계산한 값과 같음 |
| Airflow (5차시) | 12-16(7,492 → 5,541 → 26행)과 12-17(5,584 → 5,584 → 26행) 성공. 12-17 을 Clear 로 다시 실행해도 두 날짜 모두 결과가 같음. 입력이 없는 12-01 은 실패 |
| 로드 테스트 (6차시) | 거래를 5,584건에서 55,840건으로 늘리니 수집·저장은 24.8초 → 216.5초, Spark 는 12.5초 → 14.4초. 도중에 끈 Spark 는 재시도로 복구됨. 거래 50건이 빠져도 성공하던 것을 실패하도록 고침 |

## 회차별 실행 기록

| 회차 | 기록 |
|---|---|
| 2차시 | [데이터 수집 실행](docs/02-collect-run.md): 실행 로그, 장애 대응 |
| 3차시 | [Kafka 를 거쳐 저장](docs/03-kafka-run.md): 토픽 구성, 같은 데이터 다시 보내기, 건수 표 |
| 4차시 | [Spark 로 중복을 거르고 집계](docs/04-spark-run.md): wei 원본 필드, 건수 표, 직접 확인 |
| 5차시 | [Airflow 로 날짜마다 실행](docs/05-airflow-run.md): 날짜별 건수 표, 한 날짜 다시 실행, 빈 날짜, 화면 캡처 |
| 6차시 | [데이터를 늘리고 오류 내 보기](docs/06-load-test.md): 1배와 10배 비교, Spark 강제 종료, 일부만 들어온 날짜 |
| 공통 | [데이터 명세서](docs/data-spec.md) |

## 진행 계획

| 회차 | 내용 | 산출물 |
|---|---|---|
| 1 | 주제·데이터 선정 | README, 샘플 |
| 2 | 데이터 수집 실행, 데이터 명세 | `producer.py`(로컬 JSONL 저장), [데이터 명세서](docs/data-spec.md) |
| 3 | Kafka 수집 | `docker-compose.yml`(Kafka), `producer.py` 의 Kafka 전송, `consumer.py`, `count.py` |
| 4 | Spark 전처리·저장 | `preprocess.py`(중복 제거, 블록별 집계, 날짜별 Parquet), wei 원본 필드, `producer.py --until` |
| 5 | Airflow | `dags/block_gas_daily.py`(날짜를 받아 `preprocess.py` 실행), 날짜별 입력 폴더, 확정된 블록만 수집, `producer.py --from` |
| 6 | 로드 테스트·장애 대응 | `replay.py`(저장해 둔 데이터를 늘려 다시 보내기), DAG 의 `check_counts` |
| 7 | (선택) 조회 | 그래프 DB(Neo4j)로 주소 사이의 송금 조회, PostgreSQL 조회 테이블, FastAPI endpoint |
| 8 | 최종 발표 | 데모 |

## 샘플 다시 받기
샘플과 같은 블록(26,589,369 = `0x195b8b9`)을 받는 명령입니다. 최신 블록을 받으려면 `"0x195b8b9"` 를 `"latest"` 로 바꿉니다.

```bash
curl -s -X POST -H 'Content-Type: application/json' \
  --data '{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x195b8b9", true]}' \
  https://ethereum-rpc.publicnode.com
```
