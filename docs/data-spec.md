# 데이터 명세서

`producer.py` 가 만드는 블록·거래 레코드를 다룹니다. 2차시에는 로컬 JSONL 파일에 저장했고, 3차시부터는 맨 앞에 `event_id` 를 붙여 Kafka 로 보내며, `consumer.py` 가 받은 그대로 `data/consumed/` 아래에 저장합니다. 4차시부터는 금액의 원본 wei 정수 필드(`*_wei`)가 더 붙습니다. 5차시부터는 저장 파일을 블록 시각(`block_time`)의 UTC 날짜 폴더로 나눕니다. `preprocess.py` 가 만드는 집계 결과의 열은 [4차시 기록](04-spark-run.md)에 있습니다.

원본은 이더리움 공개 RPC 의 `eth_getBlockByNumber(번호, true)` 응답 한 종류입니다. 응답 하나를 블록 레코드 1건과 거래 레코드 여러 건으로 나눠 저장합니다. 두 레코드는 3차시부터 Kafka 토픽 `eth.blocks`, `eth.transactions` 의 메시지가 됩니다.

## 1. 데이터 사전

### 블록: 토픽 `eth.blocks` → `data/consumed/eth.blocks/date=<날짜>/data.jsonl` (블록마다 1줄)

2차시에는 `data/blocks/<블록 번호>.jsonl` 에 `event_id` 와 `base_fee_wei` 없이 저장했습니다([2차시 예시](../samples/saved_eth_blocks.jsonl)).

예시 1건 ([`samples/kafka_eth_blocks.json`](../samples/kafka_eth_blocks.json))
```json
{"event_id": "block:26589369", "block_number": 26589369, "block_time": "2026-12-09T01:32:23Z", "tx_count": 200, "base_fee_gwei": 0.194413027, "base_fee_wei": 194413027}
```

| 필드 | 타입 | 설명 | 필수 | 원본 필드 |
|---|---|---|---|---|
| `event_id` | 문자열 | 중복 확인용 식별값 `block:<블록 번호>` (3차시부터) | 필수 | 계산: `block_number` 앞에 `block:` |
| `block_number` | 정수 | 블록 번호 | 필수 | `number` (16진수) |
| `block_time` | 문자열 (UTC) | 블록이 만들어진 시각 | 필수 | `timestamp` (16진수 유닉스 초) |
| `tx_count` | 정수 | 블록에 든 거래 수 | 필수 | 계산: `transactions` 목록의 길이 |
| `base_fee_gwei` | 실수 (gwei) | 블록 기본료(읽기 편한 값) | 필수 | `baseFeePerGas` (16진수 wei) |
| `base_fee_wei` | 정수 (wei) | 블록 기본료 원본 (4차시부터) | 필수 | `baseFeePerGas` 를 10진수 정수로 |

### 거래: 토픽 `eth.transactions` → `data/consumed/eth.transactions/date=<날짜>/data.jsonl` (거래마다 1줄)

2차시에는 `data/transactions/<블록 번호>.jsonl` 에 `event_id` 와 `*_wei` 필드 없이 저장했습니다([2차시 예시](../samples/saved_eth_transactions.jsonl)).

예시 1건 ([`samples/kafka_eth_transactions.json`](../samples/kafka_eth_transactions.json))
```json
{"event_id": "tx:0x270a655dd7940140d6f728899412e1086633f92d50740b9833ef293d67a783fb", "tx_hash": "0x270a655dd7940140d6f728899412e1086633f92d50740b9833ef293d67a783fb", "block_number": 26589369, "block_time": "2026-12-09T01:32:23Z", "from_address": "0x0a784e0c41dee3055ed881e19430ce09cc04a2b4", "to_address": "0x8d129381656dc218a9812a1e722757baf7cc857a", "value_eth": 1.7872777, "value_wei": "1787277700000000000", "gas_price_gwei": 0.394413027, "gas_price_wei": 394413027}
```

| 필드 | 타입 | 설명 | 필수 | 원본 필드 |
|---|---|---|---|---|
| `event_id` | 문자열 | 중복 확인용 식별값 `tx:<거래 해시>` (3차시부터) | 필수 | 계산: `tx_hash` 앞에 `tx:` |
| `tx_hash` | 문자열 | 거래 해시 | 필수 | `hash` |
| `block_number` | 정수 | 거래가 들어간 블록 번호 | 필수 | 블록의 `number` 를 복사 |
| `block_time` | 문자열 (UTC) | 블록 시각 (거래에는 시각이 따로 없음) | 필수 | 블록의 `timestamp` 를 복사 |
| `from_address` | 문자열 | 보낸 주소 | 필수 | `from` |
| `to_address` | 문자열 또는 null | 받는 주소. 컨트랙트를 새로 만드는 거래는 null | 키는 필수, 값은 null 허용 | `to` |
| `value_eth` | 실수 (ETH) | 송금액(읽기 편한 값) | 필수 | `value` (16진수 wei) |
| `value_wei` | 문자열 (10진수 wei) | 송금액 원본 (4차시부터). 100 ETH = 10^20 wei 라 64비트 정수 범위(약 9.2 × 10^18)를 넘을 수 있어 문자열로 둡니다 | 필수 | `value` 를 10진수 정수로 바꿔 문자열로 |
| `gas_price_gwei` | 실수 (gwei) | 거래가 gas 1단위에 낸 가격(읽기 편한 값) | 필수 | `gasPrice` (16진수 wei) |
| `gas_price_wei` | 정수 (wei) | gas 단가 원본 (4차시부터). 64비트 정수 범위 안이라 정수로 둡니다 | 필수 | `gasPrice` 를 10진수 정수로 |

2차시 예시 파일 [`samples/saved_eth_transactions.jsonl`](../samples/saved_eth_transactions.jsonl) 의 넷째 줄은 `to_address` 가 null 인 컨트랙트 생성 거래입니다.

## 2. 발생과 식별

| 항목 | 블록 | 거래 |
|---|---|---|
| 얼마나 자주 | 약 12초마다 1개 | 블록마다 수백 건 |
| 하루 규모 | 약 7,100개 | 약 200만 건 |
| 2차시 실행 (2번, 합계 약 13분) | 72개 (26,606,247 ~ 26,606,318, 빠진 번호 없음) | 20,275건 (블록당 평균 약 280건) |
| 같은 기록을 구분하는 필드 | `block_number` (3차시부터 `event_id`) | `tx_hash` (3차시부터 `event_id`) |

- 2차시에는 같은 블록을 다시 받으면 같은 이름의 파일을 덮어써서, 파일 안에 같은 줄이 두 번 생기지 않습니다.
- 3차시부터는 `consumer.py` 가 파일 끝에 덧붙이므로, 같은 블록을 다시 보내면 같은 줄이 두 번 저장됩니다. 거래 중복은 `preprocess.py`(Spark)가 날짜 단위로 `event_id` 를 보고 거릅니다([4차시 기록](04-spark-run.md)). 지금 Spark 는 거래 파일만 읽으므로, 블록 파일의 중복은 아직 거르지 않습니다.
- 최신 블록은 드물게 다른 블록으로 바뀔 수 있습니다(체인 재구성, reorg). 그래서 5차시부터는 더 바뀌지 않는다고 보는 확정된(finalized) 블록까지만 받습니다. 그만큼 최신 블록보다 늦습니다([잰 값](05-airflow-run.md#데이터가-얼마나-늦게-들어오는지)).

## 3. 품질 규칙

| 규칙 | 이유 | 어기면 | 2차시 실행 |
|---|---|---|---|
| gas 단가는 같은 블록의 기본료 이상 (4차시부터 `gas_price_wei` 와 `base_fee_wei` 정수로 비교) | 블록에 들어간 거래는 기본료 이상을 내야 하므로, 어기면 변환 실수일 가능성이 큽니다. | 저장하되(3차시부터는 보내되) 거래 해시와 함께 경고 로그를 남기고 경고 건수로 셉니다(`producer.py` 에 구현). | 20,275건 중 0건 |

## 4. 변환 흐름

1. 16진수 문자열을 정수로 바꿉니다: `number`, `timestamp`, `value`, `gasPrice`, `baseFeePerGas`
2. 금액의 원본은 wei 정수로 그대로 둡니다(`value_wei`, `gas_price_wei`, `base_fee_wei`, 4차시부터). 읽기 편하게 wei → ETH (÷10^18), wei → gwei (÷10^9) 로 바꾼 실수 값도 함께 넣는데, 실수라서 끝자리에 아주 작은 오차가 날 수 있으므로 계산은 wei 정수로 합니다. 아주 작은 실수 값은 `5.51008407554e-06` 처럼 지수 표기로 저장됩니다.
3. 유닉스 초를 UTC 시각 문자열(`2026-12-11T10:04:59Z`)로 바꿉니다.
4. 필드 이름을 바꾸고(`hash` → `tx_hash`, `from` → `from_address` 등), 블록 번호와 시각을 거래마다 복사하고, `tx_count` 를 계산합니다.
5. 나머지 원본 필드(`input`, `nonce`, 서명 값 등)는 버립니다.

## 5. 출처·보안·보관

- **출처:** PublicNode 이더리움 메인넷 RPC https://ethereum-rpc.publicnode.com (안내 페이지 https://ethereum.publicnode.com/), [JSON-RPC 명세](https://ethereum.org/en/developers/docs/apis/json-rpc/)
- **이용 조건:** [PublicNode 약관](https://www.publicnode.com/terms)에 따르면 스크립트 같은 자동 방식으로 사전 승인 없이 쓸 수 있습니다. 요청 한도를 넘으면 HTTP 429 로 거절될 수 있는데, 한도 수치는 공개되어 있지 않아 미확인입니다. 받은 블록체인 데이터는 자기 앱과 서비스에 쓸 수 있습니다. 다만 사전 서면 동의 없이 데이터나 RPC 접근을 별도 상품으로 되파는 것, IP 나 키를 바꿔 가며 요청 한도를 피하는 것은 금지됩니다.
- **비밀값:** 없습니다(키 불필요).
- **개인정보·민감한 값:** 이름이나 연락처 같은 직접 식별 정보는 없습니다. 지갑 주소는 누구나 볼 수 있는 가명 식별자이지만, 다른 정보와 합치면 사람을 알아볼 수도 있어 개인정보에 해당하는지는 미확인입니다. 그래서 주소에 실명이나 라벨을 붙이지 않고, 레포에는 샘플 몇 줄만 올립니다.
- **보관:** `data/`, `output/`, `logs/` 는 로컬에만 두고(`.gitignore` 대상) 스터디가 끝나면 지웁니다. 2차시 실행에서 블록 72개에 JSONL 파일 약 6.5MB(블록당 약 90KB)가 쌓였으므로, 계속 켜 두면 하루(약 7,100블록) 약 0.64GB 입니다. 원본 응답은 저장하지 않습니다(블록 번호로 다시 받을 수 있음). GitHub 에 올린 `samples/` 의 몇 줄은 Git 기록에 남습니다.
