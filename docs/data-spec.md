# 데이터 명세서

2차시에 `producer.py` 가 실제로 저장한 데이터를 다룹니다. 3차시부터는 같은 레코드 맨 앞에 `event_id` 를 붙여 Kafka 로 보내고, `consumer.py` 가 받은 그대로 `data/consumed/<토픽>.jsonl` 에 저장합니다.

원본은 이더리움 공개 RPC 의 `eth_getBlockByNumber(번호, true)` 응답 한 종류입니다. 응답 하나를 블록 레코드 1건과 거래 레코드 여러 건으로 나눠 저장합니다. 두 레코드는 3차시부터 Kafka 토픽 `eth.blocks`, `eth.transactions` 의 메시지가 됩니다.

## 1. 데이터 사전

### 블록: `data/blocks/<블록 번호>.jsonl` (블록마다 1줄)

3차시 `eth.blocks` 메시지와 `data/consumed/eth.blocks.jsonl` 에는 맨 앞에 `event_id` 가 더 붙습니다.

예시 1건 ([`samples/saved_eth_blocks.jsonl`](../samples/saved_eth_blocks.jsonl))
```json
{"block_number": 26606256, "block_time": "2026-12-11T10:04:59Z", "tx_count": 235, "base_fee_gwei": 0.117774172}
```

| 필드 | 타입 | 설명 | 필수 | 원본 필드 |
|---|---|---|---|---|
| `event_id` | 문자열 | 중복 확인용 식별값 `block:<블록 번호>` (3차시부터) | 필수 | 계산: `block_number` 앞에 `block:` |
| `block_number` | 정수 | 블록 번호 | 필수 | `number` (16진수) |
| `block_time` | 문자열 (UTC) | 블록이 만들어진 시각 | 필수 | `timestamp` (16진수 유닉스 초) |
| `tx_count` | 정수 | 블록에 든 거래 수 | 필수 | 계산: `transactions` 목록의 길이 |
| `base_fee_gwei` | 실수 (gwei) | 블록 기본료 | 필수 | `baseFeePerGas` (16진수 wei) |

### 거래: `data/transactions/<블록 번호>.jsonl` (거래마다 1줄)

3차시 `eth.transactions` 메시지와 `data/consumed/eth.transactions.jsonl` 에는 맨 앞에 `event_id` 가 더 붙습니다.

예시 1건 ([`samples/saved_eth_transactions.jsonl`](../samples/saved_eth_transactions.jsonl) 의 둘째 줄)
```json
{"tx_hash": "0x31a75b5736d0c3dc0094852c50783800773039e3c241d325f62865da5c1453fc", "block_number": 26606256, "block_time": "2026-12-11T10:04:59Z", "from_address": "0x911a978f0cac392079b51db03e6f3027dfe6f96e", "to_address": "0xa95dd17129f30709e7f9d7fbeb4da5a2e9fea262", "value_eth": 0.001, "gas_price_gwei": 0.126079741}
```

| 필드 | 타입 | 설명 | 필수 | 원본 필드 |
|---|---|---|---|---|
| `event_id` | 문자열 | 중복 확인용 식별값 `tx:<거래 해시>` (3차시부터) | 필수 | 계산: `tx_hash` 앞에 `tx:` |
| `tx_hash` | 문자열 | 거래 해시 | 필수 | `hash` |
| `block_number` | 정수 | 거래가 들어간 블록 번호 | 필수 | 블록의 `number` 를 복사 |
| `block_time` | 문자열 (UTC) | 블록 시각 (거래에는 시각이 따로 없음) | 필수 | 블록의 `timestamp` 를 복사 |
| `from_address` | 문자열 | 보낸 주소 | 필수 | `from` |
| `to_address` | 문자열 또는 null | 받는 주소. 컨트랙트를 새로 만드는 거래는 null | 키는 필수, 값은 null 허용 | `to` |
| `value_eth` | 실수 (ETH) | 송금액 | 필수 | `value` (16진수 wei) |
| `gas_price_gwei` | 실수 (gwei) | 거래가 gas 1단위에 낸 가격 | 필수 | `gasPrice` (16진수 wei) |

샘플 파일의 넷째 줄은 `to_address` 가 null 인 컨트랙트 생성 거래입니다.

## 2. 발생과 식별

| 항목 | 블록 | 거래 |
|---|---|---|
| 얼마나 자주 | 약 12초마다 1개 | 블록마다 수백 건 |
| 하루 규모 | 약 7,100개 | 약 200만 건 |
| 2차시 실행 (2번, 합계 약 13분) | 72개 (26,606,247 ~ 26,606,318, 빠진 번호 없음) | 20,275건 (블록당 평균 약 280건) |
| 같은 기록을 구분하는 필드 | `block_number` (3차시부터 `event_id`) | `tx_hash` (3차시부터 `event_id`) |

- 2차시에는 같은 블록을 다시 받으면 같은 이름의 파일을 덮어써서, 파일 안에 같은 줄이 두 번 생기지 않습니다.
- 3차시부터는 `consumer.py` 가 파일 끝에 덧붙이므로, 같은 블록을 다시 보내면 같은 줄이 두 번 저장됩니다. 이 중복은 저장 단계에서 `event_id` 로 거를 예정입니다(README 3차시 절).
- 최신 블록이 드물게 다른 블록으로 바뀌는 체인 재구성(reorg)은 다루지 않습니다. 같은 번호의 블록 내용이 바뀌어도 알아채지 못합니다.

## 3. 품질 규칙

| 규칙 | 이유 | 어기면 | 2차시 실행 |
|---|---|---|---|
| `gas_price_gwei` 는 같은 블록의 `base_fee_gwei` 이상 | 블록에 들어간 거래는 기본료 이상을 내야 하므로, 어기면 변환 실수일 가능성이 큽니다. | 저장하되(3차시부터는 보내되) 거래 해시와 함께 경고 로그를 남기고 경고 건수로 셉니다(`producer.py` 에 구현). | 20,275건 중 0건 |

## 4. 변환 흐름

1. 16진수 문자열을 정수로 바꿉니다: `number`, `timestamp`, `value`, `gasPrice`, `baseFeePerGas`
2. 단위를 바꿉니다: wei → ETH (÷10^18), wei → gwei (÷10^9). 실수로 바꾸므로 wei 단위 끝자리에 아주 작은 오차가 날 수 있습니다(정밀도 보존은 이번 범위 밖). 아주 작은 값은 `5.51008407554e-06` 처럼 지수 표기로 저장됩니다.
3. 유닉스 초를 UTC 시각 문자열(`2026-12-11T10:04:59Z`)로 바꿉니다.
4. 필드 이름을 바꾸고(`hash` → `tx_hash`, `from` → `from_address` 등), 블록 번호와 시각을 거래마다 복사하고, `tx_count` 를 계산합니다.
5. 나머지 원본 필드(`input`, `nonce`, 서명 값 등)는 버립니다.

## 5. 출처·보안·보관

- **출처:** PublicNode 이더리움 메인넷 RPC https://ethereum-rpc.publicnode.com (안내 페이지 https://ethereum.publicnode.com/), [JSON-RPC 명세](https://ethereum.org/en/developers/docs/apis/json-rpc/)
- **이용 조건:** [PublicNode 약관](https://www.publicnode.com/terms)에 따르면 스크립트 같은 자동 방식으로 사전 승인 없이 쓸 수 있습니다. 요청 한도를 넘으면 HTTP 429 로 거절될 수 있는데, 한도 수치는 공개되어 있지 않아 미확인입니다. 받은 블록체인 데이터는 자기 앱과 서비스에 쓸 수 있습니다. 다만 사전 서면 동의 없이 데이터나 RPC 접근을 별도 상품으로 되파는 것, IP 나 키를 바꿔 가며 요청 한도를 피하는 것은 금지됩니다.
- **비밀값:** 없습니다(키 불필요).
- **개인정보·민감한 값:** 이름이나 연락처 같은 직접 식별 정보는 없습니다. 지갑 주소는 누구나 볼 수 있는 가명 식별자이지만, 다른 정보와 합치면 사람을 알아볼 수도 있어 개인정보에 해당하는지는 미확인입니다. 그래서 주소에 실명이나 라벨을 붙이지 않고, 레포에는 샘플 몇 줄만 올립니다.
- **보관:** `data/` 와 `logs/` 는 로컬에만 두고(`.gitignore` 대상) 스터디가 끝나면 지웁니다. 2차시 실행에서 블록 72개에 JSONL 파일 약 6.5MB(블록당 약 90KB)가 쌓였으므로, 계속 켜 두면 하루(약 7,100블록) 약 0.64GB 입니다. 원본 응답은 저장하지 않습니다(블록 번호로 다시 받을 수 있음). GitHub 에 올린 `samples/` 의 몇 줄은 Git 기록에 남습니다.
