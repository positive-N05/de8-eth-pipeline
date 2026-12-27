"""이더리움 공개 RPC 에서 새 블록을 받아 Kafka 토픽 eth.blocks, eth.transactions 로 보냅니다.
확정된(finalized) 블록까지만 받습니다. 최신 블록은 드물게 다른 블록으로 바뀔 수 있기 때문입니다.
밀린 블록은 1초 간격으로 받고, 확정 블록까지 받으면 12초 더 쉬고 다시 확인합니다.
두 토픽 전송이 모두 확인된 블록 번호를 data/last_sent_block.txt 에 적고, 다시 켜면 그 다음 블록부터 보냅니다.
실행 전에 docker compose up -d 로 Kafka 를 켜고 토픽 두 개를 만들어 둡니다(README 실행 방법).
실행: 레포 루트에서 .venv 를 켜고 python producer.py (끝낼 때는 Ctrl+C)
정해진 구간만 보내려면 python producer.py --from <첫 블록> --until <마지막 블록> (번호 파일은 건드리지 않습니다)
"""
import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer

RPC_URL = "https://ethereum-rpc.publicnode.com"  # 공개 JSON-RPC 주소(키 불필요)
POLL_SECONDS = 12  # 새 블록을 기다리거나 실패 후 다시 시도하기 전에 쉬는 시간(초)
BLOCK_SLEEP = 1  # 밀린 블록을 따라잡을 때 블록 사이에 쉬는 시간(초)
TIMEOUT = 10  # 서버가 이 시간(초) 동안 응답하지 않으면 실패로 봅니다(전체 받는 시간 제한은 아님)
KAFKA_SERVER = "localhost:9092"  # docker compose 로 띄운 Kafka 주소
BLOCK_TOPIC = "eth.blocks"  # 블록 토픽(파티션 1개)
TX_TOPIC = "eth.transactions"  # 거래 토픽(파티션 3개)
BLOCK_KEY = "eth-mainnet"  # 블록 메시지 key: 모든 블록을 한 파티션에 보낸 순서대로 모읍니다
LAST_BLOCK_FILE = "data/last_sent_block.txt"  # 마지막으로 전송을 끝낸 블록 번호(2차시 last_block.txt 와 따로 씁니다)
LOG_FILE = "logs/producer.log"  # 로그 파일
SESSION = requests.Session()  # HTTP 연결을 재사용합니다


def rpc(method: str, params: list) -> dict | None:
    """JSON-RPC 요청을 보내고 result 값을 돌려줍니다. 실패하면 예외가 납니다."""
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    response = SESSION.post(RPC_URL, json=body, timeout=TIMEOUT)
    response.raise_for_status()
    data = response.json()
    if "error" in data:
        raise RuntimeError(f"RPC 오류: {data['error']}")
    return data["result"]


def get_finalized_number() -> int:
    """확정된 블록 가운데 가장 최근 번호를 정수로 돌려줍니다."""
    block = rpc("eth_getBlockByNumber", ["finalized", False])  # False: 거래는 해시만 받아 응답을 줄입니다
    if block is None:
        raise RuntimeError("확정 블록 응답이 비어 있습니다(result: null)")
    return int(block["number"], 16)  # RPC 숫자는 16진수 문자열


def get_block(number: int) -> dict:
    """블록 번호로 블록과 거래 전체를 받아옵니다."""
    # 번호는 hex() 문자열로, 두 번째 값 True 는 거래를 해시가 아닌 전체 내용으로 받겠다는 뜻
    block = rpc("eth_getBlockByNumber", [hex(number), True])
    if block is None:
        raise RuntimeError(f"블록 {number} 응답이 비어 있습니다(result: null)")
    return block


def to_block_record(block: dict) -> dict:
    """RPC 블록을 eth.blocks 형식으로 바꿉니다."""
    block_time = datetime.fromtimestamp(int(block["timestamp"], 16), timezone.utc)  # UTC 시각
    number = int(block["number"], 16)
    return {
        "event_id": f"block:{number}",  # 원본 블록 번호로 만들어 다시 받아도 같습니다
        "block_number": number,
        "block_time": block_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "tx_count": len(block["transactions"]),
        "base_fee_gwei": int(block["baseFeePerGas"], 16) / 10**9,  # 읽기 편한 값(wei -> gwei)
        "base_fee_wei": int(block["baseFeePerGas"], 16),  # 원본 정수(wei)
    }


def to_tx_records(block: dict, block_record: dict) -> list[dict]:
    """블록 안의 거래를 eth.transactions 형식 목록으로 바꿉니다."""
    records = []
    for tx in block["transactions"]:
        records.append({
            "event_id": f"tx:{tx['hash']}",  # 이더리움이 거래마다 정한 해시라 다시 받아도 같습니다
            "tx_hash": tx["hash"],
            "block_number": block_record["block_number"],
            "block_time": block_record["block_time"],
            "from_address": tx["from"],
            "to_address": tx.get("to"),  # 컨트랙트 생성 거래는 None -> JSON null
            "value_eth": int(tx["value"], 16) / 10**18,  # 읽기 편한 값(wei -> ETH)
            "value_wei": str(int(tx["value"], 16)),  # 원본 정수(wei). 100 ETH 가 1e20 wei 라 64비트 정수를 넘을 수 있어 문자열로 둡니다
            "gas_price_gwei": int(tx["gasPrice"], 16) / 10**9,  # 읽기 편한 값(wei -> gwei)
            "gas_price_wei": int(tx["gasPrice"], 16),  # 원본 정수(wei)
        })
    return records


def check_gas_price(block_record: dict, tx_records: list[dict]) -> int:
    """gas 단가가 기본료보다 낮은 거래를 경고로 남기고 그 개수를 돌려줍니다."""
    warn_count = 0
    base_fee = block_record["base_fee_gwei"]
    for tx in tx_records:
        if tx["gas_price_wei"] < block_record["base_fee_wei"]:  # wei 정수로 비교합니다. 같으면 경고가 아닙니다
            warn_count += 1
            logging.warning(
                f"경고: 블록 {tx['block_number']} 거래 {tx['tx_hash']} "
                f"gas 단가 {tx['gas_price_gwei']} gwei < 기본료 {base_fee} gwei"
            )
    return warn_count


def send_block(producer: Producer, block_record: dict, tx_records: list[dict]) -> None:
    """거래 메시지, 블록 메시지 순서로 Kafka 에 보내고 모두 도착했는지 확인합니다."""
    # 하나라도 실패하면 번호를 기록하지 않아 같은 블록을 다시 보냅니다
    # 이때 먼저 도착한 메시지는 한 번 더 들어가므로 중복이 생길 수 있습니다(거래 중복은 Spark 처리 단계 preprocess.py 에서 event_id 로 거릅니다)
    errors = []  # 전송에 실패한 메시지의 오류를 모읍니다

    def on_delivery(err, msg):
        """Kafka 가 메시지마다 결과를 알려 줄 때 불립니다. 성공이면 err 가 None 입니다."""
        if err is not None:
            errors.append(err)

    number = block_record["block_number"]
    for rec in tx_records:
        # key 가 블록 번호라서 같은 블록의 거래는 같은 파티션에 모입니다
        producer.produce(TX_TOPIC, key=str(number), value=json.dumps(rec, ensure_ascii=False), on_delivery=on_delivery)
    producer.produce(BLOCK_TOPIC, key=BLOCK_KEY, value=json.dumps(block_record, ensure_ascii=False), on_delivery=on_delivery)
    producer.flush()  # 보낸 메시지가 모두 성공이나 실패로 끝날 때까지 기다립니다
    if errors:  # flush() 만으로는 실패를 알 수 없어 위에서 모은 오류를 봅니다
        raise RuntimeError(f"Kafka 전송 실패 {len(errors)}건: {errors[0]}")


def read_last_block() -> int | None:
    """마지막으로 전송한 블록 번호를 읽습니다. 파일이 없으면 None 입니다."""
    if not os.path.exists(LAST_BLOCK_FILE):
        return None
    with open(LAST_BLOCK_FILE, encoding="utf-8") as f:
        text = f.read().strip()
    if not text.isdigit():
        # 확정 블록부터 몰래 다시 시작하지 않고 멈춰서 사람이 고치게 합니다
        logging.error(
            f"{LAST_BLOCK_FILE} 내용이 블록 번호가 아닙니다: {text!r}. "
            "logs/producer.log 에서 끝에 (--from) 이 없는 마지막 '블록 N 전송' 줄의 N 을 적어 넣고 다시 실행하세요(그 다음 블록부터 보냅니다)."
        )
        raise SystemExit(1)
    return int(text)


def write_last_block(number: int) -> None:
    """전송을 끝낸 블록 번호를 기록합니다."""
    with open(LAST_BLOCK_FILE, "w", encoding="utf-8") as f:
        f.write(f"{number}\n")


def main() -> None:
    """새 블록을 계속 받아 Kafka 로 보냅니다. Ctrl+C 나 --until 블록에서 끝냅니다."""
    parser = argparse.ArgumentParser(description="이더리움 블록과 거래를 Kafka 로 보냅니다")
    parser.add_argument("--from", dest="start", type=int, help="이 블록 번호부터 보냅니다(번호 파일을 읽지도 쓰지도 않습니다)")
    parser.add_argument("--until", type=int, help="이 블록 번호까지 보내고 끝냅니다(없으면 Ctrl+C 까지 계속)")
    args = parser.parse_args()
    for folder in ("data", "logs"):
        os.makedirs(folder, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE, encoding="utf-8")],
    )

    producer = Producer({"bootstrap.servers": KAFKA_SERVER})  # 다른 설정은 기본값을 씁니다
    finalized = get_finalized_number()  # 시작 단계 오류는 잡지 않습니다(보낸 것이 없어 손해가 없음)
    if args.start is not None:
        next_number = args.start
    else:
        last_sent = read_last_block()
        next_number = finalized if last_sent is None else last_sent + 1  # 처음 실행이면 확정 블록부터
    if args.until is not None and next_number > args.until:
        logging.info(f"시작 블록 {next_number} 이 --until {args.until} 보다 뒤라 보낼 블록이 없습니다.")
        return
    logging.info(f"수집 시작: 확정 블록 {finalized}, 시작 블록 {next_number}")
    mark = "" if args.start is None else " (--from)"  # 번호 파일에 적지 않은 전송을 로그에서 구별하는 표시
    started = time.monotonic()
    sent_blocks = sent_txs = fail_count = warn_count = 0
    try:
        while True:
            try:
                finalized = get_finalized_number()
                end = finalized if args.until is None else min(finalized, args.until)  # --until 블록을 넘지 않습니다
                while next_number <= end:
                    t0 = time.monotonic()
                    block = get_block(next_number)
                    block_record = to_block_record(block)
                    tx_records = to_tx_records(block, block_record)
                    send_block(producer, block_record, tx_records)
                    if args.start is None:  # --from 으로 지난 구간을 보낼 때는 평소 수집 위치를 바꾸지 않습니다
                        write_last_block(next_number)  # 두 토픽 전송이 확인된 뒤에만 번호를 기록합니다
                    next_number += 1
                    seconds = time.monotonic() - t0
                    sent_blocks += 1
                    sent_txs += len(tx_records)
                    # 전송 실패로 같은 블록을 다시 받을 때 경고가 두 번 세지지 않도록 전송 뒤에 셉니다
                    warn_count += check_gas_price(block_record, tx_records)
                    logging.info(f"블록 {block_record['block_number']} 전송: 거래 {len(tx_records)}건, 소요 {seconds:.2f}초{mark}")
                    time.sleep(BLOCK_SLEEP)
            except Exception as e:  # Ctrl+C 는 Exception 이 아니라서 여기서 잡히지 않습니다
                fail_count += 1  # 번호를 올리지 않았으니 다음에 같은 블록부터 다시 받습니다
                logging.error(
                    f"실패: 블록 {next_number} 처리 중 {type(e).__name__}: {str(e)[:200]} "
                    f"({POLL_SECONDS}초 뒤 같은 블록부터 다시)"
                )
            if args.until is not None and next_number > args.until:
                break  # 목표 블록까지 보냈으니 기다리지 않고 끝냅니다
            time.sleep(POLL_SECONDS)
        reason = f"--until {args.until} 도달"
    except KeyboardInterrupt:
        reason = "Ctrl+C"
    run_seconds = time.monotonic() - started
    logging.info(
        f"수집 종료({reason}): 실행 {run_seconds:.0f}초, 전송 블록 {sent_blocks}개, "
        f"거래 {sent_txs}건, 실패 {fail_count}건, 경고 {warn_count}건, "
        f"다음 블록 {next_number}"
    )


if __name__ == "__main__":
    main()
