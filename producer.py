"""이더리움 공개 RPC 에서 새 블록을 받아 블록·거래 JSONL 파일로 저장합니다.
밀린 블록은 1초 간격으로 받고, 최신 블록까지 받으면 12초 더 쉬고 다시 확인합니다.
블록 번호마다 data/blocks/번호.jsonl, data/transactions/번호.jsonl 두 파일을 만듭니다.
다시 켜면 data/last_block.txt 의 다음 블록부터 이어 받습니다.
실행: 레포 루트에서 pip install -r requirements.txt 후 python producer.py (끝낼 때는 Ctrl+C)
"""
import json
import logging
import os
import time
from datetime import datetime, timezone

import requests

RPC_URL = "https://ethereum-rpc.publicnode.com"  # 공개 JSON-RPC 주소(키 불필요)
POLL_SECONDS = 12  # 새 블록을 기다리거나 실패 후 다시 시도하기 전에 쉬는 시간(초)
BLOCK_SLEEP = 1  # 밀린 블록을 따라잡을 때 블록 사이에 쉬는 시간(초)
TIMEOUT = 10  # 서버가 이 시간(초) 동안 응답하지 않으면 실패로 봅니다(전체 받는 시간 제한은 아님)
BLOCKS_DIR = "data/blocks"  # 블록 파일 폴더
TX_DIR = "data/transactions"  # 거래 파일 폴더
LAST_BLOCK_FILE = "data/last_block.txt"  # 마지막으로 저장을 끝낸 블록 번호
LOG_FILE = "logs/producer.log"  # 로그 파일
SESSION = requests.Session()  # HTTP 연결을 재사용합니다


def rpc(method: str, params: list) -> dict | str | None:
    """JSON-RPC 요청을 보내고 result 값을 돌려줍니다. 실패하면 예외가 납니다."""
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    response = SESSION.post(RPC_URL, json=body, timeout=TIMEOUT)
    response.raise_for_status()
    data = response.json()
    if "error" in data:
        raise RuntimeError(f"RPC 오류: {data['error']}")
    return data["result"]


def get_latest_number() -> int:
    """최신 블록 번호를 정수로 돌려줍니다."""
    return int(rpc("eth_blockNumber", []), 16)  # RPC 숫자는 16진수 문자열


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
    return {
        "block_number": int(block["number"], 16),
        "block_time": block_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "tx_count": len(block["transactions"]),
        "base_fee_gwei": int(block["baseFeePerGas"], 16) / 10**9,  # wei -> gwei
    }


def to_tx_records(block: dict, block_record: dict) -> list[dict]:
    """블록 안의 거래를 eth.transactions 형식 목록으로 바꿉니다."""
    records = []
    for tx in block["transactions"]:
        records.append({
            "tx_hash": tx["hash"],
            "block_number": block_record["block_number"],
            "block_time": block_record["block_time"],
            "from_address": tx["from"],
            "to_address": tx.get("to"),  # 컨트랙트 생성 거래는 None -> JSON null
            "value_eth": int(tx["value"], 16) / 10**18,  # wei -> ETH
            "gas_price_gwei": int(tx["gasPrice"], 16) / 10**9,  # wei -> gwei
        })
    return records


def check_gas_price(block_record: dict, tx_records: list[dict]) -> int:
    """gas 단가가 기본료보다 낮은 거래를 경고로 남기고 그 개수를 돌려줍니다."""
    warn_count = 0
    base_fee = block_record["base_fee_gwei"]
    for tx in tx_records:
        if tx["gas_price_gwei"] < base_fee:  # 같으면 경고가 아닙니다
            warn_count += 1
            logging.warning(
                f"경고: 블록 {tx['block_number']} 거래 {tx['tx_hash']} "
                f"gas 단가 {tx['gas_price_gwei']} gwei < 기본료 {base_fee} gwei"
            )
    return warn_count


def save_block(block_record: dict, tx_records: list[dict]) -> None:
    """거래 파일, 블록 파일 순서로 덮어써 저장합니다."""
    # 중간에 멈춰도 번호는 그대로라 다시 켜면 같은 블록을 받아 덮어쓰므로 중복이 생기지 않습니다
    # 블록이 다 저장됐는지는 파일이 있는지가 아니라, main() 이 두 파일을 다 쓴 뒤 적는 last_block.txt 번호로 판단합니다
    number = block_record["block_number"]
    with open(f"{TX_DIR}/{number}.jsonl", "w", encoding="utf-8") as f:
        for rec in tx_records:  # 거래가 0건이면 빈 파일이 됩니다
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    with open(f"{BLOCKS_DIR}/{number}.jsonl", "w", encoding="utf-8") as f:
        f.write(json.dumps(block_record, ensure_ascii=False) + "\n")


def read_last_block() -> int | None:
    """마지막으로 저장한 블록 번호를 읽습니다. 파일이 없으면 None 입니다."""
    if not os.path.exists(LAST_BLOCK_FILE):
        return None
    with open(LAST_BLOCK_FILE, encoding="utf-8") as f:
        text = f.read().strip()
    if not text.isdigit():
        # 최신 블록부터 몰래 다시 시작하지 않고 멈춰서 사람이 고치게 합니다
        logging.error(
            f"{LAST_BLOCK_FILE} 내용이 블록 번호가 아닙니다: {text!r}. "
            "data/blocks/ 에서 가장 큰 번호보다 1 작은 번호를 적어 넣고 다시 실행하세요(그 다음 블록부터 다시 받아 덮어씁니다)."
        )
        raise SystemExit(1)
    return int(text)


def write_last_block(number: int) -> None:
    """저장을 끝낸 블록 번호를 기록합니다."""
    with open(LAST_BLOCK_FILE, "w", encoding="utf-8") as f:
        f.write(f"{number}\n")


def main() -> None:
    """새 블록을 계속 받아 저장합니다. Ctrl+C 로 끝냅니다."""
    for folder in (BLOCKS_DIR, TX_DIR, "logs"):
        os.makedirs(folder, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE, encoding="utf-8")],
    )

    last_saved = read_last_block()
    latest = get_latest_number()  # 시작 단계 오류는 잡지 않습니다(저장한 것이 없어 손해가 없음)
    next_number = latest if last_saved is None else last_saved + 1  # 처음 실행이면 최신 블록부터
    logging.info(
        f"수집 시작: 마지막 저장 블록 {last_saved if last_saved is not None else '없음'}, "
        f"최신 블록 {latest}, 시작 블록 {next_number}, 밀린 블록 {max(0, latest - next_number + 1)}개"
    )
    started = time.monotonic()
    saved_blocks = saved_txs = fail_count = warn_count = 0
    try:
        while True:
            try:
                latest = get_latest_number()
                while next_number <= latest:
                    t0 = time.monotonic()
                    block = get_block(next_number)
                    block_record = to_block_record(block)
                    tx_records = to_tx_records(block, block_record)
                    save_block(block_record, tx_records)
                    write_last_block(next_number)  # 저장이 끝난 뒤에만 번호를 기록합니다
                    next_number += 1  # 번호 기록 바로 뒤에 올려 기록과 어긋나지 않게 합니다
                    seconds = time.monotonic() - t0
                    saved_blocks += 1
                    saved_txs += len(tx_records)
                    # 저장 실패로 같은 블록을 다시 받을 때 경고가 두 번 세지지 않도록 저장 뒤에 셉니다
                    warn_count += check_gas_price(block_record, tx_records)
                    logging.info(f"블록 {block_record['block_number']} 저장: 거래 {len(tx_records)}건, 소요 {seconds:.2f}초")
                    time.sleep(BLOCK_SLEEP)
            except Exception as e:  # Ctrl+C 는 Exception 이 아니라서 여기서 잡히지 않습니다
                fail_count += 1  # 번호를 올리지 않았으니 다음에 같은 블록부터 다시 받습니다
                logging.error(
                    f"실패: 블록 {next_number} 처리 중 {type(e).__name__}: {str(e)[:200]} "
                    f"({POLL_SECONDS}초 뒤 같은 블록부터 다시)"
                )
            time.sleep(POLL_SECONDS)
    except KeyboardInterrupt:
        run_seconds = time.monotonic() - started
        logging.info(
            f"수집 종료(Ctrl+C): 실행 {run_seconds:.0f}초, 저장 블록 {saved_blocks}개, "
            f"거래 {saved_txs}건, 실패 {fail_count}건, 경고 {warn_count}건, "
            f"다음 시작 블록 {next_number}"
        )


if __name__ == "__main__":
    main()
