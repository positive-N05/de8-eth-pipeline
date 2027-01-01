"""저장해 둔 2026-12-17 의 블록과 거래를 시험용 날짜로 바꿔 Kafka 에 다시 보냅니다(로드 테스트용).
공개 RPC 를 부르지 않고 데이터를 늘리려고 씁니다. --copies 10 이면 10벌을 보냅니다.
벌마다 블록 번호와 event_id 를 다르게 만들어서, Spark 가 중복으로 거르지 않습니다.
실행: 레포 루트에서 .venv 를 켜고 python replay.py --to 2000-01-02 --copies 10 (consumer.py 를 먼저 켜 둡니다)
"""
import argparse
import json
import logging
import os
from datetime import date

from confluent_kafka import Producer

from producer import KAFKA_SERVER, send_block

SOURCE_DATE = "2026-12-17"  # 다시 보낼 날짜(중복 없이 저장된 날)
LOG_FILE = "logs/replay.log"  # 로그 파일


def read_jsonl(topic: str) -> list[dict]:
    """저장해 둔 JSONL 파일을 읽어 메시지 목록으로 돌려줍니다."""
    with open(f"data/consumed/{topic}/date={SOURCE_DATE}/data.jsonl", encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def main() -> None:
    """블록과 거래를 정한 벌 수만큼 복사해 보냅니다."""
    parser = argparse.ArgumentParser(description="저장해 둔 데이터를 시험용 날짜로 다시 보냅니다")
    parser.add_argument("--to", required=True, type=date.fromisoformat, help="시험용 날짜, 예: 2000-01-01")
    parser.add_argument("--copies", type=int, default=1, help="몇 벌을 보낼지(기본 1)")
    args = parser.parse_args()
    if args.to.year != 2000:  # 실제 날짜의 데이터와 섞이지 않게 막습니다
        parser.error("시험용 날짜는 2000년으로 적어 주세요")
    day = args.to.isoformat()

    os.makedirs("logs", exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE, encoding="utf-8")],
    )

    blocks = read_jsonl("eth.blocks")
    txs = read_jsonl("eth.transactions")
    producer = Producer({"bootstrap.servers": KAFKA_SERVER})
    logging.info(f"[{day}] 다시 보내기 시작: 블록 {len(blocks)}개, 거래 {len(txs)}건을 {args.copies}벌")
    sent_txs = 0
    for copy in range(args.copies):
        for block in blocks:
            number = block["block_number"] + len(blocks) * copy  # 벌마다 번호가 겹치지 않게 뒤로 밉니다
            block_time = day + block["block_time"][10:]  # 날짜만 바꾸고 시각은 그대로 둡니다
            new_block = {**block, "event_id": f"block:{number}", "block_number": number, "block_time": block_time}
            new_txs = []
            for tx in txs:
                if tx["block_number"] == block["block_number"]:
                    tx_hash = f"{tx['tx_hash']}-{copy}"  # 몇 번째 벌인지 붙여 서로 다른 거래로 만듭니다
                    new_txs.append({**tx, "event_id": f"tx:{tx_hash}", "tx_hash": tx_hash,
                                    "block_number": number, "block_time": block_time})
            send_block(producer, new_block, new_txs)
            sent_txs += len(new_txs)
    logging.info(f"[{day}] 다시 보내기 끝: 블록 {len(blocks) * args.copies}개, 거래 {sent_txs}건")


if __name__ == "__main__":
    main()
