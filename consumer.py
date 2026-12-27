"""Kafka 토픽 eth.blocks, eth.transactions 의 메시지를 읽어 토픽별·날짜별 JSONL 파일에 덧붙여 저장합니다.
저장 위치는 data/consumed/<토픽>/date=<block_time 의 UTC 날짜>/data.jsonl 입니다.
메시지 한 건을 파일에 쓴 뒤에 다음에 읽을 위치(offset + 1)를 커밋하므로, 멈췄다 다시 켜면 마지막으로 저장한 메시지 다음부터 이어 받습니다.
같은 메시지가 다시 들어와도 거르지 않고 그대로 저장합니다(거래 중복은 Spark 처리 단계 preprocess.py 에서 event_id 로 거릅니다).
실행: 레포 루트에서 .venv 를 켜고 python consumer.py (끝낼 때는 Ctrl+C)
"""
import json
import logging
import os

from confluent_kafka import Consumer

KAFKA_SERVER = "localhost:9092"  # docker compose 로 띄운 Kafka 주소
TOPICS = ["eth.blocks", "eth.transactions"]  # 읽을 토픽
GROUP_ID = "eth-jsonl-saver"  # 같은 이름으로 다시 켜면 커밋한 위치부터 이어 받습니다
SAVE_DIR = "data/consumed"  # 저장 폴더(이 아래에 토픽 폴더와 날짜 폴더가 생깁니다)
LOG_FILE = "logs/consumer.log"  # 로그 파일


def save_message(topic: str, value: str) -> None:
    """메시지 본문 한 줄을 그 토픽, 그 날짜 폴더의 JSONL 파일 끝에 덧붙입니다."""
    day = json.loads(value)["block_time"][:10]  # "2026-12-16T02:23:11Z" 의 앞 10자가 UTC 날짜입니다
    folder = f"{SAVE_DIR}/{topic}/date={day}"
    os.makedirs(folder, exist_ok=True)
    with open(f"{folder}/data.jsonl", "a", encoding="utf-8") as f:
        f.write(value + "\n")


def main() -> None:
    """메시지를 계속 읽어 저장합니다. Ctrl+C 로 끝냅니다."""
    os.makedirs("logs", exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE, encoding="utf-8")],
    )

    consumer = Consumer({
        "bootstrap.servers": KAFKA_SERVER,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",  # 이 그룹이 처음이면 토픽 맨 앞부터 읽습니다
        "enable.auto.commit": False,  # 자동 커밋을 끄고, 파일에 쓴 뒤 직접 커밋합니다
    })
    consumer.subscribe(TOPICS)
    logging.info(f"저장 시작: 그룹 {GROUP_ID}, 토픽 {', '.join(TOPICS)}")
    block_count = tx_count = 0
    try:
        while True:
            msg = consumer.poll(1.0)  # 새 메시지를 최대 1초 기다립니다
            if msg is None:
                continue
            if msg.error():
                logging.error(f"메시지 오류: {msg.error()}")
                continue
            value = msg.value().decode("utf-8")
            save_message(msg.topic(), value)
            # 파일에 쓴 뒤에 커밋합니다. 쓰기나 커밋에서 오류가 나면 잡지 않고 멈춥니다
            consumer.commit(message=msg, asynchronous=False)
            if msg.topic() == "eth.blocks":
                block_count += 1
                logging.info(f"블록 {json.loads(value)['block_number']} 저장 (offset {msg.offset()})")
            else:
                tx_count += 1
    except KeyboardInterrupt:
        logging.info(f"저장 종료(Ctrl+C): 이번 실행에서 받은 블록 {block_count}건, 거래 {tx_count}건")
    finally:
        consumer.close()  # 그룹에서 바로 빠집니다


if __name__ == "__main__":
    main()
