"""data/consumed/ 의 JSONL 파일에서 저장 건수와 고유 건수(event_id 기준)를 셉니다.
실행: 레포 루트에서 python count.py
"""
import json

FILES = ["data/consumed/eth.blocks.jsonl", "data/consumed/eth.transactions.jsonl"]


def main() -> None:
    for path in FILES:
        event_ids = []
        with open(path, encoding="utf-8") as f:
            for line in f:
                event_ids.append(json.loads(line)["event_id"])
        saved = len(event_ids)  # 저장 건수: 파일의 줄 수
        unique = len(set(event_ids))  # 고유 건수: 서로 다른 event_id 개수
        print(f"{path}: 저장 {saved}건, 고유 {unique}건, 중복 {saved - unique}건")


if __name__ == "__main__":
    main()
