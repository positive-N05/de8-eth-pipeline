"""날짜 하나를 받아 저장된 건수를 확인한 뒤 Spark 작업(preprocess.py)을 실행하는 DAG 입니다.
Airflow 의 실행 날짜(logical date, UTC)를 {{ ds }} 로 받아 두 task 에 넘깁니다.
수집(producer.py, consumer.py)은 평소 계속 켜 두는 프로그램이라 이 DAG 에 넣지 않았습니다.
"""
import json
from datetime import timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

REPO = Path(__file__).resolve().parent.parent  # 레포 루트(dags/ 의 위 폴더)


def check_counts(day: str) -> None:
    """블록에 적힌 거래 수(tx_count)의 합계와 저장된 거래 수를 비교해, 다르면 실패로 끝냅니다."""
    block_file = REPO / f"data/consumed/eth.blocks/date={day}/data.jsonl"
    tx_file = REPO / f"data/consumed/eth.transactions/date={day}/data.jsonl"
    if not block_file.exists() or not tx_file.exists():
        raise ValueError(f"[{day}] 입력 0건: 수집이 안 된 날짜라 실패로 끝냅니다")

    tx_counts = {}  # 블록 번호마다 거래 수를 하나만 둡니다(같은 블록이 두 번 저장돼도 한 번만 셉니다)
    with open(block_file, encoding="utf-8") as f:
        for line in f:
            block = json.loads(line)
            tx_counts[block["block_number"]] = block["tx_count"]
    event_ids = set()  # 같은 거래가 두 번 저장돼도 한 번만 셉니다
    with open(tx_file, encoding="utf-8") as f:
        for line in f:
            event_ids.add(json.loads(line)["event_id"])

    expected, saved = sum(tx_counts.values()), len(event_ids)
    if expected != saved:
        raise ValueError(f"[{day}] 거래 수가 다름: 블록에 적힌 거래 {expected}건, 저장된 거래 {saved}건")
    print(f"[{day}] 거래 수가 같음: {saved}건")


with DAG(
    dag_id="block_gas_daily",
    schedule=None,  # 정해진 시각에 돌지 않고, 날짜를 지정해 직접 실행합니다
    max_active_runs=1,  # 노트북 한 대에서 Spark 를 돌리므로 한 번에 하나씩 실행합니다
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},  # 실패하면 1분 뒤 한 번 더 시도합니다
):
    check = PythonOperator(task_id="check_counts", python_callable=check_counts, op_args=["{{ ds }}"])
    spark = BashOperator(
        task_id="spark_block_gas",
        # Spark 는 Airflow 와 다른 가상환경(.venv)에 설치되어 있어 먼저 켭니다
        bash_command="source .venv/bin/activate && spark-submit preprocess.py --date {{ ds }}",
        cwd=str(REPO),
    )
    check >> spark  # 건수가 맞을 때만 Spark 를 실행합니다
