"""날짜 하나를 받아 Spark 작업(preprocess.py)을 실행하는 DAG 입니다.
Airflow 의 실행 날짜(logical date, UTC)를 {{ ds }} 로 받아 preprocess.py --date 에 넘깁니다.
수집(producer.py, consumer.py)은 평소 계속 켜 두는 프로그램이라 이 DAG 에 넣지 않았습니다.
"""
from datetime import timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

REPO = Path(__file__).resolve().parent.parent  # 레포 루트(dags/ 의 위 폴더)

with DAG(
    dag_id="block_gas_daily",
    schedule=None,  # 정해진 시각에 돌지 않고, 날짜를 지정해 직접 실행합니다
    max_active_runs=1,  # 노트북 한 대에서 Spark 를 돌리므로 한 번에 하나씩 실행합니다
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},  # 실패하면 1분 뒤 한 번 더 시도합니다
):
    BashOperator(
        task_id="spark_block_gas",
        # Spark 는 Airflow 와 다른 가상환경(.venv)에 설치되어 있어 먼저 켭니다
        bash_command="source .venv/bin/activate && spark-submit preprocess.py --date {{ ds }}",
        cwd=str(REPO),
    )
