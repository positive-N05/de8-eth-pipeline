"""Consumer 가 저장한 거래 JSONL 을 Spark 로 읽어 event_id 로 중복을 거르고, 블록별 가스비 요약을 Parquet 로 저장합니다.
처리할 날짜(block_time 의 UTC 날짜)를 --date 로 받아 그 날짜 폴더만 읽고, 결과는 output/block_gas/date=<날짜>/ 폴더에 씁니다.
입력이 0건인 날짜는 이유를 로그에 남기고 실패(종료 코드 1)로 끝냅니다.
같은 날짜를 다시 실행하면 그 날짜 폴더만 덮어써서 결과가 두 배로 늘지 않습니다.
실행: 레포 루트에서 .venv 를 켜고 spark-submit preprocess.py --date 2026-12-17 (Java 17 이상 필요)
"""
import argparse
import logging
import os
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType

INPUT_PATH = "data/consumed/eth.transactions"  # consumer.py 가 저장한 거래(date=YYYY-MM-DD 폴더, 중복이 남아 있음)
OUTPUT_PATH = "output/block_gas"  # 날짜별 폴더(date=YYYY-MM-DD)가 이 아래에 생깁니다
LOG_FILE = "logs/preprocess.log"  # 로그 파일
LARGE_WEI = "100000000000000000000"  # 큰 송금 기준 100 ETH = 10^20 wei (64비트 정수를 넘어 문자열로 적습니다)

# Spark 가 타입을 추측하지 않도록 거래 메시지의 필드와 타입을 직접 정합니다(docs/data-spec.md)
TX_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("tx_hash", StringType()),
    StructField("block_number", LongType()),
    StructField("block_time", TimestampType()),  # "2026-12-16T02:23:11Z" 형식(UTC)
    StructField("from_address", StringType()),
    StructField("to_address", StringType()),  # 컨트랙트 생성 거래는 null
    StructField("value_eth", DoubleType()),
    StructField("value_wei", StringType()),  # 64비트 정수를 넘을 수 있어 문자열로 읽고 아래에서 decimal 로 바꿉니다
    StructField("gas_price_gwei", DoubleType()),
    StructField("gas_price_wei", LongType()),
])
REQUIRED = ["event_id", "block_number", "block_time", "value_wei", "gas_price_wei"]  # 비어 있으면 안 되는 필드


def stop_empty(day: str) -> None:
    """입력이 0건인 날짜는 성공으로 두면 다시 수집해야 한다는 것을 알 수 없으므로 실패로 끝냅니다."""
    logging.error(f"[{day}] 입력 0건: 수집이 안 된 날짜라 실패로 끝냅니다")
    raise SystemExit(1)


def main() -> None:
    """한 날짜의 거래를 읽고, 거르고, 블록별로 집계해 저장합니다."""
    parser = argparse.ArgumentParser(description="거래 JSONL 을 블록별 가스비 요약 Parquet 로 바꿉니다")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="처리할 날짜(UTC), 예: 2026-12-16")
    day = parser.parse_args().date.isoformat()

    os.makedirs("logs", exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE, encoding="utf-8")],
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)  # Spark 연결 라이브러리의 안내 줄은 남기지 않습니다

    day_path = f"{INPUT_PATH}/date={day}"
    if not os.path.exists(day_path):  # 받은 거래가 없으면 날짜 폴더도 없습니다
        stop_empty(day)

    spark = (
        SparkSession.builder.appName("block_gas")
        .config("spark.sql.session.timeZone", "UTC")  # 시각을 UTC 로 다룹니다
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # 덮어쓸 때 이번 날짜 폴더만 바꿉니다
        .config("spark.log.level", "WARN")  # Spark 안내 메시지를 줄입니다
        .getOrCreate()
    )

    # FAILFAST: 스키마와 맞지 않는 줄이 있으면 null 로 채우지 않고 바로 멈춥니다
    raw = spark.read.schema(TX_SCHEMA).option("mode", "FAILFAST").json(day_path)
    for name in REQUIRED:
        empty = raw.filter(F.col(name).isNull()).count()
        if empty > 0:  # 값이 빠진 줄이 있으면 집계가 틀어지므로 저장하지 않고 멈춥니다
            logging.error(f"[{day}] 필수 필드 {name} 가 비어 있는 줄이 {empty}건 있어 멈춥니다")
            raise SystemExit(1)
    logging.info(f"[{day}] 필수 필드({', '.join(REQUIRED)})가 비어 있는 줄 0건")

    input_count = raw.count()
    if input_count == 0:  # 폴더는 있는데 파일이 비어 있는 경우
        stop_empty(day)
    unique = raw.dropDuplicates(["event_id"])  # 같은 event_id 는 한 줄만 남깁니다
    unique_count = unique.count()

    value_wei = F.col("value_wei").cast("decimal(38,0)")  # wei 정수 그대로 계산합니다(38자리까지)
    large = F.lit(LARGE_WEI).cast("decimal(38,0)")
    summary = (
        unique.groupBy("block_number")
        .agg(
            F.min("block_time").alias("block_time"),  # 같은 블록의 거래는 시각이 모두 같습니다
            F.count("*").alias("tx_count"),  # 거래 수
            (F.avg("gas_price_wei") / 10**9).alias("avg_gas_price_gwei"),  # 거래 가스 단가 평균(wei -> gwei)
            F.sum(F.when(value_wei >= large, 1).otherwise(0)).alias("large_transfer_count"),  # 100 ETH 이상 송금 수
            F.sum(value_wei).alias("total_value_wei"),  # 송금 합계(wei)
        )
        .withColumn("date", F.lit(day))  # 저장 폴더 이름이 되는 열(block_time 의 날짜)
    )
    summary.write.mode("overwrite").partitionBy("date").parquet(OUTPUT_PATH)

    # 저장한 폴더를 다시 읽어 건수와 합계를 확인합니다(다시 실행해도 같아야 합니다)
    saved = spark.read.parquet(OUTPUT_PATH).filter(F.col("date") == F.lit(day))
    totals = saved.agg(
        F.count("*").alias("rows"),
        F.sum("tx_count").alias("tx"),
        F.sum("large_transfer_count").alias("large"),
        F.sum("total_value_wei").alias("wei"),
    ).first()
    logging.info(
        f"[{day}] 입력 {input_count}건, 중복을 거른 뒤 {unique_count}건, 집계 {totals['rows']}행 "
        f"(저장 위치 {OUTPUT_PATH}/date={day})"
    )
    logging.info(
        f"[{day}] 저장 확인: 거래 수 합계 {totals['tx']}, 100 ETH 이상 송금 {totals['large']}건, "
        f"송금 합계 {totals['wei']} wei"
    )
    saved.orderBy("block_number").show(3, truncate=False)  # 저장된 모양 확인용 앞 3줄
    spark.stop()


if __name__ == "__main__":
    main()
