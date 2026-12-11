"""
Step 5 - Spark Structured Streaming job.

Reads the live transactions from Kafka, cleans and enriches them, computes
1-minute totals, and writes everything to PostgreSQL.

    Kafka (transactions.raw)
        -> parse JSON, split valid / invalid
            -> invalid rows ............ Kafka (transactions.dlq)
            -> valid rows, cleaned ..... PostgreSQL transactions_clean
            -> totals per category ..... PostgreSQL kpi_category_minute
            -> totals per state ........ PostgreSQL kpi_state_minute
            -> fraud model score ....... PostgreSQL fraud_predictions   (step 9)

Run it (from CMD) with:
    docker exec -it spark-master /opt/spark/bin/spark-submit ^
      --master spark://spark-master:7077 ^
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 ^
      --total-executor-cores 2 --executor-memory 1g ^
      /opt/spark-apps/stream_job.py
"""

import json
import os

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

# ---------------- Settings ----------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
INPUT_TOPIC = "transactions.raw"
DLQ_TOPIC = "transactions.dlq"
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/opt/checkpoints")
TRIGGER = "10 seconds"          # Spark processes a new micro-batch every 10 s
MODEL_DIR = os.getenv("MODEL_DIR", "/opt/models")    # saved by the ML notebook (Part 5)

PG = {
    "host": os.getenv("PG_HOST", "postgres"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "fraud"),
    "user": os.getenv("PG_USER", "fraud"),
    "password": os.getenv("PG_PASSWORD", "fraud"),
}

# ---------------- 1. The shape of one message ----------------
# In streaming, Spark cannot "guess" the columns (no inferSchema like in TP4):
# we describe every field the producer sends.
SCHEMA = StructType([
    StructField("trans_date_trans_time", StringType()),
    StructField("cc_num", StringType()),
    StructField("merchant", StringType()),
    StructField("category", StringType()),
    StructField("amt", DoubleType()),
    StructField("first", StringType()),
    StructField("last", StringType()),
    StructField("gender", StringType()),
    StructField("street", StringType()),
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("zip", StringType()),
    StructField("lat", DoubleType()),
    StructField("long", DoubleType()),
    StructField("city_pop", LongType()),
    StructField("job", StringType()),
    StructField("dob", StringType()),
    StructField("trans_num", StringType()),
    StructField("unix_time", LongType()),
    StructField("merch_lat", DoubleType()),
    StructField("merch_long", DoubleType()),
    StructField("is_fraud", IntegerType()),
    StructField("event_time", StringType()),
])


# ---------------- 2. Transformations (pure functions, easy to test) ----------------
def parse(raw: DataFrame) -> DataFrame:
    """Turn Kafka's binary value into columns and flag invalid messages."""
    parsed = raw.select(
        F.col("key"),
        F.col("value"),
        F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"),
    )
    is_valid = (
        F.col("t").isNotNull()
        & F.col("t.trans_num").isNotNull()
        & F.col("t.amt").isNotNull()
        & (F.col("t.amt") > 0)
        & F.col("t.event_time").isNotNull()
    )
    return parsed.withColumn("is_valid", is_valid)


def clean(parsed: DataFrame) -> DataFrame:
    """Keep valid rows, fix types, drop personal data, add new columns."""
    t = parsed.filter("is_valid").select("t.*")

    lat1, lon1 = F.radians("lat"), F.radians("long")
    lat2, lon2 = F.radians("merch_lat"), F.radians("merch_long")
    a = (F.sin((lat2 - lat1) / 2) ** 2
         + F.cos(lat1) * F.cos(lat2) * F.sin((lon2 - lon1) / 2) ** 2)

    trans_ts = F.to_timestamp("trans_date_trans_time", "yyyy-MM-dd HH:mm:ss")

    return (
        t.withColumn("event_ts", F.col("event_time").cast("timestamp"))
         .withColumn("trans_ts", trans_ts)
         .withColumn("category", F.trim(F.lower("category")))
         .withColumn("age", F.floor(F.datediff(trans_ts, F.to_date("dob")) / 365.25).cast("int"))
         .withColumn("hour", F.hour(trans_ts))
         .withColumn("day_of_week", F.dayofweek(trans_ts))
         .withColumn("distance_km", F.round(2 * 6371 * F.asin(F.sqrt(a)), 2))
         # 3 extra clues used by the fraud model (same formulas as the notebook, Part 2)
         .withColumn("is_night", ((F.col("hour") >= 22) | (F.col("hour") <= 3)).cast("int"))
         .withColumn("log_amt", F.log1p("amt"))
         .withColumn("log_city_pop", F.log1p("city_pop"))
         .filter(F.col("event_ts").isNotNull())
         .select("trans_num", "event_ts", "trans_ts", "cc_num", "merchant", "category",
                 "amt", "gender", "city", "state", "city_pop", "age", "hour",
                 "day_of_week", "distance_km", "is_fraud",
                 "is_night", "log_amt", "log_city_pop")
    )


def totals_per_minute(clean_df: DataFrame, group_col: str) -> DataFrame:
    """Count, amount and number of frauds per 1-minute window and per group.

    The watermark tells Spark: "events arriving more than 2 minutes late can be
    ignored", so Spark can forget old windows instead of keeping them forever.
    """
    return (
        clean_df.withWatermark("event_ts", "2 minutes")
        .groupBy(F.window("event_ts", "1 minute").alias("w"), F.col(group_col))
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum("amt"), 2).alias("total_amount"),
            F.sum("is_fraud").alias("fraud_count"),
        )
        .select(F.col("w.start").alias("window_start"), group_col,
                "tx_count", "total_amount", "fraud_count")
    )


# ---------------- 3. Writing to PostgreSQL ----------------
def upsert(df: DataFrame, sql: str, columns: list) -> None:
    """Write a DataFrame to PostgreSQL, in parallel (one connection per partition).

    `sql` uses ON CONFLICT, so writing the same row twice updates it instead
    of creating a duplicate. That makes restarts safe.
    """
    pg = PG

    def write_partition(rows):
        import psycopg2
        from psycopg2.extras import execute_values
        batch = [tuple(r[c] for c in columns) for r in rows]
        if not batch:
            return
        conn = psycopg2.connect(**pg)
        try:
            with conn, conn.cursor() as cur:
                execute_values(cur, sql, batch, page_size=1000)
        finally:
            conn.close()

    df.select(*columns).foreachPartition(write_partition)


CLEAN_COLS = ["trans_num", "event_ts", "trans_ts", "cc_num", "merchant", "category",
              "amt", "gender", "city", "state", "city_pop", "age", "hour",
              "day_of_week", "distance_km", "is_fraud"]
CLEAN_SQL = """
    INSERT INTO transactions_clean (trans_num, event_time, trans_time, cc_num, merchant,
        category, amt, gender, city, state, city_pop, age, hour, day_of_week,
        distance_km, is_fraud)
    VALUES %s
    ON CONFLICT (trans_num) DO NOTHING
"""


def kpi_sql(table: str, key: str) -> str:
    return f"""
        INSERT INTO {table} (window_start, {key}, tx_count, total_amount, fraud_count)
        VALUES %s
        ON CONFLICT (window_start, {key}) DO UPDATE SET
            tx_count = EXCLUDED.tx_count,
            total_amount = EXCLUDED.total_amount,
            fraud_count = EXCLUDED.fraud_count,
            updated_at = now()
    """


# ---------------- Step 9: live fraud scoring ----------------
PRED_COLS = ["trans_num", "event_ts", "amt", "category", "state",
             "fraud_probability", "predicted", "actual"]
PRED_SQL = """
    INSERT INTO fraud_predictions (trans_num, event_time, amt, category, state,
        fraud_probability, predicted, actual)
    VALUES %s
    ON CONFLICT (trans_num) DO NOTHING
"""


def score(clean_df: DataFrame, model: PipelineModel, threshold: float) -> DataFrame:
    """Run the saved model on each transaction and decide: fraud alert or not."""
    return (
        model.transform(clean_df)
        .withColumn("fraud_probability", F.round(vector_to_array("probability")[1], 4))
        .withColumn("predicted", (F.col("fraud_probability") >= threshold).cast("int"))
        .withColumn("actual", F.col("is_fraud"))
        .select(*PRED_COLS)
    )


def make_writer(name: str, sql: str, columns: list):
    """Function Spark calls for every micro-batch (foreachBatch)."""
    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        upsert(batch_df, sql, columns)
        print(f"[{name}] batch {batch_id} written", flush=True)
    return write_batch


# ---------------- 4. Wiring everything together ----------------
def main() -> None:
    spark = (
        SparkSession.builder.appName("fraud-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")   # small data: few partitions
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Read from Kafka. "earliest" = also process messages already in the topic.
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)        # at most 5000 messages per batch
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = parse(raw)
    clean_df = clean(parsed)

    # Query A: invalid messages -> dead-letter topic in Kafka
    (parsed.filter(~F.col("is_valid"))
        .select("key", "value")
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", DLQ_TOPIC)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/dlq")
        .trigger(processingTime=TRIGGER)
        .start())

    # Query B: every clean transaction -> transactions_clean
    (clean_df.writeStream
        .foreachBatch(make_writer("clean", CLEAN_SQL, CLEAN_COLS))
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/clean")
        .trigger(processingTime=TRIGGER)
        .start())

    # Query C and D: 1-minute totals -> kpi tables.
    # "update" mode = each batch sends only the windows that changed.
    for key, table in [("category", "kpi_category_minute"), ("state", "kpi_state_minute")]:
        (totals_per_minute(clean_df, key).writeStream
            .outputMode("update")
            .foreachBatch(make_writer(table, kpi_sql(table, key),
                                      ["window_start", key, "tx_count", "total_amount", "fraud_count"]))
            .option("checkpointLocation", f"{CHECKPOINT_DIR}/{table}")
            .trigger(processingTime=TRIGGER)
            .start())

    # Query E (step 9): score every transaction with the model trained in the notebook.
    n_queries = 4
    model_path = f"{MODEL_DIR}/fraud_model"
    if os.path.exists(model_path):
        model = PipelineModel.load(model_path)
        with open(f"{MODEL_DIR}/fraud_model_info.json") as f:
            info = json.load(f)
        threshold = float(info["threshold"])
        print(f"Fraud model loaded: {info['model']} (alert threshold {threshold})", flush=True)
        (score(clean_df, model, threshold).writeStream
            .foreachBatch(make_writer("fraud_predictions", PRED_SQL, PRED_COLS))
            .option("checkpointLocation", f"{CHECKPOINT_DIR}/fraud_predictions")
            .trigger(processingTime=TRIGGER)
            .start())
        n_queries += 1
    else:
        print(f"No model found in {model_path}: live scoring skipped (run the notebook first).", flush=True)

    print(f"Streaming started: {n_queries} queries running. Press Ctrl+C to stop.", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
